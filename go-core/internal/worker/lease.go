package worker

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/onicarps/agentbus-go/internal/store"
)

// LeaseStore is a minimal local advisory lease table in events.db (Python parity).
type LeaseStore struct {
	db        *store.Database
	workspace string
}

func NewLeaseStore(db *store.Database, workspace string) (*LeaseStore, error) {
	return newLeaseStore(db, workspace, true)
}

func newLeaseStore(db *store.Database, workspace string, migrate bool) (*LeaseStore, error) {
	path, err := filepath.Abs(workspace)
	if err != nil {
		return nil, err
	}
	path, err = filepath.EvalSymlinks(path)
	if err != nil {
		return nil, err
	}
	ls := &LeaseStore{db: db, workspace: path}
	// The worker also writes leases, not only events. Keep this connection
	// durable before Python can install capture during its lifetime.
	var journal string
	if err := db.QueryRow("PRAGMA journal_mode").Scan(&journal); err != nil {
		return nil, err
	}
	if strings.EqualFold(journal, "OFF") || strings.EqualFold(journal, "MEMORY") {
		if err := db.QueryRow("PRAGMA journal_mode=DELETE").Scan(&journal); err != nil {
			return nil, err
		}
		if !strings.EqualFold(journal, "DELETE") {
			return nil, fmt.Errorf("worker leases require durable journaling, got %s", journal)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	_, err = tx.Exec(`
CREATE TABLE IF NOT EXISTS leases (
  lease_id TEXT PRIMARY KEY,
  resource TEXT NOT NULL UNIQUE,
  owner_id TEXT NOT NULL,
  acquired_at TEXT NOT NULL,
  expires_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS wake_claim_starts (
  resource TEXT NOT NULL, owner_id TEXT NOT NULL, start_nonce TEXT NOT NULL, committed_at TEXT NOT NULL, PRIMARY KEY(resource, owner_id, start_nonce)
);
CREATE INDEX IF NOT EXISTS idx_leases_resource ON leases(resource);
CREATE INDEX IF NOT EXISTS idx_leases_expires ON leases(expires_at);
CREATE INDEX IF NOT EXISTS idx_leases_wake_tail ON leases(substr(resource, -20)) WHERE length(resource) >= 20;
CREATE INDEX IF NOT EXISTS idx_wake_starts_tail ON wake_claim_starts(substr(resource, -20)) WHERE length(resource) >= 20;
`)
	if err != nil {
		return nil, err
	}
	if err := tx.RequireDurableCapture(); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	if migrate {
		if err := ls.migrateLegacyResources(); err != nil {
			return nil, err
		}
	}
	return ls, nil
}

// Migrate aliases under one writer reservation. Retain old start markers:
// durable receipts may still name their original resource.
func (ls *LeaseStore) migrateLegacyResources() error {
	return ls.reconcileLegacyResources("")
}

func (ls *LeaseStore) reconcileLegacyResources(target string) error {
	marker := string(filepath.Separator) + filepath.Join(".agentbus", "wake-locks") + string(filepath.Separator)
	suffix := ""
	if target != "" {
		rel, err := filepath.Rel(ls.workspace, target)
		if err != nil {
			return err
		}
		suffix = string(filepath.Separator) + rel
	}
	runes := []rune(suffix)
	tail := ""
	if len(runes) >= 20 {
		tail = string(runes[len(runes)-20:])
	}
	if target != "" && len(runes) >= 20 {
		var hasCandidate int
		if err := ls.db.QueryRow(`
SELECT EXISTS(
  SELECT 1 FROM leases WHERE length(resource) >= 20 AND substr(resource, -20) = ? AND resource != ?
  UNION ALL
  SELECT 1 FROM wake_claim_starts WHERE length(resource) >= 20 AND substr(resource, -20) = ? AND resource != ?
)`, tail, target, tail, target).Scan(&hasCandidate); err != nil {
			return err
		}
		if hasCandidate == 0 {
			return nil
		}
	}
	tx, err := ls.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`UPDATE leases SET owner_id=owner_id WHERE 0`); err != nil {
		return err
	}
	if err := tx.RequireDurableCapture(); err != nil {
		return err
	}
	var raw string
	if target != "" && len(runes) >= 20 {
		if err := tx.QueryRow(`SELECT json_group_array(resource) FROM (
  SELECT resource FROM leases WHERE length(resource) >= 20 AND substr(resource, -20) = ? AND resource != ?
  UNION
  SELECT resource FROM wake_claim_starts WHERE length(resource) >= 20 AND substr(resource, -20) = ? AND resource != ?
)`, tail, target, tail, target).Scan(&raw); err != nil {
			return err
		}
	} else {
		if err := tx.QueryRow(`SELECT json_group_array(resource) FROM (SELECT resource FROM leases UNION SELECT resource FROM wake_claim_starts) WHERE instr(resource, ?) > 0 AND (? = '' OR substr(resource, -length(?)) = ?)`, marker, suffix, suffix, suffix).Scan(&raw); err != nil {
			return err
		}
	}
	var resources []string
	if err := json.Unmarshal([]byte(raw), &resources); err != nil {
		return err
	}
	resolvedPaths := make(map[string]string)
	for _, resource := range resources {
		if target != "" && !strings.HasSuffix(resource, suffix) {
			continue
		}
		if strings.Count(resource, marker) == 1 && strings.HasPrefix(resource, filepath.Join(ls.workspace, ".agentbus", "wake-locks")+string(filepath.Separator)) {
			continue
		}
		var oldCount int
		if err := tx.QueryRow(`SELECT count(*) FROM leases WHERE resource=?`, resource).Scan(&oldCount); err != nil {
			return err
		}
		at := -1
		var resolutionErr error
		for start := 0; start < len(resource); {
			i := strings.Index(resource[start:], marker)
			if i < 0 {
				break
			}
			i += start
			oldWorkspace := filepath.Clean(resource[:i] + string(filepath.Separator))
			resolved, cached := resolvedPaths[oldWorkspace]
			if !cached {
				resolved, err = filepath.EvalSymlinks(oldWorkspace)
				if err != nil {
					if resolutionErr == nil {
						resolutionErr = fmt.Errorf("cannot resolve legacy wake lease workspace %q: %w", oldWorkspace, err)
					}
				} else {
					resolvedPaths[oldWorkspace] = resolved
				}
			}
			if err == nil && resolved == ls.workspace {
				if at >= 0 {
					return fmt.Errorf("ambiguous legacy wake lease resource %q", resource)
				}
				at = i
			}
			err = nil
			start = i + 1
		}
		if at < 0 {
			if resolutionErr != nil {
				if errors.Is(resolutionErr, fs.ErrNotExist) && oldCount == 0 {
					log.Printf("legacy wake marker workspace no longer exists; retaining marker: %v", resolutionErr)
				} else {
					return resolutionErr
				}
			}
			continue
		}
		canonical := filepath.Join(ls.workspace, resource[at:])
		if target != "" && canonical != target {
			continue
		}
		if canonical == resource {
			continue
		}
		var newCount int
		if err := tx.QueryRow(`SELECT count(*) FROM leases WHERE resource=?`, canonical).Scan(&newCount); err != nil {
			return err
		}
		if oldCount != 0 && newCount != 0 {
			return fmt.Errorf("conflicting legacy and canonical wake leases for %s", canonical)
		}
		if _, err := tx.Exec(`UPDATE leases SET resource=? WHERE resource=?`, canonical, resource); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT OR IGNORE INTO wake_claim_starts(resource,owner_id,start_nonce,committed_at) SELECT ?,owner_id,start_nonce,committed_at FROM wake_claim_starts WHERE resource=?`, canonical, resource); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (ls *LeaseStore) Owner(topic string, eventID int64, role string) (string, error) {
	var owner string
	err := ls.db.QueryRow("SELECT owner_id FROM leases WHERE resource=?",
		ls.resourcePath(topic, eventID, role)).Scan(&owner)
	return owner, err
}

func (ls *LeaseStore) resourcePath(topic string, eventID int64, role string) string {
	// Include role so broadcast handoffs can be consumed by multiple roles
	// without one worker swallowing the event for others (factory-droid CR).
	if role == "" {
		role = "default"
	}
	return filepath.Join(ls.workspace, ".agentbus", "wake-locks", topic, fmt.Sprintf("%d", eventID), role)
}

func fmtUTC(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

// TryAcquire returns true if this owner holds the lease for the event+role.
func (ls *LeaseStore) TryAcquire(topic string, eventID int64, owner, role string, ttlSec int, events ...store.Event) (bool, string, error) {
	if ttlSec <= 0 {
		ttlSec = 300
	}
	res := ls.resourcePath(topic, eventID, role)
	tx, err := ls.db.Begin()
	if err != nil {
		return false, "", err
	}
	defer tx.Rollback()
	// Reserve the writer before reading. Expired rows carry the displaced
	// identity and must survive until its execution receipt is reconciled.
	if _, err := tx.Exec(`UPDATE leases SET owner_id=owner_id WHERE resource=?`, res); err != nil {
		return false, "", err
	}
	if err := tx.RequireDurableCapture(); err != nil {
		return false, "", err
	}
	now := time.Now().UTC()
	var curOwner, leaseID, exp string
	err = tx.QueryRow(
		`SELECT owner_id, lease_id, expires_at FROM leases WHERE resource = ?`, res,
	).Scan(&curOwner, &leaseID, &exp)
	if err == nil {
		expiresAt, err := time.Parse(time.RFC3339Nano, exp)
		if err != nil {
			return false, "", err
		}
		if now.Before(expiresAt) {
			return curOwner == owner, leaseID, nil
		}
		if curOwner != owner {
			displaced, err := loadWakeProgress(ls.workspace, curOwner, eventID, events...)
			if err != nil {
				return false, "", &wakePersistenceError{err}
			}
			if _, err := ls.recoverUncommittedStart(tx, res, curOwner, displaced); err != nil {
				return false, "", &wakePersistenceError{err}
			}
			if displaced.InFlight != "" && !displaced.ClaimPending {
				return false, "", &wakePersistenceError{fmt.Errorf(
					"takeover refused: displaced owner %s has unsettled in-flight exec action %s for event_id=%d; operator reconciliation required",
					curOwner, displaced.InFlight, eventID)}
			}
			if ownerWakesPersisted(ls.workspace, curOwner, eventID, events...) {
				// Its complete receipt proves delivery using its own paths;
				// the successor's configuration is irrelevant to settled work.
				return false, leaseID, nil
			}
			if displaced.Complete && displaced.FilesPersisted {
				return false, "", &wakePersistenceError{fmt.Errorf("completed wake receipt does not match event_id=%d; reconciliation required", eventID)}
			}
			unusedClaim := displaced.ClaimPending && !displaced.Result.WebhookAttempted && displaced.ExecError == ""
			for _, executed := range displaced.Executed {
				unusedClaim = unusedClaim && !executed
			}
			if displaced.Actions != "" && !unusedClaim {
				own, err := loadWakeProgress(ls.workspace, owner, eventID, events...)
				if err != nil {
					return false, "", &wakePersistenceError{err}
				}
				if _, err := ls.recoverUncommittedStart(tx, res, owner, own); err != nil {
					return false, "", &wakePersistenceError{err}
				}
				if (own.InFlight != "" && !own.ClaimPending) || (own.Actions != "" && own.Actions != displaced.Actions) {
					return false, "", &wakePersistenceError{fmt.Errorf("takeover receipt conflict event_id=%d; reconciliation required", eventID)}
				}
				for key, executed := range own.Executed {
					if executed {
						displaced.Executed[key] = true
					}
				}
				displaced.Owner = owner
				if displaced.ClaimPending {
					// The displaced claim never started; its lease is now
					// replaced, so its owner can no longer mark it started.
					displaced.InFlight, displaced.ClaimPending = "", false
				}
				if err := saveWakeProgress(ls.workspace, displaced); err != nil {
					return false, "", &wakePersistenceError{err}
				}
			}
		} else {
			current, err := loadWakeProgress(ls.workspace, owner, eventID, events...)
			if err != nil {
				return false, "", &wakePersistenceError{err}
			}
			if _, err := ls.recoverUncommittedStart(tx, res, owner, current); err != nil {
				return false, "", &wakePersistenceError{err}
			}
			if current.InFlight != "" && !current.ClaimPending {
				// A live executor may still record a definitive outcome with
				// this token. A retry cannot replace its execution claim. A
				// pending claim has not started, so a fresh token is safe.
				return true, leaseID, nil
			}
		}
	} else if err != sql.ErrNoRows {
		return false, "", err
	}
	id := uuid.NewString()
	// Receipt reconciliation can include slow filesystem durability barriers.
	// It must not consume the lifetime of the token we are about to grant.
	now = time.Now().UTC()
	expires := now.Add(time.Duration(ttlSec) * time.Second)
	_, err = tx.Exec(
		`INSERT INTO leases (lease_id, resource, owner_id, acquired_at, expires_at) VALUES (?,?,?,?,?)
		 ON CONFLICT(resource) DO UPDATE SET lease_id=excluded.lease_id, owner_id=excluded.owner_id,
		 acquired_at=excluded.acquired_at, expires_at=excluded.expires_at`,
		id, res, owner, fmtUTC(now), fmtUTC(expires),
	)
	if err != nil {
		return false, "", err
	}
	if err := tx.Commit(); err != nil {
		return false, "", err
	}
	if !time.Now().UTC().Before(expires) {
		return false, "", nil
	}
	return true, id, nil
}

// recoverUncommittedStart is called only while holding the SQLite writer lock.
func (ls *LeaseStore) recoverUncommittedStart(tx *store.Transaction, _ string, owner string, p *wakeProgress) (bool, error) {
	if p.InFlight == "" || p.ClaimPending || p.StartNonce == "" {
		return false, nil
	}
	// Older receipts lack the exact resource used by the committed marker.
	// They must remain fenced rather than guessing from the current lease key.
	if p.StartResource == "" {
		return false, nil
	}
	var n int
	if err := tx.QueryRow(`SELECT count(*) FROM wake_claim_starts WHERE resource=? AND owner_id=? AND start_nonce=?`, p.StartResource, owner, p.StartNonce).Scan(&n); err != nil {
		return false, err
	}
	if n != 0 {
		return false, nil
	}
	if p.InFlight == "webhook" {
		p.Result.WebhookAttempted = p.StartPriorWebhookAttempted
	}
	p.InFlight, p.StartNonce = "", ""
	p.StartResource = ""
	p.StartPriorWebhookAttempted = false
	p.Revision++
	if err := saveWakeProgress(ls.workspace, p); err != nil {
		return false, err
	}
	return true, nil
}

// withLeaseSpecial reserves the writer and validates the exact token. A start
// marker and its file receipt are committed under that same reservation.
func (ls *LeaseStore) withLeaseSpecial(topic string, eventID int64, owner, role, leaseID, nonce string, requireLive bool, work func(*store.Transaction) error) error {
	tx, err := ls.db.Begin()
	if err != nil {
		return &wakePersistenceError{err}
	}
	defer tx.Rollback()
	resource := ls.resourcePath(topic, eventID, role)
	result, err := tx.Exec(`UPDATE leases SET owner_id=owner_id WHERE resource=? AND owner_id=? AND lease_id=?`, resource, owner, leaseID)
	if err != nil {
		return &wakePersistenceError{err}
	}
	if err := tx.RequireDurableCapture(); err != nil {
		return &wakePersistenceError{err}
	}
	n, err := result.RowsAffected()
	if err != nil {
		return &wakePersistenceError{err}
	}
	if n != 1 {
		return &wakePersistenceError{fmt.Errorf("wake lease lost event_id=%d", eventID)}
	}
	if requireLive {
		var exp string
		if err := tx.QueryRow(`SELECT expires_at FROM leases WHERE resource=?`, resource).Scan(&exp); err != nil {
			return &wakePersistenceError{err}
		}
		expires, err := time.Parse(time.RFC3339Nano, exp)
		if err != nil || !time.Now().Before(expires) {
			return &wakePersistenceError{fmt.Errorf("wake lease expired event_id=%d", eventID)}
		}
	}
	if nonce != "" {
		if _, err := tx.Exec(`INSERT INTO wake_claim_starts(resource,owner_id,start_nonce,committed_at) VALUES(?,?,?,?)`, resource, owner, nonce, fmtUTC(time.Now())); err != nil {
			return &wakePersistenceError{err}
		}
	}
	if err := work(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return &wakePersistenceError{err}
	}
	return nil
}

func (ls *LeaseStore) withLeaseStart(topic string, eventID int64, owner, role, leaseID, nonce string, work func() error) error {
	return ls.withLeaseSpecial(topic, eventID, owner, role, leaseID, nonce, true, func(*store.Transaction) error { return work() })
}

func (ls *LeaseStore) withLeaseToken(topic string, eventID int64, owner, role, leaseID string, work func(*store.Transaction) error) error {
	return ls.withLeaseSpecial(topic, eventID, owner, role, leaseID, "", false, work)
}

func (ls *LeaseStore) withLease(topic string, eventID int64, owner, role, leaseID string, work func() error) error {
	return ls.withLeaseMode(topic, eventID, owner, role, leaseID, 0, work)
}

func (ls *LeaseStore) withLeaseCommitOrRenew(topic string, eventID int64, owner, role, leaseID string, ttlSec int, work func() error) error {
	if ttlSec <= 0 {
		ttlSec = 300
	}
	return ls.withLeaseMode(topic, eventID, owner, role, leaseID, ttlSec, work)
}

func (ls *LeaseStore) withLeaseMode(topic string, eventID int64, owner, role, leaseID string, renewSec int, work func() error) error {
	tx, err := ls.db.Begin()
	if err != nil {
		return &wakePersistenceError{err}
	}
	defer tx.Rollback()
	resource := ls.resourcePath(topic, eventID, role)
	result, err := tx.Exec(`UPDATE leases SET owner_id=owner_id
		WHERE resource=? AND owner_id=? AND lease_id=?`, resource, owner, leaseID)
	if err != nil {
		return &wakePersistenceError{err}
	}
	if err := tx.RequireDurableCapture(); err != nil {
		return &wakePersistenceError{err}
	}
	count, err := result.RowsAffected()
	if err != nil {
		return &wakePersistenceError{err}
	}
	if count != 1 {
		log.Printf("wake_lease_fence_rejected event_id=%d owner=%q outcome_commit=%t", eventID, owner, renewSec > 0)
		return &wakePersistenceError{fmt.Errorf("wake lease lost or expired event_id=%d; reconciliation required", eventID)}
	}
	// Sample time only after obtaining the SQLite writer reservation. Parse
	// both legacy second precision and new fractional expiry timestamps.
	if renewSec > 0 {
		if _, err := tx.Exec(`UPDATE leases SET expires_at=? WHERE resource=? AND owner_id=? AND lease_id=?`,
			fmtUTC(time.Now().Add(time.Duration(renewSec)*time.Second)), resource, owner, leaseID); err != nil {
			return &wakePersistenceError{err}
		}
	} else {
		var expiry string
		if err := tx.QueryRow("SELECT expires_at FROM leases WHERE resource=?", resource).Scan(&expiry); err != nil {
			return &wakePersistenceError{err}
		}
		expiresAt, err := time.Parse(time.RFC3339Nano, expiry)
		if err != nil || !time.Now().Before(expiresAt) {
			return &wakePersistenceError{fmt.Errorf("wake lease lost or expired event_id=%d; reconciliation required", eventID)}
		}
	}
	// A takeover cannot interleave with the receipt/cursor publication.
	if err := work(); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return &wakePersistenceError{err}
	}
	return nil
}

// Release is optional; on success we prefer letting TTL expire as a tombstone
// against crash-between-dispatch-and-cursor (factory-droid CR).
func (ls *LeaseStore) Release(topic string, eventID int64, owner, role, leaseID string) {
	res := ls.resourcePath(topic, eventID, role)
	tx, err := ls.db.Begin()
	if err != nil {
		return
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`UPDATE leases SET owner_id=owner_id WHERE resource=?`, res); err != nil {
		return
	}
	if err := tx.RequireDurableCapture(); err != nil {
		return
	}
	if _, err := tx.Exec(`DELETE FROM leases WHERE resource = ? AND lease_id = ? AND owner_id = ?`, res, leaseID, owner); err != nil {
		return
	}
	_ = tx.Commit()
}
