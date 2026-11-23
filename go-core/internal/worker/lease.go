package worker

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
)

// LeaseStore is a minimal local advisory lease table in events.db (Python parity).
type LeaseStore struct {
	db        *sql.DB
	workspace string
}

func NewLeaseStore(db *sql.DB, workspace string) (*LeaseStore, error) {
	ls := &LeaseStore{db: db, workspace: workspace}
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
	_, err := db.Exec(`
CREATE TABLE IF NOT EXISTS leases (
  lease_id TEXT PRIMARY KEY,
  resource TEXT NOT NULL UNIQUE,
  owner_id TEXT NOT NULL,
  acquired_at TEXT NOT NULL,
  expires_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_leases_resource ON leases(resource);
CREATE INDEX IF NOT EXISTS idx_leases_expires ON leases(expires_at);
`)
	return ls, err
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
	return t.UTC().Format("2006-01-02T15:04:05Z")
}

// TryAcquire returns true if this owner holds the lease for the event+role.
func (ls *LeaseStore) TryAcquire(topic string, eventID int64, owner, role string, ttlSec int) (bool, string, error) {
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
	now := time.Now().UTC()
	var curOwner, leaseID, exp string
	err = tx.QueryRow(
		`SELECT owner_id, lease_id, expires_at FROM leases WHERE resource = ?`, res,
	).Scan(&curOwner, &leaseID, &exp)
	if err == nil {
		if exp > fmtUTC(now) {
			return curOwner == owner, leaseID, nil
		}
		if curOwner != owner {
			displaced, err := loadWakeProgress(ls.workspace, curOwner, eventID)
			if err != nil {
				return false, "", &wakePersistenceError{err}
			}
			if displaced.InFlight != "" {
				return false, "", &wakePersistenceError{fmt.Errorf(
					"takeover refused: displaced owner %s has unsettled in-flight exec action %s for event_id=%d; operator reconciliation required",
					curOwner, displaced.InFlight, eventID)}
			}
			if displaced.Actions != "" {
				own, err := loadWakeProgress(ls.workspace, owner, eventID)
				if err != nil {
					return false, "", &wakePersistenceError{err}
				}
				if own.InFlight != "" || (own.Actions != "" && own.Actions != displaced.Actions) {
					return false, "", &wakePersistenceError{fmt.Errorf("takeover receipt conflict event_id=%d; reconciliation required", eventID)}
				}
				for key, executed := range own.Executed {
					if executed {
						displaced.Executed[key] = true
					}
				}
				displaced.Owner = owner
				if err := saveWakeProgress(ls.workspace, displaced); err != nil {
					return false, "", &wakePersistenceError{err}
				}
			}
		}
	} else if err != sql.ErrNoRows {
		return false, "", err
	}
	id := uuid.NewString()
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
	return true, id, nil
}

func (ls *LeaseStore) withLease(topic string, eventID int64, owner, role, leaseID string, work func() error) error {
	tx, err := ls.db.Begin()
	if err != nil {
		return &wakePersistenceError{err}
	}
	defer tx.Rollback()
	result, err := tx.Exec(`UPDATE leases SET owner_id=owner_id
		WHERE resource=? AND owner_id=? AND lease_id=? AND expires_at>?`,
		ls.resourcePath(topic, eventID, role), owner, leaseID, fmtUTC(time.Now()))
	if err != nil {
		return &wakePersistenceError{err}
	}
	count, err := result.RowsAffected()
	if err != nil {
		return &wakePersistenceError{err}
	}
	if count != 1 {
		return &wakePersistenceError{fmt.Errorf("wake lease lost or expired event_id=%d; reconciliation required", eventID)}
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
	_, _ = ls.db.Exec(
		`DELETE FROM leases WHERE resource = ? AND lease_id = ? AND owner_id = ?`,
		res, leaseID, owner,
	)
}
