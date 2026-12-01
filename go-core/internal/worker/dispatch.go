package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/onicarps/agentbus-go/internal/store"
)

// WakeFile is the default on_task write payload (PRD §5.3 / v0.13 webhook).
type WakeFile struct {
	Workspace     string            `json:"workspace,omitempty"`
	SchemaVersion string            `json:"schema_version"`
	WokenAt       string            `json:"woken_at"`
	WorkerID      string            `json:"worker_id"`
	EventID       int64             `json:"event_id"`
	Topic         string            `json:"topic"`
	TraceID       *string           `json:"trace_id"`
	CausationID   *int64            `json:"causation_id"`
	Payload       map[string]any    `json:"payload"`
	Hint          map[string]string `json:"hint"`
}

// DispatchResult reports side effects for worker metrics.
type DispatchResult struct {
	WebhookAttempted bool
	WebhookOK        bool
	DeadLetterOK     bool
}

// Webhook delivery policy (PRD v0.13 + resilient messaging GO 2026-07-22).
const (
	webhookTimeout     = 5 * time.Second
	webhookMaxTries    = 3
	webhookBackoffBase = 200 * time.Millisecond
	webhookBackoffMax  = 2 * time.Second
)

func Dispatch(cfg *Config, workspace string, ev store.Event) (DispatchResult, error) {
	return DispatchWithStore(cfg, workspace, ev, nil)
}

// DispatchWithStore is Dispatch plus optional EventStore for dead-letter escalate.
func DispatchWithStore(cfg *Config, workspace string, ev store.Event, es *store.EventStore) (DispatchResult, error) {
	unlock, err := lockPublicDispatch(workspace, cfg.WorkerID, ev.EventID)
	if err != nil {
		return DispatchResult{}, &wakePersistenceError{err}
	}
	defer unlock()
	leaseEvents := es
	if leaseEvents == nil {
		leaseEvents, err = store.Open(workspace)
		if err != nil {
			return DispatchResult{}, &wakePersistenceError{err}
		}
		defer leaseEvents.Close()
	} else {
		requested, requestedErr := os.Stat(workspace)
		actual, actualErr := os.Stat(leaseEvents.Workspace())
		if requestedErr != nil || actualErr != nil || !os.SameFile(requested, actual) {
			return DispatchResult{}, &wakePersistenceError{fmt.Errorf("event store workspace does not match dispatch workspace")}
		}
	}
	leases, err := newLeaseStore(leaseEvents.DB(), workspace, false)
	if err != nil {
		return DispatchResult{}, &wakePersistenceError{err}
	}
	role := cfg.Role
	if role == "" {
		role = cfg.WorkerID
	}
	if err := leases.reconcileLegacyResources(leases.resourcePath(ev.Topic, ev.EventID, role)); err != nil {
		return DispatchResult{}, &wakePersistenceError{err}
	}
	ok, token, err := leases.TryAcquire(ev.Topic, ev.EventID, cfg.WorkerID, role, cfg.LeaseTTLSec, ev)
	if err != nil {
		return DispatchResult{}, &wakePersistenceError{err}
	}
	if !ok {
		return DispatchResult{}, &wakePersistenceError{fmt.Errorf("wake lease busy event_id=%d", ev.EventID)}
	}
	fence := func(work func() error) error {
		return leases.withLease(ev.Topic, ev.EventID, cfg.WorkerID, role, token, work)
	}
	outcome := func(work func() error) error {
		return leases.withLeaseCommitOrRenew(ev.Topic, ev.EventID, cfg.WorkerID, role, token, cfg.LeaseTTLSec, work)
	}
	return dispatchWithFence(cfg, workspace, ev, leaseEvents, fence, outcome, leaseDispatchFences(leases, ev, cfg.WorkerID, role, token))
}

type dispatchFences struct {
	resource string
	live     func(func(*store.Transaction) error) error
	start    func(string, func() error) error
	token    func(func(*store.Transaction) error) error
	recover  func(*store.Transaction, *wakeProgress) (bool, error)
}

func leaseDispatchFences(ls *LeaseStore, ev store.Event, owner, role, token string) dispatchFences {
	return dispatchFences{
		resource: ls.resourcePath(ev.Topic, ev.EventID, role),
		live: func(work func(*store.Transaction) error) error {
			return ls.withLeaseSpecial(ev.Topic, ev.EventID, owner, role, token, "", true, work)
		},
		start: func(nonce string, work func() error) error {
			return ls.withLeaseStart(ev.Topic, ev.EventID, owner, role, token, nonce, work)
		},
		token: func(work func(*store.Transaction) error) error {
			return ls.withLeaseToken(ev.Topic, ev.EventID, owner, role, token, work)
		},
		recover: func(tx *store.Transaction, p *wakeProgress) (bool, error) {
			return ls.recoverUncommittedStart(tx, ls.resourcePath(ev.Topic, ev.EventID, role), owner, p)
		},
	}
}
func dispatchWithFence(cfg *Config, workspace string, ev store.Event, es *store.EventStore, fence, outcomeFence func(func() error) error, options ...dispatchFences) (DispatchResult, error) {
	var res DispatchResult
	var special *dispatchFences
	if len(options) > 0 {
		special = &options[0]
	}

	progress, err := loadWakeProgress(workspace, cfg.WorkerID, ev.EventID, ev)
	if err != nil {
		return res, &wakePersistenceError{err}
	}
	if special != nil && progress.InFlight != "" && !progress.ClaimPending && progress.StartNonce != "" {
		err = special.token(func(tx *store.Transaction) error {
			var e error
			progress, e = loadWakeProgress(workspace, cfg.WorkerID, ev.EventID, ev)
			if e != nil {
				return e
			}
			_, e = special.recover(tx, progress)
			return e
		})
		if err != nil {
			return res, &wakePersistenceError{err}
		}
	}
	encoded, err := json.Marshal(struct {
		Actions []OnTaskAction
		Mode    string
		URL     string
		Token   string
	}{cfg.OnTask, cfg.WakeMode, cfg.WebhookUrl, resolveWebhookToken(cfg)})
	if err != nil {
		return res, err
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(encoded))
	if progress.Actions != "" && progress.Actions != digest {
		return res, &wakePersistenceError{fmt.Errorf("wake action configuration changed; reconcile event_id=%d", ev.EventID)}
	}
	progress.Actions = digest
	persistWith := func(commit func(func() error) error) error {
		return commit(func() error {
			current, err := loadWakeProgress(workspace, cfg.WorkerID, ev.EventID, ev)
			if err != nil {
				return err
			}
			if current.Revision != progress.Revision || current.receiptIdentity != progress.receiptIdentity {
				// Another process with this WorkerID made progress. This is
				// ordinary contention, not proof of corrupt execution state.
				return &wakePersistenceError{fmt.Errorf("wake lease busy event_id=%d; receipt changed, retry with fresh state", ev.EventID)}
			}
			progress.Revision++
			return saveWakeProgress(workspace, progress)
		})
	}
	persist := func() error {
		return persistWith(fence)
	}
	// release clears this dispatcher's own unstarted claim. Only the exact
	// revision it wrote is eligible, so a successor's receipt is never erased.
	release := func(key string, revision uint64, pending, attempted bool) {
		cleanup := func(tx *store.Transaction) error {
			current, err := loadWakeProgress(workspace, cfg.WorkerID, ev.EventID, ev)
			if err != nil {
				return err
			}
			if current.receiptIdentity != progress.EventIdentity || current.Revision != revision || current.InFlight != key || current.ClaimPending != pending {
				return nil
			}
			if !pending && current.StartNonce != "" && special != nil {
				recovered, err := special.recover(tx, current)
				if err != nil {
					return err
				}
				if !recovered {
					return nil
				}
				return nil
			}
			current.InFlight, current.ClaimPending, current.StartNonce = "", false, ""
			current.StartResource = ""
			if !pending && key == "webhook" {
				current.Result.WebhookAttempted = attempted
			}
			current.Revision++
			return saveWakeProgress(workspace, current)
		}
		var err error
		if special != nil {
			err = special.token(cleanup)
		} else {
			err = fence(func() error { return cleanup(nil) })
		}
		if err != nil {
			log.Printf("wake_claim_release_failed event_id=%d action=%s revision=%d: %v", ev.EventID, key, revision, err)
		}
	}
	// A claim is first written as ClaimPending inside the lease transaction.
	// Only after that commit succeeds does a second fenced transaction mark
	// it started, and the action runs only after that commit too. A pending
	// receipt therefore proves the action never started and stays
	// recoverable, while a started one remains fail-closed.
	claim := func(key string) (bool, error) {
		var claimed uint64
		claimWork := func(tx *store.Transaction) error {
			current, err := loadWakeProgress(workspace, cfg.WorkerID, ev.EventID, ev)
			if err != nil {
				return err
			}
			if special != nil {
				if _, err := special.recover(tx, current); err != nil {
					return err
				}
			}
			if current.InFlight != "" && !current.ClaimPending {
				return &wakePersistenceError{fmt.Errorf("action %s has an uncertain outcome; reconcile event_id=%d", current.InFlight, ev.EventID)}
			}
			if current.Actions != "" && current.Actions != digest {
				return &wakePersistenceError{fmt.Errorf("wake action configuration changed; reconcile event_id=%d", ev.EventID)}
			}
			recovered := current.ClaimPending
			if recovered {
				log.Printf("wake_claim_pending_recovered event_id=%d action=%s revision=%d", ev.EventID, current.InFlight, current.Revision)
				current.InFlight, current.ClaimPending = "", false
			}
			progress = current
			progress.Actions = digest
			if (key != "webhook" && (progress.Executed[key] || progress.ExecError != "")) ||
				(key == "webhook" && (progress.Result.WebhookOK || progress.Result.DeadLetterOK)) {
				if recovered {
					progress.Revision++
					return saveWakeProgress(workspace, progress)
				}
				return nil
			}
			if key == "webhook" && progress.WebhookDeliveryKey == "" {
				progress.WebhookDeliveryKey = webhookDeliveryKey(workspace, cfg, ev)
			}
			if key == "webhook" && len(progress.WebhookBody) == 0 {
				body, err := json.Marshal(makeWakeFile(cfg, ev))
				if err != nil {
					return err
				}
				progress.WebhookBody = body
			}
			progress.InFlight, progress.ClaimPending = key, true
			progress.Revision++
			claimed = progress.Revision
			return saveWakeProgress(workspace, progress)
		}
		var err error
		if special != nil {
			err = special.live(claimWork)
		} else {
			err = fence(func() error { return claimWork(nil) })
		}
		if err != nil {
			if claimed != 0 {
				release(key, claimed, true, false)
			}
			return false, err
		}
		if claimed == 0 {
			return false, nil
		}
		var started uint64
		attempted := false
		nonce := uuid.NewString()
		start := func(work func() error) error {
			if special != nil {
				return special.start(nonce, work)
			}
			return fence(work)
		}
		err = start(func() error {
			current, err := loadWakeProgress(workspace, cfg.WorkerID, ev.EventID, ev)
			if err != nil {
				return err
			}
			if current.receiptIdentity != progress.EventIdentity || current.Revision != claimed || current.InFlight != key || !current.ClaimPending {
				return &wakePersistenceError{fmt.Errorf("wake claim displaced event_id=%d; retry with fresh state", ev.EventID)}
			}
			attempted = current.Result.WebhookAttempted
			if special != nil {
				current.StartNonce = nonce
				current.StartResource = special.resource
				current.StartPriorWebhookAttempted = attempted
			}
			current.ClaimPending = false
			if key == "webhook" {
				current.Result.WebhookAttempted = true
			}
			current.Revision++
			started = current.Revision
			progress = current
			return saveWakeProgress(workspace, progress)
		})
		if err != nil {
			if started != 0 {
				// The started marker may be durable, but its lease commit
				// failed before the action, so it is still provably unstarted.
				release(key, started, false, attempted)
			}
			return false, err
		}
		return true, nil
	}
	if progress.InFlight != "" && !progress.ClaimPending {
		return res, &wakePersistenceError{fmt.Errorf("exec action %s has an uncertain outcome; reconcile event_id=%d", progress.InFlight, ev.EventID)}
	}
	expectedWake := makeWakeFile(cfg, ev)
	expectedWake.Workspace, err = wakeWorkspace(workspace)
	if err != nil {
		return res, &wakePersistenceError{err}
	}
	expectedBody, err := json.Marshal(expectedWake)
	if err != nil {
		return res, &wakePersistenceError{err}
	}
	if progress.Complete && progress.deliverySettled() && fileWakesPersisted(cfg, workspace, ev.EventID, expectedBody) {
		if err := syncWakeDir(filepath.Dir(wakeProgressPath(workspace, cfg.WorkerID, ev.EventID))); err != nil {
			return res, &wakePersistenceError{err}
		}
		return progress.Result, progress.execError()
	}
	wroteFile := false
	for index, action := range cfg.OnTask {
		if action.Write != nil {
			if err := fence(func() error { return writeWake(cfg, workspace, action.Write.Path, ev) }); err != nil {
				return res, &wakePersistenceError{err}
			}
			wroteFile = true
		}
		if action.Exec != nil && len(action.Exec.Command) > 0 && progress.ExecError == "" {
			key := fmt.Sprint(index)
			if !progress.Executed[key] {
				execute, err := claim(key)
				if err != nil {
					return res, &wakePersistenceError{err}
				}
				if !execute {
					continue
				}
				if err := runExec(workspace, action.Exec, ev); err != nil {
					progress.ExecError = fmt.Sprintf("exec action %d failed", index)
				} else {
					progress.Executed[key] = true
				}
				progress.InFlight = ""
				progress.StartNonce = ""
				progress.StartResource = ""
				progress.StartPriorWebhookAttempted = false
				if err := persistWith(outcomeFence); err != nil {
					return res, &wakePersistenceError{err}
				}
			}
		}
	}
	progress.Paths = nil
	for _, action := range cfg.OnTask {
		if action.Write != nil {
			progress.Paths = append(progress.Paths, action.Write.Path)
		}
	}
	progress.FilesPersisted = len(progress.Paths) > 0
	if err := persist(); err != nil {
		return res, &wakePersistenceError{err}
	}

	// Dual-signal: webhook is additive push for Hermes/Factory runtimes.
	if cfg.WakeMode == "webhook" {
		execute, err := claim("webhook")
		if err != nil {
			return res, &wakePersistenceError{err}
		}
		if !execute {
			return progress.Result, progress.execError()
		}
		res.WebhookAttempted = true
		postErr := postWebhookWithRetry(cfg, ev, progress.WebhookDeliveryKey, progress.WebhookBody)
		progress.InFlight = ""
		progress.StartNonce = ""
		progress.StartResource = ""
		progress.StartPriorWebhookAttempted = false
		if err := postErr; err != nil {
			log.Printf("webhook failed after retries event_id=%d: %v", ev.EventID, err)
			// Escalate to okf/dead-letter (RETRY_EXHAUSTED) + spillover file.
			if escalateWebhookDeadLetter(es, workspace, cfg, ev, err) {
				res.DeadLetterOK = true
			}
			// File wake landed — cursor may advance; count fail for metrics.
			progress.Complete, progress.Result = wroteFile || res.DeadLetterOK, res
			if err := persistWith(outcomeFence); err != nil {
				return res, &wakePersistenceError{err}
			}
			if !progress.Complete {
				return res, &wakePersistenceError{fmt.Errorf("webhook delivery remains unsettled event_id=%d: %w", ev.EventID, err)}
			}
			if !wroteFile {
				return res, fmt.Errorf("webhook: %w", err)
			}
			return res, progress.execError()
		}
		res.WebhookOK = true
		progress.Complete, progress.Result = true, res
		if err := persistWith(outcomeFence); err != nil {
			return res, &wakePersistenceError{err}
		}
		return res, progress.execError()
	}
	progress.Complete, progress.Result = true, res
	if err := persist(); err != nil {
		return res, &wakePersistenceError{err}
	}
	return res, progress.execError()
}

func makeWakeFile(cfg *Config, ev store.Event) WakeFile {
	return WakeFile{
		SchemaVersion: "1.0",
		WokenAt:       time.Now().UTC().Format("2006-01-02T15:04:05Z"),
		WorkerID:      cfg.WorkerID,
		EventID:       ev.EventID,
		Topic:         ev.Topic,
		TraceID:       ev.TraceID,
		CausationID:   ev.CausationID,
		Payload:       ev.Payload,
		Hint: map[string]string{
			"suggested_prompt_tokens_budget": "task-only",
			"do_not":                         "full-system-prompt-replay-for-idle-check",
			"ack_with_causation_id":          fmt.Sprintf("%d", ev.EventID),
		},
	}
}

// webhookDeliveryKey identifies new deliveries independently of an event's
// idempotency key. Receipts preserve existing keys across retries; legacy
// drain consumers must deduplicate their own pre-upgrade deliveries.
func webhookDeliveryKey(workspace string, cfg *Config, ev store.Event) string {
	namespace, _ := filepath.Abs(workspace)
	if canonical, err := filepath.EvalSymlinks(namespace); err == nil {
		namespace = canonical
	}
	if id, err := os.ReadFile(filepath.Join(namespace, ".agentbus", "workspace_id")); err == nil {
		if parsed, err := uuid.Parse(strings.TrimSpace(string(id))); err == nil && parsed != uuid.Nil {
			namespace = parsed.String()
		}
	}
	role := cfg.Role
	if role == "" {
		role = cfg.WorkerID
	}
	identity, _ := eventIdentity(ev)
	body, _ := json.Marshal([]any{namespace, role, identity, cfg.WebhookUrl})
	return fmt.Sprintf("agentbus:%x", sha256.Sum256(body))
}

func postWebhookWithRetry(cfg *Config, ev store.Event, deliveryKey string, body []byte) error {
	var last error
	for attempt := 1; attempt <= webhookMaxTries; attempt++ {
		last = postWebhookOnce(cfg, ev, deliveryKey, body)
		if last == nil {
			return nil
		}
		if attempt < webhookMaxTries {
			time.Sleep(webhookBackoff(attempt - 1))
		}
	}
	return last
}

// webhookBackoff returns full-jitter delay for zero-based failure index.
// delay = uniform(0, min(max, base * 2^attempt))
func webhookBackoff(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	raw := webhookBackoffBase * time.Duration(1<<attempt)
	if raw > webhookBackoffMax {
		raw = webhookBackoffMax
	}
	if raw <= 0 {
		return 0
	}
	// Full jitter: [0, raw]
	return time.Duration(rand.Int63n(int64(raw) + 1))
}

// escalateWebhookDeadLetter publishes okf/dead-letter RETRY_EXHAUSTED and
// always appends a spillover JSONL line for ops recovery.
func escalateWebhookDeadLetter(es *store.EventStore, workspace string, cfg *Config, ev store.Event, last error) bool {
	summary := fmt.Sprintf(
		"Webhook delivery retry exhausted worker=%s event_id=%d url=%s err=%v",
		cfg.WorkerID, ev.EventID, cfg.WebhookUrl, last,
	)
	if len(summary) > 2000 {
		summary = summary[:2000]
	}
	original := map[string]any{
		"event_id":    ev.EventID,
		"topic":       ev.Topic,
		"producer_id": ev.ProducerID,
		"payload":     ev.Payload,
		"worker_id":   cfg.WorkerID,
		"webhook_url": cfg.WebhookUrl,
		"error":       fmt.Sprintf("%v", last),
	}
	// File spillover always (even when bus publish works) for audit trail under load.
	_ = appendSpillover(workspace, map[string]any{
		"reason":            "RETRY_EXHAUSTED",
		"original_event_id": ev.EventID,
		"original_event":    original,
		"summary":           summary,
		"spilled_at":        time.Now().UTC().Format("2006-01-02T15:04:05Z"),
		"kind":              "webhook_delivery",
	})

	if es == nil {
		return false
	}
	// original_event_id schema requires >= 1
	oid := ev.EventID
	if oid < 1 {
		oid = 1
	}
	idem := fmt.Sprintf("webhook-retry-exhausted:%s:%d", cfg.WorkerID, ev.EventID)
	causation := ev.EventID
	payload := map[string]any{
		"reason":            "RETRY_EXHAUSTED",
		"original_event_id": oid,
		"original_event":    original,
		"summary":           summary,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _, err := es.Publish(ctx, store.PublishRequest{
		Topic:          "okf/dead-letter",
		ProducerID:     "agentbus",
		SchemaVersion:  "1.0",
		Payload:        payload,
		CausationID:    &causation,
		IdempotencyKey: &idem,
	})
	if err != nil {
		log.Printf("dead-letter publish failed event_id=%d: %v", ev.EventID, err)
		return false
	}
	return true
}

func appendSpillover(workspace string, record map[string]any) error {
	dir := filepath.Join(workspace, ".agentbus", "dead-letter")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	path := filepath.Join(dir, "spillover.jsonl")
	b, err := json.Marshal(record)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Write(append(b, '\n')); err != nil {
		return err
	}
	return nil
}

func postWebhookOnce(cfg *Config, ev store.Event, deliveryKey string, body []byte) error {
	client := &http.Client{Timeout: webhookTimeout}
	req, err := http.NewRequest("POST", cfg.WebhookUrl, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "agentbus-go-worker/0.13")
	req.Header.Set("X-AgentBus-Event-Id", fmt.Sprintf("%d", ev.EventID))
	headerWorkerID := cfg.WorkerID
	var bodyMeta struct {
		WorkerID string `json:"worker_id"`
	}
	if json.Unmarshal(body, &bodyMeta) == nil && bodyMeta.WorkerID != "" {
		// Preserve the idempotent saved payload across takeover retries and keep
		// X-AgentBus-Worker-Id consistent with the worker_id inside the body.
		headerWorkerID = bodyMeta.WorkerID
	}
	req.Header.Set("X-AgentBus-Worker-Id", headerWorkerID)
	req.Header.Set("Idempotency-Key", deliveryKey)
	if tok := resolveWebhookToken(cfg); tok != "" {
		req.Header.Set("X-AgentBus-Token", tok)
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}
	return nil
}

func resolveWebhookToken(cfg *Config) string {
	if cfg.WebhookToken != "" {
		return cfg.WebhookToken
	}
	// Env overrides for secrets not stored in yaml
	if v := os.Getenv("AGENTBUS_WEBHOOK_TOKEN"); v != "" {
		return v
	}
	return ""
}

func writeWake(cfg *Config, workspace, rel string, ev store.Event) error {
	path, err := resolveDestination(workspace, rel)
	if err != nil {
		return err
	}
	if err := ensureWakeDir(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	wf := makeWakeFile(cfg, ev)
	workspaceID, err := wakeWorkspace(workspace)
	if err != nil {
		return err
	}
	wf.Workspace = workspaceID
	b, err := json.MarshalIndent(wf, "", "  ")
	if err != nil {
		return err
	}
	lock, err := os.OpenFile(path+".snapshot.lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := lockDispatchFile(lock); err != nil {
		return err
	}
	defer unlockDispatchFile(lock)
	current, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := checkWakeWorkspace(current, workspaceID); err != nil {
		return err
	}
	if id, err := wakeID(current); err == nil && id == ev.EventID &&
		wakeWorkspaceMatches(current, workspaceID) && !equivalentTakeoverWake(current, b) {
		return fmt.Errorf("conflicting wake snapshot event_id=%d; reconciliation required", ev.EventID)
	}
	if err := bindWakeMailbox(path, workspaceID); err != nil {
		return err
	}
	if err := preserveLegacyWake(path); err != nil {
		return err
	}
	if err := enqueueWake(path, b); err != nil {
		return err
	}
	// Only tagged, same-workspace snapshots can supersede this delivery.
	// An untagged legacy slot has been archived and must now be upgraded.
	if id, err := wakeID(current); err == nil && id > ev.EventID && wakeWorkspaceMatches(current, workspaceID) {
		return syncWakeFile(path)
	}
	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	if _, err := f.Write(append(b, '\n')); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return syncWakeDir(filepath.Dir(path))
}

func sanitizeExecError(index int, err error) string {
	const maxDetail = 512
	var b strings.Builder
	for _, r := range err.Error() {
		if r == '\r' || r == '\n' || r == '\t' || r < 0x20 || r == 0x7f {
			b.WriteByte(' ')
		} else {
			b.WriteRune(r)
		}
	}
	detail := strings.Join(strings.Fields(b.String()), " ")
	if detail == "" {
		return fmt.Sprintf("exec action %d failed", index)
	}
	if len(detail) > maxDetail {
		detail = detail[:maxDetail-3] + "..."
	}
	return fmt.Sprintf("exec action %d failed: %s", index, detail)
}

func runExec(workspace string, ex *ExecAction, ev store.Event) error {
	timeout := time.Duration(ex.TimeoutSec) * time.Second
	if timeout <= 0 {
		timeout = time.Hour
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, ex.Command[0], ex.Command[1:]...)
	cmd.Dir = workspace
	cmd.Env = append(os.Environ(),
		fmt.Sprintf("AGENTBUS_WAKE_EVENT_ID=%d", ev.EventID),
		"AGENTBUS_WAKE_TOPIC="+ev.Topic,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("exec: %w: %s", err, string(out))
	}
	return nil
}
