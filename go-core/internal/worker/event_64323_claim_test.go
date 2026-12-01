package worker

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/onicarps/agentbus-go/internal/store"
)

// Ordinal 21: a lease transaction whose commit fails before exec or POST must
// not strand an unstarted claim. Faults are real SQLITE_BUSY commit failures:
// an independent reader holds a SHARED lock in rollback-journal mode while the
// fenced lease transaction tries to commit.

var ord021Families = []string{"exec", "webhook"}

type ord021Fixture struct {
	t      *testing.T
	ws     string
	family string
	key    string
	url    string
	posts  atomic.Int64
	mu     sync.Mutex
	onPost func()
}

func newOrd021Fixture(t *testing.T, family string) *ord021Fixture {
	t.Helper()
	if family == "exec" && runtime.GOOS == "windows" {
		t.Skip("POSIX exec fixture")
	}
	t.Setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
	t.Setenv("AGENTBUS_SQLITE_BUSY_TIMEOUT", "200")
	fx := &ord021Fixture{t: t, ws: t.TempDir(), family: family, key: "0"}
	if family == "webhook" {
		fx.key = "webhook"
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fx.posts.Add(1)
			fx.mu.Lock()
			hook := fx.onPost
			fx.mu.Unlock()
			if hook != nil {
				hook()
			}
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(server.Close)
		fx.url = server.URL
	}
	return fx
}

func (fx *ord021Fixture) setOnPost(hook func()) {
	fx.mu.Lock()
	fx.onPost = hook
	fx.mu.Unlock()
}

// service builds a worker for owner. command is the exec action body (exec
// family only); every exec variant appends one "run" line to effects.
func (fx *ord021Fixture) service(owner, command string) *Service {
	fx.t.Helper()
	actions := []OnTaskAction{}
	if fx.family == "exec" {
		if command == "" {
			command = "echo run >> effects"
		}
		actions = []OnTaskAction{{Exec: &ExecAction{Command: []string{"/bin/sh", "-c", command}}}}
	}
	s := reviewService(fx.t, fx.ws, owner, "unused", actions)
	if fx.family == "webhook" {
		s.cfg.WakeMode, s.cfg.WebhookUrl = "webhook", fx.url
	}
	return s
}

func (fx *ord021Fixture) effects() int {
	if fx.family == "webhook" {
		return int(fx.posts.Load())
	}
	body, err := os.ReadFile(filepath.Join(fx.ws, "effects"))
	if os.IsNotExist(err) {
		return 0
	}
	if err != nil {
		fx.t.Fatal(err)
	}
	return strings.Count(string(body), "run\n")
}

func (fx *ord021Fixture) receipt(owner string, eventID int64) *wakeProgress {
	fx.t.Helper()
	p, err := readWakeProgress(fx.ws, owner, eventID)
	if err != nil {
		fx.t.Fatal(err)
	}
	return p
}

func (fx *ord021Fixture) receiptBytes(owner string, eventID int64) []byte {
	fx.t.Helper()
	body, err := os.ReadFile(wakeProgressPath(fx.ws, owner, eventID))
	if err != nil {
		fx.t.Fatal(err)
	}
	return body
}

func (fx *ord021Fixture) acquire(s *Service, ev store.Event) string {
	fx.t.Helper()
	ok, token, err := s.leases.TryAcquire(ev.Topic, ev.EventID, s.cfg.WorkerID, s.cfg.Role, 30)
	if err != nil || !ok {
		fx.t.Fatalf("acquire ok=%v err=%v", ok, err)
	}
	return token
}

func (fx *ord021Fixture) assertSettled(s *Service, ev store.Event) {
	fx.t.Helper()
	p := fx.receipt(s.cfg.WorkerID, ev.EventID)
	if p.InFlight != "" || p.ClaimPending || !p.Complete {
		fx.t.Fatalf("receipt not settled: %+v", p)
	}
	if fx.family == "exec" && !p.Executed["0"] {
		fx.t.Fatalf("exec outcome not recorded: %+v", p)
	}
	if fx.family == "webhook" && (!p.Result.WebhookAttempted || !p.Result.WebhookOK) {
		fx.t.Fatalf("webhook outcome not recorded: %+v", p)
	}
}

// ord021HoldReadLock takes a SHARED lock from an independent connection so a
// concurrent writer's COMMIT cannot obtain EXCLUSIVE and fails with BUSY.
func ord021HoldReadLock(ws string) (func(), error) {
	db, err := sql.Open("sqlite", filepath.Join(ws, ".agentbus", "events.db"))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	tx, err := db.Begin()
	if err != nil {
		db.Close()
		return nil, err
	}
	var n int
	if err := tx.QueryRow("SELECT count(*) FROM leases").Scan(&n); err != nil {
		tx.Rollback()
		db.Close()
		return nil, err
	}
	return func() {
		_ = tx.Rollback()
		_ = db.Close()
	}, nil
}

// ord021Fault makes one lease commit fail: the claim transaction (receipt
// pending) or the start transaction (receipt started, action not yet run).
type ord021Fault struct {
	phase     string
	injected  bool
	revision  uint64
	commitErr error
	after     func()
}

func ord021Fence(fx *ord021Fixture, s *Service, ev store.Event, token string, fault *ord021Fault) func(func() error) error {
	owner := s.cfg.WorkerID
	return func(work func() error) error {
		var releaseReader func()
		err := s.leases.withLease(ev.Topic, ev.EventID, owner, s.cfg.Role, token, func() error {
			if err := work(); err != nil {
				return err
			}
			if fault == nil || fault.injected {
				return nil
			}
			p, err := readWakeProgress(fx.ws, owner, ev.EventID)
			if err != nil {
				return err
			}
			if p.InFlight != fx.key || p.ClaimPending != (fault.phase == "claim") {
				return nil
			}
			release, err := ord021HoldReadLock(fx.ws)
			if err != nil {
				return err
			}
			fault.injected, fault.revision, releaseReader = true, p.Revision, release
			return nil
		})
		if releaseReader != nil {
			releaseReader()
			fault.commitErr = err
			if fault.after != nil {
				fault.after()
			}
		}
		return err
	}
}

func ord021OutcomeFence(s *Service, ev store.Event, token string) func(func() error) error {
	return func(work func() error) error {
		return s.leases.withLeaseCommitOrRenew(ev.Topic, ev.EventID, s.cfg.WorkerID, s.cfg.Role, token, 30, work)
	}
}

func ord021RequireCommitFailure(t *testing.T, fault *ord021Fault, dispatchErr error) {
	t.Helper()
	if !fault.injected {
		t.Fatalf("fault for %s phase was never injected", fault.phase)
	}
	if fault.commitErr == nil || !strings.Contains(fault.commitErr.Error(), "SQLITE_BUSY") {
		t.Fatalf("expected a real SQLITE_BUSY lease commit failure, got %v", fault.commitErr)
	}
	var persistence *wakePersistenceError
	if !errors.As(dispatchErr, &persistence) {
		t.Fatalf("failed lease commit must be a retryable persistence error, got %v", dispatchErr)
	}
}

func TestEvent64323Ordinal021FailedLeaseCommitBeforeActionCleansClaim(t *testing.T) {
	for _, family := range ord021Families {
		for _, phase := range []string{"claim", "start"} {
			t.Run(family+"/"+phase, func(t *testing.T) {
				fx := newOrd021Fixture(t, family)
				s := fx.service("a", "")
				ev := reviewEvent(t, s)
				token := fx.acquire(s, ev)
				fault := &ord021Fault{phase: phase}
				_, err := dispatchWithFence(s.cfg, fx.ws, ev, s.store, ord021Fence(fx, s, ev, token, fault), ord021OutcomeFence(s, ev, token))
				ord021RequireCommitFailure(t, fault, err)
				if n := fx.effects(); n != 0 {
					t.Fatalf("external action started after failed lease commit: %d", n)
				}
				p := fx.receipt("a", ev.EventID)
				if p.InFlight != "" || p.ClaimPending || p.Complete || p.Revision != fault.revision+1 {
					t.Fatalf("unstarted claim stranded or not cleaned at exact revision %d: %+v", fault.revision, p)
				}
				if p.Result.WebhookAttempted {
					t.Fatalf("unstarted webhook recorded as attempted: %+v", p)
				}
				// Retry through the real worker loop and its own lease.
				if _, err := s.Once(); err != nil {
					t.Fatalf("retry after cleaned claim: %v", err)
				}
				if n := fx.effects(); n != 1 {
					t.Fatalf("retry effects=%d want 1", n)
				}
				fx.assertSettled(s, ev)
				if cur, _ := LoadCursor(s.cursorPath()); cur != ev.EventID {
					t.Fatalf("cursor=%d want %d", cur, ev.EventID)
				}
				if _, err := s.Once(); err != nil || fx.effects() != 1 {
					t.Fatalf("settled replay repeated the action: effects=%d err=%v", fx.effects(), err)
				}
			})
		}
	}
}

func TestEvent64323Ordinal021CleanupPreservesSuccessorRevision(t *testing.T) {
	for _, family := range ord021Families {
		t.Run(family, func(t *testing.T) {
			fx := newOrd021Fixture(t, family)
			s := fx.service("a", "")
			ev := reviewEvent(t, s)
			token := fx.acquire(s, ev)

			// The successor shares the identity and token (another process
			// of the same worker). It is held after its own claim commit,
			// before its start transition.
			blockBefore := map[string]int{"exec": 2, "webhook": 3}[family]
			claimed, releaseB := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(releaseB) }) }
			defer unblock()
			successorFence := ord021Fence(fx, s, ev, token, nil)
			calls := 0
			blocked := func(work func() error) error {
				calls++
				if calls == blockBefore {
					close(claimed)
					select {
					case <-releaseB:
					case <-time.After(10 * time.Second):
						return fmt.Errorf("successor was never released")
					}
				}
				return successorFence(work)
			}
			successorDone := make(chan error, 1)
			var snapshot []byte
			var successor *wakeProgress
			fault := &ord021Fault{phase: "claim", after: func() {
				go func() {
					_, err := dispatchWithFence(s.cfg, fx.ws, ev, s.store, blocked, ord021OutcomeFence(s, ev, token))
					successorDone <- err
				}()
				select {
				case <-claimed:
				case err := <-successorDone:
					t.Errorf("successor finished before claiming: %v", err)
					successorDone <- err
					return
				case <-time.After(10 * time.Second):
					t.Error("successor never claimed")
					return
				}
				snapshot = fx.receiptBytes("a", ev.EventID)
				successor = fx.receipt("a", ev.EventID)
			}}
			_, err := dispatchWithFence(s.cfg, fx.ws, ev, s.store, ord021Fence(fx, s, ev, token, fault), ord021OutcomeFence(s, ev, token))
			ord021RequireCommitFailure(t, fault, err)
			if successor == nil || successor.InFlight != fx.key || !successor.ClaimPending || successor.Revision <= fault.revision {
				unblock()
				t.Fatalf("successor did not hold a newer pending claim: %+v (failed claim revision %d)", successor, fault.revision)
			}
			if after := fx.receiptBytes("a", ev.EventID); !bytes.Equal(after, snapshot) {
				unblock()
				t.Fatalf("cleanup erased successor receipt:\nbefore %s\nafter  %s", snapshot, after)
			}
			if n := fx.effects(); n != 0 {
				unblock()
				t.Fatalf("action started before successor start transition: %d", n)
			}
			unblock()
			if err := <-successorDone; err != nil {
				t.Fatalf("successor dispatch: %v", err)
			}
			if n := fx.effects(); n != 1 {
				t.Fatalf("effects=%d want exactly the successor's one", n)
			}
			fx.assertSettled(s, ev)
		})
	}
}

func TestEvent64323Ordinal021FailedCleanupKeepsPendingClaimRecoverable(t *testing.T) {
	for _, family := range ord021Families {
		for _, phase := range []string{"claim", "start"} {
			for _, failure := range []string{"expired", "transient"} {
				for _, recovery := range []string{"same-owner", "takeover"} {
					t.Run(family+"/"+phase+"/"+failure+"/"+recovery, func(t *testing.T) {
						fx := newOrd021Fixture(t, family)
						a := fx.service("a", "")
						ev := reviewEvent(t, a)
						token := fx.acquire(a, ev)
						fault := &ord021Fault{phase: phase, after: func() {
							if failure == "expired" {
								if _, err := a.store.DB().Exec("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'"); err != nil {
									t.Error(err)
								}
							}
						}}
						special := leaseDispatchFences(a.leases, ev, a.cfg.WorkerID, a.cfg.Role, token)
						realLive := special.live
						special.live = func(work func(*store.Transaction) error) error {
							var releaseReader func()
							err := realLive(func(tx *store.Transaction) error {
								if err := work(tx); err != nil {
									return err
								}
								if phase != "claim" || fault.injected {
									return nil
								}
								p, err := readWakeProgress(fx.ws, a.cfg.WorkerID, ev.EventID)
								if err != nil {
									return err
								}
								releaseReader, err = ord021HoldReadLock(fx.ws)
								if err != nil {
									return err
								}
								fault.injected, fault.revision = true, p.Revision
								return nil
							})
							if releaseReader != nil {
								releaseReader()
								fault.commitErr = err
								fault.after()
							}
							return err
						}
						realStart := special.start
						special.start = func(nonce string, work func() error) error {
							var releaseReader func()
							err := realStart(nonce, func() error {
								if err := work(); err != nil {
									return err
								}
								if phase != "start" || fault.injected {
									return nil
								}
								p, err := readWakeProgress(fx.ws, a.cfg.WorkerID, ev.EventID)
								if err != nil {
									return err
								}
								releaseReader, err = ord021HoldReadLock(fx.ws)
								if err != nil {
									return err
								}
								fault.injected, fault.revision = true, p.Revision
								return nil
							})
							if releaseReader != nil {
								releaseReader()
								fault.commitErr = err
								fault.after()
							}
							return err
						}
						cleanupCalled := false
						if failure == "transient" {
							special.token = func(func(*store.Transaction) error) error { return fmt.Errorf("injected cleanup error") }
						} else {
							realToken := special.token
							special.token = func(work func(*store.Transaction) error) error {
								cleanupCalled = true
								return realToken(func(tx *store.Transaction) error {
									var expiry string
									if err := tx.QueryRow("SELECT expires_at FROM leases WHERE lease_id=?", token).Scan(&expiry); err != nil {
										return err
									}
									if expiry != "2000-01-01T00:00:00Z" {
										return fmt.Errorf("cleanup did not observe expired lease: %s", expiry)
									}
									return work(tx)
								})
							}
						}
						_, err := dispatchWithFence(a.cfg, fx.ws, ev, a.store, ord021Fence(fx, a, ev, token, fault), ord021OutcomeFence(a, ev, token), special)
						ord021RequireCommitFailure(t, fault, err)
						if n := fx.effects(); n != 0 {
							t.Fatalf("action ran without a durable start: %d", n)
						}
						p := fx.receipt("a", ev.EventID)
						if failure == "expired" && (!cleanupCalled || p.InFlight != "" || p.ClaimPending) {
							t.Fatalf("expired-token cleanup did not clear uncommitted claim: called=%t receipt=%+v", cleanupCalled, p)
						}
						if failure == "transient" && (p.InFlight != fx.key || p.ClaimPending != (phase == "claim")) {
							t.Fatalf("failed cleanup lost claim: %+v", p)
						}
						if failure == "transient" {
							if _, err := a.store.DB().Exec("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'"); err != nil {
								t.Fatal(err)
							}
						}
						if recovery == "same-owner" {
							if _, err := a.Once(); err != nil {
								t.Fatalf("same-owner recovery: %v", err)
							}
							fx.assertSettled(a, ev)
						} else {
							b := fx.service("b", "")
							if _, err := b.Once(); err != nil {
								t.Fatalf("takeover recovery: %v", err)
							}
							fx.assertSettled(b, ev)
						}
						if n := fx.effects(); n != 1 {
							t.Fatalf("effects=%d want 1", n)
						}
					})
				}
			}
		}
	}
}

func TestEvent64323CommittedStartNonceRemainsFenced(t *testing.T) {
	for _, family := range ord021Families {
		for _, recovery := range []string{"same-owner", "takeover"} {
			t.Run(family+"/"+recovery, func(t *testing.T) {
				fx := newOrd021Fixture(t, family)
				a := fx.service("a", "")
				ev := reviewEvent(t, a)
				fx.acquire(a, ev)
				p := fx.receipt("a", ev.EventID)
				p.InFlight = fx.key
				p.StartNonce = "committed-start"
				p.ClaimPending = false
				if err := saveWakeProgress(fx.ws, p); err != nil {
					t.Fatal(err)
				}
				// A start can predate a workspace key migration. Recovery must
				// inspect the resource recorded at start, not the current key.
				resource := a.leases.resourcePath(ev.Topic, ev.EventID, a.cfg.Role) + "-old"
				p.StartResource = resource
				if err := saveWakeProgress(fx.ws, p); err != nil {
					t.Fatal(err)
				}
				if _, err := a.store.DB().Exec(`INSERT INTO wake_claim_starts(resource,owner_id,start_nonce,committed_at) VALUES(?,?,?,?)`, resource, "a", p.StartNonce, fmtUTC(time.Now())); err != nil {
					t.Fatal(err)
				}
				if _, err := a.store.DB().Exec("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'"); err != nil {
					t.Fatal(err)
				}
				s := a
				if recovery == "takeover" {
					s = fx.service("b", "")
				}
				if _, err := s.Once(); err == nil {
					t.Fatal("committed start must stay fenced")
				}
				if n := fx.effects(); n != 0 {
					t.Fatalf("unexpected effects: %d", n)
				}
			})
		}
	}
}

func TestEvent64323Ordinal021StartedActionStaysFenced(t *testing.T) {
	for _, family := range ord021Families {
		t.Run(family, func(t *testing.T) {
			fx := newOrd021Fixture(t, family)
			dir := filepath.Dir(wakeProgressPath(fx.ws, "a", 1))
			// The action obstructs its own receipt directory, so its observed
			// outcome cannot be recorded and the started claim stays on disk.
			t.Setenv("AGENTBUS_TEST_RECEIPT_DIR", dir)
			command := `echo run >> effects; mv "$AGENTBUS_TEST_RECEIPT_DIR" "$AGENTBUS_TEST_RECEIPT_DIR.saved"; echo obstruction > "$AGENTBUS_TEST_RECEIPT_DIR"`
			fx.setOnPost(func() {
				if err := os.Rename(dir, dir+".saved"); err != nil {
					t.Error(err)
				}
				if err := os.WriteFile(dir, []byte("obstruction\n"), 0o600); err != nil {
					t.Error(err)
				}
			})
			a := fx.service("a", command)
			ev := reviewEvent(t, a)
			if ev.EventID != 1 {
				t.Fatalf("event id %d", ev.EventID)
			}
			var persistence *wakePersistenceError
			if _, err := a.Once(); !errors.As(err, &persistence) {
				t.Fatalf("expected outcome persistence failure, got %v", err)
			}
			fx.setOnPost(nil)
			if err := os.Remove(dir); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(dir+".saved", dir); err != nil {
				t.Fatal(err)
			}
			started := fx.receipt("a", ev.EventID)
			if started.InFlight != fx.key || started.ClaimPending {
				t.Fatalf("expected a started, uncertain claim: %+v", started)
			}
			snapshot := fx.receiptBytes("a", ev.EventID)
			if _, err := a.Once(); err == nil || !strings.Contains(err.Error(), "uncertain outcome") {
				t.Fatalf("same-owner retry must refuse an uncertain started action: %v", err)
			}
			if _, err := a.store.DB().Exec("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'"); err != nil {
				t.Fatal(err)
			}
			b := fx.service("b", "")
			if _, err := b.Once(); err == nil || !strings.Contains(err.Error(), "takeover refused") {
				t.Fatalf("takeover must refuse an uncertain started action: %v", err)
			}
			if n := fx.effects(); n != 1 {
				t.Fatalf("uncertain action repeated: effects=%d", n)
			}
			if after := fx.receiptBytes("a", ev.EventID); !bytes.Equal(after, snapshot) {
				t.Fatalf("uncertain receipt changed:\nbefore %s\nafter  %s", snapshot, after)
			}
		})
	}
}

func TestEvent64323Ordinal021SuccessfulDispatchCommitsClaimBeforeStartAndAction(t *testing.T) {
	for _, family := range ord021Families {
		t.Run(family, func(t *testing.T) {
			fx := newOrd021Fixture(t, family)
			sequence := filepath.Join(fx.ws, "sequence")
			appendLine := func(line string) {
				f, err := os.OpenFile(sequence, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
				if err != nil {
					t.Error(err)
					return
				}
				defer f.Close()
				if _, err := f.WriteString(line + "\n"); err != nil {
					t.Error(err)
				}
			}
			receiptPath := wakeProgressPath(fx.ws, "a", 1)
			t.Setenv("AGENTBUS_TEST_RECEIPT_PATH", receiptPath)
			command := `cp "$AGENTBUS_TEST_RECEIPT_PATH" observed.json && echo action >> sequence && echo run >> effects`
			fx.setOnPost(func() {
				body, err := os.ReadFile(receiptPath)
				if err != nil {
					t.Error(err)
				}
				if err := os.WriteFile(filepath.Join(fx.ws, "observed.json"), body, 0o600); err != nil {
					t.Error(err)
				}
				appendLine("action")
			})
			s := fx.service("a", command)
			ev := reviewEvent(t, s)
			if ev.EventID != 1 {
				t.Fatalf("event id %d", ev.EventID)
			}
			token := fx.acquire(s, ev)
			record := func(inner func(func() error) error) func(func() error) error {
				return func(work func() error) error {
					err := inner(work)
					if err == nil {
						p := fx.receipt("a", ev.EventID)
						appendLine(fmt.Sprintf("commit in_flight=%s pending=%t revision=%d", p.InFlight, p.ClaimPending, p.Revision))
					}
					return err
				}
			}
			if _, err := dispatchWithFence(s.cfg, fx.ws, ev, s.store,
				record(ord021Fence(fx, s, ev, token, nil)), record(ord021OutcomeFence(s, ev, token))); err != nil {
				t.Fatal(err)
			}
			body, err := os.ReadFile(sequence)
			if err != nil {
				t.Fatal(err)
			}
			lines := strings.Split(strings.TrimSpace(string(body)), "\n")
			index := func(prefix string) int {
				for i, line := range lines {
					if strings.HasPrefix(line, prefix) {
						return i
					}
				}
				return -1
			}
			pending := index("commit in_flight=" + fx.key + " pending=true")
			startedAt := index("commit in_flight=" + fx.key + " pending=false")
			action := index("action")
			if pending < 0 || startedAt <= pending || action <= startedAt || strings.Count(string(body), "action\n") != 1 {
				t.Fatalf("expected claim commit < started commit < one action, got %q", lines)
			}
			observed := &wakeProgress{}
			raw, err := os.ReadFile(filepath.Join(fx.ws, "observed.json"))
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(raw, observed); err != nil {
				t.Fatal(err)
			}
			if observed.InFlight != fx.key || observed.ClaimPending {
				t.Fatalf("action observed a non-started receipt: %s", raw)
			}
			if family == "webhook" && !observed.Result.WebhookAttempted {
				t.Fatalf("POST began before the attempt was durable: %s", raw)
			}
			if n := fx.effects(); n != 1 {
				t.Fatalf("effects=%d", n)
			}
			fx.assertSettled(s, ev)
		})
	}
}

// Check the production start marker from a separate connection at action entry.
func TestEvent64323ProductionStartMarkerVisibleAtAction(t *testing.T) {
	fx := newOrd021Fixture(t, "webhook")
	s := fx.service("a", "")
	ev := reviewEvent(t, s)
	token := fx.acquire(s, ev)
	observed := make(chan error, 1)
	var observation sync.Once
	record := func(err error) {
		observation.Do(func() {
			select {
			case observed <- err:
			default:
			}
		})
	}
	fx.setOnPost(func() {
		p, err := readWakeProgress(fx.ws, "a", ev.EventID)
		if err != nil {
			record(err)
			return
		}
		db, err := sql.Open("sqlite", filepath.Join(fx.ws, ".agentbus", "events.db"))
		if err != nil {
			record(err)
			return
		}
		defer db.Close()
		var count int
		err = db.QueryRow("SELECT count(*) FROM wake_claim_starts WHERE resource=? AND owner_id=? AND start_nonce=?", p.StartResource, "a", p.StartNonce).Scan(&count)
		if err == nil && (p.ClaimPending || p.StartNonce == "" || p.StartResource == "" || count != 1) {
			err = fmt.Errorf("started receipt or marker invalid: %+v count=%d", p, count)
		}
		record(err)
	})
	_, err := dispatchWithFence(s.cfg, fx.ws, ev, s.store, ord021Fence(fx, s, ev, token, nil), ord021OutcomeFence(s, ev, token), leaseDispatchFences(s.leases, ev, s.cfg.WorkerID, s.cfg.Role, token))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-observed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("webhook did not observe the production start marker")
	}
	fx.assertSettled(s, ev)
}
