package worker

import (
	"bytes"
	"fmt"
	"io"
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
)

func TestPublicDispatchConcurrentSingleExecution(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX command fixture")
	}
	ws := t.TempDir()
	entered := filepath.Join(ws, "entered")
	release := filepath.Join(ws, "release")
	effects := filepath.Join(ws, "effects")
	s := reviewService(t, ws, "owner", "wake", []OnTaskAction{{
		Exec: &ExecAction{Command: []string{
			"/bin/sh", "-c",
			`touch "$1"; while [ ! -f "$2" ]; do sleep 0.01; done; echo run >> "$3"`,
			"sh", entered, release, effects,
		}},
	}})
	ev := reviewEvent(t, s)
	secondAttempt := make(chan struct{})
	var attempts atomic.Int32
	publicDispatchLockAttempt = func() {
		if attempts.Add(1) == 2 {
			close(secondAttempt)
		}
	}
	firstDone, secondDone := make(chan struct{}), make(chan struct{})
	errs := make(chan error, 2)
	secondStarted := false
	t.Cleanup(func() {
		_ = os.WriteFile(release, []byte("go"), 0600)
		for _, done := range []chan struct{}{firstDone, secondDone} {
			if done == secondDone && !secondStarted {
				continue
			}
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("dispatch cleanup did not join")
			}
		}
		publicDispatchLockAttempt = nil
	})
	go func() { defer close(firstDone); _, err := Dispatch(s.cfg, ws, ev); errs <- err }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(entered); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("first dispatch did not reach exec")
		}
		time.Sleep(5 * time.Millisecond)
	}
	secondStarted = true
	go func() { defer close(secondDone); _, err := Dispatch(s.cfg, ws, ev); errs <- err }()
	select {
	case <-secondAttempt:
	case <-time.After(5 * time.Second):
		t.Fatal("second dispatch did not attempt lock")
	}
	select {
	case <-secondDone:
		t.Fatal("overlapping dispatch completed while first held lock")
	default:
	}
	if err := os.WriteFile(release, []byte("go"), 0o600); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("dispatch did not finish")
		}
	}
	body, err := os.ReadFile(effects)
	if err != nil || string(body) != "run\n" {
		t.Fatalf("effects %q: %v", body, err)
	}
}

func TestWebhookKeySurvivesWorkspaceIDCreation(t *testing.T) {
	ws := t.TempDir()
	var keys []string
	var bodies [][]byte
	var keysMu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		keysMu.Lock()
		defer keysMu.Unlock()
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		bodies = append(bodies, body)
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		if len(keys) <= webhookMaxTries {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer server.Close()
	s := reviewService(t, ws, "owner", "unused", []OnTaskAction{})
	s.cfg.WakeMode, s.cfg.WebhookUrl = "webhook", server.URL
	ev := reviewEvent(t, s)
	if err := os.WriteFile(filepath.Join(ws, ".agentbus/dead-letter"), []byte("blocked"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Dispatch(s.cfg, ws, ev); err == nil {
		t.Fatal("expected unsettled delivery")
	}
	oldKey := webhookDeliveryKey(ws, s.cfg, ev)
	if err := os.WriteFile(filepath.Join(ws, ".agentbus/workspace_id"), []byte("b10c2df3-a84a-4a1f-b392-681cb17a4e01"), 0600); err != nil {
		t.Fatal(err)
	}
	if webhookDeliveryKey(ws, s.cfg, ev) == oldKey {
		t.Fatal("new workspace ID did not change a fresh key")
	}
	if _, err := Dispatch(s.cfg, ws, ev); err != nil {
		t.Fatal(err)
	}
	keysMu.Lock()
	keys = append([]string(nil), keys...)
	bodies = append([][]byte(nil), bodies...)
	keysMu.Unlock()
	// Dispatch now opens its own store for dead-letter escalation. The first
	// retry-exhausted delivery is therefore settled by that durable event, so a
	// later call reuses the receipt instead of posting a fourth webhook.
	if len(keys) != webhookMaxTries || keys[0] == "" {
		t.Fatalf("keys: %v", keys)
	}
	for _, body := range bodies {
		if !bytes.Equal(body, bodies[0]) {
			t.Fatalf("webhook body changed: %q versus %q", body, bodies[0])
		}
	}
	for _, key := range keys {
		if key != keys[0] {
			t.Fatalf("changed keys: %v", keys)
		}
	}
}

func TestWebhookUnsettledOnceTakeoverPreservesBody(t *testing.T) {
	ws := t.TempDir()
	var mu sync.Mutex
	var bodies [][]byte
	var keys []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		mu.Lock()
		bodies = append(bodies, body)
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		n := len(bodies)
		mu.Unlock()
		if n <= webhookMaxTries {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer server.Close()
	a := reviewService(t, ws, "a", "unused", []OnTaskAction{})
	a.cfg.WakeMode, a.cfg.WebhookUrl = "webhook", server.URL
	ev := reviewEvent(t, a)
	if _, err := a.store.DB().Exec(`CREATE TRIGGER reject_dead_letter BEFORE INSERT ON events WHEN NEW.topic='okf/dead-letter' BEGIN SELECT RAISE(ABORT, 'blocked'); END`); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, ".agentbus/dead-letter"), []byte("blocked"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Once(); err == nil {
		t.Fatal("unsettled delivery must hold cursor")
	}
	if cur, err := LoadCursor(a.cursorPath()); err != nil || cur != 0 {
		t.Fatalf("owner cursor=%d err=%v", cur, err)
	}
	b := reviewService(t, ws, "b", "unused", []OnTaskAction{})
	b.cfg.WakeMode, b.cfg.WebhookUrl = "webhook", server.URL
	if _, err := b.Once(); err == nil {
		t.Fatal("peer must wait for unsettled owner")
	}
	if cur, err := LoadCursor(b.cursorPath()); err != nil || cur != 0 {
		t.Fatalf("peer cursor=%d err=%v", cur, err)
	}
	if _, err := a.store.DB().Exec("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Once(); err != nil {
		t.Fatal(err)
	}
	if cur, err := LoadCursor(b.cursorPath()); err != nil || cur != ev.EventID {
		t.Fatalf("takeover cursor=%d err=%v", cur, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != webhookMaxTries+1 || keys[0] == "" {
		t.Fatalf("requests=%d keys=%v", len(bodies), keys)
	}
	for i := range bodies {
		if !bytes.Equal(bodies[i], bodies[0]) || keys[i] != keys[0] {
			t.Fatalf("request %d changed body or key", i)
		}
	}
}

func TestPublicDispatchSharesServiceLease(t *testing.T) {
	for _, withStore := range []bool{false, true} {
		for _, alias := range []bool{false, true} {
			t.Run(fmt.Sprintf("store=%t/alias=%t", withStore, alias), func(t *testing.T) {
				ws := t.TempDir()
				dispatchWS := ws
				if alias {
					dispatchWS = filepath.Join(t.TempDir(), "workspace-link")
					if err := os.Symlink(ws, dispatchWS); err != nil {
						t.Skipf("symlink unavailable: %v", err)
					}
				}
				entered, release := make(chan struct{}, 1), make(chan struct{})
				var requests atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if requests.Add(1) == 1 {
						entered <- struct{}{}
						<-release
					}
				}))
				defer server.Close()
				s := reviewService(t, ws, "a", "unused", []OnTaskAction{})
				s.cfg.WakeMode, s.cfg.WebhookUrl = "webhook", server.URL
				ev := reviewEvent(t, s)
				done := make(chan error, 1)
				go func() { _, err := s.Once(); done <- err }()
				select {
				case <-entered:
				case <-time.After(5 * time.Second):
					close(release)
					t.Fatal("service did not begin delivery")
				}
				cfg := *s.cfg
				cfg.WorkerID = "b"
				var err error
				if withStore {
					_, err = DispatchWithStore(&cfg, dispatchWS, ev, s.store)
				} else {
					_, err = Dispatch(&cfg, dispatchWS, ev)
				}
				close(release)
				if serviceErr := <-done; serviceErr != nil {
					t.Fatal(serviceErr)
				}
				if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("wake lease busy event_id=%d", ev.EventID)) {
					t.Fatalf("public dispatch must report busy lease, got %v", err)
				}
				if n := requests.Load(); n != 1 {
					t.Fatalf("webhook requests=%d", n)
				}
			})
		}
	}
}
