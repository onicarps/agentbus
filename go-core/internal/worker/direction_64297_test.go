package worker

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestDirection64297WebhookKeyIsStableAcrossSameRoleOwners(t *testing.T) {
	ws := t.TempDir()
	a := reviewService(t, ws, "a", "wake-a", nil)
	ev := reviewEvent(t, a)
	b := reviewService(t, ws, "b", "wake-b", nil)
	a.cfg.WebhookUrl, b.cfg.WebhookUrl = "http://receiver/wake", "http://receiver/wake"
	key := webhookDeliveryKey(ws, a.cfg, ev)
	if key != webhookDeliveryKey(ws, b.cfg, ev) {
		t.Fatal("owner identity changed delivery key")
	}
	b.cfg.Role = "other-role"
	if key == webhookDeliveryKey(ws, b.cfg, ev) {
		t.Fatal("distinct role delivery keys collided")
	}
}

func TestDirection64297SettledExpiredPeerUsesOriginalDeliveryPaths(t *testing.T) {
	ws := t.TempDir()
	a := reviewService(t, ws, "a", "wake-a", nil)
	ev := reviewEvent(t, a)
	if _, err := a.Once(); err != nil {
		t.Fatal(err)
	}
	if _, err := a.store.DB().Exec("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'"); err != nil {
		t.Fatal(err)
	}
	b := reviewService(t, ws, "b", "wake-b", nil)
	if _, err := b.Once(); err != nil {
		t.Fatal(err)
	}
	if cur, _ := LoadCursor(b.cursorPath()); cur != ev.EventID {
		t.Fatal("peer did not advance")
	}
	if _, err := os.Stat(filepath.Join(ws, "wake-b")); !os.IsNotExist(err) {
		t.Fatal("peer redelivered")
	}
}

func TestDirection64297PeerRequiresCompleteDispatchEvenWithFiles(t *testing.T) {
	ws := t.TempDir()
	s := reviewService(t, ws, "a", "wake", nil)
	ev := reviewEvent(t, s)
	if _, err := Dispatch(s.cfg, ws, ev); err != nil {
		t.Fatal(err)
	}
	p, err := readWakeProgress(ws, "a", ev.EventID)
	if err != nil {
		t.Fatal(err)
	}
	if !ownerWakesPersisted(ws, "a", ev.EventID, ev) {
		t.Fatal("completed dispatch rejected")
	}
	p.Complete = false
	if err := saveWakeProgress(ws, p); err != nil {
		t.Fatal(err)
	}
	if ownerWakesPersisted(ws, "a", ev.EventID, ev) {
		t.Fatal("partial dispatch accepted")
	}
}

func TestDirection64297LiveExecOutcomeRenewsCurrentToken(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX command fixture")
	}
	for _, fixture := range []struct {
		command string
		wantOK  bool
	}{{"sleep 2; echo run >> effects", true}, {"sleep 2; echo run >> effects; exit 1", false}} {
		ws := t.TempDir()
		s := reviewService(t, ws, "a", "wake", []OnTaskAction{
			{Exec: &ExecAction{Command: []string{"/bin/sh", "-c", fixture.command}}},
			{Write: &WriteAction{Path: "wake"}},
		})
		s.cfg.LeaseTTLSec = 1
		ev := reviewEvent(t, s)
		if _, err := s.Once(); err != nil {
			t.Fatal(err)
		}
		p, err := readWakeProgress(ws, "a", ev.EventID)
		if err != nil || p.InFlight != "" || !p.Complete {
			t.Fatalf("known outcome lost: %+v %v", p, err)
		}
		if p.Executed["0"] != fixture.wantOK || (p.ExecError == "") != fixture.wantOK {
			t.Fatal("outcome not recorded")
		}
		if _, err := s.Once(); err != nil {
			t.Fatal(err)
		}
		body, _ := os.ReadFile(filepath.Join(ws, "effects"))
		if string(body) != "run\n" {
			t.Fatalf("repeated command: %q", body)
		}
	}
}

func TestDirection64297PendingWebhookRefusesTakeover(t *testing.T) {
	ws := t.TempDir()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		once.Do(func() { close(entered) })
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	unlock := sync.OnceFunc(func() { close(release) })
	defer unlock()
	a := reviewService(t, ws, "a", "unused", []OnTaskAction{})
	a.cfg.WakeMode, a.cfg.WebhookUrl = "webhook", server.URL
	ev := reviewEvent(t, a)
	finished := make(chan error, 1)
	go func() { _, err := a.Once(); finished <- err }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		unlock()
		t.Fatal("POST not reached")
	}
	if _, err := a.store.DB().Exec("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'"); err != nil {
		unlock()
		t.Fatal(err)
	}
	b := reviewService(t, ws, "b", "unused", []OnTaskAction{})
	b.cfg.WakeMode, b.cfg.WebhookUrl = "webhook", server.URL
	ok, _, err := b.leases.TryAcquire(ev.Topic, ev.EventID, "b", b.cfg.Role, 30)
	unlock()
	firstErr := <-finished
	var persistence *wakePersistenceError
	if ok || !errors.As(err, &persistence) {
		t.Fatalf("pending POST takeover admitted: %v %v", ok, err)
	}
	if firstErr != nil {
		t.Fatalf("observed POST outcome not finalized: %v", firstErr)
	}
}

func TestDirection64297SameIdentityConcurrentExecUsesFreshFencedClaim(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX command fixture")
	}
	ws := t.TempDir()
	s := reviewService(t, ws, "a", "wake", []OnTaskAction{
		{Exec: &ExecAction{Command: []string{"/bin/sh", "-c", "echo run >> effects; sleep 0.1"}}},
	})
	ev := reviewEvent(t, s)
	_, token, err := s.leases.TryAcquire(ev.Topic, ev.EventID, "a", s.cfg.Role, 30)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	arrived := 0
	ready := make(chan struct{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fence := func(work func() error) error {
		mu.Lock()
		arrived++
		n := arrived
		if n == 2 {
			close(ready)
		}
		mu.Unlock()
		if n <= 2 {
			select {
			case <-ready:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return s.leases.withLease(ev.Topic, ev.EventID, "a", s.cfg.Role, token, work)
	}
	done := make(chan error, 2)
	var workers sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		joined := make(chan struct{})
		go func() { workers.Wait(); close(joined) }()
		select {
		case <-joined:
		case <-time.After(5 * time.Second):
			t.Error("claim contenders did not join")
		}
	})
	for range 2 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			_, err := dispatchWithFence(s.cfg, ws, ev, s.store, fence, fence)
			done <- err
		}()
	}
	completed := 0
	for range 2 {
		var err error
		select {
		case err = <-done:
		case <-ctx.Done():
			t.Fatal("claim result deadline exceeded")
		}
		if err == nil {
			completed++
		} else {
			var persistence *wakePersistenceError
			if !errors.As(err, &persistence) {
				t.Fatalf("unexpected contender error: %v", err)
			}
		}
	}
	mu.Lock()
	arrivals := arrived
	mu.Unlock()
	if arrivals < 2 {
		t.Fatalf("only %d claim barrier arrivals", arrivals)
	}
	if completed < 1 {
		t.Fatalf("expected at least one completed dispatch, got %d", completed)
	}
	body, _ := os.ReadFile(filepath.Join(ws, "effects"))
	if string(body) != "run\n" {
		t.Fatalf("same identity repeated command: %q", body)
	}
	progress, err := readWakeProgress(ws, "a", ev.EventID)
	if err != nil || !progress.Complete || !progress.Executed["0"] || progress.InFlight != "" {
		t.Fatalf("winning execution receipt incomplete: %+v %v", progress, err)
	}
}

func TestDirection64297OutcomeRenewalRejectsChangedOwnerOrToken(t *testing.T) {
	for _, field := range []string{"owner_id", "lease_id"} {
		t.Run(field, func(t *testing.T) {
			ws := t.TempDir()
			s := reviewService(t, ws, "a", "wake", nil)
			ev := reviewEvent(t, s)
			_, token, err := s.leases.TryAcquire(ev.Topic, ev.EventID, "a", s.cfg.Role, 1)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.store.DB().Exec("UPDATE leases SET " + field + "='successor', expires_at='2000-01-01T00:00:00Z'"); err != nil {
				t.Fatal(err)
			}
			called := false
			err = s.leases.withLeaseCommitOrRenew(ev.Topic, ev.EventID, "a", s.cfg.Role, token, 30, func() error {
				called = true
				return nil
			})
			if err == nil || called {
				t.Fatalf("displaced outcome committed: %v %v", called, err)
			}
			var value, expiry string
			if err := s.store.DB().QueryRow("SELECT "+field+", expires_at FROM leases").Scan(&value, &expiry); err != nil {
				t.Fatal(err)
			}
			if value != "successor" || expiry != "2000-01-01T00:00:00Z" {
				t.Fatal("successor row overwritten")
			}
		})
	}
}

func TestPendingUnstartedTakeoverAllowsNewActions(t *testing.T) {
	ws := t.TempDir()
	a := reviewService(t, ws, "a", "old-wake", nil)
	ev := reviewEvent(t, a)
	ok, _, err := a.leases.TryAcquire(ev.Topic, ev.EventID, "a", a.cfg.Role, 300)
	if err != nil || !ok {
		t.Fatalf("initial lease: %v %v", ok, err)
	}
	p := &wakeProgress{Owner: "a", EventID: ev.EventID, Actions: "old-actions", Executed: map[string]bool{}, InFlight: "0", ClaimPending: true}
	p.EventIdentity, err = eventIdentity(ev)
	if err != nil {
		t.Fatal(err)
	}
	if err := saveWakeProgress(ws, p); err != nil {
		t.Fatal(err)
	}
	if _, err := a.store.DB().Exec("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'"); err != nil {
		t.Fatal(err)
	}
	b := reviewService(t, ws, "b", "new-wake", nil)
	if _, err := b.Once(); err != nil {
		t.Fatalf("successor: %v", err)
	}
	if _, err := os.Stat(filepath.Join(ws, "new-wake")); err != nil {
		t.Fatal(err)
	}
}
