package worker

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/onicarps/agentbus-go/internal/store"
)

func awaitSignal(t *testing.T, ch <-chan struct{}, description string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal(description)
	}
}

func TestWakeSkipsAlreadyFetchedEvents(t *testing.T) {
	s := reviewService(t, t.TempDir(), "a", "wake", nil)
	reviewEvent(t, s)
	last := reviewEvent(t, s)
	fetched, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	done := make(chan struct{})
	var drainErr error
	var matched int
	s.beforeEvent = func(ev store.Event) {
		if ev.EventID == 1 {
			close(fetched)
			<-release
		}
	}
	t.Cleanup(func() { unblock(); awaitSignal(t, done, "drain cleanup did not join") })
	go func() { defer close(done); matched, drainErr = s.Once() }()
	awaitSignal(t, fetched, "drain did not fetch")
	if err := s.Wake(true); err != nil {
		t.Fatal(err)
	}
	unblock()
	awaitSignal(t, done, "drain did not complete")
	if drainErr != nil || matched != 0 {
		t.Fatalf("matched=%d err=%v", matched, drainErr)
	}
	if _, err := os.Stat(filepath.Join(s.workspace, "wake")); !os.IsNotExist(err) {
		t.Fatalf("skipped effect: %v", err)
	}
	if cur, err := LoadCursor(s.cursorPath()); err != nil || cur != last.EventID {
		t.Fatalf("cursor=%d err=%v", cur, err)
	}
	assertLastEvent(t, s, last.EventID)
}

func assertLastEvent(t *testing.T, s *Service, want int64) {
	t.Helper()
	body, err := s.StatusJSON()
	if err != nil {
		t.Fatal(err)
	}
	var status struct {
		Last int64 `json:"last_event_id"`
	}
	if err := json.Unmarshal(body, &status); err != nil || status.Last != want {
		t.Fatalf("status=%s err=%v", body, err)
	}
	s.mu.Lock()
	err = s.saveState()
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	body, err = os.ReadFile(s.statePath())
	var state State
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(body, &state); err != nil || state.LastEventID != want {
		t.Fatalf("state=%s err=%v", body, err)
	}
}

func TestWakeWaitsForStartedEffectsBeforeCommittingSkip(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var post sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		post.Do(func() { close(entered) })
		<-release
	}))
	t.Cleanup(server.Close)
	s := reviewService(t, t.TempDir(), "a", "unused", []OnTaskAction{})
	s.cfg.WakeMode, s.cfg.WebhookUrl = "webhook", server.URL
	reviewEvent(t, s)
	last := reviewEvent(t, s)
	drainDone, wakeDone := make(chan struct{}), make(chan struct{})
	wakeAttempt := make(chan struct{})
	var wakeErr, drainErr error
	var attempts atomic.Int32
	s.lockAttempt = func() {
		if attempts.Add(1) == 2 {
			close(wakeAttempt)
		}
	}
	// Hold the already-fetched second event outside admission until skip commits.
	s.beforeEvent = func(ev store.Event) {
		if ev.EventID == last.EventID {
			<-wakeDone
		}
	}
	wakeStarted := false
	t.Cleanup(func() {
		unblock()
		if wakeStarted {
			awaitSignal(t, wakeDone, "wake cleanup did not join")
		}
		awaitSignal(t, drainDone, "drain cleanup did not join")
	})
	go func() { defer close(drainDone); _, drainErr = s.Once() }()
	awaitSignal(t, entered, "effect did not start")
	wakeStarted = true
	go func() { defer close(wakeDone); wakeErr = s.Wake(true) }()
	awaitSignal(t, wakeAttempt, "wake did not attempt admission")
	select {
	case <-wakeDone:
		t.Fatal("skip committed during started effect")
	default:
	}
	if cur, err := LoadCursor(s.cursorPath()); err != nil || cur != 0 {
		t.Fatalf("premature skip cursor=%d err=%v", cur, err)
	}
	unblock()
	awaitSignal(t, wakeDone, "wake did not finish")
	awaitSignal(t, drainDone, "drain did not finish")
	if wakeErr != nil || drainErr != nil {
		t.Fatalf("wake=%v drain=%v", wakeErr, drainErr)
	}
	assertLastEvent(t, s, last.EventID)
	if p, err := readWakeProgress(s.workspace, "a", last.EventID); err != nil || p.receiptExists {
		t.Fatalf("skipped event dispatched: %+v %v", p, err)
	}
}
