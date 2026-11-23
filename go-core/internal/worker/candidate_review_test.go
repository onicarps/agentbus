package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/onicarps/agentbus-go/internal/store"
)

func reviewService(t *testing.T, ws, owner, wake string, actions []OnTaskAction) *Service {
	t.Helper()
	cfg := DefaultConfig()
	cfg.WorkerID, cfg.Role = owner, "review"
	cfg.CursorPath, cfg.StatePath = owner+".cursor", owner+".state"
	cfg.Subscribe = []SubscribeRule{{Topic: "review/work"}}
	cfg.OnTask = actions
	if actions == nil {
		cfg.OnTask = []OnTaskAction{{Write: &WriteAction{Path: wake}}}
	}
	s, err := NewService(ws, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func reviewEvent(t *testing.T, s *Service) store.Event {
	t.Helper()
	ev, _, err := s.store.Publish(context.Background(), store.PublishRequest{
		Topic: "review/work", ProducerID: "agy", SchemaVersion: "1.0",
		Payload: map[string]any{"from": "agy", "to": "review", "summary": "review task"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func TestReviewExecErrorBeforeWriteDoesNotHoldCursor(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX exec fixture")
	}
	ws := t.TempDir()
	s := reviewService(t, ws, "owner", "wake", []OnTaskAction{
		{Exec: &ExecAction{Command: []string{"/bin/sh", "-c", "exit 1"}}},
		{Write: &WriteAction{Path: "wake"}},
	})
	ev := reviewEvent(t, s)
	if _, err := s.Once(); err != nil {
		t.Fatal(err)
	}
	if cur, _ := LoadCursor(s.cursorPath()); cur != ev.EventID {
		t.Fatalf("cursor=%d", cur)
	}
	if _, err := os.Stat(filepath.Join(ws, "wake")); err != nil {
		t.Fatal("required wake lost:", err)
	}
}

func TestReviewCompletedDispatchRejectsChangedActionConfiguration(t *testing.T) {
	ws := t.TempDir()
	s := reviewService(t, ws, "owner", "wake", nil)
	ev := reviewEvent(t, s)
	if _, err := DispatchWithStore(s.cfg, ws, ev, s.store); err != nil {
		t.Fatal(err)
	}
	s.cfg.OnTask = append(s.cfg.OnTask, OnTaskAction{Write: &WriteAction{Path: "changed"}})
	_, err := DispatchWithStore(s.cfg, ws, ev, s.store)
	var persistence *wakePersistenceError
	if !errors.As(err, &persistence) {
		t.Fatalf("expected configuration reconciliation refusal, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(ws, "changed")); !os.IsNotExist(err) {
		t.Fatalf("unexpected changed action: %v", err)
	}
}

func TestReviewMergeDefersCommitsBeyondDrainHighWater(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX Python fixture")
	}
	python := os.Getenv("AGENTBUS_INBOX_TEST_PYTHON")
	if python == "" {
		var err error
		python, err = exec.LookPath("python3")
		if err != nil {
			t.Fatal(err)
		}
	}
	ws := t.TempDir()
	code := `import sqlite3
c=sqlite3.connect(".agentbus/events.db")
if c.execute("SELECT count(*) FROM events").fetchone()[0] == 1:
 for topic in ("review/late","review/work"):
  c.execute("INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status) SELECT ?,producer_id,timestamp,schema_version,payload,status FROM events WHERE event_id=1",(topic,))
 c.commit()
c.close()
`
	s := reviewService(t, ws, "owner", "wake", []OnTaskAction{
		{Exec: &ExecAction{Command: []string{python, "-c", code}}},
		{Write: &WriteAction{Path: "wake"}},
	})
	s.cfg.Subscribe = append(s.cfg.Subscribe, SubscribeRule{Topic: "review/late"})
	ev := reviewEvent(t, s)
	if _, err := s.Once(); err != nil {
		t.Fatal(err)
	}
	if cur, _ := LoadCursor(s.cursorPath()); cur != ev.EventID {
		t.Fatalf("first cursor=%d want=%d", cur, ev.EventID)
	}
	if _, err := s.Once(); err != nil {
		t.Fatal(err)
	}
	for id := int64(1); id <= 3; id++ {
		if _, err := os.Stat(filepath.Join(ws, "wake.d", fmt.Sprintf("%020d.json", id))); err != nil {
			t.Fatal(id, err)
		}
	}
}

func TestReviewWorkerLeaseConnectionStaysDurableForLiveCapture(t *testing.T) {
	for _, mode := range []string{"OFF", "MEMORY"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("AGENTBUS_SQLITE_JOURNAL", mode)
			s := reviewService(t, t.TempDir(), "owner", "wake", nil)
			var journal string
			if err := s.store.DB().QueryRow("PRAGMA journal_mode").Scan(&journal); err != nil {
				t.Fatal(err)
			}
			if journal != "delete" {
				t.Fatalf("journal=%s", journal)
			}
			if _, err := s.store.DB().Exec("CREATE TABLE inbox_capture_meta(singleton INTEGER PRIMARY KEY,version INTEGER); INSERT INTO inbox_capture_meta VALUES(1,2)"); err != nil {
				t.Fatal(err)
			}
			ok, _, err := s.leases.TryAcquire("review/work", 1, "owner", "review", 300)
			if err != nil || !ok {
				t.Fatalf("acquire=%v err=%v", ok, err)
			}
			if err := s.store.DB().QueryRow("PRAGMA journal_mode").Scan(&journal); err != nil || journal != "delete" {
				t.Fatalf("journal=%s err=%v", journal, err)
			}
		})
	}
}

func TestReviewFileRetryDoesNotRepeatCompletedExec(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX exec fixture")
	}
	ws := t.TempDir()
	s := reviewService(t, ws, "owner", "wake", []OnTaskAction{
		{Exec: &ExecAction{Command: []string{"/bin/sh", "-c", "echo run >> effects"}}},
		{Write: &WriteAction{Path: "wake"}},
		{Exec: &ExecAction{Command: []string{"/bin/sh", "-c", "echo after >> effects"}}},
	})
	reviewEvent(t, s)
	if err := os.Mkdir(filepath.Join(ws, "wake"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Once(); err == nil {
		t.Fatal("expected persistence failure")
	}
	actions := s.cfg.OnTask
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = reviewService(t, ws, "owner", "wake", actions)
	if err := os.Remove(filepath.Join(ws, "wake")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Once(); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(ws, "effects"))
	if err != nil || string(body) != "run\nafter\n" {
		t.Fatalf("effects=%q err=%v", body, err)
	}
}

func TestReviewPeerUsesOwnerReceiptAcrossDifferentWakePaths(t *testing.T) {
	ws := t.TempDir()
	a := reviewService(t, ws, "a", "wake-a", nil)
	ev := reviewEvent(t, a)
	if _, err := a.Once(); err != nil {
		t.Fatal(err)
	}
	b := reviewService(t, ws, "b", "wake-b", nil)
	if _, err := b.Once(); err != nil {
		t.Fatal(err)
	}
	if cur, _ := LoadCursor(b.cursorPath()); cur != ev.EventID {
		t.Fatalf("cursor=%d", cur)
	}
	if _, err := os.Stat(filepath.Join(ws, "wake-b")); !os.IsNotExist(err) {
		t.Fatal("peer redispatched")
	}
}

func TestReviewMalformedLegacyQuarantinedBeforeNewWake(t *testing.T) {
	ws := t.TempDir()
	s := reviewService(t, ws, "a", "wake", nil)
	ev := reviewEvent(t, s)
	if err := os.WriteFile(filepath.Join(ws, "wake"), []byte("{truncated"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Once(); err != nil {
		t.Fatal(err)
	}
	if cur, _ := LoadCursor(s.cursorPath()); cur != ev.EventID {
		t.Fatalf("cursor=%d", cur)
	}
	paths, _ := filepath.Glob(filepath.Join(ws, "wake.invalid-*"))
	if len(paths) != 1 {
		t.Fatalf("quarantine=%v", paths)
	}
	body, _ := os.ReadFile(paths[0])
	if string(body) != "{truncated" {
		t.Fatal("lost original bytes")
	}
}
