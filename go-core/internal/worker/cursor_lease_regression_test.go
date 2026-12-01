package worker

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestAgedProgressResumesWithoutRepeatingExec(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX exec fixture")
	}
	ws := t.TempDir()
	s := reviewService(t, ws, "a", "wake", []OnTaskAction{
		{Exec: &ExecAction{Command: []string{"/bin/sh", "-c", "echo run >> effects"}}},
		{Write: &WriteAction{Path: "wake"}},
	})
	ev := reviewEvent(t, s)
	if err := os.Mkdir(filepath.Join(ws, "wake"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Once(); err == nil {
		t.Fatal("expected write obstruction")
	}
	s.cfg.Dispatch.MaxEventAge = "1ns"
	if _, err := s.Once(); err == nil {
		t.Fatal("aged unfinished dispatch must hold cursor")
	}
	if cur, err := LoadCursor(s.cursorPath()); err != nil || cur != 0 {
		t.Fatalf("cursor=%d err=%v", cur, err)
	}
	if err := os.Remove(filepath.Join(ws, "wake")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Once(); err != nil {
		t.Fatal(err)
	}
	if cur, err := LoadCursor(s.cursorPath()); err != nil || cur != ev.EventID {
		t.Fatalf("cursor=%d err=%v", cur, err)
	}
	if body, err := os.ReadFile(filepath.Join(ws, "effects")); err != nil || string(body) != "run\n" {
		t.Fatalf("effects=%q err=%v", body, err)
	}
}

func TestAgedProgressConfigurationAndPeerReconciliation(t *testing.T) {
	for _, peer := range []bool{false, true} {
		t.Run(map[bool]string{false: "own", true: "peer"}[peer], func(t *testing.T) {
			ws := t.TempDir()
			a := reviewService(t, ws, "a", "wake", nil)
			a.cfg.OnTask = append([]OnTaskAction{{Exec: &ExecAction{Command: []string{"/nonexistent-agentbus-test-binary"}}}}, a.cfg.OnTask...)
			ev := reviewEvent(t, a)
			if err := os.Mkdir(filepath.Join(ws, "wake"), 0700); err != nil {
				t.Fatal(err)
			}
			if _, err := a.Once(); err == nil {
				t.Fatal("expected initial write failure")
			}
			s := a
			if peer {
				s = reviewService(t, ws, "b", "wake", nil)
				if _, err := a.store.DB().Exec("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'"); err != nil {
					t.Fatal(err)
				}
			}
			s.cfg.OnTask = append(s.cfg.OnTask, OnTaskAction{Write: &WriteAction{Path: "changed"}})
			s.cfg.Dispatch.MaxEventAge = "1ns"
			if _, err := s.Once(); err == nil {
				t.Fatal("aged reconciliation must hold")
			}
			if cur, err := LoadCursor(s.cursorPath()); err != nil || cur != 0 {
				t.Fatalf("cursor=%d err=%v event=%d", cur, err, ev.EventID)
			}
		})
	}
}

func TestAgedNeverDispatchedAndMismatchedProgressAreFilterable(t *testing.T) {
	for _, stale := range []bool{false, true} {
		t.Run(map[bool]string{false: "absent", true: "different-event"}[stale], func(t *testing.T) {
			ws := t.TempDir()
			s := reviewService(t, ws, "a", "wake", nil)
			ev := reviewEvent(t, s)
			if stale {
				other := ev
				other.ProducerID = "different"
				p, err := loadWakeProgress(ws, "a", ev.EventID, other)
				if err != nil {
					t.Fatal(err)
				}
				p.Actions, p.InFlight = "old", "0"
				if err := saveWakeProgress(ws, p); err != nil {
					t.Fatal(err)
				}
			}
			s.cfg.Dispatch.MaxEventAge = "1ns"
			if n, err := s.Once(); err != nil || n != 0 {
				t.Fatalf("matched=%d err=%v", n, err)
			}
			if cur, err := LoadCursor(s.cursorPath()); err != nil || cur != ev.EventID {
				t.Fatalf("cursor=%d err=%v", cur, err)
			}
			if _, err := os.Stat(filepath.Join(ws, "wake")); !os.IsNotExist(err) {
				t.Fatalf("unexpected dispatch: %v", err)
			}
		})
	}
}

func TestRootWorkspaceLeaseReconciliation(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX root fixture")
	}
	ws := t.TempDir()
	s := reviewService(t, ws, "owner", "wake", nil)
	ls := &LeaseStore{db: s.store.DB(), workspace: "/"}
	canonical := ls.resourcePath("topic", 42, "role")
	if _, err := ls.db.Exec(`INSERT INTO leases VALUES(?,?,?,?,?)`, "old", canonical, "owner", "2026-01-01T00:00:00Z", "2099-01-01T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
	if err := ls.migrateLegacyResources(); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(t.TempDir(), "root-alias")
	if err := os.Symlink("/", alias); err != nil {
		t.Fatal(err)
	}
	if _, err := ls.db.Exec(`UPDATE leases SET resource=?`, filepath.Join(alias, ".agentbus", "wake-locks", "topic", "42", "role")); err != nil {
		t.Fatal(err)
	}
	if err := ls.migrateLegacyResources(); err != nil {
		t.Fatal(err)
	}
	var id, owner string
	if err := ls.db.QueryRow(`SELECT lease_id,owner_id FROM leases WHERE resource=?`, canonical).Scan(&id, &owner); err != nil || id != "old" || owner != "owner" {
		t.Fatalf("id=%q owner=%q err=%v", id, owner, err)
	}
}
