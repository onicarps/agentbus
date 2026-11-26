//go:build !windows

package store

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func TestRestoreCompletionSyncPrecedesWriterAdmission(t *testing.T) {
	dir := t.TempDir()
	expected := errors.New("completion sync unavailable")
	called := false
	lock, err := acquireRestoreLockSync(dir, func(directory string) error {
		called = true
		if directory != dir {
			t.Fatalf("synced %s instead of lock domain %s", directory, dir)
		}
		probe, err := os.OpenFile(filepath.Join(dir, "restore.lock"), os.O_RDWR, 0600)
		if err != nil {
			t.Fatal(err)
		}
		defer probe.Close()
		err = syscall.Flock(int(probe.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			t.Fatal("completion sync ran without shared exclusion")
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			t.Fatalf("unexpected contention error: %v", err)
		}
		return expected
	})
	if !called || lock != nil || !errors.Is(err, expected) {
		t.Fatalf("failed sync admitted a writer: %v, %v, %v", called, lock, err)
	}
	probe, err := os.OpenFile(filepath.Join(dir, "restore.lock"), os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	if err := syscall.Flock(int(probe.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("failed startup leaked its shared lock: %v", err)
	}
	if err := syscall.Flock(int(probe.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	lock, err = acquireRestoreLock(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestRestoreLockLifetimeAndMarkers(t *testing.T) {
	workspace := t.TempDir()
	s, err := Open(workspace)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(workspace, ".agentbus", "restore.lock")
	lock, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatalf("unexpected lock result: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(workspace); err == nil || !strings.Contains(err.Error(), "database locked by restore") {
		t.Fatalf("unexpected restore lock result: %v", err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	for _, marker := range []string{"restore_journal.json", "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION"} {
		name := filepath.Join(workspace, ".agentbus", marker)
		if err := os.WriteFile(name, []byte("{}"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(workspace); err == nil || !strings.Contains(err.Error(), "unresolved restore state") || !strings.Contains(err.Error(), marker) {
			t.Fatalf("unexpected marker result for %s: %v", marker, err)
		}
		if err := os.Remove(name); err != nil {
			t.Fatal(err)
		}
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("failed open leaked lock: %v", err)
	}
}
