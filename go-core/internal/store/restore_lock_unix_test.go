//go:build !windows

package store

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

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
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err == nil {
		t.Fatal("exclusive lock succeeded while store was open")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(workspace); err == nil {
		t.Fatal("store opened under exclusive lock")
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	for _, marker := range []string{"restore_journal.json", "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION"} {
		name := filepath.Join(workspace, ".agentbus", marker)
		if err := os.WriteFile(name, []byte("{}"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(workspace); err == nil {
			t.Fatalf("store opened with %s", marker)
		}
		if err := os.Remove(name); err != nil {
			t.Fatal(err)
		}
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("failed open leaked lock: %v", err)
	}
}
