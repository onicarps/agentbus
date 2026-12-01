//go:build windows

package store

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/windows"
)

func TestWindowsInitLockPreventsRenameAndAllowsContenders(t *testing.T) {
	dir := t.TempDir()
	first, err := openInitLock(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if err := tryInitLock(first); err != nil {
		t.Fatal(err)
	}
	second, err := openInitLock(dir)
	if err != nil {
		t.Fatalf("read/write sharing rejected contender: %v", err)
	}
	defer second.Close()
	if err := tryInitLock(second); !initLockContended(err) {
		t.Fatalf("contender did not use the same lock: %v", err)
	}
	path := filepath.Join(dir, "events_init.lock")
	moved := path + ".moved"
	if err := os.Rename(path, moved); err == nil {
		t.Fatal("renamed a held initialization lock")
	}
	unlockInitLock(first)
	if err := tryInitLock(second); err != nil {
		t.Fatalf("contender failed after release: %v", err)
	}
	unlockInitLock(second)
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path, moved); err != nil {
		t.Fatalf("closed lock still prevents rename: %v", err)
	}
}

func TestWindowsRestoreLockRejectsAliases(t *testing.T) {
	for _, kind := range []string{"symlink", "hardlink", "directory"} {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			target := filepath.Join(dir, "events.db")
			original := []byte("database header must not be locked or modified")
			if err := os.WriteFile(target, original, 0600); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, "restore.lock")
			switch kind {
			case "symlink":
				if err := os.Symlink(target, path); err != nil {
					if errors.Is(err, windows.ERROR_PRIVILEGE_NOT_HELD) {
						t.Skip("Windows symlink privilege unavailable")
					}
					t.Fatal(err)
				}
			case "hardlink":
				if err := os.Link(target, path); err != nil {
					t.Fatal(err)
				}
			case "directory":
				if err := os.Mkdir(path, 0700); err != nil {
					t.Fatal(err)
				}
			}
			lock, err := acquireRestoreLock(dir)
			if err == nil {
				_ = lock.Close()
				t.Fatal("restore lock accepted " + kind)
			}
			// No leaked no-delete-sharing handle may remain after rejection.
			if err := os.Remove(path); err != nil {
				t.Fatalf("rejected alias handle leaked: %v", err)
			}
			got, err := os.ReadFile(target)
			if err != nil || !bytes.Equal(got, original) {
				t.Fatalf("alias rejection changed database: %q, %v", got, err)
			}
			probe, err := os.OpenFile(target, os.O_RDWR, 0600)
			if err != nil {
				t.Fatal(err)
			}
			defer probe.Close()
			if err := tryInitLock(probe); err != nil {
				t.Fatalf("alias rejection left database byte locked: %v", err)
			}
			unlockInitLock(probe)
		})
	}
}

func TestWindowsRestoreLockSharedHoldersUseSeparateFile(t *testing.T) {
	dir := t.TempDir()
	database := filepath.Join(dir, "events.db")
	if err := os.WriteFile(database, []byte("database"), 0600); err != nil {
		t.Fatal(err)
	}
	first, err := acquireRestoreLock(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := acquireRestoreLock(dir)
	if err != nil {
		t.Fatalf("second shared restore holder: %v", err)
	}
	defer second.Close()
	// Shared restore locks must not lock any bytes in events.db.
	if err := os.WriteFile(database, []byte("updated database"), 0600); err != nil {
		t.Fatalf("restore holder locked database bytes: %v", err)
	}
	probe, err := os.OpenFile(filepath.Join(dir, "restore.lock"), os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	assertContended := func() {
		t.Helper()
		if err := tryInitLock(probe); !initLockContended(err) {
			t.Fatalf("exclusive restore probe = %v, want contention", err)
		}
	}
	assertContended()
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	assertContended()
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	if err := tryInitLock(probe); err != nil {
		t.Fatalf("shared holders leaked their locks: %v", err)
	}
	unlockInitLock(probe)
}
