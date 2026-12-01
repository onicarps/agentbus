package worker

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"
)

func TestWakeDirectoryBarriersCoverCreatedAncestorsAndRetry(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "new", ".agentbus", "nested", "wake.d")
	wantPrefix := []string{
		filepath.Dir(path),
		filepath.Join(root, "new", ".agentbus"),
		filepath.Join(root, "new"),
		root,
	}
	failure := errors.New("uncertain parent sync")
	var first []string
	err := ensureWakeDirWithSync(path, 0700, func(parent string) error {
		first = append(first, parent)
		if parent == root {
			return failure
		}
		return nil
	})
	if !errors.Is(err, failure) {
		t.Fatalf("required barrier failure lost: calls=%v err=%v", first, err)
	}
	if !reflect.DeepEqual(first, wantPrefix) {
		t.Fatalf("barriers=%v want=%v", first, wantPrefix)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	var retry []string
	if err := ensureWakeDirWithSync(path, 0700, func(parent string) error {
		retry = append(retry, parent)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(retry) < len(wantPrefix) || !reflect.DeepEqual(retry[:len(wantPrefix)], wantPrefix) {
		t.Fatalf("existing .agentbus hid uncertain ancestors: %v", retry)
	}
}

func TestWakeDirectoryRetryCannotWaiveWritableSearchOnlyParent(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("POSIX non-root chmod test")
	}
	parent := filepath.Join(t.TempDir(), "parent")
	path := filepath.Join(parent, "new", ".agentbus", "wake.d")
	failure := errors.New("parent sync failed")
	if err := ensureWakeDirWithSync(path, 0700, func(dir string) error {
		if dir == parent {
			return failure
		}
		return nil
	}); !errors.Is(err, failure) {
		t.Fatalf("initial barrier: %v", err)
	}
	if err := os.Chmod(parent, 0311); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(parent, 0700) })
	if err := ensureWakeDir(path, 0700); !os.IsPermission(err) {
		t.Fatalf("uncertain writable parent barrier waived: %v", err)
	}
}

func TestWakeDirectoryBarrierErrorsAreNotWaived(t *testing.T) {
	for _, name := range []string{"permission", "io"} {
		t.Run(name, func(t *testing.T) {
			failure := error(os.ErrPermission)
			if name == "io" {
				failure = errors.New("sync failed")
			}
			path := filepath.Join(t.TempDir(), "new", ".agentbus", "wake.d")
			if err := ensureWakeDirWithSync(path, 0700, func(string) error { return failure }); !errors.Is(err, failure) {
				t.Fatalf("sync failure waived: %v", err)
			}
		})
	}
}
