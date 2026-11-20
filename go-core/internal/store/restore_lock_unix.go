//go:build !windows

package store

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

func acquireRestoreLock(dir string) (*os.File, error) {
	return acquireRestoreLockSync(dir, syncRestoreDirectory)
}

func syncRestoreDirectory(dir string) error {
	directory, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func acquireRestoreLockSync(dir string, syncDirectory func(string) error) (*os.File, error) {
	fd, err := syscall.Open(filepath.Join(dir, "restore.lock"), syscall.O_RDWR|syscall.O_CREAT|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0600)
	if err != nil {
		return nil, fmt.Errorf("open restore lock: %w", err)
	}
	file := os.NewFile(uintptr(fd), "restore.lock")
	if err := syscall.Flock(fd, syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("database locked by restore: %w", err)
	}
	if err := checkRestoreState(dir); err != nil {
		_ = file.Close()
		return nil, err
	}
	// Journal absence can be visible after a failed restore-completion sync.
	// Make it durable under the lifetime lock before admitting SQLite writers.
	if err := syncDirectory(dir); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("sync restore completion: %w", err)
	}
	return file, nil
}
