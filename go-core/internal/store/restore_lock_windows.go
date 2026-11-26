//go:build windows

package store

import (
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/windows"
)

func acquireRestoreLock(dir string) (*os.File, error) {
	file, err := os.OpenFile(filepath.Join(dir, "restore.lock"), os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, fmt.Errorf("open restore lock: %w", err)
	}
	var overlap windows.Overlapped
	if err := windows.LockFileEx(windows.Handle(file.Fd()), windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &overlap); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("database locked by restore: %w", err)
	}
	if err := checkRestoreState(dir); err != nil {
		_ = file.Close()
		return nil, err
	}
	// Flush the lock handle; paired restore itself remains unsupported on
	// Windows (task_backup.py returns ENOTSUP for that operation).
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("flush restore lock: %w", err)
	}
	return file, nil
}
