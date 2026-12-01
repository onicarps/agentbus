//go:build windows

package store

import (
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/windows"
)

func acquireRestoreLock(dir string) (*os.File, error) {
	path := filepath.Join(dir, "restore.lock")
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, fmt.Errorf("restore lock path: %w", err)
	}
	handle, err := windows.CreateFile(name, windows.GENERIC_READ|windows.GENERIC_WRITE,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE, nil, windows.OPEN_ALWAYS,
		windows.FILE_ATTRIBUTE_NORMAL|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		return nil, fmt.Errorf("open restore lock: %w", err)
	}
	file := os.NewFile(uintptr(handle), path)
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &info); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("inspect restore lock: %w", err)
	}
	if info.FileAttributes&(windows.FILE_ATTRIBUTE_DIRECTORY|windows.FILE_ATTRIBUTE_REPARSE_POINT) != 0 || info.NumberOfLinks != 1 {
		_ = file.Close()
		return nil, fmt.Errorf("restore lock must be a regular file without hard links")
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
