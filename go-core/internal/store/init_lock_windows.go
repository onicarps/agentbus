//go:build windows

package store

import (
	"fmt"
	"golang.org/x/sys/windows"
	"os"
	"path/filepath"
)

func openInitLock(dir string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, "events_init.lock"), os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &info); err != nil {
		_ = f.Close()
		return nil, err
	}
	if info.FileAttributes&(windows.FILE_ATTRIBUTE_DIRECTORY|windows.FILE_ATTRIBUTE_REPARSE_POINT) != 0 || info.NumberOfLinks != 1 {
		_ = f.Close()
		return nil, fmt.Errorf("event initialization lock must be a regular file without hard links")
	}
	return f, nil
}
func tryInitLock(f *os.File) error {
	var o windows.Overlapped
	return windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &o)
}
func initLockContended(err error) bool { return err == windows.ERROR_LOCK_VIOLATION }
func unlockInitLock(f *os.File) {
	var o windows.Overlapped
	_ = windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, &o)
}
