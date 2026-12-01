//go:build windows

package worker

import (
	"errors"
	"golang.org/x/sys/windows"
	"os"
)

// Lock outside the descriptor bytes: Windows byte-range locks also exclude
// reads from other handles, unlike Unix advisory flock.
func lockMemberFile(f *os.File) error {
	o := windows.Overlapped{Offset: 0x7fffffff}
	return windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK, 0, 1, 0, &o)
}

func registryMemberLive(f *os.File) (bool, error) {
	o := windows.Overlapped{Offset: 0x7fffffff}
	err := windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &o)
	if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	_ = windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, &o)
	return false, nil
}
