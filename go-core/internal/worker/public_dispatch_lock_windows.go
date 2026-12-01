//go:build windows

package worker

import (
	"golang.org/x/sys/windows"
	"os"
)

func lockDispatchMode(f *os.File, exclusive bool) error {
	var o windows.Overlapped
	var flags uint32
	if exclusive {
		flags = windows.LOCKFILE_EXCLUSIVE_LOCK
	}
	return windows.LockFileEx(windows.Handle(f.Fd()), flags, 0, 1, 0, &o)
}
func unlockDispatchFile(f *os.File) {
	var o windows.Overlapped
	_ = windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, &o)
}
