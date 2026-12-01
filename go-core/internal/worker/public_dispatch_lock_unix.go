//go:build !windows

package worker

import (
	"golang.org/x/sys/unix"
	"os"
)

func lockDispatchMode(f *os.File, exclusive bool) error {
	how := unix.LOCK_SH
	if exclusive {
		how = unix.LOCK_EX
	}
	return unix.Flock(int(f.Fd()), how)
}
func unlockDispatchFile(f *os.File) { _ = unix.Flock(int(f.Fd()), unix.LOCK_UN) }
