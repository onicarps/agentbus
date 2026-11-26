//go:build !windows

package worker

import (
	"golang.org/x/sys/unix"
	"os"
)

func lockDispatchFile(f *os.File) error { return unix.Flock(int(f.Fd()), unix.LOCK_EX) }
func unlockDispatchFile(f *os.File)     { _ = unix.Flock(int(f.Fd()), unix.LOCK_UN) }
