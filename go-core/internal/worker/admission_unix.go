//go:build !windows

package worker

import (
	"errors"
	"golang.org/x/sys/unix"
	"os"
)

func lockMemberFile(f *os.File) error { return lockDispatchFile(f) }

func registryMemberLive(f *os.File) (bool, error) {
	err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	unlockDispatchFile(f)
	return false, nil
}
