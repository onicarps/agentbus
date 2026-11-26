//go:build !windows

package store

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

func openInitLock(dir string) (*os.File, error) {
	fd, err := syscall.Open(filepath.Join(dir, "events_init.lock"), syscall.O_RDWR|syscall.O_CREAT|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0600)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), "events_init.lock")
	var stat syscall.Stat_t
	if err = syscall.Fstat(fd, &stat); err != nil {
		_ = f.Close()
		return nil, err
	}
	if stat.Mode&syscall.S_IFMT != syscall.S_IFREG || stat.Nlink != 1 {
		_ = f.Close()
		return nil, fmt.Errorf("event initialization lock must be a regular file without hard links")
	}
	return f, nil
}
func tryInitLock(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
}
func initLockContended(err error) bool { return err == syscall.EAGAIN || err == syscall.EWOULDBLOCK }
func unlockInitLock(f *os.File)        { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN) }
