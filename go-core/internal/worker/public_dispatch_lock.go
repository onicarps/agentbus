package worker

import (
	"fmt"
	"os"
	"path/filepath"
)

// Lock files are permanent: removing one while another caller waits would split
// the lock domain. The OS releases the lock if the process exits.
var publicDispatchLockAttempt func()

func lockPublicDispatch(workspace, owner string, eventID int64) (func(), error) {
	path := wakeProgressPath(workspace, owner, eventID) + ".lock"
	return lockDispatchPath(path, publicDispatchLockAttempt)
}

func lockDispatchPath(path string, attempting func()) (func(), error) {
	if err := ensureWakeDir(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if attempting != nil {
		attempting()
	}
	if err := lockDispatchFile(f); err != nil {
		f.Close()
		return nil, fmt.Errorf("lock dispatch: %w", err)
	}
	return func() { unlockDispatchFile(f); f.Close() }, nil
}
