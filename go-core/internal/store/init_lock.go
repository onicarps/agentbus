package store

import (
	"fmt"
	"os"
	"time"
)

// acquireInitLock coordinates the journal check and transition with Python.
func acquireInitLock(dir string) (func(), error) {
	f, err := openInitLock(dir)
	if err != nil {
		return nil, err
	}
	budget := sqliteBusyTimeout()
	if budget <= 0 {
		budget = 5000
		if os.PathSeparator == '\\' {
			budget = 10000
		}
	}
	deadline := time.Now().Add(time.Duration(budget) * time.Millisecond)
	for {
		err = tryInitLock(f)
		if err == nil {
			return func() { unlockInitLock(f); _ = f.Close() }, nil
		}
		if !initLockContended(err) {
			_ = f.Close()
			return nil, err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			_ = f.Close()
			return nil, fmt.Errorf("event store initialization lock deadline exceeded: %w", err)
		}
		if remaining > 10*time.Millisecond {
			remaining = 10 * time.Millisecond
		}
		time.Sleep(remaining)
		if time.Until(deadline) <= 0 {
			_ = f.Close()
			return nil, fmt.Errorf("event store initialization lock deadline exceeded: %w", err)
		}
	}
}
