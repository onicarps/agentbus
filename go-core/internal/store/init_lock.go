package store

import (
	"context"
	"fmt"
	"os"
	"time"
)

var onInitLockContention func()

// acquireInitLock coordinates the journal check and transition with Python.
func acquireInitLock(ctx context.Context, dir string) (func(), error) {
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
	var lastErr error
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			_ = f.Close()
			return nil, err
		}
		if attempt > 0 && time.Until(deadline) <= 0 {
			_ = f.Close()
			return nil, fmt.Errorf("event store initialization lock deadline exceeded: %w", lastErr)
		}
		err = tryInitLock(f)
		if err == nil {
			return func() { unlockInitLock(f); _ = f.Close() }, nil
		}
		if !initLockContended(err) {
			_ = f.Close()
			return nil, err
		}
		lastErr = err
		if onInitLockContention != nil {
			onInitLockContention()
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			_ = f.Close()
			return nil, fmt.Errorf("event store initialization lock deadline exceeded: %w", err)
		}
		if remaining > 2*time.Millisecond {
			remaining /= 2
		}
		if remaining > 10*time.Millisecond {
			remaining = 10 * time.Millisecond
		}
		timer := time.NewTimer(remaining)
		select {
		case <-ctx.Done():
			timer.Stop()
			_ = f.Close()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}
