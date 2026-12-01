package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBusyTimeoutIsInstalledBeforeFirstQuery(t *testing.T) {
	for _, timeout := range []string{"0", "137", "5000"} {
		t.Run(timeout, func(t *testing.T) {
			t.Setenv("AGENTBUS_SQLITE_BUSY_TIMEOUT", timeout)
			db, err := sql.Open("sqlite", eventStoreDSN(filepath.Join(t.TempDir(), "events.db")))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			var actual string
			// No EventStore configureJournal or runtime query has run.
			if err := db.QueryRow("PRAGMA busy_timeout").Scan(&actual); err != nil {
				t.Fatal(err)
			}
			if actual != timeout {
				t.Fatalf("initial busy timeout=%s, want %s", actual, timeout)
			}
		})
	}
}

func TestSynchronousExtraSurvivesPhysicalConnectionReplacement(t *testing.T) {
	db, err := sql.Open("sqlite", eventStoreDSN(filepath.Join(t.TempDir(), "events.db")))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxIdleConns(0)
	for replacement := 0; replacement < 3; replacement++ {
		var level int
		if err := db.QueryRow("PRAGMA synchronous").Scan(&level); err != nil || level != 3 {
			t.Fatalf("connection %d synchronous=%d err=%v", replacement, level, err)
		}
	}
}

func TestJournalModeSurvivesConnectionReplacement(t *testing.T) {
	for _, mode := range []string{"DELETE", "TRUNCATE", "PERSIST", "MEMORY", "OFF", "WAL"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("AGENTBUS_SQLITE_JOURNAL", mode)
			s, err := Open(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			s.db.SetMaxIdleConns(0)
			for i := 0; i < 3; i++ {
				var actual string
				if err := s.db.QueryRow("PRAGMA journal_mode").Scan(&actual); err != nil || !strings.EqualFold(actual, mode) {
					t.Fatalf("connection %d journal=%s want %s: %v", i, actual, mode, err)
				}
			}
			if mode == "MEMORY" || mode == "OFF" {
				if _, err := s.db.Exec("CREATE TABLE inbox_capture_meta (id INTEGER)"); err != nil {
					t.Fatal(err)
				}
				var actual string
				if err := s.db.QueryRow("PRAGMA journal_mode").Scan(&actual); err != nil || strings.EqualFold(actual, "MEMORY") || strings.EqualFold(actual, "OFF") {
					t.Fatalf("capture journal=%s: %v", actual, err)
				}
			}
		})
	}
}

func TestOpenRespectsInitializationLockAndCancellation(t *testing.T) {
	t.Setenv("AGENTBUS_SQLITE_JOURNAL", "OFF")
	t.Setenv("AGENTBUS_SQLITE_BUSY_TIMEOUT", "80")
	ws := t.TempDir()
	initial, err := Open(ws)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Dir(initial.dbPath)
	if err := initial.Close(); err != nil {
		t.Fatal(err)
	}
	unlock, err := acquireInitLock(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := acquireInitLock(ctx, dir); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled lock: %v", err)
	}
	start := time.Now()
	opened, err := Open(ws)
	if err == nil {
		opened.Close()
		t.Fatal("Open succeeded with held initialization lock")
	}
	if !strings.Contains(err.Error(), "initialization lock deadline exceeded") {
		t.Fatalf("unexpected Open failure under held init lock: %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("Open exceeded contention budget: %v", err)
	}
	unlock()
	unlock = nil
	reopened, err := Open(ws)
	if err != nil {
		t.Fatalf("Open failed after releasing init lock: %v", err)
	}
	_ = reopened.Close()
}

func TestInitializationLockRetryAndContext(t *testing.T) {
	t.Setenv("AGENTBUS_SQLITE_BUSY_TIMEOUT", "100")
	dir := t.TempDir()
	unlock, err := acquireInitLock(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if unlock != nil {
			unlock()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = acquireInitLock(ctx, dir)
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 500*time.Millisecond {
		t.Fatalf("cancellation: %v", err)
	}
	t.Setenv("AGENTBUS_SQLITE_BUSY_TIMEOUT", "5000")
	contended := make(chan struct{}, 1)
	ownerReleased := make(chan struct{})
	released := false
	onInitLockContention = func() {
		select {
		case contended <- struct{}{}:
		default:
		}
		<-ownerReleased
	}
	result := make(chan error, 1)
	contenderCtx, cancelContender := context.WithCancel(context.Background())
	joined := false
	defer func() {
		cancelContender()
		if !released {
			close(ownerReleased)
		}
		if !joined {
			select {
			case <-result:
			case <-time.After(5 * time.Second):
				t.Error("init lock contender cleanup timed out")
			}
		}
		onInitLockContention = nil
	}()
	go func() {
		release, err := acquireInitLock(contenderCtx, dir)
		if err == nil {
			release()
		}
		result <- err
	}()
	select {
	case <-contended:
	case <-time.After(time.Second):
		t.Fatal("contender did not observe init lock contention")
	}
	unlock()
	unlock = nil
	close(ownerReleased)
	released = true
	select {
	case err := <-result:
		joined = true
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("lock retry did not complete")
	}
}
