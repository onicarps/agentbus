//go:build !windows

package store

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func event64323RestoreLocked(t *testing.T, ws string) bool {
	t.Helper()
	probe, err := os.OpenFile(filepath.Join(ws, ".agentbus", "restore.lock"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	err = syscall.Flock(int(probe.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err == nil {
		_ = syscall.Flock(int(probe.Fd()), syscall.LOCK_UN)
		return false
	}
	if !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatal(err)
	}
	return true
}

func event64323Interrupted(err error) bool {
	return errors.Is(err, context.Canceled) || strings.Contains(strings.ToLower(err.Error()), "interrupt")
}

func event64323LongSQL() []struct {
	name string
	run  func(*Transaction) error
} {
	return []struct {
		name string
		run  func(*Transaction) error
	}{
		{"Exec", func(tx *Transaction) error {
			_, err := tx.Exec(event64323LongStatement)
			return err
		}},
		{"QueryRowScan", func(tx *Transaction) error {
			var n int64
			return tx.QueryRow(event64323LongStatement).Scan(&n)
		}},
	}
}

func TestEvent64323Ordinal008ParentCancellationReachesTransactionSQL(t *testing.T) {
	for _, tc := range event64323LongSQL() {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ws := t.TempDir()
			d := newEvent64323GatedSQLite(t)
			s, err := openWithDriver(ws, d)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				d.stopSQL()
				done := make(chan error, 1)
				go func() { done <- s.Close() }()
				select {
				case err := <-done:
					if err != nil {
						t.Errorf("cleanup Close: %v", err)
					}
				case <-time.After(10 * time.Second):
					t.Error("cleanup Close exceeded deadline")
				}
			}()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			tx, err := s.DB().BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			result := make(chan error, 1)
			go func() { result <- tc.run(tx) }()
			select {
			case <-d.statements:
			case <-time.After(10 * time.Second):
				t.Fatal("long statement never reached the driver")
			}
			time.Sleep(100 * time.Millisecond)
			select {
			case err := <-result:
				t.Fatalf("long statement ended before cancellation: %v", err)
			default:
			}
			canceled := time.Now()
			cancel()
			select {
			case err := <-result:
				if err == nil || !event64323Interrupted(err) {
					t.Fatalf("statement was not interrupted by its managed context: %v", err)
				}
				t.Logf("interrupted %v after cancellation: %v", time.Since(canceled), err)
			case <-time.After(5 * time.Second):
				t.Fatal("parent cancellation did not reach the SQLite statement")
			}
			if err := tx.Commit(); err == nil {
				t.Fatal("canceled transaction committed")
			}
			closeResult := make(chan error, 1)
			go func() { closeResult <- s.Close() }()
			select {
			case err := <-closeResult:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("Close timed out")
			}
			if live := d.live.Load(); live != 0 {
				t.Fatalf("%d physical connections open after Close", live)
			}
		})
	}
}

func TestEvent64323Ordinal008ShutdownCancellationReachesTransactionSQL(t *testing.T) {
	for _, tc := range event64323LongSQL() {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ws := t.TempDir()
			d := newEvent64323GatedSQLite(t)
			s, err := openWithDriver(ws, d)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				d.stopSQL()
				done := make(chan struct{})
				go func() { _ = s.Close(); close(done) }()
				select {
				case <-done:
				case <-time.After(10 * time.Second):
					t.Error("cleanup Close timed out")
				}
			}()
			tx, err := s.DB().Begin()
			if err != nil {
				t.Fatal(err)
			}
			type completion struct {
				err error
				at  time.Time
			}
			result := make(chan completion, 1)
			go func() { err := tc.run(tx); result <- completion{err, time.Now()} }()
			select {
			case <-d.statements:
			case <-time.After(10 * time.Second):
				t.Fatal("long statement never reached the driver")
			}
			start := time.Now()
			closed := make(chan completion, 1)
			go func() { err := s.Close(); closed <- completion{err, time.Now()} }()
			event64323Await(t, s.closed, time.Second, "shutdown start")
		grace:
			for time.Since(start) < 4500*time.Millisecond {
				select {
				case completion := <-result:
					if completion.at.Sub(start) < 4500*time.Millisecond {
						t.Fatalf("statement ended inside drain grace: %v", completion.err)
					}
					result <- completion
					break grace
				case completion := <-closed:
					if completion.at.Sub(start) < 4500*time.Millisecond {
						t.Fatalf("Close returned inside drain grace: %v", completion.err)
					}
					closed <- completion
					break grace
				default:
				}
				if time.Since(start) < 4*time.Second && !event64323RestoreLocked(t, ws) {
					t.Fatal("restore exclusion released while a managed statement was running")
				}
				time.Sleep(250 * time.Millisecond)
			}
			select {
			case completion := <-result:
				err := completion.err
				if err == nil || !event64323Interrupted(err) {
					t.Fatalf("statement was not interrupted by shutdown: %v", err)
				}
				if completion.at.Sub(start) < 4500*time.Millisecond {
					t.Fatalf("statement ended inside drain grace: %v", err)
				}
				t.Logf("interrupted %v after Close began: %v", completion.at.Sub(start), err)
			case <-time.After(8 * time.Second):
				t.Fatal("shutdown cancellation did not reach the SQLite statement")
			}
			select {
			case completion := <-closed:
				if completion.at.Sub(start) < 4500*time.Millisecond {
					t.Fatalf("Close returned inside drain grace: %v", completion.err)
				}
				err := completion.err
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Close did not finish after the statement was interrupted")
			}
			if event64323RestoreLocked(t, ws) {
				t.Fatal("restore exclusion still held after Close")
			}
			if live := d.live.Load(); live != 0 {
				t.Fatalf("%d physical connections open after Close", live)
			}
			if err := tx.Commit(); err == nil {
				t.Fatal("abandoned transaction committed after shutdown")
			}
		})
	}
}

func TestEvent64323Ordinal009CancellationRollbackRetainsBorrowerUntilDriverRollback(t *testing.T) {
	ws := t.TempDir()
	d := newEvent64323GatedSQLite(t)
	s, err := openWithDriver(ws, d)
	if err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	closing := false
	defer func() {
		d.stopSQL()
		if !closing {
			_ = s.Close()
			return
		}
		select {
		case <-closed:
		case <-time.After(10 * time.Second):
			t.Error("shutdown cleanup timed out")
		}
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tx, err := s.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("CREATE TABLE ord9_rolled_back(value INTEGER)"); err != nil {
		t.Fatal(err)
	}
	rollback := d.arm(&d.rollbackGate)
	released := false
	defer func() {
		if !released {
			close(rollback.release)
		}
	}()
	cancel()
	event64323Await(t, rollback.entered, 5*time.Second, "database/sql cancellation rollback in the driver")

	committed := make(chan error, 1)
	rolledBack := make(chan error, 1)
	go func() { committed <- tx.Commit() }()
	go func() { rolledBack <- tx.Rollback() }()
	closing = true
	go func() { closed <- s.Close() }()
	event64323Await(t, s.closed, time.Second, "shutdown start")
	time.Sleep(300 * time.Millisecond)
	select {
	case err := <-committed:
		t.Fatalf("Commit retired the borrower while the driver rollback was still running: %v", err)
	case err := <-rolledBack:
		t.Fatalf("Rollback retired the borrower while the driver rollback was still running: %v", err)
	case err := <-closed:
		closing = false
		t.Fatalf("Close returned while the driver rollback was still running: %v", err)
	default:
	}
	if n := s.event64323Borrowers(); n != 1 {
		t.Fatalf("borrower registrations during driver rollback = %d, want 1", n)
	}
	if !event64323RestoreLocked(t, ws) {
		t.Fatal("restore exclusion released during the driver rollback")
	}

	close(rollback.release)
	released = true
	for name, ch := range map[string]chan error{"Commit": committed, "Rollback": rolledBack} {
		select {
		case err := <-ch:
			if err == nil {
				t.Fatalf("%s of a canceled transaction succeeded", name)
			}
			if !errors.Is(err, sql.ErrTxDone) && !errors.Is(err, context.Canceled) {
				t.Fatalf("%s returned %v", name, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s did not return after the driver rollback finished", name)
		}
	}
	select {
	case err := <-closed:
		closing = false
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not finish after the driver rollback")
	}
	if event64323RestoreLocked(t, ws) {
		t.Fatal("restore exclusion still held after Close")
	}
	if live := d.live.Load(); live != 0 {
		t.Fatalf("%d physical connections open after Close", live)
	}
	reopened, err := Open(ws)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var count int
	if err := reopened.DB().QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE name='ord9_rolled_back'").Scan(&count); err != nil || count != 0 {
		t.Fatalf("canceled transaction was not rolled back: %d %v", count, err)
	}
}

func TestEvent64323Ordinal009PooledTransactionsDoNotAwaitPhysicalClose(t *testing.T) {
	ws := t.TempDir()
	d := newEvent64323GatedSQLite(t)
	s, err := openWithDriver(ws, d)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { d.stopSQL(); _ = s.Close() }()
	if _, err := s.DB().Exec("CREATE TABLE ord9_pooled(value INTEGER)"); err != nil {
		t.Fatal(err)
	}
	opened := d.opened.Load()
	physicalClose := d.arm(&d.closeGate)
	defer func() {
		select {
		case <-physicalClose.release:
		default:
			close(physicalClose.release)
		}
	}()
	bounded := func(what string, fn func() error) error {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- fn() }()
		select {
		case err := <-done:
			return err
		case <-time.After(5 * time.Second):
			t.Fatalf("%s waited on physical connection closure", what)
			return nil
		}
	}
	for i := 0; i < 10; i++ {
		tx, err := s.DB().Begin()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec("INSERT INTO ord9_pooled(value) VALUES (?)", i); err != nil {
			t.Fatal(err)
		}
		if err := bounded("Commit", tx.Commit); err != nil {
			t.Fatal(err)
		}
		tx, err = s.DB().Begin()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec("INSERT INTO ord9_pooled(value) VALUES (-1)"); err != nil {
			t.Fatal(err)
		}
		if err := bounded("Rollback", tx.Rollback); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		tx, err = s.DB().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec("INSERT INTO ord9_pooled(value) VALUES (-2)"); err != nil {
			t.Fatal(err)
		}
		cancel()
		_ = bounded("canceled Rollback", tx.Rollback)
	}
	select {
	case <-physicalClose.entered:
		t.Fatal("a pooled transaction closed its physical connection")
	default:
	}
	if got := d.opened.Load(); got != opened {
		t.Fatalf("pooled transactions opened %d new physical connections", got-opened)
	}
	if live := d.live.Load(); live != 1 {
		t.Fatalf("live physical connections = %d, want the single pooled connection", live)
	}
	if n := s.event64323Borrowers(); n != 0 {
		t.Fatalf("%d borrowers remain after completed transactions", n)
	}
	var count, sum int
	if err := s.DB().QueryRow("SELECT COUNT(*), COALESCE(SUM(value), 0) FROM ord9_pooled").Scan(&count, &sum); err != nil {
		t.Fatal(err)
	}
	if count != 10 || sum != 45 {
		t.Fatalf("committed rows = %d sum %d, want 10 sum 45", count, sum)
	}
	close(physicalClose.release)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if live := d.live.Load(); live != 0 {
		t.Fatalf("%d physical connections open after Close", live)
	}
}

func TestEvent64323Ordinal013DelayedPhysicalCloseHoldsRestoreLockBeyondGrace(t *testing.T) {
	t.Parallel()
	ws := t.TempDir()
	d := newEvent64323GatedSQLite(t)
	s, err := openWithDriver(ws, d)
	if err != nil {
		t.Fatal(err)
	}
	physicalClose := d.arm(&d.closeGate)
	released := false
	defer func() {
		if !released {
			close(physicalClose.release)
		}
	}()
	const callers = 3
	closed := make(chan error, callers)
	start := time.Now()
	for i := 0; i < callers; i++ {
		go func() { closed <- s.Close() }()
	}
	event64323Await(t, physicalClose.entered, 5*time.Second, "physical SQLite Close")
	for time.Since(start) < 5500*time.Millisecond {
		select {
		case err := <-closed:
			t.Fatalf("a Close caller returned before physical closure: %v", err)
		default:
		}
		if !event64323RestoreLocked(t, ws) {
			t.Fatalf("restore exclusion released after %v while a physical connection was closing", time.Since(start))
		}
		time.Sleep(250 * time.Millisecond)
	}
	close(physicalClose.release)
	released = true
	for i := 0; i < callers; i++ {
		select {
		case err := <-closed:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a Close caller hung after physical closure")
		}
	}
	if event64323RestoreLocked(t, ws) {
		t.Fatal("restore exclusion still held after physical closure")
	}
	if live := d.live.Load(); live != 0 {
		t.Fatalf("%d physical connections open after Close", live)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestEvent64323Ordinal013InProgressConnectAndQueuedOpenersCannotEscapeShutdown(t *testing.T) {
	t.Parallel()
	ws := t.TempDir()
	d := newEvent64323GatedSQLite(t)
	s, err := openWithDriver(ws, d)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		d.stopSQL()
		done := make(chan struct{})
		go func() { _ = s.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("cleanup Close timed out")
		}
	})
	tx, err := s.DB().Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	const waiters = 12
	baseWaits := s.db.Stats().WaitCount
	execs := make(chan error, waiters)
	for i := 0; i < waiters; i++ {
		go func() {
			_, err := s.DB().Exec("SELECT 1")
			execs <- err
		}()
	}
	event64323Eventually(t, 5*time.Second, "queued connection requests", func() bool {
		return s.db.Stats().WaitCount-baseWaits >= waiters
	})
	// Raising the pool limit while the held connection is discarded makes
	// database/sql queue one opener request per waiter; the first blocks in
	// the driver and the rest stay buffered when the pool closes.
	s.db.SetMaxOpenConns(waiters + 1)
	connect := d.arm(&d.openGate)
	released := false
	defer func() {
		if !released {
			close(connect.release)
		}
	}()
	d.invalid.Store(true)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	d.invalid.Store(false)
	event64323Await(t, connect.entered, 5*time.Second, "an in-progress physical Connect")

	start := time.Now()
	closed := make(chan error, 2)
	go func() { closed <- s.Close() }()
	go func() { closed <- s.Close() }()
	event64323Eventually(t, 15*time.Second, "the connection pool to close", func() bool {
		_, closing := s.conns.event64323State()
		return closing
	})
	for i := 0; i < waiters; i++ {
		select {
		case err := <-execs:
			if err == nil {
				t.Fatal("queued operation succeeded during shutdown")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("queued operation was not canceled by shutdown")
		}
	}
	time.Sleep(200 * time.Millisecond)
	select {
	case err := <-closed:
		t.Fatalf("Close returned while a physical Connect was in progress: %v", err)
	default:
	}
	if open, _ := s.conns.event64323State(); open != 1 {
		t.Fatalf("tracked physical connections = %d, want the in-progress Connect", open)
	}
	if !event64323RestoreLocked(t, ws) {
		t.Fatal("restore exclusion released while a physical Connect was in progress")
	}
	if elapsed := time.Since(start); elapsed < 5*time.Second {
		t.Fatalf("shutdown skipped the drain grace: %v", elapsed)
	}

	close(connect.release)
	released = true
	for i := 0; i < 2; i++ {
		select {
		case err := <-closed:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("Close hung after physical closure; pool still reports %d open", s.db.Stats().OpenConnections)
		}
	}
	if event64323RestoreLocked(t, ws) {
		t.Fatal("restore exclusion still held after Close")
	}
	if live := d.live.Load(); live != 0 {
		t.Fatalf("%d physical connections open after Close", live)
	}
	t.Logf("database/sql still reports %d open connections after every physical connection closed", s.db.Stats().OpenConnections)
}

func TestEvent64323Ordinal013StartupErrorWaitsForPhysicalClose(t *testing.T) {
	t.Setenv("AGENTBUS_SQLITE_JOURNAL", "BOGUS")
	ws := t.TempDir()
	d := newEvent64323GatedSQLite(t)
	physicalClose := d.arm(&d.closeGate)
	released := false
	defer func() {
		if !released {
			close(physicalClose.release)
		}
	}()
	type openResult struct {
		store *EventStore
		err   error
	}
	opened := make(chan openResult, 1)
	go func() {
		s, err := openWithDriver(ws, d)
		opened <- openResult{s, err}
	}()
	event64323Await(t, physicalClose.entered, 5*time.Second, "startup cleanup physical Close")
	time.Sleep(300 * time.Millisecond)
	select {
	case res := <-opened:
		t.Fatalf("failed Open returned before physical closure: %v", res.err)
	default:
	}
	if !event64323RestoreLocked(t, ws) {
		t.Fatal("failed Open released restore exclusion before physical closure")
	}
	close(physicalClose.release)
	released = true
	select {
	case res := <-opened:
		if res.store != nil {
			t.Error("failed Open returned a store")
			_ = res.store.Close()
		}
		if res.err == nil || !strings.Contains(res.err.Error(), "invalid AGENTBUS_SQLITE_JOURNAL") {
			t.Fatalf("Open error = %v", res.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("failed Open did not return after physical closure")
	}
	if event64323RestoreLocked(t, ws) {
		t.Fatal("failed Open retained restore exclusion")
	}
	if live := d.live.Load(); live != 0 {
		t.Fatalf("%d physical connections open after failed Open", live)
	}
}
