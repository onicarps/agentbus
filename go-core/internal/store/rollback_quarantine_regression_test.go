package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Unlike ErrBadConn fixtures, this skips the real rollback and proves that
// SQLite still has a transaction open when the ordinary error is returned.
type openRollbackDriver struct {
	base      driver.Driver
	armed     atomic.Bool
	leftOpen  atomic.Bool
	discarded atomic.Bool
	failure   error
}

type openRollbackConn struct {
	event64323FullConn
	owner  *openRollbackDriver
	failed bool
}

func (d *openRollbackDriver) Open(name string) (driver.Conn, error) {
	c, err := d.base.Open(name)
	if err != nil {
		return nil, err
	}
	return &openRollbackConn{event64323FullConn: c.(event64323FullConn), owner: d}, nil
}

func (c *openRollbackConn) failRollback() error {
	_, err := c.event64323FullConn.ExecContext(context.Background(), "BEGIN IMMEDIATE", nil)
	c.owner.leftOpen.Store(err != nil && strings.Contains(err.Error(), "within a transaction"))
	c.failed = true
	return c.owner.failure
}

func (c *openRollbackConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	if q == "ROLLBACK" && c.owner.armed.CompareAndSwap(true, false) {
		return nil, c.failRollback()
	}
	return c.event64323FullConn.ExecContext(ctx, q, args)
}

func (c *openRollbackConn) Close() error {
	err := c.event64323FullConn.Close()
	if c.failed {
		c.owner.discarded.Store(true)
	}
	return err
}

type openRollbackTx struct {
	driver.Tx
	conn *openRollbackConn
}

func (c *openRollbackConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.event64323FullConn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &openRollbackTx{Tx: tx, conn: c}, nil
}

func (tx *openRollbackTx) Rollback() error {
	if tx.conn.owner.armed.CompareAndSwap(true, false) {
		return tx.conn.failRollback()
	}
	return tx.Tx.Rollback()
}

func TestOrdinaryRollbackFailureDiscardsOpenTransaction(t *testing.T) {
	for _, cancelFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%v", cancelFirst), func(t *testing.T) {
			base, err := registeredSQLiteDriver()
			if err != nil {
				t.Fatal(err)
			}
			d := &openRollbackDriver{base: base, failure: errors.New("ordinary rollback failure")}
			s, err := openWithDriver(t.TempDir(), d)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if _, err := s.DB().Exec("CREATE TABLE rollback_probe(n INTEGER)"); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			tx, err := s.DB().BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if _, err := tx.Exec("INSERT INTO rollback_probe VALUES(1)"); err != nil {
				t.Fatal(err)
			}
			d.armed.Store(true)
			if cancelFirst {
				cancel()
				select {
				case <-tx.ended.done:
				case <-time.After(5 * time.Second):
					t.Fatal("cancellation did not finish driver rollback")
				}
			}
			err = tx.Rollback()
			if !cancelFirst && !errors.Is(err, d.failure) {
				t.Fatalf("rollback = %v", err)
			}
			if !d.leftOpen.Load() {
				t.Fatal("fault did not leave a real transaction open")
			}
			event64323Eventually(t, 5*time.Second, "unfinished physical connection discard", d.discarded.Load)
			if _, err := s.DB().Exec("INSERT INTO rollback_probe VALUES(2)"); err != nil {
				t.Fatal(err)
			}
			var count, n int
			if err := s.DB().QueryRow("SELECT count(*), max(n) FROM rollback_probe").Scan(&count, &n); err != nil || count != 1 || n != 2 {
				t.Fatalf("replacement inherited transaction: count=%d n=%d err=%v", count, n, err)
			}
		})
	}
}

func TestCaptureRejectionRollbackFailureDiscardsAndRecovers(t *testing.T) {
	for _, mode := range []string{"MEMORY", "OFF"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("AGENTBUS_SQLITE_JOURNAL", mode)
			base, err := registeredSQLiteDriver()
			if err != nil {
				t.Fatal(err)
			}
			d := &openRollbackDriver{base: base, failure: errors.New("ordinary raw rollback failure")}
			s, err := openWithDriver(t.TempDir(), d)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			installer, err := sql.Open("sqlite", s.dbPath)
			if err != nil {
				t.Fatal(err)
			}
			defer installer.Close()
			if _, err := installer.Exec("PRAGMA journal_mode=DELETE; CREATE TABLE inbox_capture_meta(version INTEGER)"); err != nil {
				t.Fatal(err)
			}
			d.armed.Store(true)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, _, err := s.Publish(ctx, PublishRequest{Topic: "rejected", ProducerID: "test", Payload: map[string]any{}}); !errors.Is(err, errCaptureRequiresDurableJournal) {
				t.Fatalf("rejection = %v", err)
			}
			if !d.leftOpen.Load() {
				t.Fatal("fault did not leave BEGIN IMMEDIATE open")
			}
			if !d.discarded.Load() {
				t.Fatal("rejected transaction returned to pool")
			}
			if !s.captureRecoveryNeeded.Load() {
				t.Fatal("recovery intent lost")
			}
			var count int
			if err := s.DB().QueryRow("SELECT count(*) FROM events").Scan(&count); err != nil || count != 0 {
				t.Fatalf("rejected publish replayed: %d %v", count, err)
			}
			if _, _, err := s.Publish(ctx, PublishRequest{Topic: "safe", ProducerID: "test", Payload: map[string]any{}}); err != nil {
				t.Fatal(err)
			}
			var topic string
			if err := s.DB().QueryRow("SELECT count(*), max(topic) FROM events").Scan(&count, &topic); err != nil || count != 1 || topic != "safe" {
				t.Fatalf("recovery: %d %q %v", count, topic, err)
			}
			if s.captureRecoveryNeeded.Load() {
				t.Fatal("successful recovery retained repair flag")
			}
		})
	}
}
