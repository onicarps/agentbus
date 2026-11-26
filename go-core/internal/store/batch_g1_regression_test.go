package store

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestLazyRowCopiesArgumentsAndScansOnce(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	args := []any{int64(7)}
	row := s.DB().QueryRow("SELECT ?", args...)
	args[0] = int64(9)
	var n int
	if err := row.Scan(&n); err != nil || n != 7 {
		t.Fatalf("scan %d: %v", n, err)
	}
	if err := row.Scan(&n); err == nil {
		t.Fatal("second scan succeeded")
	}
}

func TestLazyRowCopiesByteArguments(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, named := range []bool{false, true} {
		for _, original := range [][]byte{nil, {}, {1, 2}} {
			var arg any = original
			query := "SELECT ?"
			if named {
				arg = sql.Named("v", original)
				query = "SELECT :v"
			}
			row := s.DB().QueryRow(query, arg)
			if len(original) > 0 {
				original[0] = 9
			}
			var got any
			if err := row.Scan(&got); err != nil {
				t.Fatal(err)
			}
			if original == nil {
				if got != nil {
					t.Fatalf("nil became %#v", got)
				}
				continue
			}
			b, ok := got.([]byte)
			if !ok || !bytes.Equal(b, append([]byte{}, func() []byte {
				if len(original) > 0 {
					return []byte{1, 2}
				}
				return nil
			}()...)) {
				t.Fatalf("got %#v", got)
			}
		}
	}
}

func TestRejectSymlinkDatabase(t *testing.T) {
	dir := t.TempDir()
	state := filepath.Join(dir, ".agentbus")
	if err := os.MkdirAll(state, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "target"), filepath.Join(state, "events.db")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	s, err := Open(dir)
	if err == nil {
		s.Close()
		t.Fatal("opened symlink database")
	}
}

func TestManagedCaptureGuardRepairsBeforeNextTransaction(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.DB().Exec(`CREATE TABLE inbox_capture_meta (id INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec(`PRAGMA synchronous=OFF`); err != nil {
		t.Fatal(err)
	}
	tx, err := s.DB().Begin()
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.RequireDurableCapture(); !errors.Is(err, errCaptureRequiresDurableJournal) {
		t.Fatalf("guard: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	tx, err = s.DB().Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := tx.RequireDurableCapture(); err != nil {
		t.Fatalf("guard after repair: %v", err)
	}
}

type batchG1PrepareDriver struct {
	base driver.Driver
	skip bool
}
type batchG1PrepareConn struct{ driver.Conn }
type batchG1SkipQueryConn struct{ driver.Conn }

func (d batchG1PrepareDriver) Open(name string) (driver.Conn, error) {
	c, err := d.base.Open(name)
	if err != nil {
		return nil, err
	}
	if d.skip {
		return batchG1SkipQueryConn{c}, nil
	}
	return batchG1PrepareConn{c}, nil
}
func (c batchG1SkipQueryConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return nil, driver.ErrSkip
}
func TestJournalInitializerFallsBackToPrepare(t *testing.T) {
	base, err := registeredSQLiteDriver()
	if err != nil {
		t.Fatal(err)
	}
	for _, skip := range []bool{false, true} {
		t.Run(fmt.Sprint(skip), func(t *testing.T) {
			dir := t.TempDir()
			tracker := newConnTracker()
			connector, err := newTrackingConnector(batchG1PrepareDriver{base: base, skip: skip}, eventStoreDSN(filepath.Join(dir, "events.db")), tracker)
			if err != nil {
				t.Fatal(err)
			}
			connector.enableJournalInit("WAL", dir)
			conn, err := connector.Connect(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			probe, err := sql.Open("sqlite", filepath.Join(dir, "events.db"))
			if err != nil {
				t.Fatal(err)
			}
			var mode string
			err = probe.QueryRow("PRAGMA journal_mode").Scan(&mode)
			_ = probe.Close()
			if err != nil || mode != "wal" {
				t.Fatalf("journal mode = %q: %v", mode, err)
			}
			if err := conn.Close(); err != nil {
				t.Fatal(err)
			}
			tracker.closeAndWait()
		})
	}
}
