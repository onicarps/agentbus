package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"reflect"
	"testing"
)

type journalCloseRows struct {
	columns  []string
	nextErr  error
	closeErr error
	closes   int
}

func (r *journalCloseRows) Columns() []string { return r.columns }
func (r *journalCloseRows) Close() error      { r.closes++; return r.closeErr }
func (r *journalCloseRows) Next(v []driver.Value) error {
	if r.nextErr != nil {
		return r.nextErr
	}
	for i := range v {
		v[i] = "wal"
	}
	return nil
}

type journalCloseConn struct {
	*event64323MinimalConn
	rows *journalCloseRows
}

func (c *journalCloseConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return c.rows, nil
}

type journalCloseDriver struct{ conn driver.Conn }

func (d journalCloseDriver) Open(string) (driver.Conn, error) { return d.conn, nil }

type journalPreparedConn struct {
	*event64323MinimalConn
	rows *journalCloseRows
}

func (c *journalPreparedConn) Prepare(string) (driver.Stmt, error) {
	return &journalCloseStmt{rows: c.rows}, nil
}

type journalCloseStmt struct{ rows *journalCloseRows }

func (*journalCloseStmt) Close() error                                { return nil }
func (*journalCloseStmt) NumInput() int                               { return 0 }
func (*journalCloseStmt) Exec([]driver.Value) (driver.Result, error)  { return nil, driver.ErrSkip }
func (s *journalCloseStmt) Query([]driver.Value) (driver.Rows, error) { return s.rows, nil }

func TestJournalInitializationClosesRowsOnceAndPropagatesError(t *testing.T) {
	closeErr := errors.New("journal close failure")
	nextErr := errors.New("journal next failure")
	for _, tc := range []struct {
		name     string
		columns  []string
		nextErr  error
		closeErr error
		wantErr  error
	}{
		{"success", []string{"mode"}, nil, nil, nil},
		{"close", []string{"mode"}, nil, closeErr, closeErr},
		{"next", []string{"mode"}, nextErr, closeErr, nextErr},
		{"eof", []string{"mode"}, io.EOF, nil, io.EOF},
		{"columns", []string{"mode", "extra"}, nil, closeErr, closeErr},
	} {
		for _, prepared := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/prepared=%v", tc.name, prepared), func(t *testing.T) {
				rows := &journalCloseRows{columns: tc.columns, nextErr: tc.nextErr, closeErr: tc.closeErr}
				d := &event64323MinimalDriver{}
				minimal := &event64323MinimalConn{d: d}
				var dc driver.Conn = &journalCloseConn{minimal, rows}
				if prepared {
					dc = &journalPreparedConn{minimal, rows}
				}
				tracker := newConnTracker()
				c, err := newTrackingConnector(journalCloseDriver{dc}, "", tracker)
				if err != nil {
					t.Fatal(err)
				}
				c.enableJournalInit("WAL", t.TempDir())
				conn, err := c.Connect(context.Background())
				if conn != nil {
					defer conn.Close()
				}
				if tc.wantErr == nil && err != nil || tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
					t.Fatalf("initialization = %v, want %v", err, tc.wantErr)
				}
				if rows.closes != 1 {
					t.Fatalf("Rows.Close called %d times, want 1", rows.closes)
				}
				if tc.wantErr != nil {
					if conn != nil {
						t.Fatal("failed initialization admitted connection")
					}
					if open, _ := tracker.event64323State(); open != 0 {
						t.Fatalf("failed initialization retained %d physical connections", open)
					}
					if got := d.log(); !reflect.DeepEqual(got, []string{"close"}) {
						t.Fatalf("failed initialization cleanup = %v", got)
					}
				}
			})
		}
	}
}
