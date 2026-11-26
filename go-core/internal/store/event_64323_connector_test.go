package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sqlite "modernc.org/sqlite"
)

var (
	event64323HookMu       sync.Mutex
	event64323HookPragmas  = make(map[string][]string)
	event64323MinimalNames atomic.Int64
)

// Registered at init because modernc's hook list is not safe to extend while
// other tests open connections.
var _ = func() bool {
	sqlite.RegisterConnectionHook(func(conn sqlite.ExecQuerierContext, dsn string) error {
		if !strings.Contains(dsn, "event64323-hook") {
			return nil
		}
		observed := []string{}
		for _, pragma := range []string{"busy_timeout", "synchronous"} {
			rows, err := conn.QueryContext(context.Background(), "PRAGMA "+pragma, nil)
			if err != nil {
				return err
			}
			value := make([]driver.Value, 1)
			err = rows.Next(value)
			_ = rows.Close()
			if err != nil {
				return err
			}
			observed = append(observed, fmt.Sprintf("%s=%v", pragma, value[0]))
		}
		event64323HookMu.Lock()
		event64323HookPragmas[dsn] = append(event64323HookPragmas[dsn], strings.Join(observed, ","))
		event64323HookMu.Unlock()
		return nil
	})
	return true
}()

func TestEvent64323Ordinal013ConnectorPreservesInstalledSQLiteCapabilities(t *testing.T) {
	ws := filepath.Join(t.TempDir(), "event64323-hook")
	s, err := Open(ws)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	event64323HookMu.Lock()
	var hooked []string
	hooked = append(hooked, event64323HookPragmas[eventStoreDSN(s.dbPath)]...)
	event64323HookMu.Unlock()
	want := fmt.Sprintf("busy_timeout=%d,synchronous=3", sqliteBusyTimeout())
	if len(hooked) == 0 || hooked[0] != want {
		t.Fatalf("registered connection hook observed %v, want DSN pragmas %q at connection creation", hooked, want)
	}
	ctx := context.Background()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = conn.Raw(func(dc any) error {
		if _, ok := dc.(resettingValidatingConnBoth); !ok {
			return fmt.Errorf("installed SQLite connection wrapped as %T", dc)
		}
		checks := map[string]bool{}
		_, checks["ConnBeginTx"] = dc.(driver.ConnBeginTx)
		_, checks["ConnPrepareContext"] = dc.(driver.ConnPrepareContext)
		_, checks["ExecerContext"] = dc.(driver.ExecerContext)
		_, checks["QueryerContext"] = dc.(driver.QueryerContext)
		_, checks["Pinger"] = dc.(driver.Pinger)
		_, checks["SessionResetter"] = dc.(driver.SessionResetter)
		_, checks["Validator"] = dc.(driver.Validator)
		for name, ok := range checks {
			if !ok {
				return fmt.Errorf("tracked SQLite connection lost %s", name)
			}
		}
		if !dc.(driver.Validator).IsValid() {
			return errors.New("tracked SQLite connection reported invalid")
		}
		return dc.(driver.Pinger).Ping(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if open, closing := s.conns.event64323State(); open != 0 || !closing {
		t.Fatalf("tracker after Close: open=%d closing=%v", open, closing)
	}
}

type event64323MinimalDriver struct {
	variant string
	openErr error
	mu      sync.Mutex
	events  []string
}

func (d *event64323MinimalDriver) record(event string) {
	d.mu.Lock()
	d.events = append(d.events, event)
	d.mu.Unlock()
}

func (d *event64323MinimalDriver) log() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.events...)
}

func (d *event64323MinimalDriver) Open(string) (driver.Conn, error) {
	if d.openErr != nil {
		return nil, d.openErr
	}
	d.record("open")
	c := &event64323MinimalConn{d: d}
	switch d.variant {
	case "execer":
		return &event64323ExecerConn{c}, nil
	case "resetter":
		return &event64323ResetterConn{c}, nil
	case "validator":
		return &event64323ValidatorConn{c}, nil
	case "both":
		return &event64323BothConn{c}, nil
	}
	return c, nil
}

type event64323MinimalConn struct{ d *event64323MinimalDriver }

func (c *event64323MinimalConn) Prepare(query string) (driver.Stmt, error) {
	c.d.record("prepare " + query)
	return &event64323MinimalStmt{d: c.d}, nil
}

func (c *event64323MinimalConn) Close() error {
	c.d.record("close")
	return nil
}

func (c *event64323MinimalConn) Begin() (driver.Tx, error) {
	c.d.record("begin")
	return event64323MinimalTx{d: c.d}, nil
}

type event64323ExecerConn struct{ *event64323MinimalConn }

func (c *event64323ExecerConn) Exec(query string, args []driver.Value) (driver.Result, error) {
	c.d.record(fmt.Sprintf("execer %s %v", query, args))
	return driver.RowsAffected(2), nil
}

type event64323ResetterConn struct{ *event64323MinimalConn }

func (c *event64323ResetterConn) ResetSession(context.Context) error {
	c.d.record("reset")
	return nil
}

type event64323ValidatorConn struct{ *event64323MinimalConn }

func (c *event64323ValidatorConn) IsValid() bool {
	c.d.record("valid")
	return true
}

type event64323BothConn struct{ *event64323MinimalConn }

func (c *event64323BothConn) ResetSession(context.Context) error {
	c.d.record("reset")
	return nil
}

func (c *event64323BothConn) IsValid() bool {
	c.d.record("valid")
	return true
}

type event64323MinimalStmt struct{ d *event64323MinimalDriver }

func (s *event64323MinimalStmt) Close() error  { return nil }
func (s *event64323MinimalStmt) NumInput() int { return -1 }
func (s *event64323MinimalStmt) Exec(args []driver.Value) (driver.Result, error) {
	s.d.record(fmt.Sprintf("stmt exec %v", args))
	return driver.RowsAffected(1), nil
}
func (s *event64323MinimalStmt) Query([]driver.Value) (driver.Rows, error) {
	return nil, errors.New("minimal driver has no rows")
}

type event64323MinimalTx struct{ d *event64323MinimalDriver }

func (t event64323MinimalTx) Commit() error {
	t.d.record("commit")
	return nil
}

func (t event64323MinimalTx) Rollback() error {
	t.d.record("rollback")
	return nil
}

func event64323DatabaseSQLObservations(t *testing.T, db *sql.DB, d *event64323MinimalDriver) []string {
	t.Helper()
	ctx := context.Background()
	var out []string
	note := func(op string, err error) {
		if err != nil {
			out = append(out, op+": "+err.Error())
		} else {
			out = append(out, op+": ok")
		}
	}
	res, err := db.Exec("UPDATE t SET v = ?", 7)
	note("exec", err)
	if err == nil {
		n, _ := res.RowsAffected()
		out = append(out, fmt.Sprintf("rows %d", n))
	}
	_, err = db.Exec("UPDATE t SET v = :v", sql.Named("v", 1))
	note("named exec", err)
	_, err = db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	note("read-only begin", err)
	_, err = db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	note("serializable begin", err)
	tx, err := db.BeginTx(ctx, nil)
	note("begin", err)
	if err == nil {
		note("commit", tx.Commit())
	}
	note("ping", db.PingContext(ctx))
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Raw(func(dc any) error {
		_, resets := dc.(driver.SessionResetter)
		_, validates := dc.(driver.Validator)
		out = append(out, fmt.Sprintf("resetter=%v validator=%v", resets, validates))
		return nil
	})
	_ = conn.Close()
	note("close", db.Close())
	return append(out, d.log()...)
}

func TestEvent64323Ordinal013ConnectorFallbackMatchesDatabaseSQL(t *testing.T) {
	for _, variant := range []string{"minimal", "execer", "resetter", "validator", "both"} {
		t.Run(variant, func(t *testing.T) {
			plainDriver := &event64323MinimalDriver{variant: variant}
			name := fmt.Sprintf("event64323-minimal-%d", event64323MinimalNames.Add(1))
			sql.Register(name, plainDriver)
			plain, err := sql.Open(name, "dummy_dsn")
			if err != nil {
				t.Fatal(err)
			}
			want := event64323DatabaseSQLObservations(t, plain, plainDriver)
			fallback := "prepare UPDATE t SET v = ?"
			if variant == "execer" {
				fallback = "execer UPDATE t SET v = ? [7]"
			}
			if !strings.Contains(strings.Join(want, "\n"), fallback) {
				t.Fatalf("database/sql did not take the %q fallback: %q", fallback, want)
			}

			trackedDriver := &event64323MinimalDriver{variant: variant}
			conns := newConnTracker()
			connector, err := newTrackingConnector(trackedDriver, "dummy_dsn", conns)
			if err != nil {
				t.Fatal(err)
			}
			got := event64323DatabaseSQLObservations(t, sql.OpenDB(connector), trackedDriver)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("tracked connector diverged from database/sql\n got: %q\nwant: %q", got, want)
			}
			if open, _ := conns.event64323State(); open != 0 {
				t.Fatalf("tracked connections after close = %d", open)
			}
		})
	}
}

func TestEvent64323Ordinal013TrackerCountsPhysicalConnectionsOnce(t *testing.T) {
	ctx := context.Background()
	failing := &event64323MinimalDriver{openErr: errors.New("dummy open failure")}
	conns := newConnTracker()
	connector, err := newTrackingConnector(failing, "dummy_dsn", conns)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := connector.Connect(ctx); err == nil {
		t.Fatal("failed driver Open produced a connection")
	}
	if open, _ := conns.event64323State(); open != 0 {
		t.Fatalf("failed Connect left %d tracked connections", open)
	}

	d := &event64323MinimalDriver{}
	connector, err = newTrackingConnector(d, "dummy_dsn", conns)
	if err != nil {
		t.Fatal(err)
	}
	first, err := connector.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	second, err := connector.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = first.Close()
	_ = first.Close()
	if open, _ := conns.event64323State(); open != 1 {
		t.Fatalf("repeated Close of one connection left %d tracked, want 1", open)
	}
	waited := make(chan struct{})
	t.Cleanup(func() {
		_ = second.Close()
		select {
		case <-waited:
		case <-time.After(5 * time.Second):
			t.Error("cleanup shutdown wait timed out")
		}
	})
	go func() {
		conns.closeAndWait()
		close(waited)
	}()
	event64323Eventually(t, 5*time.Second, "shutdown to begin", func() bool {
		_, closing := conns.event64323State()
		return closing
	})
	if _, err := connector.Connect(ctx); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("Connect during shutdown = %v, want ErrStoreClosed", err)
	}
	select {
	case <-waited:
		t.Fatal("shutdown finished while a physical connection was open")
	case <-time.After(100 * time.Millisecond):
	}
	_ = second.Close()
	event64323Await(t, waited, 5*time.Second, "shutdown after the last physical Close")
	opens := 0
	for _, event := range d.log() {
		if event == "open" {
			opens++
		}
	}
	if opens != 2 {
		t.Fatalf("driver Open called %d times, want 2 (rejected Connect must not open)", opens)
	}
}

type prepareOnlyValue struct{ value string }
type prepareOnlyDriver struct{}
type prepareOnlyConn struct{}
type prepareOnlyStmt struct{}
type prepareOnlyRows struct{}

func (prepareOnlyDriver) Open(string) (driver.Conn, error)  { return prepareOnlyConn{}, nil }
func (prepareOnlyConn) Prepare(string) (driver.Stmt, error) { return prepareOnlyStmt{}, nil }
func (prepareOnlyConn) Close() error                        { return nil }
func (prepareOnlyConn) Begin() (driver.Tx, error)           { return nil, errors.New("unused") }
func (prepareOnlyStmt) Close() error                        { return nil }
func (prepareOnlyStmt) NumInput() int                       { return 1 }
func (prepareOnlyStmt) CheckNamedValue(nv *driver.NamedValue) error {
	if v, ok := nv.Value.(prepareOnlyValue); ok {
		nv.Value = v.value
		return nil
	}
	return driver.ErrSkip
}
func (prepareOnlyStmt) Exec(args []driver.Value) (driver.Result, error) {
	if len(args) != 1 || args[0] != "accepted" {
		return nil, fmt.Errorf("bad args: %v", args)
	}
	return driver.RowsAffected(1), nil
}
func (prepareOnlyStmt) Query(args []driver.Value) (driver.Rows, error) {
	if _, err := (prepareOnlyStmt{}).Exec(args); err != nil {
		return nil, err
	}
	return prepareOnlyRows{}, nil
}
func (prepareOnlyRows) Columns() []string         { return []string{"value"} }
func (prepareOnlyRows) Close() error              { return nil }
func (prepareOnlyRows) Next([]driver.Value) error { return io.EOF }

func TestPrepareOnlyDriverUsesStatementNamedValueChecker(t *testing.T) {
	tracker := newConnTracker()
	connector, err := newTrackingConnector(prepareOnlyDriver{}, "", tracker)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	defer func() { _ = db.Close(); tracker.closeAndWait() }()
	if _, err := db.Exec("test", prepareOnlyValue{"accepted"}); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query("test", prepareOnlyValue{"accepted"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
}

type badRollbackDriver struct {
	base      driver.Driver
	rollbacks atomic.Int64
	closes    atomic.Int64
}
type badRollbackConn struct {
	event64323FullConn
	owner *badRollbackDriver
}
type badRollbackTx struct {
	driver.Tx
	owner *badRollbackDriver
}

func (d *badRollbackDriver) Open(name string) (driver.Conn, error) {
	c, err := d.base.Open(name)
	if err != nil {
		return nil, err
	}
	return &badRollbackConn{event64323FullConn: c.(event64323FullConn), owner: d}, nil
}
func (c *badRollbackConn) Close() error {
	c.owner.closes.Add(1)
	return c.event64323FullConn.Close()
}
func (c *badRollbackConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.event64323FullConn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &badRollbackTx{Tx: tx, owner: c.owner}, nil
}
func (t *badRollbackTx) Rollback() error {
	t.owner.rollbacks.Add(1)
	_ = t.Tx.Rollback()
	return driver.ErrBadConn
}

func TestBadRollbackDiscardsConnectionFromPool(t *testing.T) {
	t.Parallel()
	base, err := registeredSQLiteDriver()
	if err != nil {
		t.Fatal(err)
	}
	for _, cancelFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%v", cancelFirst), func(t *testing.T) {
			t.Parallel()
			drv := &badRollbackDriver{base: base}
			s, err := openWithDriver(t.TempDir(), drv)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if cancelFirst {
				ctx, cancel := context.WithCancel(context.Background())
				tx, err := s.DB().BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				cancel()
				_ = tx.Rollback()
			} else {
				tx, err := s.DB().Begin()
				if err != nil {
					t.Fatal(err)
				}
				err = tx.Rollback()
				if !errors.Is(err, driver.ErrBadConn) {
					t.Fatalf("got %v, want ErrBadConn", err)
				}
			}
			event64323Eventually(t, 5*time.Second, "bad connection discard", func() bool {
				return drv.rollbacks.Load() == 1 && drv.closes.Load() >= 1
			})
		})
	}
}
