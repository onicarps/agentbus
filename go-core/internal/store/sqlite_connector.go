package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
)

// registeredSQLiteDriver is the driver instance registered by modernc.org/sqlite,
// which carries any functions, collations and connection hooks registered on it.
var registeredSQLiteDriver = sync.OnceValues(func() (driver.Driver, error) {
	db, err := sql.Open("sqlite", "")
	if err != nil {
		return nil, err
	}
	defer db.Close()
	return db.Driver(), nil
})

// connTracker counts physical SQLite connections, including Connect calls that
// have not returned yet. database/sql pool statistics are not physical truth:
// a connection request queued when the pool closes is never decremented.
type connTracker struct {
	mu      sync.Mutex
	idle    *sync.Cond
	open    int
	closing bool
}

func newConnTracker() *connTracker {
	t := &connTracker{}
	t.idle = sync.NewCond(&t.mu)
	return t
}

func (t *connTracker) acquire() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closing {
		return false
	}
	t.open++
	return true
}

func (t *connTracker) release() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.open--
	if t.open == 0 {
		t.idle.Broadcast()
	}
}

// closeAndWait rejects new physical connections and waits, without a deadline,
// until every counted connection attempt has failed or closed.
func (t *connTracker) closeAndWait() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closing = true
	for t.open > 0 {
		t.idle.Wait()
	}
}

type dsnConnector struct {
	driver driver.Driver
	dsn    string
}

func (c dsnConnector) Connect(context.Context) (driver.Conn, error) { return c.driver.Open(c.dsn) }
func (c dsnConnector) Driver() driver.Driver                        { return c.driver }

// trackingConnector opens connections exactly as sql.Open would for drv and
// reports each physical connection's lifetime to its tracker.
type trackingConnector struct {
	base     driver.Connector
	conns    *connTracker
	initMu   sync.RWMutex
	initConn func(context.Context, driver.Conn) error
}

func newTrackingConnector(drv driver.Driver, dsn string, conns *connTracker) (*trackingConnector, error) {
	var base driver.Connector = dsnConnector{driver: drv, dsn: dsn}
	if drvCtx, ok := drv.(driver.DriverContext); ok {
		connector, err := drvCtx.OpenConnector(dsn)
		if err != nil {
			return nil, err
		}
		base = connector
	}
	return &trackingConnector{base: base, conns: conns}, nil
}

func (c *trackingConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if !c.conns.acquire() {
		return nil, ErrStoreClosed
	}
	conn, err := c.base.Connect(ctx)
	if err != nil {
		c.conns.release()
		return nil, err
	}
	c.initMu.RLock()
	initConn := c.initConn
	c.initMu.RUnlock()
	if initConn != nil {
		if err := initConn(ctx, conn); err != nil {
			_ = conn.Close()
			c.conns.release()
			return nil, err
		}
	}
	return wrapTrackedConn(conn, c.conns), nil
}

// enableJournalInit is installed only after the durable migration completes.
func (c *trackingConnector) enableJournalInit(requested, dir string) {
	c.initMu.Lock()
	defer c.initMu.Unlock()
	c.initConn = func(ctx context.Context, conn driver.Conn) error {
		query := func(q string) (value driver.Value, queryErr error) {
			var rows driver.Rows
			var err error
			if queryer, ok := conn.(driver.QueryerContext); ok {
				rows, err = queryer.QueryContext(ctx, q, nil)
			} else if queryer, ok := conn.(driver.Queryer); ok {
				if err = ctx.Err(); err == nil {
					rows, err = queryer.Query(q, nil)
				}
			} else {
				err = driver.ErrSkip
			}
			if errors.Is(err, driver.ErrSkip) {
				var stmt driver.Stmt
				if preparer, ok := conn.(driver.ConnPrepareContext); ok {
					stmt, err = preparer.PrepareContext(ctx, q)
				} else {
					stmt, err = conn.Prepare(q)
				}
				if err != nil {
					return nil, err
				}
				defer stmt.Close()
				if queryer, ok := stmt.(driver.StmtQueryContext); ok {
					rows, err = queryer.QueryContext(ctx, nil)
				} else if err = ctx.Err(); err == nil {
					rows, err = stmt.Query(nil)
				}
			}
			if err != nil {
				return nil, err
			}
			defer func() {
				queryErr = errors.Join(queryErr, rows.Close())
			}()
			values := make([]driver.Value, len(rows.Columns()))
			if err := rows.Next(values); err != nil {
				return nil, err
			}
			if len(values) != 1 {
				return nil, fmt.Errorf("unexpected journal query result")
			}
			return values[0], nil
		}
		if requested == "MEMORY" || requested == "OFF" {
			unlock, err := acquireInitLock(ctx, dir)
			if err != nil {
				return err
			}
			defer unlock()
		}
		mode := requested
		if mode == "MEMORY" || mode == "OFF" {
			capture, err := query("SELECT count(*) FROM sqlite_master WHERE type='table' AND name='inbox_capture_meta'")
			if err != nil {
				return err
			}
			if capture != int64(0) {
				current, err := query("PRAGMA journal_mode")
				if err != nil {
					return err
				}
				mode = strings.ToUpper(fmt.Sprint(current))
				if mode == "MEMORY" || mode == "OFF" {
					mode = "DELETE"
				}
			}
		}
		actual, err := query("PRAGMA journal_mode = " + mode)
		if err != nil {
			return err
		}
		if !strings.EqualFold(fmt.Sprint(actual), mode) {
			return fmt.Errorf("SQLite journal mode %q does not match requested %s", actual, mode)
		}
		return nil
	}
}

func (c *trackingConnector) Driver() driver.Driver { return c.base.Driver() }

// Close lets sql.DB.Close reach a wrapped connector that owns resources.
func (c *trackingConnector) Close() error {
	if closer, ok := c.base.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

type txCompletionKey struct{}

// txCompletion is closed once the driver transaction started for a managed
// Transaction has actually committed or rolled back.
type txCompletion struct {
	once  sync.Once
	done  chan struct{}
	bound atomic.Bool
	bad   atomic.Bool
}

func newTxCompletion() *txCompletion { return &txCompletion{done: make(chan struct{})} }

func (c *txCompletion) complete() { c.once.Do(func() { close(c.done) }) }

type completingTx struct {
	tx   driver.Tx
	conn *trackedConn
	done *txCompletion
}

func (t *completingTx) Commit() error {
	err := t.tx.Commit()
	if errors.Is(err, driver.ErrBadConn) {
		t.done.bad.Store(true)
	}
	t.conn.endTx(t.done)
	return err
}

func (t *completingTx) Rollback() error {
	err := t.tx.Rollback()
	if err != nil {
		// ResetSession/IsValid need not check whether a failed rollback
		// left a transaction open. Force database/sql to discard this
		// uncertain physical session, retaining the driver's error.
		t.done.bad.Store(true)
		if !errors.Is(err, driver.ErrBadConn) {
			err = errors.Join(err, driver.ErrBadConn)
		}
	}
	t.conn.endTx(t.done)
	return err
}

// trackedConn forwards every database/sql optional interface to the wrapped
// connection. Where the wrapped connection lacks one, it reproduces
// database/sql's own fallback so behavior is unchanged. SessionResetter and
// Validator are only exposed by the variants below because their joint
// presence changes whether database/sql keeps a connection after a
// cancellation rollback.
type trackedConn struct {
	conn      driver.Conn
	conns     *connTracker
	closeOnce sync.Once
	mu        sync.Mutex
	tx        *txCompletion
}

type resettingConn struct{ *trackedConn }
type validatingConn struct{ *trackedConn }
type resettingValidatingConn struct{ *trackedConn }

// Advertise direct execution and query only when the underlying driver does.
type execCap struct{ c *trackedConn }
type queryCap struct{ c *trackedConn }

func (c execCap) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	return c.c.execContext(ctx, q, args)
}
func (c queryCap) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	return c.c.queryContext(ctx, q, args)
}

type trackedConnExec struct {
	*trackedConn
	execCap
}
type trackedConnQuery struct {
	*trackedConn
	queryCap
}
type trackedConnBoth struct {
	*trackedConn
	execCap
	queryCap
}
type resettingConnExec struct {
	resettingConn
	execCap
}
type resettingConnQuery struct {
	resettingConn
	queryCap
}
type resettingConnBoth struct {
	resettingConn
	execCap
	queryCap
}
type validatingConnExec struct {
	validatingConn
	execCap
}
type validatingConnQuery struct {
	validatingConn
	queryCap
}
type validatingConnBoth struct {
	validatingConn
	execCap
	queryCap
}
type resettingValidatingConnExec struct {
	resettingValidatingConn
	execCap
}
type resettingValidatingConnQuery struct {
	resettingValidatingConn
	queryCap
}
type resettingValidatingConnBoth struct {
	resettingValidatingConn
	execCap
	queryCap
}

func wrapTrackedConn(conn driver.Conn, conns *connTracker) driver.Conn {
	c := &trackedConn{conn: conn, conns: conns}
	_, resets := conn.(driver.SessionResetter)
	_, validates := conn.(driver.Validator)
	_, execCtx := conn.(driver.ExecerContext)
	_, execLegacy := conn.(driver.Execer)
	_, queryCtx := conn.(driver.QueryerContext)
	_, queryLegacy := conn.(driver.Queryer)
	execs, queries := execCtx || execLegacy, queryCtx || queryLegacy
	switch {
	case resets && validates:
		b := resettingValidatingConn{c}
		switch {
		case execs && queries:
			return resettingValidatingConnBoth{b, execCap{c}, queryCap{c}}
		case execs:
			return resettingValidatingConnExec{b, execCap{c}}
		case queries:
			return resettingValidatingConnQuery{b, queryCap{c}}
		default:
			return b
		}
	case resets:
		b := resettingConn{c}
		switch {
		case execs && queries:
			return resettingConnBoth{b, execCap{c}, queryCap{c}}
		case execs:
			return resettingConnExec{b, execCap{c}}
		case queries:
			return resettingConnQuery{b, queryCap{c}}
		default:
			return b
		}
	case validates:
		b := validatingConn{c}
		switch {
		case execs && queries:
			return validatingConnBoth{b, execCap{c}, queryCap{c}}
		case execs:
			return validatingConnExec{b, execCap{c}}
		case queries:
			return validatingConnQuery{b, queryCap{c}}
		default:
			return b
		}
	default:
		b := c
		switch {
		case execs && queries:
			return trackedConnBoth{b, execCap{c}, queryCap{c}}
		case execs:
			return trackedConnExec{b, execCap{c}}
		case queries:
			return trackedConnQuery{b, queryCap{c}}
		default:
			return b
		}
	}
}

func (c resettingConn) ResetSession(ctx context.Context) error {
	return c.conn.(driver.SessionResetter).ResetSession(ctx)
}

func (c validatingConn) IsValid() bool { return c.conn.(driver.Validator).IsValid() }

func (c resettingValidatingConn) ResetSession(ctx context.Context) error {
	return c.conn.(driver.SessionResetter).ResetSession(ctx)
}

func (c resettingValidatingConn) IsValid() bool { return c.conn.(driver.Validator).IsValid() }

// Close releases the tracked count once, after the driver's Close returns.
// database/sql never retries Close on a connection, so a returned Close is
// the end of that physical connection even when it reports an error.
func (c *trackedConn) Close() error {
	err := c.conn.Close()
	c.closeOnce.Do(func() {
		c.mu.Lock()
		tx := c.tx
		c.tx = nil
		c.mu.Unlock()
		if tx != nil {
			tx.complete()
		}
		c.conns.release()
	})
	return err
}

func (c *trackedConn) endTx(done *txCompletion) {
	c.mu.Lock()
	if c.tx == done {
		c.tx = nil
	}
	c.mu.Unlock()
	done.complete()
}

func (c *trackedConn) bindTx(ctx context.Context, tx driver.Tx) driver.Tx {
	done, _ := ctx.Value(txCompletionKey{}).(*txCompletion)
	if done == nil {
		return tx
	}
	done.bound.Store(true)
	c.mu.Lock()
	c.tx = done
	c.mu.Unlock()
	return &completingTx{tx: tx, conn: c, done: done}
}

func (c *trackedConn) Prepare(query string) (driver.Stmt, error) { return c.conn.Prepare(query) }

func (c *trackedConn) Begin() (driver.Tx, error) { return c.conn.Begin() }

func (c *trackedConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if beginner, ok := c.conn.(driver.ConnBeginTx); ok {
		tx, err := beginner.BeginTx(ctx, opts)
		if err != nil {
			return nil, err
		}
		return c.bindTx(ctx, tx), nil
	}
	if opts.Isolation != driver.IsolationLevel(sql.LevelDefault) {
		return nil, errors.New("sql: driver does not support non-default isolation level")
	}
	if opts.ReadOnly {
		return nil, errors.New("sql: driver does not support read-only transactions")
	}
	tx, err := c.conn.Begin()
	if err != nil {
		return nil, err
	}
	if ctx.Done() != nil {
		select {
		case <-ctx.Done():
			_ = tx.Rollback()
			return nil, ctx.Err()
		default:
		}
	}
	return c.bindTx(ctx, tx), nil
}

func (c *trackedConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if preparer, ok := c.conn.(driver.ConnPrepareContext); ok {
		return preparer.PrepareContext(ctx, query)
	}
	stmt, err := c.conn.Prepare(query)
	if err == nil {
		select {
		case <-ctx.Done():
			_ = stmt.Close()
			return nil, ctx.Err()
		default:
		}
	}
	return stmt, err
}

func (c *trackedConn) execContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if execer, ok := c.conn.(driver.ExecerContext); ok {
		return execer.ExecContext(ctx, query, args)
	}
	execer, ok := c.conn.(driver.Execer)
	if !ok {
		return nil, driver.ErrSkip
	}
	values, err := namedValuesToValues(args)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return execer.Exec(query, values)
}

func (c *trackedConn) queryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if queryer, ok := c.conn.(driver.QueryerContext); ok {
		return queryer.QueryContext(ctx, query, args)
	}
	queryer, ok := c.conn.(driver.Queryer)
	if !ok {
		return nil, driver.ErrSkip
	}
	values, err := namedValuesToValues(args)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return queryer.Query(query, values)
}

func (c *trackedConn) Ping(ctx context.Context) error {
	if pinger, ok := c.conn.(driver.Pinger); ok {
		return pinger.Ping(ctx)
	}
	return nil
}

func (c *trackedConn) CheckNamedValue(nv *driver.NamedValue) error {
	if checker, ok := c.conn.(driver.NamedValueChecker); ok {
		return checker.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

func namedValuesToValues(named []driver.NamedValue) ([]driver.Value, error) {
	values := make([]driver.Value, len(named))
	for i, arg := range named {
		if arg.Name != "" {
			return nil, errors.New("sql: driver does not support the use of Named Parameters")
		}
		values[i] = arg.Value
	}
	return values, nil
}
