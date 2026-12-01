package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	sqlite "modernc.org/sqlite"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// event64323LongStatement runs for tens of seconds unless interrupted.
const event64323LongStatement = `WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n LIMIT 20000000) SELECT count(*) FROM n -- event64323-long`

var event64323DriverIDs atomic.Int64
var event64323Drivers sync.Map

func init() {
	sqlite.MustRegisterScalarFunction("event64323_started", 1, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		if value, ok := event64323Drivers.Load(args[0].(int64)); ok {
			d := value.(*event64323GatedSQLite)
			select {
			case d.statements <- "stepping":
			default:
			}
			d.mu.Lock()
			ctx := d.longCtx
			d.mu.Unlock()
			if ctx != nil {
				select {
				case <-ctx.Done():
				case <-d.stop:
					return nil, errors.New("SQL fixture stopped")
				}
			}
		}
		return int64(1), nil
	})
}

type event64323FullConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.QueryerContext
	driver.Pinger
	driver.SessionResetter
	driver.Validator
}

type event64323Gate struct {
	entered chan struct{}
	release chan struct{}
}

func (g *event64323Gate) pass() {
	close(g.entered)
	<-g.release
}

// event64323GatedSQLite wraps the installed SQLite driver with one-shot gates
// at the physical Open, Close and driver-Rollback boundaries.
type event64323GatedSQLite struct {
	id           int64
	base         driver.Driver
	mu           sync.Mutex
	openGate     *event64323Gate
	closeGate    *event64323Gate
	rollbackGate *event64323Gate
	longCtx      context.Context
	statements   chan string
	stop         chan struct{}
	stopOnce     sync.Once
	invalid      atomic.Bool
	opened       atomic.Int64
	live         atomic.Int64
}

func newEvent64323GatedSQLite(t *testing.T) *event64323GatedSQLite {
	t.Helper()
	base, err := registeredSQLiteDriver()
	if err != nil {
		t.Fatal(err)
	}
	d := &event64323GatedSQLite{id: event64323DriverIDs.Add(1), base: base, statements: make(chan string, 16), stop: make(chan struct{})}
	event64323Drivers.Store(d.id, d)
	t.Cleanup(func() { d.stopSQL(); event64323Drivers.Delete(d.id) })
	return d
}

func (d *event64323GatedSQLite) stopSQL() {
	d.stopOnce.Do(func() { close(d.stop) })
}

func (d *event64323GatedSQLite) arm(slot **event64323Gate) *event64323Gate {
	g := &event64323Gate{entered: make(chan struct{}), release: make(chan struct{})}
	d.mu.Lock()
	*slot = g
	d.mu.Unlock()
	return g
}

func (d *event64323GatedSQLite) take(slot **event64323Gate) *event64323Gate {
	d.mu.Lock()
	defer d.mu.Unlock()
	g := *slot
	*slot = nil
	return g
}

func (d *event64323GatedSQLite) Open(name string) (driver.Conn, error) {
	if g := d.take(&d.openGate); g != nil {
		g.pass()
	}
	conn, err := d.base.Open(name)
	if err != nil {
		return nil, err
	}
	full, ok := conn.(event64323FullConn)
	if !ok {
		_ = conn.Close()
		return nil, errors.New("installed SQLite connection lacks an expected optional interface")
	}
	d.opened.Add(1)
	d.live.Add(1)
	return &event64323GatedConn{event64323FullConn: full, owner: d}, nil
}

type event64323GatedConn struct {
	event64323FullConn
	owner *event64323GatedSQLite
}

func (c *event64323GatedConn) Close() error {
	if g := c.owner.take(&c.owner.closeGate); g != nil {
		g.pass()
	}
	err := c.event64323FullConn.Close()
	c.owner.live.Add(-1)
	return err
}

func (c *event64323GatedConn) IsValid() bool {
	return !c.owner.invalid.Load() && c.event64323FullConn.IsValid()
}

func (c *event64323GatedConn) instrument(query string) string {
	if strings.Contains(query, "event64323-long") {
		return strings.Replace(query, "SELECT 1 UNION ALL", fmt.Sprintf("SELECT event64323_started(%d) UNION ALL", c.owner.id), 1)
	}
	return query
}
func (c *event64323GatedConn) withLongCtx(ctx context.Context, query string) func() {
	if !strings.Contains(query, "event64323-long") {
		return func() {}
	}
	c.owner.mu.Lock()
	c.owner.longCtx = ctx
	c.owner.mu.Unlock()
	return func() {
		c.owner.mu.Lock()
		if c.owner.longCtx == ctx {
			c.owner.longCtx = nil
		}
		c.owner.mu.Unlock()
	}
}

func (c *event64323GatedConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	defer c.withLongCtx(ctx, query)()
	return c.event64323FullConn.ExecContext(ctx, c.instrument(query), args)
}
func (c *event64323GatedConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	defer c.withLongCtx(ctx, query)()
	return c.event64323FullConn.QueryContext(ctx, c.instrument(query), args)
}

func (c *event64323GatedConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.event64323FullConn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &event64323GatedTx{Tx: tx, owner: c.owner}, nil
}

type event64323GatedTx struct {
	driver.Tx
	owner *event64323GatedSQLite
}

func (t *event64323GatedTx) Rollback() error {
	if g := t.owner.take(&t.owner.rollbackGate); g != nil {
		g.pass()
	}
	return t.Tx.Rollback()
}

func event64323Await(t *testing.T, ch <-chan struct{}, within time.Duration, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(within):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func event64323Eventually(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (s *EventStore) event64323Borrowers() int {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	return len(s.borrowers)
}

func (t *connTracker) event64323State() (open int, closing bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.open, t.closing
}
