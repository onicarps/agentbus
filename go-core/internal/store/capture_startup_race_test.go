package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"path/filepath"
	"strings"
	"testing"

	"modernc.org/sqlite"
)

type captureConnector struct {
	drv driver.Driver
	dsn string
}

func (c captureConnector) Connect(context.Context) (driver.Conn, error) {
	return c.drv.Open(c.dsn)
}

func (c captureConnector) Driver() driver.Driver { return c.drv }

func openCaptureDB(drv driver.Driver, path string) *sql.DB {
	dsn := path
	if path != ":memory:" {
		dsn = eventStoreDSN(path)
	}
	return sql.OpenDB(captureConnector{drv: drv, dsn: dsn})
}

// Observe migration boundaries and inject query errors without replacing
// SQLite's real locking or writes.
type captureReadDriver struct {
	driver.Driver
	afterRead  func()
	beforeRead func(context.Context, driver.Conn)
	beforeExec func(context.Context, driver.Conn, string)
	queryError func(string) error
}

func (d *captureReadDriver) Open(name string) (driver.Conn, error) {
	conn, err := d.Driver.Open(name)
	if err != nil {
		return nil, err
	}
	return &captureReadConn{Conn: conn, owner: d}, nil
}

type captureReadConn struct {
	driver.Conn
	owner *captureReadDriver
}

func (c *captureReadConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if c.owner.beforeExec != nil {
		c.owner.beforeExec(ctx, c.Conn, query)
	}
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
}

func (c *captureReadConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if c.owner.queryError != nil {
		if err := c.owner.queryError(query); err != nil {
			return nil, err
		}
	}
	if c.owner.beforeRead != nil && strings.Contains(query, "SELECT count(*) FROM sqlite_master") {
		c.owner.beforeRead(ctx, c.Conn)
	}
	rows, err := c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
	if err == nil && c.owner.afterRead != nil && strings.Contains(query, "SELECT count(*) FROM sqlite_master") {
		return &captureReadRows{Rows: rows, afterRead: c.owner.afterRead}, nil
	}
	return rows, err
}

type captureReadRows struct {
	driver.Rows
	afterRead func()
}

func (r *captureReadRows) Close() error {
	err := r.Rows.Close()
	if r.afterRead != nil {
		callback := r.afterRead
		r.afterRead = nil
		callback()
	}
	return err
}

func TestStartupCaptureCheckHoldsWriterReservation(t *testing.T) {
	for _, mode := range []string{"MEMORY", "OFF"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
			workspace := t.TempDir()
			initial, err := Open(workspace)
			if err != nil {
				t.Fatal(err)
			}
			if err := initial.Close(); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(workspace, ".agentbus", "events.db")
			instrumented := &captureReadDriver{Driver: &sqlite.Driver{}}
			db := openCaptureDB(instrumented, path)
			defer db.Close()
			db.SetMaxOpenConns(1)
			stale := &EventStore{db: db}
			t.Setenv("AGENTBUS_SQLITE_JOURNAL", mode)
			if err := stale.configurePRAGMAs(); err != nil {
				t.Fatal(err)
			}
			installer, err := sql.Open("sqlite", eventStoreDSN(path))
			if err != nil {
				t.Fatal(err)
			}
			defer installer.Close()
			installer.SetMaxOpenConns(1)
			if _, err := installer.Exec(`PRAGMA busy_timeout=0; PRAGMA journal_mode=DELETE`); err != nil {
				t.Fatal(err)
			}
			observed := false
			instrumented.afterRead = func() {
				observed = true
				result := make(chan error, 1)
				go func() {
					_, err := installer.Exec(`BEGIN IMMEDIATE`)
					if err == nil {
						_, _ = installer.Exec(`ROLLBACK`)
					}
					result <- err
				}()
				err := <-result
				if err == nil || !strings.Contains(strings.ToLower(err.Error()), "locked") {
					t.Errorf("installer could race the startup capture read: %v", err)
				}
			}
			if err := stale.initSchema(); err != nil {
				t.Fatal(err)
			}
			if !observed {
				t.Fatal("startup did not check capture under a writer reservation")
			}
			// The reservation must end on return, not block future migration.
			if _, err := installer.Exec(`BEGIN EXCLUSIVE;
CREATE TABLE inbox_capture_meta(singleton INTEGER PRIMARY KEY, version INTEGER);
INSERT INTO inbox_capture_meta VALUES(1,2); COMMIT;`); err != nil {
				t.Fatal(err)
			}
		})
	}
}
