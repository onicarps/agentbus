package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"modernc.org/sqlite"
)

func TestStartupMigrationJournalIsDurableBeforeSchemaWrites(t *testing.T) {
	for _, requested := range []string{"OFF", "MEMORY"} {
		t.Run(requested, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "events.db")
			probe := &captureReadDriver{Driver: &sqlite.Driver{}}
			name := fmt.Sprintf("journal-probe-%d", captureDriverID.Add(1))
			sql.Register(name, probe)
			db, err := sql.Open(name, path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			store := &EventStore{db: db}
			t.Setenv("AGENTBUS_SQLITE_JOURNAL", requested)
			if err := store.configurePRAGMAs(); err != nil {
				t.Fatal(err)
			}
			observed := false
			probe.beforeRead = func(ctx context.Context, conn driver.Conn) {
				observed = true
				rows, err := conn.(driver.QueryerContext).QueryContext(ctx, "PRAGMA journal_mode", nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer rows.Close()
				value := make([]driver.Value, 1)
				if err := rows.Next(value); err != nil {
					t.Error(err)
					return
				}
				if value[0] == "off" || value[0] == "memory" {
					t.Errorf("schema migration started in %v mode", value[0])
				}
			}
			if err := store.initSchema(); err != nil {
				t.Fatal(err)
			}
			if !observed {
				t.Fatal("startup schema boundary was not observed")
			}
		})
	}
}

func TestStartupJournalSwitchFailureCannotWriteSchema(t *testing.T) {
	for _, mode := range []string{"OFF", "MEMORY"} {
		for _, failure := range []string{"error", "unchanged", "busy"} {
			t.Run(mode+"/"+failure, func(t *testing.T) {
				t.Setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
				workspace := t.TempDir()
				initial, err := Open(workspace)
				if err != nil {
					t.Fatal(err)
				}
				path := initial.dbPath
				if _, err := initial.db.Exec(`UPDATE schema_version SET version=20`); err != nil {
					t.Fatal(err)
				}
				if err := initial.Close(); err != nil {
					t.Fatal(err)
				}
				probe := &captureReadDriver{Driver: &sqlite.Driver{}}
				name := fmt.Sprintf("journal-failure-%d", captureDriverID.Add(1))
				sql.Register(name, probe)
				openPath := path
				if failure == "unchanged" {
					// A real in-memory SQLite database cannot select DELETE:
					// the pragma returns its unchanged OFF/MEMORY mode.
					openPath = ":memory:"
				}
				db, err := sql.Open(name, openPath)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if failure == "unchanged" {
					if _, err := db.Exec(`CREATE TABLE schema_version(component TEXT PRIMARY KEY, version INTEGER);
INSERT INTO schema_version VALUES('event_store',20)`); err != nil {
						t.Fatal(err)
					}
				}
				store := &EventStore{db: db}
				t.Setenv("AGENTBUS_SQLITE_JOURNAL", mode)
				if err := store.configurePRAGMAs(); err != nil {
					t.Fatal(err)
				}
				if _, err := db.Exec(`PRAGMA busy_timeout=0`); err != nil {
					t.Fatal(err)
				}
				before := schemaSnapshot(t, db)
				injected := errors.New("journal switch interrupted")
				if failure == "error" {
					probe.queryError = func(query string) error {
						if query == "PRAGMA journal_mode=DELETE" {
							return injected
						}
						return nil
					}
				}
				blocker, err := sql.Open("sqlite", path)
				if err != nil {
					t.Fatal(err)
				}
				defer blocker.Close()
				blocker.SetMaxOpenConns(1)
				if failure == "busy" {
					if _, err := blocker.Exec(`BEGIN IMMEDIATE`); err != nil {
						t.Fatal(err)
					}
				}
				execs := []string{}
				probe.beforeExec = func(_ context.Context, _ driver.Conn, query string) {
					execs = append(execs, query)
				}
				err = store.initSchema()
				probe.beforeExec, probe.queryError = nil, nil
				if err == nil {
					t.Fatal("startup ignored failed journal switch/reservation")
				}
				switch failure {
				case "error":
					if !errors.Is(err, injected) || len(execs) != 0 {
						t.Fatalf("journal error masked or schema attempted: %v %v", err, execs)
					}
				case "unchanged":
					if !strings.Contains(err.Error(), "durable rollback journaling") || len(execs) != 0 {
						t.Fatalf("unchanged unsafe mode not refused before writes: %v %v", err, execs)
					}
				case "busy":
					if !strings.Contains(err.Error(), "SQLITE_BUSY") || !reflect.DeepEqual(execs, []string{"BEGIN IMMEDIATE"}) {
						t.Fatalf("writer contention masked or schema attempted: %v %v", err, execs)
					}
					if _, err := blocker.Exec(`ROLLBACK`); err != nil {
						t.Fatal(err)
					}
				}
				if after := schemaSnapshot(t, db); !reflect.DeepEqual(before, after) {
					t.Fatalf("refused startup changed schema: %v %v", before, after)
				}
				var version int
				if err := db.QueryRow(`SELECT version FROM schema_version`).Scan(&version); err != nil || version != 20 {
					t.Fatalf("refused startup changed version: %d %v", version, err)
				}
				if failure == "unchanged" {
					if _, err := db.Exec(`BEGIN IMMEDIATE; ROLLBACK`); err != nil {
						t.Fatalf("refused startup left a transaction open: %v", err)
					}
					return
				}
				if err := store.initSchema(); err != nil {
					t.Fatalf("startup reservation was not released: %v", err)
				}
			})
		}
	}
}

func TestStartupMigrationRollsBackWithOffRequested(t *testing.T) {
	workspace := t.TempDir()
	dir := filepath.Join(workspace, ".agentbus")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "events.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Exec(`CREATE TABLE events (
event_id INTEGER PRIMARY KEY AUTOINCREMENT, topic TEXT NOT NULL, producer_id TEXT NOT NULL,
timestamp TEXT NOT NULL, schema_version TEXT NOT NULL, payload TEXT NOT NULL,
scoped_idempotency_key TEXT, trace_id TEXT);
INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,scoped_idempotency_key)
VALUES('test','codex','2026-11-20','1.0','{}','duplicate'),
('test','codex','2026-11-20','1.0','{}','duplicate');`)
	if err != nil {
		t.Fatal(err)
	}
	schema := func() []string {
		rows, err := db.Query(`SELECT sql FROM sqlite_master ORDER BY type,name`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var result []string
		for rows.Next() {
			var value sql.NullString
			if err := rows.Scan(&value); err != nil {
				t.Fatal(err)
			}
			result = append(result, value.String)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return result
	}
	before := schema()
	t.Setenv("AGENTBUS_SQLITE_JOURNAL", "OFF")
	store, err := Open(workspace)
	if err == nil {
		store.Close()
		t.Fatal("duplicate scoped keys unexpectedly migrated")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "unique") {
		t.Fatalf("expected unique-index failure, got %v", err)
	}
	if after := schema(); !reflect.DeepEqual(before, after) {
		t.Fatalf("failed startup changed schema:\nbefore %v\nafter %v", before, after)
	}
	var integrity string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&integrity); err != nil || integrity != "ok" {
		t.Fatalf("failed migration damaged database: %s %v", integrity, err)
	}
}

func TestOpenPreservesDSNMetacharactersInWorkspace(t *testing.T) {
	root := t.TempDir()
	for _, suffix := range []string{"?blue", "?green", "#fragment", "%3fencoded"} {
		if runtime.GOOS == "windows" && strings.Contains(suffix, "?") {
			continue // Windows forbids '?' in filesystem component names.
		}
		workspace := filepath.Join(root, "team"+suffix)
		store, err := Open(workspace)
		if err != nil {
			t.Fatal(err)
		}
		var name, filename string
		var seq int
		err = store.db.QueryRow(`PRAGMA database_list`).Scan(&seq, &name, &filename)
		store.Close()
		if err != nil {
			t.Fatal(err)
		}
		want := filepath.Join(workspace, ".agentbus", "events.db")
		actualInfo, err := os.Stat(filename)
		if err != nil {
			t.Fatal(err)
		}
		wantInfo, err := os.Stat(want)
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(actualInfo, wantInfo) {
			t.Fatalf("opened %q instead of locked path %q", filename, want)
		}
	}
	if _, err := os.Stat(filepath.Join(root, "team")); !os.IsNotExist(err) {
		t.Fatalf("driver created truncated DSN pathname: %v", err)
	}
}
