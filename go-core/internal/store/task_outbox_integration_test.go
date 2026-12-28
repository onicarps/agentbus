package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"modernc.org/sqlite"
)

// Pause Open at its configure/schema boundary, then run the actual capture
// installer on another live connection. Startup may upgrade the stale connection
// rather than refuse it, but every migration write must be durable and atomic.
func TestCaptureInstalledAtOpenBoundary(t *testing.T) {
	if os.Getenv("AGENTBUS_INBOX_TEST_PYTHON") == "" {
		t.Skip("set AGENTBUS_INBOX_TEST_PYTHON to run cross-runtime integration")
	}
	for _, mode := range []string{"MEMORY", "OFF"} {
		t.Run(mode, func(t *testing.T) {
			workspace := t.TempDir()
			t.Setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
			initial, err := Open(workspace)
			if err != nil {
				t.Fatal(err)
			}
			path := initial.dbPath
			if _, err := initial.db.Exec("UPDATE schema_version SET version=20; DROP INDEX idx_events_hash"); err != nil {
				t.Fatal(err)
			}
			if err := initial.Close(); err != nil {
				t.Fatal(err)
			}
			t.Setenv("AGENTBUS_SQLITE_JOURNAL", mode)
			probe := &captureReadDriver{Driver: &sqlite.Driver{}}
			writes := 0
			s, err := openWithDriverAndHook(workspace, probe, func(_ *EventStore) {
				runPythonCapture(t, path, false)
				probe.beforeExec = func(ctx context.Context, conn driver.Conn, query string) {
					q := strings.ToUpper(strings.TrimSpace(query))
					if strings.HasPrefix(q, "CREATE ") || strings.HasPrefix(q, "ALTER ") || strings.HasPrefix(q, "INSERT ") || strings.HasPrefix(q, "UPDATE ") || strings.HasPrefix(q, "DELETE ") {
						writes++
						assertDurableMigrationConnection(t, ctx, conn)
					}
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			probe.beforeExec = nil
			defer s.Close()
			if writes == 0 {
				t.Fatal("startup migration writes were not observed")
			}
			var version int
			if err := s.db.QueryRow("SELECT version FROM schema_version").Scan(&version); err != nil || version != 21 {
				t.Fatalf("migration version=%d err=%v", version, err)
			}
			var indexCount int
			if err := s.db.QueryRow("SELECT count(*) FROM sqlite_master WHERE type='index' AND name='idx_events_hash'").Scan(&indexCount); err != nil || indexCount != 1 {
				t.Fatalf("migration index count=%d err=%v", indexCount, err)
			}
			var actual string
			if err := s.db.QueryRow("PRAGMA journal_mode").Scan(&actual); err != nil || actual != "delete" {
				t.Fatalf("capture startup journal=%s err=%v", actual, err)
			}
		})
	}
}

func TestCaptureInstalledDuringOpenCannotWriteUnsafeSchema(t *testing.T) {
	if os.Getenv("AGENTBUS_INBOX_TEST_PYTHON") == "" {
		t.Skip("set AGENTBUS_INBOX_TEST_PYTHON to run cross-runtime integration")
	}
	for _, mode := range []string{"MEMORY", "OFF"} {
		for _, failure := range []string{"none", "write", "commit"} {
			t.Run(mode+"/"+failure, func(t *testing.T) {
				t.Setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
				workspace := t.TempDir()
				initial, err := Open(workspace)
				if err != nil {
					t.Fatal(err)
				}
				path := initial.dbPath
				if _, _, err := initial.Publish(context.Background(), PublishRequest{
					Topic: "test", ProducerID: "codex", Payload: map[string]any{"kept": true},
				}); err != nil {
					t.Fatal(err)
				}
				if _, err := initial.db.Exec(`UPDATE schema_version SET version=20;
DROP INDEX idx_events_hash;
INSERT INTO identity_nonces VALUES('key','nonce','2026-11-21',1);
INSERT INTO identity_key_high_water VALUES('key','2026-11-21');`); err != nil {
					t.Fatal(err)
				}
				if err := initial.Close(); err != nil {
					t.Fatal(err)
				}
				probe := &captureReadDriver{Driver: &sqlite.Driver{}}
				db := openCaptureDB(probe, path)
				defer db.Close()
				db.SetMaxOpenConns(1)
				stale := &EventStore{db: db}
				t.Setenv("AGENTBUS_SQLITE_JOURNAL", mode)
				if err := stale.configurePRAGMAs(); err != nil {
					t.Fatal(err)
				}
				var actual string
				if err := db.QueryRow(`PRAGMA journal_mode`).Scan(&actual); err != nil || !strings.EqualFold(actual, mode) {
					t.Fatalf("fixture did not retain %s: %s %v", mode, actual, err)
				}
				runPythonCapture(t, path, false)
				if err := db.QueryRow(`PRAGMA journal_mode`).Scan(&actual); err != nil || !strings.EqualFold(actual, mode) {
					t.Fatalf("installer changed stale connection's mode: %s %v", actual, err)
				}
				if _, err := db.Exec(`PRAGMA busy_timeout=0`); err != nil {
					t.Fatal(err)
				}
				fixture, err := sql.Open("sqlite", eventStoreDSN(path))
				if err != nil {
					t.Fatal(err)
				}
				defer fixture.Close()
				if _, err := fixture.Exec(`PRAGMA journal_mode=DELETE; PRAGMA synchronous=EXTRA;
INSERT INTO inbox_outbox VALUES(1,'codex','{"kept":true}','retained-digest','DELIVERED');`); err != nil {
					t.Fatal(err)
				}
				beforeSchema := schemaSnapshot(t, db)
				preserved := func() []string {
					return queryStrings(t, db, `SELECT json_array(event_id,payload,hash) FROM events
UNION ALL SELECT json_array(key_id,nonce,timestamp,event_id) FROM identity_nonces
UNION ALL SELECT json_array(key_id,max_timestamp) FROM identity_key_high_water
UNION ALL SELECT json_array(event_id,recipient,envelope_json,envelope_digest,state) FROM inbox_outbox
UNION ALL SELECT json_array(recipient,sender) FROM inbox_capture_routes
UNION ALL SELECT json_array(singleton,version) FROM inbox_capture_meta
UNION ALL SELECT json_array(key,value) FROM meta
UNION ALL SELECT json_array(name,value) FROM counters ORDER BY 1`)
				}
				beforeState := preserved()
				if failure == "write" {
					if _, err := db.Exec(`CREATE TEMP TRIGGER stop_version BEFORE UPDATE ON schema_version
BEGIN SELECT RAISE(ABORT,'injected migration abort'); END`); err != nil {
						t.Fatal(err)
					}
				}
				reservations, writes, captureChecks := 0, 0, 0
				probe.beforeExec = func(ctx context.Context, conn driver.Conn, query string) {
					if strings.TrimSpace(query) == "ROLLBACK" {
						return
					}
					if strings.TrimSpace(query) == "BEGIN IMMEDIATE" {
						reservations++
					} else {
						writes++
					}
					assertDurableMigrationConnection(t, ctx, conn)
				}
				reader, err := sql.Open("sqlite", path)
				if err != nil {
					t.Fatal(err)
				}
				defer reader.Close()
				reader.SetMaxOpenConns(1)
				probe.afterRead = func() {
					probe.afterRead = nil
					captureChecks++
					runPythonCapture(t, path, true)
					if failure == "commit" {
						if _, err := reader.Exec(`BEGIN; SELECT version FROM schema_version`); err != nil {
							t.Fatal(err)
						}
					}
				}
				err = stale.initSchema()
				probe.beforeExec, probe.afterRead = nil, nil
				if failure == "none" && err != nil {
					t.Fatal(err)
				}
				if failure == "write" && (err == nil || !strings.Contains(err.Error(), "injected migration abort")) {
					t.Fatalf("migration did not report write error: %v", err)
				}
				if failure == "commit" && (err == nil || !strings.Contains(err.Error(), "SQLITE_BUSY")) {
					t.Fatalf("migration did not report blocked commit: %v", err)
				}
				if failure == "commit" {
					if _, err := reader.Exec(`ROLLBACK`); err != nil {
						t.Fatal(err)
					}
				}
				if reservations != 1 || writes == 0 || captureChecks != 1 {
					t.Fatalf("unobserved migration: reservations=%d writes=%d captureChecks=%d",
						reservations, writes, captureChecks)
				}
				if err := db.QueryRow(`PRAGMA journal_mode`).Scan(&actual); err != nil || actual != "delete" {
					t.Fatalf("migration did not retain DELETE: %s %v", actual, err)
				}
				if after := preserved(); !reflect.DeepEqual(beforeState, after) {
					t.Fatalf("migration changed retained state:\nbefore %v\nafter %v", beforeState, after)
				}
				wantVersion := 21
				if failure != "none" {
					wantVersion = 20
					if after := schemaSnapshot(t, db); !reflect.DeepEqual(beforeSchema, after) {
						t.Fatalf("aborted migration changed schema:\nbefore %v\nafter %v", beforeSchema, after)
					}
				} else {
					after := queryStrings(t, db, `SELECT json_array(type,name,sql) FROM sqlite_master
WHERE name!='idx_events_hash' ORDER BY type,name`)
					if !reflect.DeepEqual(beforeSchema, after) {
						t.Fatalf("migration changed existing capture schema:\nbefore %v\nafter %v", beforeSchema, after)
					}
					if err := stale.configurePRAGMAs(); err != nil {
						t.Fatal(err)
					}
					if err := db.QueryRow(`PRAGMA journal_mode`).Scan(&actual); err != nil || actual != "delete" {
						t.Fatalf("post-migration configuration lost durable mode: %s %v", actual, err)
					}
				}
				var version int
				if err := db.QueryRow(`SELECT version FROM schema_version WHERE component='event_store'`).Scan(&version); err != nil {
					t.Fatal(err)
				}
				if version != wantVersion {
					t.Fatalf("schema version=%d, want %d", version, wantVersion)
				}
				var indexes int
				if err := db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE name='idx_events_hash'`).Scan(&indexes); err != nil {
					t.Fatal(err)
				}
				if (indexes == 1) != (failure == "none") {
					t.Fatalf("schema/index migration was not atomic: %d", indexes)
				}
				var integrity string
				if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&integrity); err != nil || integrity != "ok" {
					t.Fatalf("integrity=%s err=%v", integrity, err)
				}
				// Even an aborted startup must release its reservation for the real
				// installer. Successful startup must retain capture on reopen.
				runPythonCapture(t, path, false)
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				reopened, err := Open(workspace)
				if err != nil {
					t.Fatal(err)
				}
				defer reopened.Close()
				if err := reopened.db.QueryRow(`PRAGMA journal_mode`).Scan(&actual); err != nil || actual != "delete" {
					t.Fatalf("reopen lost durable mode: %s %v", actual, err)
				}
				if _, _, err := reopened.Publish(context.Background(), PublishRequest{
					Topic: "okf/handoff", ProducerID: "agy",
					Payload: map[string]any{"from": "agy", "to": "codex", "summary": "unsigned"},
				}); err != nil {
					t.Fatal(err)
				}
				var count int
				if err := reopened.db.QueryRow(`SELECT count(*) FROM inbox_outbox`).Scan(&count); err != nil || count != 1 {
					t.Fatalf("unsigned publication bypassed capture gate: count=%d err=%v", count, err)
				}
				t.Logf("requested=%s failure=%s durable=DELETE reservations=%d writes=%d captureChecks=%d",
					mode, failure, reservations, writes, captureChecks)
			})
		}
	}
}

func runPythonCapture(t *testing.T, path string, expectLocked bool) {
	t.Helper()
	runPythonStore(t, filepath.Dir(filepath.Dir(path)), `import sqlite3, sys
from pathlib import Path
from agentbus.source_connection import open_source_connection
from agentbus.task_outbox import install_capture
connection = open_source_connection(Path(sys.argv[1]), timeout=0)
try:
    install_capture(connection, [("codex", "agy")])
except sqlite3.OperationalError as error:
    if sys.argv[2] != "true" or error.sqlite_errorcode & 255 not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
        raise AssertionError("unexpected installation error") from error
else:
    if sys.argv[2] != "false":
        raise AssertionError("installer acquired startup's writer reservation")
finally:
    connection.close()
`, fmt.Sprint(expectLocked))
}

func runPythonStore(t *testing.T, path, script string, args ...string) {
	t.Helper()
	source, err := filepath.Abs("../../../src")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Getenv("AGENTBUS_INBOX_TEST_PYTHON"),
		append([]string{"-c", script, path}, args...)...)
	cmd.Env = append(os.Environ(), "PYTHONPATH="+source)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Python capture: %v: %s", err, output)
	}
}

func TestPythonCaptureInstallFailureKeepsStartupAtomic(t *testing.T) {
	if os.Getenv("AGENTBUS_INBOX_TEST_PYTHON") == "" {
		t.Skip("set AGENTBUS_INBOX_TEST_PYTHON to run cross-runtime integration")
	}
	for _, mode := range []string{"MEMORY", "OFF"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
			initial, err := Open(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			path := initial.dbPath
			if _, err := initial.db.Exec(`UPDATE schema_version SET version=20; DROP INDEX idx_events_hash`); err != nil {
				t.Fatal(err)
			}
			if err := initial.Close(); err != nil {
				t.Fatal(err)
			}
			probe := &captureReadDriver{Driver: &sqlite.Driver{}}
			db := openCaptureDB(probe, path)
			defer db.Close()
			db.SetMaxOpenConns(1)
			stale := &EventStore{db: db}
			t.Setenv("AGENTBUS_SQLITE_JOURNAL", mode)
			if err := stale.configurePRAGMAs(); err != nil {
				t.Fatal(err)
			}
			before := schemaSnapshot(t, db)
			runPythonStore(t, filepath.Dir(filepath.Dir(path)), `import sqlite3, sys
from pathlib import Path
from agentbus.source_connection import open_source_connection
from agentbus.task_outbox import install_capture
connection = open_source_connection(Path(sys.argv[1]), timeout=0)
denied = []
def authorize(action, *args):
    if action == sqlite3.SQLITE_CREATE_TRIGGER:
        denied.append(action)
        return sqlite3.SQLITE_DENY
    return sqlite3.SQLITE_OK
try:
    connection.set_authorizer(authorize)
    try:
        install_capture(connection, [("codex", "agy")])
    except sqlite3.DatabaseError as error:
        if error.sqlite_errorcode != sqlite3.SQLITE_AUTH:
            raise AssertionError("unexpected installation error") from error
    else:
        raise AssertionError("capture installation did not hit denied DDL")
    finally:
        connection.set_authorizer(None)
    if not denied or connection.in_transaction:
        raise AssertionError("failed installation did not roll back")
    if connection.execute("SELECT count(*) FROM sqlite_master WHERE name LIKE 'inbox_%'").fetchone()[0] != 0:
        raise AssertionError("failed installation left inbox schema")
finally:
    connection.close()
`)
			if after := schemaSnapshot(t, db); !reflect.DeepEqual(before, after) {
				t.Fatalf("failed Python installation changed schema: %v %v", before, after)
			}
			writes := 0
			probe.beforeExec = func(ctx context.Context, conn driver.Conn, query string) {
				if query != "ROLLBACK" {
					writes++
					assertDurableMigrationConnection(t, ctx, conn)
				}
			}
			if err := stale.initSchema(); err != nil {
				t.Fatal(err)
			}
			probe.beforeExec = nil
			var version, indexes int
			if err := db.QueryRow(`SELECT version FROM schema_version`).Scan(&version); err != nil || version != 21 {
				t.Fatalf("migration version=%d err=%v", version, err)
			}
			if err := db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE name='idx_events_hash'`).Scan(&indexes); err != nil || indexes != 1 || writes == 0 {
				t.Fatalf("migration did not finish: indexes=%d writes=%d err=%v", indexes, writes, err)
			}
			// Rolled-back capture does not permanently disable the user's
			// capture-free mode; retrying the real installer remains possible.
			if err := stale.configurePRAGMAs(); err != nil {
				t.Fatal(err)
			}
			var actual string
			if err := db.QueryRow(`PRAGMA journal_mode`).Scan(&actual); err != nil || !strings.EqualFold(actual, mode) {
				t.Fatalf("capture-free configuration=%s err=%v", actual, err)
			}
			runPythonCapture(t, path, false)
		})
	}
}

func assertDurableMigrationConnection(t *testing.T, ctx context.Context, conn driver.Conn) {
	t.Helper()
	for query, want := range map[string]driver.Value{"PRAGMA journal_mode": "delete", "PRAGMA synchronous": int64(3)} {
		rows, err := conn.(driver.QueryerContext).QueryContext(ctx, query, nil)
		if err != nil {
			t.Fatal(err)
		}
		value := make([]driver.Value, 1)
		err = rows.Next(value)
		closeErr := rows.Close()
		if err != nil || closeErr != nil || value[0] != want {
			t.Fatalf("%s=%v, want %v: read=%v close=%v", query, value[0], want, err, closeErr)
		}
	}
}

func queryStrings(t *testing.T, db *sql.DB, query string) []string {
	t.Helper()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var result []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			t.Fatal(err)
		}
		result = append(result, value)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return result
}

func schemaSnapshot(t *testing.T, db *sql.DB) []string {
	return queryStrings(t, db, `SELECT json_array(type,name,sql) FROM sqlite_master ORDER BY type,name`)
}

func TestPreexistingUnjournaledWriterRejectsInstalledCapture(t *testing.T) {
	for _, mode := range []string{"MEMORY", "OFF"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("AGENTBUS_SQLITE_JOURNAL", mode)
			workspace := t.TempDir()
			s, err := Open(workspace)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			installer, err := sql.Open("sqlite", s.dbPath)
			if err != nil {
				t.Fatal(err)
			}
			defer installer.Close()
			installer.SetMaxOpenConns(1)
			if _, err := installer.Exec(`PRAGMA journal_mode=DELETE; BEGIN EXCLUSIVE;
CREATE TABLE inbox_capture_meta(singleton INTEGER PRIMARY KEY, version INTEGER NOT NULL);
INSERT INTO inbox_capture_meta VALUES(1,2); COMMIT;`); err != nil {
				t.Fatal(err)
			}
			var actual string
			if err := s.db.QueryRow(`PRAGMA journal_mode`).Scan(&actual); err != nil {
				t.Fatal(err)
			}
			if !strings.EqualFold(actual, mode) {
				t.Fatalf("test did not retain %s: %s", mode, actual)
			}
			_, _, err = s.Publish(context.Background(), PublishRequest{Topic: "test", ProducerID: "codex", Payload: map[string]any{}})
			if err == nil || !strings.Contains(err.Error(), "retry Publish") {
				t.Fatalf("unsafe writer was not rejected: %v", err)
			}
			var count int
			if err := s.db.QueryRow(`SELECT count(*) FROM events`).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if count != 0 {
				t.Fatalf("unsafe write committed %d events", count)
			}
			if _, _, err := s.Publish(context.Background(), PublishRequest{Topic: "test", ProducerID: "codex", Payload: map[string]any{}}); err != nil {
				t.Fatal(err)
			}
			if err := s.db.QueryRow(`SELECT count(*) FROM events`).Scan(&count); err != nil || count != 1 {
				t.Fatalf("same-store retry count=%d, err=%v", count, err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := Open(workspace)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if err := reopened.db.QueryRow(`PRAGMA journal_mode`).Scan(&actual); err != nil {
				t.Fatal(err)
			}
			if actual != "delete" {
				t.Fatalf("reopen did not select durable mode: %s", actual)
			}
			if _, _, err := reopened.Publish(context.Background(), PublishRequest{Topic: "test", ProducerID: "codex", Payload: map[string]any{}}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// This optional interop check installs the Python migration in a disposable
// workspace, then checks the verified-only gate with the real Go event writer.
func TestPythonInboxCaptureWithGoPublisher(t *testing.T) {
	python := os.Getenv("AGENTBUS_INBOX_TEST_PYTHON")
	if python == "" {
		t.Skip("set AGENTBUS_INBOX_TEST_PYTHON to run cross-runtime integration")
	}
	workspace := t.TempDir()
	source, err := filepath.Abs("../../../src")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, python, "-c", `import sys
from pathlib import Path
from agentbus.store import EventStore
from agentbus.task_outbox import install_capture
s=EventStore(Path(sys.argv[1]), auto_prune=False)
install_capture(s._conn, [("codex", "agy")])
s.close()`, workspace)
	cmd.Env = append(os.Environ(), "PYTHONPATH="+source)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("install capture: %v: %s", err, output)
	}
	s, err := Open(workspace)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ev, _, err := s.Publish(context.Background(), PublishRequest{
		Topic: "okf/handoff", ProducerID: "agy", SchemaVersion: "1.0",
		Payload: map[string]any{"from": "agy", "to": "codex", "summary": "go event"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var status string
	if err := s.db.QueryRow("SELECT verification_status FROM events WHERE event_id=?", ev.EventID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status == "verified" {
		t.Fatal("unsigned Go event unexpectedly verified")
	}
	verified, err := s.db.Exec(`INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,verification_status)
SELECT topic,producer_id,timestamp,schema_version,payload,'verified' FROM events WHERE event_id=?`, ev.EventID)
	if err != nil {
		t.Fatal(err)
	}
	verifiedID, err := verified.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	var count int
	if err := s.db.QueryRow("SELECT count(*) FROM inbox_outbox WHERE event_id=?", verifiedID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("verified event capture count=%d err=%v", count, err)
	}
	if err := s.db.QueryRow("SELECT count(*) FROM inbox_outbox WHERE event_id=?", ev.EventID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("unverified event produced %d outbox rows", count)
	}
}

// Unsigned Go publishes are not capture-eligible, even with restrictive limits.
// This guards the boundary that an admission test must not mistake for an
// eligible publisher being rejected by the outbox trigger.
func TestGoPublishDoesNotEnterVerifiedCapture(t *testing.T) {
	python := os.Getenv("AGENTBUS_INBOX_TEST_PYTHON")
	if python == "" {
		t.Skip("set AGENTBUS_INBOX_TEST_PYTHON to run cross-runtime integration")
	}
	workspace := t.TempDir()
	source, err := filepath.Abs("../../../src")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, python, "-c", `import sys
from pathlib import Path
from agentbus.store import EventStore
from agentbus.task_outbox import install_capture
s=EventStore(Path(sys.argv[1]), auto_prune=False)
install_capture(s._conn, [("codex", "agy")], max_pending=1, max_pending_bytes=4096)
s.close()`, workspace)
	cmd.Env = append(os.Environ(), "PYTHONPATH="+source)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("install capture: %v: %s", err, output)
	}
	s, err := Open(workspace)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_, _, err = s.Publish(context.Background(), PublishRequest{
		Topic: "okf/handoff", ProducerID: "agy", SchemaVersion: "1.0",
		Payload: map[string]any{"from": "agy", "to": "codex", "summary": "go event"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var events, captured int
	if err := s.db.QueryRow("SELECT count(*) FROM events WHERE verification_status='legacy_unverified'").Scan(&events); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRow("SELECT count(*) FROM inbox_outbox").Scan(&captured); err != nil {
		t.Fatal(err)
	}
	if events != 1 || captured != 0 {
		t.Fatalf("unexpected unsigned publish: events=%d captured=%d", events, captured)
	}
	var firstID int64
	if err := s.db.QueryRow("SELECT event_id FROM events WHERE verification_status='legacy_unverified'").Scan(&firstID); err != nil {
		t.Fatalf("first unsigned event missing: %v", err)
	}
	insert := `INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,verification_status)
SELECT topic,producer_id,timestamp,schema_version,payload,'verified' FROM events WHERE verification_status='legacy_unverified' LIMIT 1`
	if _, err := s.db.Exec(insert); err != nil {
		t.Fatalf("first eligible event rejected: %v", err)
	}
	// The synthetic verified insert bypasses the normal writer, so seal its
	// chain link before exercising a second real Go publish.
	var id int64
	var prev, topic, producer, timestamp, version, payload string
	if err := s.db.QueryRow(`SELECT event_id, (SELECT hash FROM events WHERE event_id < e.event_id ORDER BY event_id DESC LIMIT 1), topic, producer_id, timestamp, schema_version, payload FROM events e ORDER BY event_id DESC LIMIT 1`).Scan(&id, &prev, &topic, &producer, &timestamp, &version, &payload); err != nil {
		t.Fatal(err)
	}
	digest, err := chainDigest(prev, hashBody(id, prev, topic, producer, timestamp, version, payload, nil, nil, nil, nil, nil, nil, nil, nil, "verified", nil))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec("UPDATE events SET prev_hash=?, hash=? WHERE event_id=?", prev, digest, id); err != nil {
		t.Fatal(err)
	}
	ev, dup, err := s.Publish(context.Background(), PublishRequest{
		Topic: "okf/handoff", ProducerID: "agy", SchemaVersion: "1.0",
		Payload: map[string]any{"from": "agy", "to": "codex", "summary": "second unsigned"},
	})
	if err != nil {
		t.Fatalf("unsigned publish at capacity: %v", err)
	}
	if dup {
		t.Fatal("second unsigned publish was deduplicated")
	}
	if ev.EventID == id || ev.EventID == firstID {
		t.Fatalf("second unsigned event reused event id %d (verified=%d first=%d)", ev.EventID, id, firstID)
	}
	for _, tc := range []struct {
		eventID int64
		summary string
	}{
		{firstID, "go event"},
		{ev.EventID, "second unsigned"},
	} {
		var summary, status string
		if err := s.db.QueryRow("SELECT json_extract(payload, '$.summary'), verification_status FROM events WHERE event_id=?", tc.eventID).Scan(&summary, &status); err != nil || summary != tc.summary || status != "legacy_unverified" {
			t.Fatalf("unsigned event %d summary=%q status=%q err=%v", tc.eventID, summary, status, err)
		}
	}
	var unsignedCount int
	if err := s.db.QueryRow("SELECT count(*) FROM events WHERE verification_status='legacy_unverified'").Scan(&unsignedCount); err != nil || unsignedCount != 2 {
		t.Fatalf("unsigned event count=%d, want 2, err=%v", unsignedCount, err)
	}
	if err := s.db.QueryRow("SELECT count(*) FROM inbox_outbox").Scan(&captured); err != nil || captured != 1 {
		t.Fatalf("unsigned publish changed capture count=%d err=%v", captured, err)
	}
	var capturedID int64
	if err := s.db.QueryRow("SELECT event_id FROM inbox_outbox").Scan(&capturedID); err != nil || capturedID != id {
		t.Fatalf("captured event id=%d, want %d, err=%v", capturedID, id, err)
	}
	if err := s.db.QueryRow("SELECT count(*) FROM events").Scan(&events); err != nil || events != 3 {
		t.Fatalf("expected 3 events after second unsigned publish, got %d err=%v", events, err)
	}
	if _, err := s.db.Exec(insert); err == nil || !strings.Contains(err.Error(), "inbox outbox pending limit exceeded") {
		t.Fatalf("expected pending admission error, got %v", err)
	}
	var after int
	if err := s.db.QueryRow("SELECT count(*) FROM events").Scan(&after); err != nil || after != events {
		t.Fatalf("rejected event persisted: before=%d after=%d err=%v", events, after, err)
	}
	if err := s.db.QueryRow("SELECT count(*) FROM inbox_outbox").Scan(&captured); err != nil || captured != 1 {
		t.Fatalf("eligible capture count=%d err=%v", captured, err)
	}
}
