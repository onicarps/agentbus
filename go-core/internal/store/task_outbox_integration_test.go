package store

import (
	"context"
	"database/sql"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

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
			if err == nil || !strings.Contains(err.Error(), "reopen") {
				t.Fatalf("unsafe writer was not rejected: %v", err)
			}
			var count int
			if err := s.db.QueryRow(`SELECT count(*) FROM events`).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if count != 0 {
				t.Fatalf("unsafe write committed %d events", count)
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
	cmd := exec.Command(python, "-c", `import sys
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
	var count int
	if err := s.db.QueryRow("SELECT count(*) FROM inbox_outbox WHERE event_id=?", ev.EventID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("unverified event produced %d outbox rows", count)
	}
}
