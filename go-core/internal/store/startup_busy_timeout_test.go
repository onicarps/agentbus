package store

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
)

func TestBusyTimeoutIsInstalledBeforeFirstQuery(t *testing.T) {
	for _, timeout := range []string{"0", "137", "5000"} {
		t.Run(timeout, func(t *testing.T) {
			t.Setenv("AGENTBUS_SQLITE_BUSY_TIMEOUT", timeout)
			db, err := sql.Open("sqlite", eventStoreDSN(filepath.Join(t.TempDir(), "events.db")))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			var actual string
			// No EventStore configureJournal or runtime query has run.
			if err := db.QueryRow("PRAGMA busy_timeout").Scan(&actual); err != nil {
				t.Fatal(err)
			}
			if actual != timeout {
				t.Fatalf("initial busy timeout=%s, want %s", actual, timeout)
			}
		})
	}
}

func TestSynchronousExtraSurvivesPhysicalConnectionReplacement(t *testing.T) {
	db, err := sql.Open("sqlite", eventStoreDSN(filepath.Join(t.TempDir(), "events.db")))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxIdleConns(0)
	for replacement := 0; replacement < 3; replacement++ {
		var level int
		if err := db.QueryRow("PRAGMA synchronous").Scan(&level); err != nil || level != 3 {
			t.Fatalf("connection %d synchronous=%d err=%v", replacement, level, err)
		}
	}
}

func TestJournalModeSurvivesConnectionReplacement(t *testing.T) {
	for _, mode := range []string{"DELETE", "TRUNCATE", "PERSIST", "MEMORY", "OFF", "WAL"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("AGENTBUS_SQLITE_JOURNAL", mode)
			s, err := Open(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			s.db.SetMaxIdleConns(0)
			for i := 0; i < 3; i++ {
				var actual string
				if err := s.db.QueryRow("PRAGMA journal_mode").Scan(&actual); err != nil || !strings.EqualFold(actual, mode) {
					t.Fatalf("connection %d journal=%s want %s: %v", i, actual, mode, err)
				}
			}
			if mode == "MEMORY" || mode == "OFF" {
				if _, err := s.db.Exec("CREATE TABLE inbox_capture_meta (id INTEGER)"); err != nil {
					t.Fatal(err)
				}
				var actual string
				if err := s.db.QueryRow("PRAGMA journal_mode").Scan(&actual); err != nil || strings.EqualFold(actual, "MEMORY") || strings.EqualFold(actual, "OFF") {
					t.Fatalf("capture journal=%s: %v", actual, err)
				}
			}
		})
	}
}
