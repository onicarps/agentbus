package store

import (
	"database/sql"
	"path/filepath"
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
