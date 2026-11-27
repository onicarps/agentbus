package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"modernc.org/sqlite"
)

func TestLiveCaptureRejectionRecoversForSubsequentPublish(t *testing.T) {
	for _, mode := range []string{"MEMORY", "OFF"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("AGENTBUS_SQLITE_JOURNAL", mode)
			s, err := Open(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			installer, err := sql.Open("sqlite", s.dbPath)
			if err != nil {
				t.Fatal(err)
			}
			defer installer.Close()
			if _, err := installer.Exec(`PRAGMA journal_mode=DELETE;
CREATE TABLE inbox_capture_meta(singleton INTEGER PRIMARY KEY, version INTEGER NOT NULL);
INSERT INTO inbox_capture_meta VALUES(1,2);
CREATE TABLE captured(event_id INTEGER PRIMARY KEY);
CREATE TRIGGER capture AFTER INSERT ON events BEGIN INSERT INTO captured VALUES(NEW.event_id); END;`); err != nil {
				t.Fatal(err)
			}
			key := "rejected-then-retried"
			req := PublishRequest{Topic: "test", ProducerID: "codex", Payload: map[string]any{"work": 1}, IdempotencyKey: &key}
			if _, _, err := s.Publish(context.Background(), req); err == nil || !strings.Contains(err.Error(), "durable journaling") {
				t.Fatalf("initial unsafe request was not rejected: %v", err)
			}
			var count int
			if err := s.db.QueryRow(`SELECT count(*) FROM events`).Scan(&count); err != nil || count != 0 {
				t.Fatalf("rejected request wrote events: %d %v", count, err)
			}
			first, duplicate, err := s.Publish(context.Background(), req)
			if err != nil || duplicate {
				t.Fatalf("live store did not recover: duplicate=%v err=%v", duplicate, err)
			}
			second, duplicate, err := s.Publish(context.Background(), req)
			if err != nil || !duplicate || first.EventID != second.EventID {
				t.Fatalf("retry duplicated delivery: %v %v", duplicate, err)
			}
			var journal string
			var synchronous int
			if err := s.db.QueryRow(`PRAGMA journal_mode`).Scan(&journal); err != nil || journal != "delete" {
				t.Fatalf("recovered mode %q: %v", journal, err)
			}
			if err := s.db.QueryRow(`PRAGMA synchronous`).Scan(&synchronous); err != nil || synchronous < 3 {
				t.Fatalf("recovered sync %d: %v", synchronous, err)
			}
			for _, table := range []string{"events", "captured"} {
				if err := s.db.QueryRow(`SELECT count(*) FROM ` + table).Scan(&count); err != nil || count != 1 {
					t.Fatalf("%s count=%d err=%v", table, count, err)
				}
			}
		})
	}
}

func TestCaptureRecoveryFailureRetainsRejectionAndCanRetry(t *testing.T) {
	for _, mode := range []string{"MEMORY", "OFF"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("AGENTBUS_SQLITE_JOURNAL", mode)
			probe := &captureReadDriver{Driver: &sqlite.Driver{}}
			s, err := openWithDriver(t.TempDir(), probe)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			locker, err := sql.Open("sqlite", s.dbPath)
			if err != nil {
				t.Fatal(err)
			}
			defer locker.Close()
			locker.SetMaxOpenConns(1)
			if _, err := locker.Exec(`PRAGMA journal_mode=DELETE; CREATE TABLE inbox_capture_meta(version INTEGER)`); err != nil {
				t.Fatal(err)
			}
			req := PublishRequest{Topic: "test", ProducerID: "codex", Payload: map[string]any{"n": 1}}
			if _, _, err := s.Publish(context.Background(), req); err == nil {
				t.Fatal("unsafe initial publish accepted")
			}
			injected := errors.New("injected repair failure")
			var once atomic.Bool
			probe.queryError = func(query string) error {
				if strings.EqualFold(query, "PRAGMA journal_mode=DELETE") && once.CompareAndSwap(false, true) {
					return injected
				}
				return nil
			}
			if _, _, err := s.Publish(context.Background(), req); !errors.Is(err, injected) {
				t.Fatalf("repair returned %v", err)
			}
			if !once.Load() {
				t.Fatal("repair failure was not injected")
			}
			var count int
			if err := s.db.QueryRow(`SELECT count(*) FROM events`).Scan(&count); err != nil || count != 0 {
				t.Fatalf("recovery committed rejected request: %d %v", count, err)
			}
			if _, _, err := s.Publish(context.Background(), req); err != nil {
				t.Fatalf("recovery did not retry after lock release: %v", err)
			}
			if err := s.db.QueryRow(`SELECT count(*) FROM events`).Scan(&count); err != nil || count != 1 {
				t.Fatalf("retry event count: %d %v", count, err)
			}
		})
	}
}
