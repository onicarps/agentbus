package worker

import (
	"strings"
	"testing"
)

func TestLeaseWritesRejectUnsafeCaptureJournal(t *testing.T) {
	s := reviewService(t, t.TempDir(), "owner", "wake", nil)
	db := s.store.DB()
	if _, err := db.Exec(`CREATE TABLE inbox_capture_meta (singleton INTEGER)`); err != nil {
		t.Fatal(err)
	}
	var mode string
	if err := db.QueryRow(`PRAGMA journal_mode=DELETE`).Scan(&mode); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`PRAGMA journal_mode=MEMORY`).Scan(&mode); err != nil || !strings.EqualFold(mode, "memory") {
		t.Fatalf("mode=%s err=%v", mode, err)
	}
	_, _, err := s.leases.TryAcquire("topic", 1, "owner", "role", 30)
	if err == nil || !strings.Contains(err.Error(), "capture requires durable") {
		t.Fatalf("expected capture guard, got %v", err)
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM leases`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("count=%d err=%v", count, err)
	}
}

func TestLeaseFenceAndReleaseRejectUnsafeCaptureJournal(t *testing.T) {
	s := reviewService(t, t.TempDir(), "owner", "wake", nil)
	ok, token, err := s.leases.TryAcquire("topic", 2, "owner", "role", 30)
	if err != nil || !ok {
		t.Fatalf("acquire: %v", err)
	}
	db := s.store.DB()
	if _, err := db.Exec(`CREATE TABLE inbox_capture_meta (singleton INTEGER)`); err != nil {
		t.Fatal(err)
	}
	var mode string
	if err := db.QueryRow(`PRAGMA journal_mode=DELETE`).Scan(&mode); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`PRAGMA journal_mode=OFF`).Scan(&mode); err != nil || !strings.EqualFold(mode, "off") {
		t.Fatalf("mode=%s err=%v", mode, err)
	}
	ran := false
	err = s.leases.withLease("topic", 2, "owner", "role", token, func() error { ran = true; return nil })
	if err == nil || ran {
		t.Fatalf("fence err=%v ran=%v", err, ran)
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM leases`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("rejected fence changed lease: count=%d err=%v", count, err)
	}
	// The next writer repairs the connection before allowing the release.
	s.leases.Release("topic", 2, "owner", "role", token)
	if err := db.QueryRow(`SELECT count(*) FROM leases`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("repaired release count=%d err=%v", count, err)
	}
	if err := db.QueryRow(`PRAGMA journal_mode`).Scan(&mode); err != nil || strings.EqualFold(mode, "off") || strings.EqualFold(mode, "memory") {
		t.Fatalf("release did not repair journal: mode=%s err=%v", mode, err)
	}
}
