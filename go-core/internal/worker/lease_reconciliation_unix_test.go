//go:build !windows

package worker

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestSlowReconciliationDoesNotConsumeAcquiredLeaseTTL(t *testing.T) {
	ws := t.TempDir()
	s := reviewService(t, ws, "successor", "wake", nil)
	ev := reviewEvent(t, s)
	resource := s.leases.resourcePath(ev.Topic, ev.EventID, s.cfg.Role)
	if _, err := s.store.DB().Exec(`INSERT INTO leases VALUES(?,?,?,?,?)`, "old", resource, "old", "2000-01-01T00:00:00Z", "2000-01-01T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
	p, err := loadWakeProgress(ws, "old", ev.EventID, ev)
	if err != nil {
		t.Fatal(err)
	}
	p.Actions = "partial"
	p.Executed["0"] = true
	body, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	path := wakeProgressPath(ws, "old", ev.EventID)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(path, 0600); err != nil {
		t.Fatal(err)
	}
	// Opening both ends signals actual entry into receipt reconciliation.
	// Replace the path with a regular receipt for subsequent rereads.
	type acquisition struct {
		ok    bool
		token string
		err   error
	}
	result := make(chan acquisition, 1)
	var writer *os.File
	joined := false
	t.Cleanup(func() {
		if writer == nil {
			if fd, err := unix.Open(path, unix.O_RDWR|unix.O_NONBLOCK, 0600); err == nil {
				writer = os.NewFile(uintptr(fd), path)
			}
		}
		_ = os.WriteFile(path+".regular", body, 0600)
		_ = os.Rename(path+".regular", path)
		if writer != nil {
			_, _ = writer.Write(body)
			_ = writer.Close()
		}
		if !joined {
			select {
			case <-result:
			case <-time.After(5 * time.Second):
				t.Error("acquisition cleanup did not join")
			}
		}
	})
	go func() {
		ok, token, err := s.leases.TryAcquire(ev.Topic, ev.EventID, "successor", s.cfg.Role, 1, ev)
		result <- acquisition{ok, token, err}
	}()
	fd, err := unix.Open(path, unix.O_WRONLY|unix.O_NONBLOCK, 0600)
	deadline := time.Now().Add(5 * time.Second)
	for err == unix.ENXIO && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
		fd, err = unix.Open(path, unix.O_WRONLY|unix.O_NONBLOCK, 0600)
	}
	if err != nil {
		t.Fatal(err)
	}
	writer = os.NewFile(uintptr(fd), path)
	if err := os.WriteFile(path+".regular", body, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path+".regular", path); err != nil {
		t.Fatal(err)
	}
	// Deliberately spend more than the requested TTL in the open FIFO read.
	time.Sleep(1100 * time.Millisecond)
	reconciled := time.Now()
	if _, err := writer.Write(body); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	var got acquisition
	select {
	case got = <-result:
		joined = true
	case <-time.After(5 * time.Second):
		t.Fatal("acquisition did not return")
	}
	if got.err != nil || !got.ok {
		t.Fatalf("acquire=%v err=%v", got.ok, got.err)
	}
	var acquiredRaw, expiryRaw string
	if err := s.store.DB().QueryRow(`SELECT acquired_at,expires_at FROM leases WHERE resource=?`, resource).Scan(&acquiredRaw, &expiryRaw); err != nil {
		t.Fatal(err)
	}
	acquired, err := time.Parse(time.RFC3339Nano, acquiredRaw)
	if err != nil {
		t.Fatal(err)
	}
	expires, err := time.Parse(time.RFC3339Nano, expiryRaw)
	if err != nil {
		t.Fatal(err)
	}
	if acquired.Before(reconciled) || expires.Sub(acquired) != time.Second {
		t.Fatalf("reconciled=%s acquired=%s expiry=%s", reconciled, acquired, expires)
	}
	called := false
	if err := s.leases.withLeaseStart(ev.Topic, ev.EventID, "successor", s.cfg.Role, got.token, "fresh", func() error { called = true; return nil }); err != nil || !called {
		t.Fatalf("fresh token cannot start: %v", err)
	}
}
