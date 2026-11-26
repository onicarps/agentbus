//go:build !windows

package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestDirection64297CloseCancelsAbandonedTransactionAndRejectsNewWork(t *testing.T) {
	ws := t.TempDir()
	s, err := Open(ws)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	tx, err := s.DB().Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("CREATE TABLE canceled_tx(value INTEGER)"); err != nil {
		t.Fatal(err)
	}
	published := make(chan error, 1)
	go func() {
		_, _, err := s.Publish(context.Background(), PublishRequest{
			Topic: "test/drain", ProducerID: "test", SchemaVersion: "1.0", Payload: map[string]any{},
		})
		published <- err
	}()
	start := time.Now()
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	select {
	case <-s.closed:
	case <-time.After(time.Second):
		t.Fatal("shutdown did not start")
	}
	if _, err := s.DB().Begin(); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("new transaction admitted: %v", err)
	}
	if _, err := s.DB().Exec("SELECT 1"); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("new operation admitted: %v", err)
	}
	if _, _, err := s.Publish(context.Background(), PublishRequest{}); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("new publish admitted: %v", err)
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("abandoned transaction exceeded shutdown cancellation bound")
	}
	if elapsed := time.Since(start); elapsed < 4*time.Second {
		t.Fatal("transaction was not given its drain grace")
	}
	select {
	case err := <-published:
		if err != nil && !errors.Is(err, ErrStoreClosed) {
			t.Fatal(err)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("publish did not finish")
	}
	if err := tx.Commit(); err == nil {
		t.Fatal("abandoned transaction could commit after unlock")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(ws)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var count int
	if err := reopened.DB().QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE name='canceled_tx'").Scan(&count); err != nil || count != 0 {
		t.Fatalf("canceled transaction was not rolled back: %d %v", count, err)
	}
}

func TestDirection64297CloseDrainsBorrowedTransactionBeforeUnlock(t *testing.T) {
	ws := t.TempDir()
	s, err := Open(ws)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	tx, err := s.DB().Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	if _, err := tx.Exec("CREATE TABLE borrowed_tx(value INTEGER)"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Close() }()
	select {
	case <-s.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("close did not begin")
	}
	if _, err := s.DB().Begin(); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("new work admitted during close: %v", err)
	}
	probe, err := os.OpenFile(filepath.Join(ws, ".agentbus/restore.lock"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	err = syscall.Flock(int(probe.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err == nil {
		syscall.Flock(int(probe.Fd()), syscall.LOCK_UN)
		t.Error("restore admitted while borrowed transaction remained open")
	} else if !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("shutdown did not finish")
	}
	if err := syscall.Flock(int(probe.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
}
