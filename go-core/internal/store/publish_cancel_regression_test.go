package store

import (
	"context"
	"errors"
	"modernc.org/sqlite"
	"testing"
	"time"
)

type blockedPublishValue struct {
	entered chan struct{}
	release chan struct{}
}

func (v blockedPublishValue) MarshalJSON() ([]byte, error) {
	close(v.entered)
	<-v.release
	return []byte(`1`), nil
}
func TestCanceledPublishWithUnbufferedResultDoesNotBlockClose(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, _, err := s.Publish(ctx, PublishRequest{Topic: "test", ProducerID: "codex", Payload: map[string]any{"value": blockedPublishValue{entered, release}}, Result: make(chan PublishResult)})
		result <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("writer did not enter marshal")
	}
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("publish: %v", err)
	}
	close(release)
	done := make(chan error, 1)
	go func() { done <- s.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close blocked after canceled Publish")
	}
}
func TestOpenSnapshotsJournalSetting(t *testing.T) {
	t.Setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
	s, err := openWithDriverAndHook(t.TempDir(), &sqlite.Driver{}, func(*EventStore) { t.Setenv("AGENTBUS_SQLITE_JOURNAL", "invalid") })
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var mode string
	if err := s.db.QueryRow(`PRAGMA journal_mode`).Scan(&mode); err != nil || mode != "delete" {
		t.Fatalf("journal %q: %v", mode, err)
	}
}
