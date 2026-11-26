package store

import (
	"context"
	"errors"
	"testing"
)

func TestCanceledPublishIsNotAdmitted(t *testing.T) {
	s := &EventStore{writeCh: make(chan PublishRequest, 1), closed: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := s.Publish(ctx, PublishRequest{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	if len(s.writeCh) != 0 {
		t.Fatal("canceled request was admitted to writer")
	}
}
