package store

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestSQLFixtureStopReleasesBackgroundCallbackBeforeClose(t *testing.T) {
	d := newEvent64323GatedSQLite(t)
	s, err := openWithDriver(t.TempDir(), d)
	if err != nil {
		t.Fatal(err)
	}
	statementDone := make(chan struct{})
	statementResult := make(chan error, 1)
	// Register before launching SQL, just like the cancellation tests' deferred
	// cleanup. Stop must precede Close, which waits for physical SQL completion.
	defer func() {
		d.stopSQL()
		d.stopSQL() // Explicit release and deferred cleanup may both stop it.
		closed := make(chan error, 1)
		go func() { closed <- s.Close() }()
		select {
		case err := <-closed:
			if err != nil {
				t.Errorf("cleanup Close: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("fixture cleanup could not close the store")
		}
		event64323Await(t, statementDone, 5*time.Second, "background SQL cleanup")
		if err := <-statementResult; err == nil {
			t.Error("stopped SQL unexpectedly succeeded")
		}
		if live := d.live.Load(); live != 0 {
			t.Errorf("%d physical connections remain after cleanup", live)
		}
	}()
	go func() {
		// Bypass managed contexts deliberately: Background.Done is nil, the
		// failure mode this fixture must clean up without relying on Close.
		_, err := s.db.ExecContext(context.Background(),
			fmt.Sprintf("SELECT event64323_started(%d) -- event64323-long", d.id))
		statementResult <- err
		close(statementDone)
	}()
	select {
	case <-d.statements:
	case <-time.After(5 * time.Second):
		t.Fatal("background SQL never reached the callback")
	}
	select {
	case <-statementDone:
		t.Fatal("SQL callback did not remain blocked")
	default:
	}
}
