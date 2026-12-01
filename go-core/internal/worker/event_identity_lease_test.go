package worker

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestTakeoverIgnoresSuccessorsOtherEventProgress(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX exec fixture")
	}
	ws := t.TempDir()
	actions := []OnTaskAction{
		{Exec: &ExecAction{Command: []string{"/bin/sh", "-c", "echo first >> effects"}}},
		{Write: &WriteAction{Path: "wake"}},
		{Exec: &ExecAction{Command: []string{"/bin/sh", "-c", "echo second >> effects"}}},
	}
	a := reviewService(t, ws, "a", "wake", actions)
	ev := reviewEvent(t, a)
	if err := os.Mkdir(filepath.Join(ws, "wake"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Once(); err == nil {
		t.Fatal("expected partial dispatch")
	}
	stale, err := readWakeProgress(ws, "a", ev.EventID)
	if err != nil {
		t.Fatal(err)
	}
	other := ev
	other.ProducerID = "another"
	stale.EventIdentity, err = eventIdentity(other)
	if err != nil {
		t.Fatal(err)
	}
	stale.Owner, stale.InFlight = "b", "2"
	stale.Executed["2"] = true
	stale.WebhookDeliveryKey = "other-event"
	stale.WebhookBody = []byte(`{"other":true}`)
	stale.Result = DispatchResult{WebhookAttempted: true, WebhookOK: true}
	if err := saveWakeProgress(ws, stale); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(ws, "wake")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.store.DB().Exec("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'"); err != nil {
		t.Fatal(err)
	}
	b := reviewService(t, ws, "b", "wake", actions)
	if _, err := b.Once(); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(ws, "effects"))
	if err != nil || string(body) != "first\nsecond\n" {
		t.Fatalf("matching displaced exec lost or stale own exec inherited: %q %v", body, err)
	}
	p, err := readWakeProgress(ws, "b", ev.EventID)
	if err != nil || !p.Complete || p.WebhookDeliveryKey != "" || len(p.WebhookBody) != 0 || p.Result.WebhookAttempted {
		t.Fatalf("stale own webhook state inherited: %+v %v", p, err)
	}
}
