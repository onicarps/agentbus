package worker

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/onicarps/agentbus-go/internal/store"
)

func TestChangedEventCannotInheritProgress(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX exec fixture")
	}
	for _, state := range []string{"complete", "partial", "in-flight", "pending", "webhook"} {
		t.Run(state, func(t *testing.T) {
			ws := t.TempDir()
			s := reviewService(t, ws, "owner", "unused", []OnTaskAction{
				{Exec: &ExecAction{Command: []string{"/bin/sh", "-c", "echo run >> effects"}}},
			})
			ev := reviewEvent(t, s)
			if _, err := DispatchWithStore(s.cfg, ws, ev, s.store); err != nil {
				t.Fatal(err)
			}
			if !ownerWakesPersisted(ws, "owner", ev.EventID, ev) || ownerWakesPersisted(ws, "owner", ev.EventID) {
				t.Fatal("exec-only completion requires matching event identity")
			}
			p, err := readWakeProgress(ws, "owner", ev.EventID)
			if err != nil {
				t.Fatal(err)
			}
			switch state {
			case "partial":
				p.Complete = false
			case "in-flight", "pending":
				p.Complete, p.InFlight = false, "0"
				p.ClaimPending = state == "pending"
			case "webhook":
				p.WebhookDeliveryKey = "stale-key"
				p.WebhookBody = []byte(`{"stale":true}`)
				p.Result = DispatchResult{WebhookAttempted: true, WebhookOK: true}
			}
			if err := saveWakeProgress(ws, p); err != nil {
				t.Fatal(err)
			}
			if state == "partial" || state == "in-flight" {
				if _, err := s.store.DB().Exec("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'"); err != nil {
					t.Fatal(err)
				}
			}
			// Producer is immutable but is not present in the file wake payload.
			ev.ProducerID = "different-producer"
			if ownerWakesPersisted(ws, "owner", ev.EventID, ev) {
				t.Fatal("changed event inherited exec-only peer completion")
			}
			if _, err := DispatchWithStore(s.cfg, ws, ev, s.store); err != nil {
				t.Fatal(err)
			}
			body, err := os.ReadFile(filepath.Join(ws, "effects"))
			if err != nil || string(body) != "run\nrun\n" {
				t.Fatalf("new effect skipped: %q %v", body, err)
			}
			p, err = readWakeProgress(ws, "owner", ev.EventID)
			if err != nil || p.WebhookDeliveryKey != "" || len(p.WebhookBody) != 0 || p.Result.WebhookAttempted {
				t.Fatalf("inherited webhook state: %+v %v", p, err)
			}
			// Identical-event retry must still deduplicate.
			if _, err := DispatchWithStore(s.cfg, ws, ev, s.store); err != nil {
				t.Fatal(err)
			}
			body, err = os.ReadFile(filepath.Join(ws, "effects"))
			if err != nil || string(body) != "run\nrun\n" {
				t.Fatalf("matching retry replayed: %q %v", body, err)
			}
		})
	}
}

func TestEventIdentityCoversImmutableMetadata(t *testing.T) {
	ev := store.Event{EventID: 7, Topic: "test", ProducerID: "p", Timestamp: "time",
		SchemaVersion: "1.0", Payload: map[string]any{"z": 1, "a": map[string]any{"b": 2, "a": 1}}}
	base, err := eventIdentity(ev)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"event_id", "topic", "producer_id", "timestamp", "schema_version",
		"payload", "causation_id", "idempotency_key", "trace_id", "span_id", "parent_span_id"} {
		t.Run(field, func(t *testing.T) {
			body, _ := json.Marshal(ev)
			var fields map[string]any
			if err := json.Unmarshal(body, &fields); err != nil {
				t.Fatal(err)
			}
			switch field {
			case "event_id", "causation_id":
				fields[field] = 42
			case "payload":
				fields[field] = map[string]any{"different": true}
			default:
				fields[field] = "different"
			}
			body, _ = json.Marshal(fields)
			var changed store.Event
			if err := json.Unmarshal(body, &changed); err != nil {
				t.Fatal(err)
			}
			if got, err := eventIdentity(changed); err != nil || got == base {
				t.Fatalf("%s omitted: %s %v", field, got, err)
			}
		})
	}
	ev.Status = "processed"
	ev.Payload = map[string]any{"a": map[string]any{"a": 1, "b": 2}, "z": 1}
	if got, err := eventIdentity(ev); err != nil || got != base {
		t.Fatalf("mutable status/object key order changed identity: %s %v", got, err)
	}
	ev.Payload["invalid"] = make(chan int)
	if _, err := eventIdentity(ev); err == nil {
		t.Fatal("accepted unencodable payload")
	}
}

func TestChangedEventPeerCursorAndTakeover(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX exec fixture")
	}
	for _, state := range []string{"complete", "partial", "in-flight", "pending"} {
		t.Run(state, func(t *testing.T) {
			ws := t.TempDir()
			actions := []OnTaskAction{{Exec: &ExecAction{Command: []string{"/bin/sh", "-c", "echo run >> effects"}}}}
			a := reviewService(t, ws, "a", "unused", actions)
			ev := reviewEvent(t, a)
			if _, err := DispatchWithStore(a.cfg, ws, ev, a.store); err != nil {
				t.Fatal(err)
			}
			p, err := readWakeProgress(ws, "a", ev.EventID)
			if err != nil {
				t.Fatal(err)
			}
			if state != "complete" {
				p.Complete = false
			}
			if state == "in-flight" || state == "pending" {
				p.InFlight, p.ClaimPending = "0", state == "pending"
			}
			if err := saveWakeProgress(ws, p); err != nil {
				t.Fatal(err)
			}
			if _, err := a.store.DB().Exec("UPDATE events SET producer_id='changed' WHERE event_id=?", ev.EventID); err != nil {
				t.Fatal(err)
			}
			b := reviewService(t, ws, "b", "unused", actions)
			if _, err := b.Once(); err == nil {
				t.Fatal("live old owner falsely justified peer cursor advancement")
			}
			if cur, err := LoadCursor(b.cursorPath()); err != nil || cur != 0 {
				t.Fatalf("cursor=%d err=%v", cur, err)
			}
			if _, err := a.store.DB().Exec("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'"); err != nil {
				t.Fatal(err)
			}
			if _, err := b.Once(); err != nil {
				t.Fatalf("stale displaced state blocked fresh event: %v", err)
			}
			body, err := os.ReadFile(filepath.Join(ws, "effects"))
			if err != nil || string(body) != "run\nrun\n" {
				t.Fatalf("takeover skipped new effect: %q %v", body, err)
			}
			if cur, err := LoadCursor(b.cursorPath()); err != nil || cur != ev.EventID {
				t.Fatalf("cursor=%d err=%v", cur, err)
			}
		})
	}
}

func TestEventIdentityRequiredAtReceiptRereads(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX exec fixture")
	}
	for _, boundary := range []string{"claim", "start", "result", "release"} {
		t.Run(boundary, func(t *testing.T) {
			ws := t.TempDir()
			s := reviewService(t, ws, "owner", "unused", []OnTaskAction{
				{Exec: &ExecAction{Command: []string{"/bin/sh", "-c", "echo run >> effects"}}},
			})
			ev := reviewEvent(t, s)
			other := ev
			other.Timestamp = "different"
			otherIdentity, err := eventIdentity(other)
			if err != nil {
				t.Fatal(err)
			}
			inject := func() {
				p, err := readWakeProgress(ws, "owner", ev.EventID)
				if err != nil {
					t.Fatal(err)
				}
				p.EventIdentity = otherIdentity
				if boundary == "claim" {
					p.Executed["0"], p.Complete = true, true
				}
				if err := saveWakeProgress(ws, p); err != nil {
					t.Fatal(err)
				}
			}
			calls := 0
			fence := func(work func() error) error {
				calls++
				if (boundary == "claim" && calls == 1) || (boundary == "start" && calls == 2) {
					inject()
				}
				err := work()
				if boundary == "release" && calls == 1 {
					inject()
					return errors.New("claim commit failed")
				}
				return err
			}
			outcome := func(work func() error) error {
				inject()
				return work()
			}
			if boundary != "result" {
				outcome = func(work func() error) error { return work() }
			}
			_, err = dispatchWithFence(s.cfg, ws, ev, nil, fence, outcome)
			if boundary == "claim" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil {
				t.Fatal("changed receipt accepted at fenced reread")
			}
			body, readErr := os.ReadFile(filepath.Join(ws, "effects"))
			if boundary == "claim" || boundary == "result" {
				if readErr != nil || string(body) != "run\n" {
					t.Fatalf("effect=%q err=%v", body, readErr)
				}
			} else if !os.IsNotExist(readErr) {
				t.Fatalf("unstarted effect ran: %q %v", body, readErr)
			}
			if boundary == "release" || boundary == "result" {
				p, err := readWakeProgress(ws, "owner", ev.EventID)
				if err != nil || p.EventIdentity != otherIdentity || p.InFlight != "0" {
					t.Fatalf("overwrote other event receipt: %+v %v", p, err)
				}
			}
		})
	}
}

func TestChangedEventWebhookGetsFreshDeliveryIdentity(t *testing.T) {
	ws := t.TempDir()
	type delivery struct {
		key  string
		body []byte
	}
	deliveries := make(chan delivery, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		select {
		case deliveries <- delivery{r.Header.Get("Idempotency-Key"), body}:
		default:
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	nextDelivery := func() delivery {
		t.Helper()
		select {
		case d := <-deliveries:
			return d
		default:
			t.Fatal("successful dispatch did not POST")
			return delivery{}
		}
	}
	s := reviewService(t, ws, "owner", "unused", []OnTaskAction{})
	s.cfg.WakeMode, s.cfg.WebhookUrl = "webhook", server.URL
	ev := reviewEvent(t, s)
	if _, err := DispatchWithStore(s.cfg, ws, ev, s.store); err != nil {
		t.Fatal(err)
	}
	first := nextDelivery()
	p, err := readWakeProgress(ws, "owner", ev.EventID)
	if err != nil {
		t.Fatal(err)
	}
	// A matching unfinished retry retains the original POST bytes and key.
	p.Complete, p.Result.WebhookOK = false, false
	if err := saveWakeProgress(ws, p); err != nil {
		t.Fatal(err)
	}
	if _, err := DispatchWithStore(s.cfg, ws, ev, s.store); err != nil {
		t.Fatal(err)
	}
	retry := nextDelivery()
	if first.key == "" || first.key != retry.key || !bytes.Equal(first.body, retry.body) {
		t.Fatal("matching retry changed delivery identity")
	}
	ev.Payload = map[string]any{"summary": "changed"}
	if _, err := DispatchWithStore(s.cfg, ws, ev, s.store); err != nil {
		t.Fatal(err)
	}
	changed := nextDelivery()
	if changed.key == first.key || bytes.Equal(changed.body, first.body) {
		t.Fatal("changed event inherited webhook delivery identity")
	}
}

func TestLegacyAndPublicationConflictsRemainHeld(t *testing.T) {
	for _, conflict := range []string{"legacy-complete", "legacy-partial", "legacy-in-flight", "legacy-pending",
		"unsupported", "snapshot", "mailbox"} {
		t.Run(conflict, func(t *testing.T) {
			ws := t.TempDir()
			s := reviewService(t, ws, "owner", "wake", nil)
			ev := reviewEvent(t, s)
			if _, err := DispatchWithStore(s.cfg, ws, ev, s.store); err != nil {
				t.Fatal(err)
			}
			p, err := readWakeProgress(ws, "owner", ev.EventID)
			if err != nil {
				t.Fatal(err)
			}
			path := wakeProgressPath(ws, "owner", ev.EventID)
			if conflict == "snapshot" || conflict == "mailbox" {
				path = filepath.Join(ws, "wake")
				if conflict == "snapshot" {
					if err := os.Remove(filepath.Join(path+".d", "00000000000000000001.json")); err != nil {
						t.Fatal(err)
					}
				} else {
					path = filepath.Join(path+".d", "00000000000000000001.json")
					if err := os.Remove(filepath.Join(ws, "wake")); err != nil {
						t.Fatal(err)
					}
				}
				ev.Payload = map[string]any{"summary": "changed"}
			} else {
				p.EventIdentity = ""
				p.Complete = conflict == "legacy-complete"
				if conflict == "legacy-in-flight" || conflict == "legacy-pending" {
					p.InFlight, p.ClaimPending = "0", conflict == "legacy-pending"
				}
				if conflict == "unsupported" {
					p.EventIdentity = "v2:unknown"
				}
				if err := saveWakeProgress(ws, p); err != nil {
					t.Fatal(err)
				}
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if ownerWakesPersisted(ws, "owner", ev.EventID, ev) {
				t.Fatal("ambiguous receipt accepted by peer")
			}
			if _, err := DispatchWithStore(s.cfg, ws, ev, s.store); err == nil {
				t.Fatal("conflict acknowledged")
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatalf("conflicting evidence overwritten: %v", err)
			}
		})
	}
}
