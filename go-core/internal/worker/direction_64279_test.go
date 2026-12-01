package worker

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestDirectionWebhookConfigurationChangesRequireReconciliation(t *testing.T) {
	for _, change := range []string{"mode", "url", "token"} {
		t.Run(change, func(t *testing.T) {
			ws := t.TempDir()
			s := reviewService(t, ws, "owner", "wake", nil)
			ev := reviewEvent(t, s)
			if _, err := DispatchWithStore(s.cfg, ws, ev, s.store); err != nil {
				t.Fatal(err)
			}
			if _, err := s.store.DB().Exec("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'"); err != nil {
				t.Fatal(err)
			}
			if _, err := DispatchWithStore(s.cfg, ws, ev, s.store); err != nil {
				t.Fatalf("unchanged repeat: %v", err)
			}
			if _, err := s.store.DB().Exec("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'"); err != nil {
				t.Fatal(err)
			}
			switch change {
			case "mode":
				s.cfg.WakeMode = "webhook"
			case "url":
				s.cfg.WebhookUrl = "http://127.0.0.1:1/changed"
			case "token":
				s.cfg.WebhookToken = "fixture-only"
			}
			_, err := DispatchWithStore(s.cfg, ws, ev, s.store)
			var persistence *wakePersistenceError
			if !errors.As(err, &persistence) || !strings.Contains(err.Error(), "wake action configuration changed; reconcile") {
				t.Fatalf("configuration change accepted: %v", err)
			}
		})
	}
}

func TestDirectionTakeoverReconcilesDisplacedExecution(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX command fixture")
	}
	for _, uncertain := range []bool{true, false} {
		t.Run(map[bool]string{true: "uncertain", false: "completed"}[uncertain], func(t *testing.T) {
			ws := t.TempDir()
			actions := []OnTaskAction{
				{Exec: &ExecAction{Command: []string{"/bin/sh", "-c", "echo run >> effects"}}},
				{Write: &WriteAction{Path: "wake"}},
			}
			a := reviewService(t, ws, "a", "wake", actions)
			ev := reviewEvent(t, a)
			if err := os.Mkdir(filepath.Join(ws, "wake"), 0700); err != nil {
				t.Fatal(err)
			}
			if _, err := a.Once(); err == nil {
				t.Fatal("expected incomplete file delivery")
			}
			if err := os.Remove(filepath.Join(ws, "wake")); err != nil {
				t.Fatal(err)
			}
			p, err := readWakeProgress(ws, "a", ev.EventID)
			if err != nil {
				t.Fatal(err)
			}
			if uncertain {
				p.InFlight = "0"
				delete(p.Executed, "0")
				if err := saveWakeProgress(ws, p); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := a.store.DB().Exec("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'"); err != nil {
				t.Fatal(err)
			}
			b := reviewService(t, ws, "b", "wake", actions)
			for retry := 0; retry < 2; retry++ {
				_, err = b.Once()
				if uncertain {
					var persistence *wakePersistenceError
					if !errors.As(err, &persistence) || !strings.Contains(err.Error(), "displaced owner a") {
						t.Fatalf("uncertain takeover not refused: %v", err)
					}
					if cur, err := LoadCursor(b.cursorPath()); err != nil || cur != 0 {
						t.Fatalf("uncertain cursor error=%v val=%d", err, cur)
					}
				} else if err != nil {
					t.Fatal(err)
				}
			}
			body, err := os.ReadFile(filepath.Join(ws, "effects"))
			if err != nil || string(body) != "run\n" {
				t.Fatalf("repeated displaced execution: %q %v", body, err)
			}
			if !uncertain {
				inherited, err := readWakeProgress(ws, "b", ev.EventID)
				if err != nil || !inherited.Executed["0"] {
					t.Fatalf("completed exec not inherited: %+v %v", inherited, err)
				}
			}
		})
	}
}

func TestDirectionUnsettledWebhookKeepsCursorAndPeerBlocked(t *testing.T) {
	ws := t.TempDir()
	failServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer failServer.Close()
	s := reviewService(t, ws, "owner", "unused", []OnTaskAction{})
	s.cfg.WakeMode, s.cfg.WebhookUrl = "webhook", failServer.URL
	ev := reviewEvent(t, s)
	// No store escalation is available through Dispatch, and spillover is blocked.
	if err := os.WriteFile(filepath.Join(ws, ".agentbus/dead-letter"), []byte("blocked"), 0600); err != nil {
		t.Fatal(err)
	}
	for retry := 0; retry < 2; retry++ {
		_, err := Dispatch(s.cfg, ws, ev)
		var persistence *wakePersistenceError
		if !errors.As(err, &persistence) {
			t.Fatalf("unsettled delivery not retryable: %v", err)
		}
		if ownerWakesPersisted(ws, s.cfg.WorkerID, ev.EventID) {
			t.Fatal("peer accepted unsettled webhook")
		}
		// Also refuse old false-complete receipts, not only newly written ones.
		p, err := readWakeProgress(ws, s.cfg.WorkerID, ev.EventID)
		if err != nil {
			t.Fatal(err)
		}
		p.Complete = true
		if err := saveWakeProgress(ws, p); err != nil {
			t.Fatal(err)
		}
		if ownerWakesPersisted(ws, s.cfg.WorkerID, ev.EventID) {
			t.Fatal("peer accepted legacy false-complete receipt")
		}
	}
}

func TestDirectionStandaloneAnchorDoesNotMoveAfterMkdir(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "WAKE.json.d")
	before, err := wakeDirAnchor(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(path, 0700); err != nil {
		t.Fatal(err)
	}
	after, err := wakeDirAnchor(path)
	if err != nil || before != after || after == path {
		t.Fatalf("unstable directory barrier: before=%s after=%s err=%v", before, after, err)
	}
}

func TestDirectionLeaseLostDuringExecCannotFinalizeReceiptOrCursor(t *testing.T) {
	python := os.Getenv("AGENTBUS_INBOX_TEST_PYTHON")
	if python == "" {
		t.Skip("cross-runtime Python toolchain required")
	}
	for _, loss := range []string{"expiry", "takeover"} {
		t.Run(loss, func(t *testing.T) {
			ws := t.TempDir()
			sql := "UPDATE leases SET expires_at='2000-01-01T00:00:00Z'"
			if loss == "takeover" {
				sql = "UPDATE leases SET owner_id='replacement', lease_id='new-token'"
			}
			code := "import sqlite3; c=sqlite3.connect('.agentbus/events.db'); c.execute(\"" + sql + "\"); c.commit(); c.close()"
			s := reviewService(t, ws, "a", "wake", []OnTaskAction{
				{Exec: &ExecAction{Command: []string{python, "-c", code}}},
				{Write: &WriteAction{Path: "wake"}},
			})
			ev := reviewEvent(t, s)
			_, err := s.Once()
			if loss == "expiry" {
				if err != nil {
					t.Fatalf("current-token observed outcome could not renew: %v", err)
				}
				p, err := readWakeProgress(ws, "a", ev.EventID)
				if err != nil || p.InFlight != "" || !p.Complete || !p.Executed["0"] {
					t.Fatalf("known outcome not finalized: %+v %v", p, err)
				}
				if cur, _ := LoadCursor(s.cursorPath()); cur != ev.EventID {
					t.Fatal("renewed current owner did not advance")
				}
				return
			}
			var persistence *wakePersistenceError
			if !errors.As(err, &persistence) || !strings.Contains(err.Error(), "lease lost or expired") {
				t.Fatalf("stale finalization accepted: %v", err)
			}
			p, err := readWakeProgress(ws, "a", ev.EventID)
			if err != nil || p.InFlight != "0" || p.Complete || p.Executed["0"] {
				t.Fatalf("stale receipt finalized: %+v %v", p, err)
			}
			if cur, err := LoadCursor(s.cursorPath()); err != nil || cur != 0 {
				t.Fatalf("stale worker cursor error=%v val=%d", err, cur)
			}
			if _, err := os.Stat(filepath.Join(ws, "wake")); !os.IsNotExist(err) {
				t.Fatalf("stale worker wrote attention: %v", err)
			}
		})
	}
}

func TestUnsettledWebhookDoesNotAdvanceServiceCursor(t *testing.T) {
	ws := t.TempDir()
	failServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer failServer.Close()
	s := reviewService(t, ws, "owner", "unused", []OnTaskAction{})
	s.cfg.WakeMode, s.cfg.WebhookUrl = "webhook", failServer.URL
	ev := reviewEvent(t, s)
	if _, err := s.store.DB().Exec(`CREATE TRIGGER reject_dead_letter BEFORE INSERT ON events WHEN NEW.topic='okf/dead-letter' BEGIN SELECT RAISE(ABORT, 'blocked'); END`); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, ".agentbus/dead-letter"), []byte("blocked"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Once(); err == nil {
		t.Fatal("expected unsettled delivery")
	}
	cur, err := LoadCursor(s.cursorPath())
	if err != nil {
		t.Fatal(err)
	}
	if cur >= ev.EventID {
		t.Fatalf("cursor advanced to %d past unsettled event %d", cur, ev.EventID)
	}
}
