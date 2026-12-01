package worker

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/onicarps/agentbus-go/internal/store"
)

func TestDeliveryKeyUsesOnlyValidWorkspaceID(t *testing.T) {
	cfg := DefaultConfig()
	ev := store.Event{EventID: 42, Topic: "okf/handoff"}
	a, b := t.TempDir(), t.TempDir()
	for _, dir := range []string{a, b} {
		if err := os.MkdirAll(filepath.Join(dir, ".agentbus"), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, ".agentbus", "workspace_id"), []byte("invalid"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if webhookDeliveryKey(a, cfg, ev) == webhookDeliveryKey(b, cfg, ev) {
		t.Fatal("invalid IDs collapsed distinct namespaces")
	}
	for _, dir := range []string{a, b} {
		if err := os.WriteFile(filepath.Join(dir, ".agentbus", "workspace_id"), []byte("b48a3858-1ce0-468a-9c25-1e58000df812\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if webhookDeliveryKey(a, cfg, ev) != webhookDeliveryKey(b, cfg, ev) {
		t.Fatal("valid shared workspace ID did not establish namespace")
	}
}

func TestLegacyMissingMarkerWithoutLeaseRetained(t *testing.T) {
	ws := t.TempDir()
	s := reviewService(t, ws, "owner", "wake", nil)
	old := filepath.Join(t.TempDir(), "missing", ".agentbus", "wake-locks", "topic", "42", "role")
	if _, err := s.store.DB().Exec(`INSERT INTO wake_claim_starts VALUES(?,?,?,?)`, old, "owner", "nonce", "2026-01-01T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
	if _, err := NewLeaseStore(s.store.DB(), ws); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := s.store.DB().QueryRow(`SELECT count(*) FROM wake_claim_starts WHERE resource=?`, old).Scan(&count); err != nil || count != 1 {
		t.Fatalf("marker count=%d err=%v", count, err)
	}
	if _, err := s.store.DB().Exec(`INSERT INTO leases VALUES(?,?,?,?,?)`, "old", old, "owner", "2026-01-01T00:00:00Z", "2099-01-01T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
	if _, err := NewLeaseStore(s.store.DB(), ws); err == nil {
		t.Fatal("unresolvable active lease accepted")
	}
}

func TestWorkerCursorWaitsAtPendingApprovalBarrierUntilApproved(t *testing.T) {
	ws := t.TempDir()
	s := reviewService(t, ws, "worker", "wake", nil)
	first, _, err := s.store.Publish(context.Background(), store.PublishRequest{
		Topic:         "review/work",
		ProducerID:    "prod",
		SchemaVersion: "1.0",
		Payload:       map[string]any{"n": 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.store.DB().Exec(`UPDATE events SET status='PENDING_APPROVAL' WHERE event_id=?`, first.EventID); err != nil {
		t.Fatal(err)
	}
	high, _, err := s.store.Publish(context.Background(), store.PublishRequest{
		Topic:         "review/work",
		ProducerID:    "prod",
		SchemaVersion: "1.0",
		Payload:       map[string]any{"n": 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	matched, err := s.Once()
	if err != nil || matched != 0 {
		t.Fatalf("matched=%d err=%v, want 0 while event 1 pending approval", matched, err)
	}
	if cur, err := LoadCursor(s.cursorPath()); err != nil || cur != 0 {
		t.Fatalf("cursor advanced past pending approval: cur=%d err=%v", cur, err)
	}
	if _, err := s.store.DB().Exec(`UPDATE events SET status='PUBLISHED' WHERE event_id=1`); err != nil {
		t.Fatal(err)
	}
	matched, err = s.Once()
	if err != nil || matched != 2 {
		t.Fatalf("matched=%d err=%v, want 2 after approval", matched, err)
	}
	if cur, err := LoadCursor(s.cursorPath()); err != nil || cur != high.EventID {
		t.Fatalf("cursor=%d want=%d err=%v", cur, high.EventID, err)
	}
}

func TestLoadWakeProgressRejectsMissingIdentityOrExecuted(t *testing.T) {
	ws := t.TempDir()
	path := wakeProgressPath(ws, "owner", 7)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{`{"complete":true}`, `{"owner":"owner","event_id":7,"complete":true}`} {
		if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := readWakeProgress(ws, "owner", 7); err == nil {
			t.Fatalf("accepted partial checkpoint %s", raw)
		}
	}
}

func TestWebhookTakeoverAlignsHeaderWithBody(t *testing.T) {
	ws := t.TempDir()
	var mu sync.Mutex
	var headers []string
	var bodyIDs []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var wf WakeFile
		if err := json.NewDecoder(r.Body).Decode(&wf); err != nil {
			t.Error(err)
		}
		mu.Lock()
		headers = append(headers, r.Header.Get("X-AgentBus-Worker-Id"))
		bodyIDs = append(bodyIDs, wf.WorkerID)
		n := len(headers)
		mu.Unlock()
		if n <= webhookMaxTries {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer server.Close()
	a := reviewService(t, ws, "a", "unused", []OnTaskAction{})
	a.cfg.WakeMode, a.cfg.WebhookUrl = "webhook", server.URL
	_ = reviewEvent(t, a)
	if _, err := a.store.DB().Exec(`CREATE TRIGGER reject_dead_letter BEFORE INSERT ON events WHEN NEW.topic='okf/dead-letter' BEGIN SELECT RAISE(ABORT, 'blocked'); END`); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(ws, ".agentbus/dead-letter"), []byte("blocked"), 0o600)
	if _, err := a.Once(); err == nil {
		t.Fatal("first delivery should remain unsettled")
	}
	mu.Lock()
	firstAttempts := len(headers)
	mu.Unlock()
	if firstAttempts != webhookMaxTries {
		t.Fatalf("first worker made %d attempts", firstAttempts)
	}
	if _, err := a.store.DB().Exec("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'"); err != nil {
		t.Fatal(err)
	}
	b := reviewService(t, ws, "b", "unused", []OnTaskAction{})
	b.cfg.WakeMode, b.cfg.WebhookUrl = "webhook", server.URL
	if _, err := b.Once(); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(headers) != firstAttempts+1 {
		t.Fatalf("unexpected webhook attempts: %v", headers)
	}
	for i := range headers {
		if headers[i] != "a" || bodyIDs[i] != "a" {
			t.Fatalf("attempt %d header=%q body=%q, want worker a on original and takeover", i, headers[i], bodyIDs[i])
		}
	}
}

func TestExecErrorOmitsCommandDetails(t *testing.T) {
	ws := t.TempDir()
	s := reviewService(t, ws, "a", "wake", []OnTaskAction{{
		Exec: &ExecAction{Command: []string{"/nonexistent-agentbus-test-binary"}},
	}})
	ev := reviewEvent(t, s)
	_, err := Dispatch(s.cfg, ws, ev)
	if err == nil || err.Error() != "exec action 0 failed" {
		t.Fatalf("expected generic exec diagnostic, got %v", err)
	}
}

func TestTraverseOnlyParentAllowedForExternalWakeDir(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("POSIX non-root chmod test")
	}
	root := t.TempDir()
	tenant := filepath.Join(root, "tenant")
	out := filepath.Join(tenant, "out")
	if err := os.MkdirAll(out, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(tenant, 0o111); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(tenant, 0o700) })
	target := filepath.Join(out, "sub", "WAKE.json")
	if err := writeWakeBytes(target, []byte(`{}`)); err != nil {
		t.Fatalf("external wake under traverse-only parent failed: %v", err)
	}
}
