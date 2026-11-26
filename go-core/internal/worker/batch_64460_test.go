package worker

import (
	"os"
	"path/filepath"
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
