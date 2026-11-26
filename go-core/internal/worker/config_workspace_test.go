package worker

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWorkspaceWorkerWritePaths(t *testing.T) {
	ws := t.TempDir()
	dir := filepath.Join(ws, ".agentbus")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	a := filepath.Join(dir, "worker.a.yaml")
	b := filepath.Join(dir, "worker.b.yaml")
	if err := os.WriteFile(a, []byte("worker_id: a\non_task:\n  - write:\n      path: .agentbus/wake\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(b, []byte("worker_id: b\non_task:\n  - write:\n      path: .agentbus/other/../wake\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(a); err == nil || !strings.Contains(err.Error(), "duplicate write.path") {
		t.Fatalf("duplicate accepted: %v", err)
	}
	if err := os.WriteFile(b, []byte("worker_id: b\non_task:\n  - write:\n      path: .agentbus/wake-b\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(a); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(ws, "alias")
	if err := os.Symlink(dir, alias); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	if err := os.WriteFile(b, []byte("worker_id: b\non_task:\n  - write:\n      path: alias/wake\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(a); err == nil || !strings.Contains(err.Error(), "duplicate write.path") {
		t.Fatalf("aliased duplicate accepted: %v", err)
	}
}
