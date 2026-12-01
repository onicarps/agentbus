package worker

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/onicarps/agentbus-go/internal/store"
)

func TestSymlinkDotDotMissingSuffixDispatch(t *testing.T) {
	ws := t.TempDir()
	if err := os.MkdirAll(filepath.Join(ws, "real", "sub"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(ws, "real", "sub"), filepath.Join(ws, "link")); err != nil {
		t.Skipf("symlink: %v", err)
	}
	raw := filepath.Join(ws, "link") + string(filepath.Separator) + ".." + string(filepath.Separator) + filepath.Join("missing", "Wake")
	want := filepath.Join(ws, "real", "missing", "Wake")
	cfg := &Config{WorkerID: "a", Role: "a", OnTask: []OnTaskAction{{Write: &WriteAction{Path: raw}}}}
	other := &Config{WorkerID: "b", Role: "b", OnTask: []OnTaskAction{{Write: &WriteAction{Path: want}}}}
	if err := ValidateWorkspaceWorkerConfigs(ws, cfg, other); err == nil {
		t.Fatal("missing-suffix alias accepted")
	}
	ev := store.Event{EventID: 1, Topic: "test", Payload: map[string]any{"message": "preserved"}}
	if err := writeWake(cfg, ws, raw, ev); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(want); err != nil {
		t.Fatalf("intended snapshot absent: %v", err)
	}
	if _, err := os.Stat(filepath.Join(ws, "missing", "Wake")); !os.IsNotExist(err) {
		t.Fatalf("lexical destination was used: %v", err)
	}
	if !fileWakesPersisted(cfg, ws, ev.EventID, nil) {
		t.Fatal("dispatch persistence resolver disagrees")
	}
}
