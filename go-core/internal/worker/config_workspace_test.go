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
	if err := os.WriteFile(a, []byte("worker_id: a\nrole: a\non_task:\n  - write:\n      path: .agentbus/wake\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(b, []byte("worker_id: b\nrole: b\non_task:\n  - write:\n      path: .agentbus/other/../wake\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(a); err == nil || !strings.Contains(err.Error(), "duplicate write.path") {
		t.Fatalf("duplicate accepted: %v", err)
	}
	if err := os.WriteFile(b, []byte("worker_id: b\nrole: b\non_task:\n  - write:\n      path: .agentbus/wake-b\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(a); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(ws, "alias")
	if err := os.Symlink(dir, alias); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	if err := os.WriteFile(b, []byte("worker_id: b\nrole: b\non_task:\n  - write:\n      path: alias/wake\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(a); err == nil || !strings.Contains(err.Error(), "duplicate write.path") {
		t.Fatalf("aliased duplicate accepted: %v", err)
	}
}

func TestSiblingConfigsLiteralDirectoryAndMailboxCollision(t *testing.T) {
	ws := filepath.Join(t.TempDir(), "workspace[1]")
	dir := filepath.Join(ws, ".agentbus")
	if err := os.MkdirAll(filepath.Join(dir, "worker.backup.yaml"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "worker.a.yaml"), []byte("worker_id: a\nrole: a\non_task:\n  - write:\n      path: wake\n"), 0600); err != nil {
		t.Fatal(err)
	}
	external := filepath.Join(t.TempDir(), "external.yaml")
	if err := os.WriteFile(external, []byte("worker_id: b\nrole: b\non_task:\n  - write:\n      path: wake.d\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(external)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateWorkspaceSiblingConfigs(ws, cfg); err == nil {
		t.Fatal("snapshot and mailbox collision accepted")
	}
	if _, err := LoadConfig(filepath.Join(dir, "worker.a.yaml")); err != nil {
		t.Fatal(err)
	}
}

func TestMissingWakeDestinationCase(t *testing.T) {
	ws := t.TempDir()
	insensitive, err := directoryCaseInsensitive(ws)
	if err != nil {
		t.Fatal(err)
	}
	a := &Config{WorkerID: "a", OnTask: []OnTaskAction{{Write: &WriteAction{Path: "Missing/Wake"}}}}
	b := &Config{WorkerID: "b", OnTask: []OnTaskAction{{Write: &WriteAction{Path: "missing/wake"}}}}
	err = ValidateWorkspaceWorkerConfigs(ws, a, b)
	if (err != nil) != insensitive {
		t.Fatalf("case insensitive=%v, error=%v", insensitive, err)
	}
}

func TestWorkspaceDestinationRolesAndAncestors(t *testing.T) {
	ws := t.TempDir()
	cfg := func(id, role, path string) *Config {
		return &Config{WorkerID: id, Role: role, OnTask: []OnTaskAction{{Write: &WriteAction{Path: path}}}}
	}
	cases := []struct {
		name     string
		a, b     *Config
		conflict bool
	}{
		{"shared role", cfg("a", "role", "wake"), cfg("b", "role", "wake"), false},
		{"different roles", cfg("a", "one", "wake"), cfg("b", "two", "wake"), true},
		{"fallback identities", cfg("a", "", "wake"), cfg("b", "", "wake"), true},
		{"mailbox", cfg("a", "role", "wake"), cfg("b", "role", "wake.d"), true},
		{"ancestor", cfg("a", "role", "out"), cfg("b", "role", "out/wake.json"), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateWorkspaceWorkerConfigs(ws, tc.a, tc.b)
			if (err != nil) != tc.conflict {
				t.Fatalf("conflict=%v err=%v", tc.conflict, err)
			}
		})
	}
}

func TestMailboxSymlinkCollision(t *testing.T) {
	ws := t.TempDir()
	if err := os.Mkdir(filepath.Join(ws, "target"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(ws, "target"), filepath.Join(ws, "wake.d")); err != nil {
		t.Skipf("symlink: %v", err)
	}
	a := &Config{WorkerID: "a", OnTask: []OnTaskAction{{Write: &WriteAction{Path: "wake"}}}}
	b := &Config{WorkerID: "b", OnTask: []OnTaskAction{{Write: &WriteAction{Path: filepath.Join(ws, "target")}}}}
	if err := ValidateWorkspaceWorkerConfigs(ws, a, b); err == nil {
		t.Fatal("mailbox symlink collision accepted")
	}
}

func TestAbsolutePathResolutionMatchesDispatch(t *testing.T) {
	ws := t.TempDir()
	if err := os.MkdirAll(filepath.Join(ws, "real", "sub"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(ws, "real", "sub"), filepath.Join(ws, "link")); err != nil {
		t.Skipf("symlink: %v", err)
	}
	raw := filepath.Join(ws, "link") + string(filepath.Separator) + ".." + string(filepath.Separator) + "wake"
	want := filepath.Join(ws, "real", "wake")
	if got := ResolvePath(ws, raw); got != want {
		t.Fatalf("ResolvePath = %q, want %q", got, want)
	}
	a := &Config{WorkerID: "a", OnTask: []OnTaskAction{{Write: &WriteAction{Path: raw}}}}
	b := &Config{WorkerID: "b", OnTask: []OnTaskAction{{Write: &WriteAction{Path: want}}}}
	if err := ValidateWorkspaceWorkerConfigs(ws, a, b); err == nil {
		t.Fatal("absolute collision accepted")
	}
}

func TestSnapshotLockArtifactsAndWorkerRoles(t *testing.T) {
	ws := t.TempDir()
	cfg := func(id, role, path string) *Config {
		c := &Config{WorkerID: id, Role: role}
		if path != "" {
			c.OnTask = []OnTaskAction{{Write: &WriteAction{Path: path}}}
		} else {
			c.OnTask = []OnTaskAction{{Exec: &ExecAction{Command: []string{"not-executed"}}}}
		}
		return c
	}
	for _, path := range []string{"wake.snapshot.lock", "wake.snapshot.lock/child", "wake.d/child"} {
		for _, reverse := range []bool{false, true} {
			a, b := cfg("a", "role", "wake"), cfg("b", "role", path)
			if reverse {
				a, b = b, a
			}
			if err := ValidateWorkspaceWorkerConfigs(ws, a, b); err == nil {
				t.Fatalf("accepted collision %s reverse=%v", path, reverse)
			}
		}
	}
	if err := ValidateWorkspaceWorkerConfigs(ws, cfg("a", "role", "wake"), cfg("b", "role", "wake")); err != nil {
		t.Fatal(err)
	}
	if err := ValidateWorkspaceWorkerConfigs(ws, cfg("same", "a", ""), cfg("same", "b", "")); err == nil {
		t.Fatal("shared exec-only worker identity accepted across roles")
	}
}
