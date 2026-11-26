package main

import (
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestWorkerCommandHelper(t *testing.T) {
	if os.Getenv("WORKER_COMMAND_TEST") != "1" {
		return
	}
	flag.CommandLine = flag.NewFlagSet("worker", flag.ExitOnError)
	os.Args = append([]string{"worker"}, os.Args[3:]...)
	main()
	os.Exit(0)
}

func runWorker(t *testing.T, ws, cmd string) (string, error) {
	t.Helper()
	c := exec.Command(os.Args[0], "-test.run=TestWorkerCommandHelper", "--", "-workspace", ws, "-cmd", cmd)
	c.Env = append(os.Environ(), "WORKER_COMMAND_TEST=1")
	out, err := c.CombinedOutput()
	return string(out), err
}

func TestInvalidConfigNeverOverwritten(t *testing.T) {
	ws := t.TempDir()
	dir := filepath.Join(ws, ".agentbus")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "worker.yaml")
	original := []byte("worker_id: ''\n")
	if err := os.WriteFile(path, original, 0600); err != nil {
		t.Fatal(err)
	}
	if out, err := runWorker(t, ws, "once"); err == nil {
		t.Fatalf("invalid config accepted: %s", out)
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != string(original) {
		t.Fatalf("config changed: %q, %v", got, err)
	}
}

func TestStatusAndSleepIgnoreSiblingCollisions(t *testing.T) {
	ws := t.TempDir()
	dir := filepath.Join(ws, ".agentbus")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	for name, role := range map[string]string{"worker.yaml": "a", "worker.other.yaml": "b"} {
		data := "worker_id: " + role + "\nrole: " + role + "\non_task:\n  - write:\n      path: wake\n"
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, cmd := range []string{"status", "sleep"} {
		if out, err := runWorker(t, ws, cmd); err != nil {
			t.Fatalf("%s: %s (%v)", cmd, out, err)
		}
	}
	for _, cmd := range []string{"up", "once", "wake"} {
		if out, err := runWorker(t, ws, cmd); err == nil || !strings.Contains(out, "duplicate write.path") {
			t.Fatalf("%s: %s (%v)", cmd, out, err)
		}
	}
}
