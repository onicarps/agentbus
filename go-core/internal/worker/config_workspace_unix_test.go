//go:build unix

package worker

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestSiblingConfigSkipsFIFO(t *testing.T) {
	ws := t.TempDir()
	dir := filepath.Join(ws, ".agentbus")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(filepath.Join(dir, "worker.fifo.yaml"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateWorkspaceSiblingConfigs(ws, &Config{WorkerID: "a"}); err != nil {
		t.Fatal(err)
	}
}
