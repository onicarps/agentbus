//go:build linux

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/onicarps/agentbus-go/internal/store"
	"github.com/onicarps/agentbus-go/internal/worker"
	"golang.org/x/sys/unix"
)

// Observe the kernel's blocked FLOCK request, not elapsed time or process
// startup. In once, this lock is reached only after PollThrough fetched a page.
func awaitCursorLockWait(t *testing.T, p *launchedWorker) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		body, err := os.ReadFile("/proc/locks")
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(body), "\n") {
			fields := strings.Fields(line)
			if len(fields) > 5 && fields[1] == "->" && fields[2] == "FLOCK" && fields[5] == strconv.Itoa(p.cmd.Process.Pid) {
				return
			}
		}
		select {
		case <-p.done:
			t.Fatalf("CLI exited before lock attempt: %s", p.log.String())
		case <-deadline:
			t.Fatalf("CLI did not wait on cursor admission: %s", p.log.String())
		case <-tick.C:
		}
	}
}

func launchCursorCommand(t *testing.T, ws, cfg, command string) *launchedWorker {
	t.Helper()
	ctx, cancel := workerContext(t)
	p := &launchedWorker{log: &workerLog{ready: make(chan struct{})}, done: make(chan struct{})}
	p.cmd = exec.CommandContext(ctx, os.Args[0], "-test.run=TestWorkerCommandHelper", "--", "-workspace", ws, "-config", cfg, "-cmd", command)
	if command == "wake" {
		p.cmd.Args = append(p.cmd.Args, "-skip-backlog")
	}
	p.cmd.Env = append(os.Environ(), "WORKER_COMMAND_TEST=1")
	p.cmd.WaitDelay = time.Second
	p.cmd.Stdout, p.cmd.Stderr = p.log, p.log
	t.Cleanup(func() {
		cancel()
		select {
		case <-p.done:
		case <-time.After(5 * time.Second):
			t.Errorf("CLI cleanup timed out: %s", p.log.String())
		}
	})
	if err := p.cmd.Start(); err != nil {
		close(p.done)
		t.Fatal(err)
	}
	go func() { _ = p.cmd.Wait(); close(p.done) }()
	return p
}

func TestIndependentCLIBacklogSkipExcludesFetchedPage(t *testing.T) {
	ws := t.TempDir()
	cfg := externalConfig(t, "a", "one", "wake")
	body, err := os.ReadFile(cfg)
	if err != nil {
		t.Fatal(err)
	}
	body = append(body, []byte("subscribe:\n  - topic: review/work\n")...)
	if err := os.WriteFile(cfg, body, 0600); err != nil {
		t.Fatal(err)
	}
	es, err := store.Open(ws)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = es.Close() })
	var last int64
	for range 3 {
		ev, _, err := es.Publish(context.Background(), store.PublishRequest{Topic: "review/work", ProducerID: "agy", SchemaVersion: "1.0", Payload: map[string]any{"to": "one"}})
		if err != nil {
			t.Fatal(err)
		}
		last = ev.EventID
	}
	lock, err := os.OpenFile(filepath.Join(ws, ".agentbus", "a.cursor.dispatch.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Flock(int(lock.Fd()), unix.LOCK_UN); _ = lock.Close() })
	// Queue Wake first behind the fixture lock, then prove once fetched its
	// page and queued on that same kernel lock before allowing skip to commit.
	wake := launchCursorCommand(t, ws, cfg, "wake")
	awaitCursorLockWait(t, wake)
	drain := launchCursorCommand(t, ws, cfg, "once")
	awaitCursorLockWait(t, drain)
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	for _, p := range []*launchedWorker{wake, drain} {
		select {
		case <-p.done:
		case <-time.After(10 * time.Second):
			t.Fatalf("CLI did not finish: %s", p.log.String())
		}
		if !p.cmd.ProcessState.Success() {
			t.Fatalf("CLI failed: %s", p.log.String())
		}
	}
	if !strings.Contains(drain.log.String(), `"matched":0`) {
		t.Fatalf("fetched skipped page ran: %s", drain.log.String())
	}
	if _, err := os.Stat(filepath.Join(ws, "wake")); !os.IsNotExist(err) {
		t.Fatalf("skipped side effect: %v", err)
	}
	if cur, err := worker.LoadCursor(filepath.Join(ws, ".agentbus", "a.cursor")); err != nil || cur != last {
		t.Fatalf("cursor=%d want=%d err=%v", cur, last, err)
	}
	out, err := runWorkerConfig(t, ws, "status", cfg)
	if err != nil {
		t.Fatalf("status: %v %s", err, out)
	}
	var status struct {
		Last int64 `json:"last_event_id"`
	}
	if err := json.Unmarshal([]byte(out), &status); err != nil || status.Last != last {
		t.Fatal(fmt.Sprintf("status=%s err=%v", out, err))
	}
}
