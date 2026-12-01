package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type workerLog struct {
	mu    sync.Mutex
	body  bytes.Buffer
	ready chan struct{}
	once  sync.Once
}

func (l *workerLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	n, err := l.body.Write(p)
	if strings.Contains(l.body.String(), "agentbus-go-worker up workspace=") {
		l.once.Do(func() { close(l.ready) })
	}
	return n, err
}

func (l *workerLog) String() string { l.mu.Lock(); defer l.mu.Unlock(); return l.body.String() }

type launchedWorker struct {
	cmd  *exec.Cmd
	log  *workerLog
	done chan struct{}
}

func launchWorker(t *testing.T, ws, cfg string) *launchedWorker {
	t.Helper()
	ctx, cancel := workerContext(t)
	p := &launchedWorker{log: &workerLog{ready: make(chan struct{})}, done: make(chan struct{})}
	p.cmd = exec.CommandContext(ctx, os.Args[0], "-test.run=TestWorkerCommandHelper", "--", "-workspace", ws, "-config", cfg, "-cmd", "up")
	p.cmd.WaitDelay = time.Second
	p.cmd.Env = append(os.Environ(), "WORKER_COMMAND_TEST=1")
	p.cmd.Stdout, p.cmd.Stderr = p.log, p.log
	if err := p.cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	go func() { _ = p.cmd.Wait(); close(p.done) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-p.done:
		case <-time.After(5 * time.Second):
			t.Errorf("worker cleanup timed out: %s", p.log.String())
		}
	})
	return p
}

func (p *launchedWorker) awaitStart(t *testing.T) bool {
	t.Helper()
	select {
	case <-p.log.ready:
		return true
	case <-p.done:
		select {
		case <-p.log.ready:
			return true
		default:
			return false
		}
	case <-time.After(15 * time.Second):
		t.Fatalf("worker startup timed out: %s", p.log.String())
		return false
	}
}

func (p *launchedWorker) kill(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-p.done:
	case <-time.After(5 * time.Second):
		t.Fatalf("worker kill did not finish: %s", p.log.String())
	}
}

func externalConfig(t *testing.T, id, role, path string) string {
	t.Helper()
	actions := "on_task:\n  - exec:\n      command: [must-not-persist-command]\n"
	if path != "" {
		actions = fmt.Sprintf("on_task:\n  - write:\n      path: %q\n", path)
	}
	data := fmt.Sprintf("worker_id: %s\nrole: %s\ncursor_path: .agentbus/%s.cursor\nstate_path: .agentbus/%s.state\nwatch:\n  mode: poll\n  poll_fallback_ms: 20\nwebhook_token: must-not-persist-secret\n%s", id, role, id, id, actions)
	file := filepath.Join(t.TempDir(), "arbitrary.yaml")
	if err := os.WriteFile(file, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	return file
}

func TestExternalActiveConfigAdmissionAndCrashRelease(t *testing.T) {
	ws := t.TempDir()
	a := externalConfig(t, "a", "one", "missing/../Wake")
	b := externalConfig(t, "b", "two", "Wake")
	p := launchWorker(t, ws, a)
	if !p.awaitStart(t) {
		t.Fatalf("first launch: %s", p.log.String())
	}
	for _, cmd := range []string{"up", "once", "wake"} {
		out, err := runWorkerConfig(t, ws, cmd, b)
		if err == nil || !strings.Contains(out, "duplicate write.path") {
			t.Fatalf("%s accepted conflict: %s %v", cmd, out, err)
		}
	}
	for _, name := range []string{"Wake", "Wake.d", "Wake.snapshot.lock", ".agentbus/b.cursor", ".agentbus/b.state"} {
		if _, err := os.Stat(filepath.Join(ws, name)); !os.IsNotExist(err) {
			t.Fatalf("rejected launch changed %s: %v", name, err)
		}
	}
	for _, cmd := range []string{"status", "sleep"} {
		if out, err := runWorkerConfig(t, ws, cmd, b); err != nil {
			t.Fatalf("diagnostic %s: %v %s", cmd, err, out)
		}
	}
	// Same-role retry/takeover and duplicate worker identities remain permitted.
	if out, err := runWorkerConfig(t, ws, "once", a); err != nil {
		t.Fatalf("retry: %v %s", err, out)
	}
	sameRole := externalConfig(t, "peer", "one", "Wake")
	if out, err := runWorkerConfig(t, ws, "wake", sameRole); err != nil {
		t.Fatalf("same role: %v %s", err, out)
	}
	members, err := filepath.Glob(filepath.Join(ws, ".agentbus", "active-workers", "member-*"))
	if err != nil || len(members) != 1 {
		t.Fatalf("normal-exit memberships=%v err=%v", members, err)
	}
	body, err := os.ReadFile(members[0])
	var descriptor struct {
		Paths []string `json:"paths"`
	}
	if err != nil || json.Unmarshal(body, &descriptor) != nil || len(descriptor.Paths) != 1 || descriptor.Paths[0] != filepath.Join(ws, "Wake") || bytes.Contains(body, []byte("must-not-persist-secret")) {
		t.Fatalf("descriptor not normalized/non-secret: %q %v", body, err)
	}
	p.kill(t)
	// The stale on-disk descriptor cannot keep a dead process active.
	for _, cmd := range []string{"once", "wake"} {
		if out, err := runWorkerConfig(t, ws, cmd, b); err != nil {
			t.Fatalf("after crash %s: %v %s", cmd, err, out)
		}
	}
}

func TestExternalActiveAndNewSiblingValidatedTogether(t *testing.T) {
	ws := t.TempDir()
	a := externalConfig(t, "active", "one", "Wake")
	p := launchWorker(t, ws, a)
	if !p.awaitStart(t) {
		t.Fatalf("active launch: %s", p.log.String())
	}
	// A sibling added after launch conflicts with the live external worker,
	// even though the next candidate does not conflict with either by itself.
	path := filepath.Join(ws, ".agentbus", "worker.new.yaml")
	if err := os.WriteFile(path, []byte("worker_id: sibling\nrole: two\non_task:\n  - write:\n      path: Wake\n"), 0600); err != nil {
		t.Fatal(err)
	}
	candidate := externalConfig(t, "candidate", "three", "Other")
	if out, err := runWorkerConfig(t, ws, "once", candidate); err == nil || !strings.Contains(out, "duplicate write.path") {
		t.Fatalf("combined validation bypassed: %v %s", err, out)
	}
}

func TestSnapshotLockLaunchOrderings(t *testing.T) {
	for _, path := range []string{"Wake.snapshot.lock", "Wake.snapshot.lock/child"} {
		for _, reverse := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/reverse=%v", path, reverse), func(t *testing.T) {
				ws := t.TempDir()
				a, b := externalConfig(t, "a", "one", "Wake"), externalConfig(t, "b", "two", path)
				if reverse {
					a, b = b, a
				}
				p := launchWorker(t, ws, a)
				if !p.awaitStart(t) {
					t.Fatalf("first launch: %s", p.log.String())
				}
				for _, cmd := range []string{"once", "wake"} {
					if out, err := runWorkerConfig(t, ws, cmd, b); err == nil || !strings.Contains(out, "duplicate write.path") {
						t.Fatalf("%s accepted lock collision: %v %s", cmd, err, out)
					}
				}
			})
		}
	}
}

func TestConcurrentExternalLaunchAdmission(t *testing.T) {
	for _, kind := range []string{"destination", "exec-only-worker-id", "distinct-path-worker-id", "snapshot-lock"} {
		t.Run(kind, func(t *testing.T) {
			ws := t.TempDir()
			idA, idB, pathA, pathB, fragment := "a", "b", "Wake", "Wake", "duplicate write.path"
			if kind == "exec-only-worker-id" {
				idA, idB, pathA, pathB, fragment = "same", "same", "", "", "worker_id"
			}
			if kind == "distinct-path-worker-id" {
				idA, idB, pathA, pathB, fragment = "same", "same", "WakeA", "WakeB", "worker_id"
			}
			if kind == "snapshot-lock" {
				pathB = "Wake.snapshot.lock/child"
			}
			a := externalConfig(t, idA, "one", pathA)
			b := externalConfig(t, idB, "two", pathB)
			// Both independent processes start before either readiness is observed.
			p, q := launchWorker(t, ws, a), launchWorker(t, ws, b)
			pLive, qLive := p.awaitStart(t), q.awaitStart(t)
			if pLive == qLive {
				t.Fatalf("wanted exactly one admitted: p=%v %s q=%v %s", pLive, p.log.String(), qLive, q.log.String())
			}
			winner, loser, cfg := p, q, b
			if qLive {
				winner, loser, cfg = q, p, a
			}
			if !strings.Contains(loser.log.String(), fragment) {
				t.Fatalf("missing conflict: %s", loser.log.String())
			}
			winner.kill(t)
			if out, err := runWorkerConfig(t, ws, "once", cfg); err != nil {
				t.Fatalf("dead membership retained: %v %s", err, out)
			}
		})
	}
}
