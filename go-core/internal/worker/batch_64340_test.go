package worker

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
)

func TestPublicDispatchConcurrentSingleExecution(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX command fixture")
	}
	ws := t.TempDir()
	s := reviewService(t, ws, "owner", "wake", []OnTaskAction{{Exec: &ExecAction{Command: []string{"/bin/sh", "-c", "sleep 0.1; echo run >> effects"}}}})
	ev := reviewEvent(t, s)
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _, err := Dispatch(s.cfg, ws, ev); errs <- err }()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	body, err := os.ReadFile(filepath.Join(ws, "effects"))
	if err != nil || string(body) != "run\n" {
		t.Fatalf("effects %q: %v", body, err)
	}
}

func TestWebhookKeySurvivesWorkspaceIDCreation(t *testing.T) {
	ws := t.TempDir()
	var keys []string
	var bodies [][]byte
	var keysMu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		keysMu.Lock()
		defer keysMu.Unlock()
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		bodies = append(bodies, body)
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		if len(keys) <= webhookMaxTries {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer server.Close()
	s := reviewService(t, ws, "owner", "unused", []OnTaskAction{})
	s.cfg.WakeMode, s.cfg.WebhookUrl = "webhook", server.URL
	ev := reviewEvent(t, s)
	if err := os.WriteFile(filepath.Join(ws, ".agentbus/dead-letter"), []byte("blocked"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Dispatch(s.cfg, ws, ev); err == nil {
		t.Fatal("expected unsettled delivery")
	}
	if err := os.WriteFile(filepath.Join(ws, ".agentbus/workspace_id"), []byte("new-id"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Dispatch(s.cfg, ws, ev); err != nil {
		t.Fatal(err)
	}
	keysMu.Lock()
	keys = append([]string(nil), keys...)
	bodies = append([][]byte(nil), bodies...)
	keysMu.Unlock()
	if len(keys) != webhookMaxTries+1 || keys[0] == "" {
		t.Fatalf("keys: %v", keys)
	}
	for _, body := range bodies {
		if !bytes.Equal(body, bodies[0]) {
			t.Fatalf("webhook body changed: %q versus %q", body, bodies[0])
		}
	}
	for _, key := range keys {
		if key != keys[0] {
			t.Fatalf("changed keys: %v", keys)
		}
	}
}
