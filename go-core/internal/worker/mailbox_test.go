package worker

import (
	"encoding/json"
	"fmt"
	"github.com/onicarps/agentbus-go/internal/store"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestMailboxConcurrentDuplicateWriters(t *testing.T) {
	path := filepath.Join(t.TempDir(), "WAKE.agent.json")
	var wg sync.WaitGroup
	for n := 0; n < 24; n++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			body := []byte(fmt.Sprintf(`{"event_id":%d}`, id))
			if err := enqueueWake(path, body); err != nil {
				t.Errorf("enqueue: %v", err)
			}
		}(n%8 + 1)
	}
	wg.Wait()
	entries, err := os.ReadDir(path + ".d")
	if err != nil || len(entries) != 8 {
		t.Fatalf("entries=%v err=%v", entries, err)
	}
	for id := int64(1); id <= 8; id++ {
		body, err := os.ReadFile(filepath.Join(path+".d", fmt.Sprintf("%020d.json", id)))
		if err != nil {
			t.Fatal(err)
		}
		got, err := wakeID(body)
		if err != nil || got != id {
			t.Fatalf("id=%d got=%d err=%v", id, got, err)
		}
	}
}

func TestMailboxRefusesCorruptionWithoutOverwriting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "WAKE.agent.json")
	if err := enqueueWake(path, []byte(`{"event_id":1}`)); err != nil {
		t.Fatal(err)
	}
	entry := filepath.Join(path+".d", "00000000000000000001.json")
	if err := os.WriteFile(entry, []byte("{truncated"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := enqueueWake(path, []byte(`{"event_id":1}`)); err == nil {
		t.Fatal("corrupt entry accepted")
	}
	body, _ := os.ReadFile(entry)
	if string(body) != "{truncated" {
		t.Fatal("corrupt evidence overwritten")
	}
}

func TestMailboxRetryContentMustMatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wake")
	original := []byte(`{"event_id":1,"woken_at":"first","payload":{"n":9007199254740992}}`)
	if err := enqueueWake(path, original); err != nil {
		t.Fatal(err)
	}
	if err := enqueueWake(path, []byte(`{"payload":{"n":9007199254740992},"woken_at":"later","event_id":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := enqueueWake(path, []byte(`{"event_id":1,"woken_at":"later","payload":{"n":9007199254740993}}`)); err == nil {
		t.Fatal("accepted conflicting payload")
	}
	got, err := os.ReadFile(filepath.Join(path+".d", "00000000000000000001.json"))
	if err != nil || string(got) != string(original) {
		t.Fatalf("receipt changed: %s, %v", got, err)
	}
}

func TestPreserveLegacyArchivesConflictingPrimary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wake")
	if err := enqueueWake(path, []byte(`{"event_id":1,"payload":"primary"}`)); err != nil {
		t.Fatal(err)
	}
	legacy := []byte(`{"event_id":1,"payload":"legacy"}`)
	if err := os.WriteFile(path, legacy, 0600); err != nil {
		t.Fatal(err)
	}
	if err := preserveLegacyWake(path); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(path+".legacy.d", "00000000000000000001.json"))
	if err != nil || string(got) != string(legacy) {
		t.Fatalf("archive=%s err=%v", got, err)
	}
}

func TestMailboxRejectsDifferentWorkspace(t *testing.T) {
	root := t.TempDir()
	ws1, ws2 := filepath.Join(root, "one"), filepath.Join(root, "two")
	for _, ws := range []string{ws1, ws2} {
		if err := os.Mkdir(ws, 0700); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(root, "shared", "wake")
	cfg := DefaultConfig()
	ev := store.Event{EventID: 1, Payload: map[string]any{"key": "value"}}
	if err := writeWake(cfg, ws1, path, ev); err != nil {
		t.Fatal(err)
	}
	foreign := ev
	foreign.EventID++
	if err := writeWake(cfg, ws2, path, foreign); err == nil {
		t.Fatal("accepted wake from another workspace")
	}
	if _, err := os.Stat(filepath.Join(path+".d", "00000000000000000002.json")); !os.IsNotExist(err) {
		t.Fatalf("foreign event enqueued: %v", err)
	}
	cfg.OnTask = []OnTaskAction{{Write: &WriteAction{Path: path}}}
	if !fileWakesPersisted(cfg, ws1, 1, nil) {
		t.Fatal("original wake missing")
	}
	if fileWakesPersisted(cfg, ws2, 1, nil) {
		t.Fatal("other workspace accepted receipt")
	}
	wrong := makeWakeFile(cfg, store.Event{EventID: 1, Payload: map[string]any{"key": "different"}})
	wrong.Workspace, _ = wakeWorkspace(ws1)
	wrongBody, err := json.Marshal(wrong)
	if err != nil {
		t.Fatal(err)
	}
	if fileWakesPersisted(cfg, ws1, 1, wrongBody) {
		t.Fatal("accepted mismatched event content")
	}
}

func TestOwnerWakeReceiptRequiresMatchingEvent(t *testing.T) {
	ws := t.TempDir()
	cfg := DefaultConfig()
	cfg.WorkerID = "owner"
	path := filepath.Join(ws, "wake")
	ev := store.Event{EventID: 7, Topic: "topic", Payload: map[string]any{"value": "first"}}
	if err := writeWake(cfg, ws, path, ev); err != nil {
		t.Fatal(err)
	}
	p := &wakeProgress{Owner: "owner", EventID: 7, Executed: map[string]bool{}, Paths: []string{path}, FilesPersisted: true, Complete: true}
	identity, err := eventIdentity(ev)
	if err != nil {
		t.Fatal(err)
	}
	p.EventIdentity = identity
	if err := saveWakeProgress(ws, p); err != nil {
		t.Fatal(err)
	}
	if !ownerWakesPersisted(ws, "owner", ev.EventID, ev) {
		t.Fatal("matching receipt rejected")
	}
	ev.Payload = map[string]any{"value": "different"}
	if ownerWakesPersisted(ws, "owner", ev.EventID, ev) {
		t.Fatal("conflicting receipt accepted")
	}
	if ownerWakesPersisted(ws, "owner", ev.EventID) {
		t.Fatal("receipt accepted without event content")
	}
}

func TestMailboxPreservesLegacyBeforeReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "WAKE.agent.json")
	if err := os.WriteFile(path, []byte(`{"event_id":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := writeWake(DefaultConfig(), filepath.Dir(path), path, store.Event{EventID: 2}); err != nil {
		t.Fatal(err)
	}
	entries, err := filepath.Glob(filepath.Join(path+".d", "*.json"))
	if err != nil || len(entries) != 1 {
		t.Fatalf("entries=%v err=%v", entries, err)
	}
	body, _ := os.ReadFile(path)
	if id, err := wakeID(body); err != nil || id != 2 {
		t.Fatal("new snapshot not installed")
	}
	old, _ := os.ReadFile(filepath.Join(path+".legacy.d", "00000000000000000001.json"))
	if string(old) != `{"event_id":1}` {
		t.Fatal("legacy body removed or modified")
	}
}

func TestPreserveLegacySkipsOnlyValidPrimary(t *testing.T) {
	for _, primary := range []string{"valid", "missing", "corrupt"} {
		t.Run(primary, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "wake")
			body := []byte(`{"event_id":1}`)
			if err := os.WriteFile(path, body, 0600); err != nil {
				t.Fatal(err)
			}
			if primary != "missing" {
				if err := enqueueWake(path, body); err != nil {
					t.Fatal(err)
				}
				if primary == "corrupt" {
					if err := os.WriteFile(filepath.Join(path+".d", "00000000000000000001.json"), []byte("bad"), 0600); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := preserveLegacyWake(path); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(filepath.Join(path+".legacy.d", "00000000000000000001.json"))
			if primary == "valid" {
				if !os.IsNotExist(err) {
					t.Fatalf("unexpected archive: %s %v", got, err)
				}
				return
			}
			if err != nil || string(got) != string(body) {
				t.Fatalf("archive=%s err=%v", got, err)
			}
		})
	}
}

func TestTakeoverReusesPartialMailboxAndRejectsDifferentPayload(t *testing.T) {
	ws := t.TempDir()
	first, second := filepath.Join(ws, "wake-a"), filepath.Join(ws, "wake-b")
	a := []byte(`{"workspace":"same","event_id":42,"worker_id":"a","payload":{"x":1}}`)
	b := []byte(`{"workspace":"same","event_id":42,"worker_id":"b","payload":{"x":1}}`)
	if err := enqueueWake(first, a); err != nil {
		t.Fatal(err)
	}
	if err := enqueueWake(first, b); err != nil {
		t.Fatal(err)
	}
	if err := enqueueWake(second, b); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{
		[]byte(`{"workspace":"other","event_id":42,"worker_id":"b","payload":{"x":1}}`),
		[]byte(`{"workspace":"same","event_id":42,"worker_id":"b","payload":{"x":2}}`),
	} {
		if err := enqueueWake(first, bad); err == nil {
			t.Fatal("conflicting receipt accepted")
		}
	}
}

func TestWakeSnapshotKeepsNewestConcurrentEvent(t *testing.T) {
	ws := t.TempDir()
	path := filepath.Join(ws, "wake.json")
	var group sync.WaitGroup
	for i := int64(1); i <= 40; i++ {
		group.Add(1)
		go func(id int64) {
			defer group.Done()
			if err := writeWake(DefaultConfig(), ws, path, store.Event{EventID: id}); err != nil {
				t.Errorf("write %d: %v", id, err)
			}
		}(i)
	}
	group.Wait()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if id, err := wakeID(body); err != nil || id != 40 {
		t.Fatalf("snapshot id=%d err=%v", id, err)
	}
	entries, err := filepath.Glob(filepath.Join(path+".d", "*.json"))
	if err != nil || len(entries) != 40 {
		t.Fatalf("entries=%d err=%v", len(entries), err)
	}
}
