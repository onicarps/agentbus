package worker

import (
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

func TestMailboxPreservesLegacyBeforeReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "WAKE.agent.json")
	if err := os.WriteFile(path, []byte(`{"event_id":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := writeWake(DefaultConfig(), filepath.Dir(path), path, store.Event{EventID: 2}); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(path + ".d")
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
