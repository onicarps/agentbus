package worker

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/onicarps/agentbus-go/internal/store"
)

func TestForeignSnapshotRejectedBeforeEnqueue(t *testing.T) {
	for _, id := range []int64{1, 99} {
		t.Run(fmt.Sprint(id), func(t *testing.T) {
			ws := t.TempDir()
			path := filepath.Join(ws, "wake")
			foreign := []byte(fmt.Sprintf(`{"event_id":%d,"workspace":"foreign"}`, id))
			if err := os.WriteFile(path, foreign, 0600); err != nil {
				t.Fatal(err)
			}
			if err := writeWake(DefaultConfig(), ws, path, store.Event{EventID: 42}); err == nil {
				t.Fatal("foreign snapshot accepted")
			}
			got, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(got, foreign) {
				t.Fatalf("foreign snapshot changed: %s %v", got, err)
			}
			if _, err := os.Stat(filepath.Join(path+".d", "00000000000000000042.json")); !os.IsNotExist(err) {
				t.Fatalf("rejected event enqueued: %v", err)
			}
		})
	}
}

func TestMailboxBindingSurvivesMissingSnapshot(t *testing.T) {
	a, b := t.TempDir(), t.TempDir()
	path := filepath.Join(t.TempDir(), "wake")
	if err := writeWake(DefaultConfig(), a, path, store.Event{EventID: 42}); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(path+".d", "00000000000000000042.json")); err != nil {
		t.Fatal(err)
	}
	if err := writeWake(DefaultConfig(), b, path, store.Event{EventID: 43}); err == nil {
		t.Fatal("foreign distinct event accepted without snapshot")
	}
	if _, err := os.Stat(filepath.Join(path+".d", "00000000000000000043.json")); !os.IsNotExist(err) {
		t.Fatalf("foreign record exists: %v", err)
	}
	if err := writeWake(DefaultConfig(), a, path, store.Event{EventID: 44}); err != nil {
		t.Fatalf("bound workspace retry failed: %v", err)
	}
}

func TestMailboxUpgradeRefusesForeignExistingRecord(t *testing.T) {
	ws := t.TempDir()
	path := filepath.Join(t.TempDir(), "wake")
	foreign := []byte(`{"event_id":99,"workspace":"foreign"}`)
	if err := enqueueWake(path, foreign); err != nil {
		t.Fatal(err)
	}
	if err := writeWake(DefaultConfig(), ws, path, store.Event{EventID: 42}); err == nil {
		t.Fatal("adopted foreign mailbox without snapshot")
	}
	got, err := os.ReadFile(filepath.Join(path+".d", "00000000000000000099.json"))
	if err != nil || !bytes.Equal(got, foreign) {
		t.Fatalf("foreign entry changed: %s %v", got, err)
	}
	for _, name := range []string{".workspace", "00000000000000000042.json"} {
		if _, err := os.Stat(filepath.Join(path+".d", name)); !os.IsNotExist(err) {
			t.Fatalf("rejected upgrade added %s: %v", name, err)
		}
	}
}

func TestMailboxSimultaneousWorkspaceFirstWriters(t *testing.T) {
	workspaces := []string{t.TempDir(), t.TempDir()}
	path := filepath.Join(t.TempDir(), "wake")
	start := make(chan struct{})
	type result struct {
		index int
		err   error
	}
	results := make(chan result, 2)
	var release sync.Once
	remaining := 2
	t.Cleanup(func() {
		release.Do(func() { close(start) })
		deadline := time.NewTimer(15 * time.Second)
		defer deadline.Stop()
		for remaining > 0 {
			select {
			case <-results:
				remaining--
			case <-deadline.C:
				t.Error("workspace writers did not join during cleanup")
				return
			}
		}
	})
	for i, ws := range workspaces {
		go func() {
			<-start
			results <- result{i, writeWake(DefaultConfig(), ws, path, store.Event{EventID: int64(i + 1)})}
		}()
	}
	release.Do(func() { close(start) })
	winner, successes := -1, 0
	for remaining > 0 {
		select {
		case r := <-results:
			remaining--
			if r.err == nil {
				winner = r.index
				successes++
			}
		case <-time.After(15 * time.Second):
			t.Fatal("writers did not finish")
		}
	}
	if successes != 1 {
		t.Fatalf("successful writers=%d", successes)
	}
	cfg := DefaultConfig()
	cfg.OnTask = []OnTaskAction{{Write: &WriteAction{Path: path}}}
	if !fileWakesPersisted(cfg, workspaces[winner], int64(winner+1), nil) {
		t.Fatal("winning workspace artifacts invalid")
	}
	loser := 1 - winner
	if _, err := os.Stat(filepath.Join(path+".d", fmt.Sprintf("%020d.json", loser+1))); !os.IsNotExist(err) {
		t.Fatalf("losing workspace record exists: %v", err)
	}
}

func TestNewerLegacySnapshotUpgradedButTaggedSnapshotRetained(t *testing.T) {
	for _, tagged := range []bool{false, true} {
		t.Run(fmt.Sprint(tagged), func(t *testing.T) {
			ws := t.TempDir()
			path := filepath.Join(ws, "wake")
			legacy := []byte("{ \"event_id\":99, \"payload\": \"legacy\" }\n")
			if tagged {
				if err := writeWake(DefaultConfig(), ws, path, store.Event{EventID: 99}); err != nil {
					t.Fatal(err)
				}
				var err error
				legacy, err = os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
			} else if err := os.WriteFile(path, legacy, 0600); err != nil {
				t.Fatal(err)
			}
			if err := writeWake(DefaultConfig(), ws, path, store.Event{EventID: 42}); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if tagged {
				if !bytes.Equal(got, legacy) {
					t.Fatal("newer tagged snapshot replaced")
				}
			} else {
				archive, err := os.ReadFile(filepath.Join(path+".legacy.d", "00000000000000000099.json"))
				if err != nil || !bytes.Equal(archive, legacy) {
					t.Fatalf("legacy archive=%s err=%v", archive, err)
				}
				if id, _ := wakeID(got); id != 42 {
					t.Fatalf("snapshot still legacy: %s", got)
				}
			}
			cfg := DefaultConfig()
			cfg.OnTask = []OnTaskAction{{Write: &WriteAction{Path: path}}}
			if !fileWakesPersisted(cfg, ws, 42, nil) {
				t.Fatal("upgraded wake not persisted")
			}
		})
	}
}
