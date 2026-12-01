package worker

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
)

func ensureWakeDir(path string, mode os.FileMode) error {
	path, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	anchor, err := wakeDirAnchor(path)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(path, mode); err != nil {
		return err
	}
	// Complete uncertain barriers from earlier interrupted attempts too.
	for current := path; current != anchor; current = filepath.Dir(current) {
		parent := filepath.Dir(current)
		if err := syncWakeDir(parent); err != nil {
			return err
		}
	}
	return nil
}

func canOpenWakeDir(path string) (bool, error) {
	if runtime.GOOS == "windows" {
		return true, nil
	}
	f, err := os.Open(path)
	if err != nil {
		if os.IsPermission(err) {
			return false, nil
		}
		return false, err
	}
	_ = f.Close()
	return true, nil
}

func wakeDirAnchor(path string) (string, error) {
	existing := ""
	for current := path; ; current = filepath.Dir(current) {
		if filepath.Base(current) == ".agentbus" {
			return filepath.Dir(current), nil
		}
		for _, marker := range []string{".agentbus", ".git"} {
			if _, err := os.Stat(filepath.Join(current, marker)); err == nil {
				return current, nil
			} else if os.IsPermission(err) {
				if existing != "" {
					return existing, nil
				}
				return "", err
			} else if !os.IsNotExist(err) && !errors.Is(err, syscall.ENOTDIR) {
				return "", err
			}
		}
		if filepath.Dir(current) != current {
			if info, err := os.Stat(current); err == nil && info.IsDir() {
				if ok, openErr := canOpenWakeDir(current); openErr != nil {
					return "", openErr
				} else if !ok {
					if existing != "" {
						return existing, nil
					}
					return "", os.ErrPermission
				}
				existing = current
			}
		}
		if filepath.Dir(current) == current {
			break
		}
	}
	if existing == "" {
		return "", fmt.Errorf("no existing wake durability anchor for %s", path)
	}
	return existing, nil
}

func writeWakeBytes(path string, body []byte) error {
	if err := ensureWakeDir(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".wake-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if _, err := f.Write(body); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return syncWakeDir(filepath.Dir(path))
}

// A mailbox is scoped to the configured wake path, never to a shared role.
// Records are immutable, atomically linked and synced before cursor progression.
// They are attention receipts, NOT execution/completion receipts.
func syncWakeDir(path string) error {
	// Windows does not expose POSIX directory fsync via os.File.Sync.
	// Keep atomic publication; native Windows durability needs separate checks.
	if runtime.GOOS == "windows" {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func wakeID(body []byte) (int64, error) {
	var ref struct {
		EventID int64 `json:"event_id"`
	}
	if err := json.Unmarshal(body, &ref); err != nil {
		return 0, err
	}
	if ref.EventID <= 0 {
		return 0, fmt.Errorf("wake event_id must be a positive integer")
	}
	return ref.EventID, nil
}

func wakeWorkspace(workspace string) (string, error) {
	path, err := filepath.Abs(workspace)
	if err != nil {
		return "", err
	}
	path, err = filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(path))), nil
}

func wakeWorkspaceMatches(body []byte, workspace string) bool {
	var ref struct {
		Workspace string `json:"workspace"`
	}
	return json.Unmarshal(body, &ref) == nil && ref.Workspace == workspace
}

// equivalentWake compares the entire receipt apart from its retry timestamp.
func equivalentWake(a, b []byte) bool {
	var left, right map[string]json.RawMessage
	if json.Unmarshal(a, &left) != nil || json.Unmarshal(b, &right) != nil || left == nil || right == nil {
		return false
	}
	delete(left, "woken_at")
	delete(right, "woken_at")
	// Re-encode decoded JSON so object key order and whitespace do not matter.
	var lv, rv any
	lb, err := json.Marshal(left)
	if err != nil {
		return false
	}
	ld := json.NewDecoder(bytes.NewReader(lb))
	ld.UseNumber()
	if ld.Decode(&lv) != nil {
		return false
	}
	rb, err := json.Marshal(right)
	if err != nil {
		return false
	}
	rd := json.NewDecoder(bytes.NewReader(rb))
	rd.UseNumber()
	if rd.Decode(&rv) != nil {
		return false
	}
	lb, err = json.Marshal(lv)
	if err != nil {
		return false
	}
	rb, err = json.Marshal(rv)
	return err == nil && bytes.Equal(lb, rb)
}

// A different worker can complete an interrupted delivery for the same event.
func equivalentTakeoverWake(a, b []byte) bool {
	var left, right map[string]json.RawMessage
	if json.Unmarshal(a, &left) != nil || json.Unmarshal(b, &right) != nil || left == nil || right == nil {
		return false
	}
	delete(left, "worker_id")
	delete(right, "worker_id")
	lb, err := json.Marshal(left)
	if err != nil {
		return false
	}
	rb, err := json.Marshal(right)
	return err == nil && equivalentWake(lb, rb)
}

func enqueueWake(path string, body []byte) error {
	id, err := wakeID(body)
	if err != nil {
		return err
	}
	dir := path + ".d"
	if err := ensureWakeDir(dir, 0o700); err != nil {
		return err
	}
	dest := filepath.Join(dir, fmt.Sprintf("%020d.json", id))
	f, err := os.CreateTemp(dir, ".wake-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if _, err := f.Write(body); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Link(tmp, dest); err != nil {
		if !os.IsExist(err) {
			return err
		}
		// A retry must not overwrite a corrupt receipt and conceal data loss.
		existing, err := os.ReadFile(dest)
		if err != nil {
			return err
		}
		existingID, err := wakeID(existing)
		if err != nil || existingID != id {
			return fmt.Errorf("corrupt wake mailbox entry %s", dest)
		}
		if !equivalentTakeoverWake(existing, body) {
			return fmt.Errorf("conflicting wake mailbox entry %s", dest)
		}
	}
	return syncWakeDir(dir)
}

// Preserve the current legacy slot before any upgraded writer replaces it.
// No bus scan is performed: historical dispatch/completion cannot be inferred.
func preserveLegacyWake(path string) error {
	body, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	id, err := wakeID(body)
	if err != nil {
		// Keep the bytes, not a rename of a slot a peer might have replaced.
		return writeWakeBytes(fmt.Sprintf("%s.invalid-%x", path, sha256.Sum256(body)), body)
	}
	if primary, err := os.ReadFile(filepath.Join(path+".d", fmt.Sprintf("%020d.json", id))); err == nil {
		if primaryID, err := wakeID(primary); err == nil && primaryID == id && equivalentWake(primary, body) {
			return nil
		}
	}
	if err := enqueueWake(path+".legacy", body); err != nil {
		return err
	}
	return nil
}

func fileWakesPersisted(cfg *Config, workspace string, eventID int64, expected []byte) bool {
	identity, err := wakeWorkspace(workspace)
	if err != nil {
		return false
	}
	for _, action := range cfg.OnTask {
		if action.Write == nil {
			continue
		}
		snapshot, err := resolveDestination(workspace, action.Write.Path)
		if err != nil {
			return false
		}
		dir := snapshot + ".d"
		body, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("%020d.json", eventID)))
		if err != nil {
			return false
		}
		id, err := wakeID(body)
		if err != nil || id != eventID || !wakeWorkspaceMatches(body, identity) || (expected != nil && !equivalentTakeoverWake(body, expected)) {
			return false
		}
		// A peer may have linked the record but not yet synced its directory.
		// Finish that persistence barrier before allowing cursor progression.
		if err := syncWakeDir(dir); err != nil {
			return false
		}
		f, err := os.OpenFile(snapshot, os.O_RDWR, 0)
		if err != nil {
			return false
		}
		entry := body
		body, err = io.ReadAll(f)
		if err != nil {
			f.Close()
			return false
		}
		snapshotID, err := wakeID(body)
		if err != nil || snapshotID < eventID || !wakeWorkspaceMatches(body, identity) || (snapshotID == eventID && !equivalentTakeoverWake(entry, body)) {
			f.Close()
			return false
		}
		err = f.Sync()
		closeErr := f.Close()
		if err != nil || closeErr != nil || syncWakeDir(filepath.Dir(snapshot)) != nil {
			return false
		}
	}
	return true
}

type wakePersistenceError struct{ err error }

func (e *wakePersistenceError) Error() string { return "wake persistence: " + e.err.Error() }
func (e *wakePersistenceError) Unwrap() error { return e.err }
