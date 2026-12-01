package worker

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// Only normalized, non-secret collision facts are persisted, never commands,
// webhook credentials, payloads or the original configuration.
type activeConfig struct {
	WorkerID string   `json:"worker_id"`
	Role     string   `json:"role"`
	Paths    []string `json:"paths,omitempty"`
}

func describeConfig(workspace string, cfg *Config) (activeConfig, error) {
	d := activeConfig{WorkerID: cfg.WorkerID, Role: cfg.Role}
	for _, a := range cfg.OnTask {
		if a.Write == nil || a.Write.Path == "" {
			continue
		}
		path, err := resolveDestination(workspace, a.Write.Path)
		if err != nil {
			return d, err
		}
		d.Paths = append(d.Paths, path)
	}
	return d, nil
}

func (d activeConfig) config() *Config {
	c := &Config{WorkerID: d.WorkerID, Role: d.Role}
	for _, path := range d.Paths {
		c.OnTask = append(c.OnTask, OnTaskAction{Write: &WriteAction{Path: path}})
	}
	return c
}

func lockRegistry(dir string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, "registry.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := lockDispatchFile(f); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func closeRegistry(f *os.File) { unlockDispatchFile(f); _ = f.Close() }

// AdmitWorkspaceWorker atomically validates siblings and every live launch,
// including arbitrary external configs. Membership is an OS-held file lock,
// not a PID or the existence of a descriptor. The caller holds it until exit.
func AdmitWorkspaceWorker(workspace string, cfg *Config) (func(), error) {
	dir := filepath.Join(workspace, ".agentbus", "active-workers")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	gate, err := lockRegistry(dir)
	if err != nil {
		return nil, err
	}
	defer closeRegistry(gate)
	configs, err := workspaceSiblingConfigs(workspace)
	if err != nil {
		return nil, err
	}
	d, err := describeConfig(workspace, cfg)
	if err != nil {
		return nil, err
	}
	configs = append(configs, d.config())
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "member-") {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			return nil, err
		}
		live, err := registryMemberLive(f)
		if err != nil {
			f.Close()
			return nil, err
		}
		if !live {
			f.Close()
			if err := os.Remove(path); err != nil {
				return nil, err
			}
			continue
		}
		var other activeConfig
		err = json.NewDecoder(f).Decode(&other)
		f.Close()
		if err != nil {
			return nil, fmt.Errorf("read active worker descriptor: %w", err)
		}
		configs = append(configs, other.config())
	}
	if err := ValidateWorkspaceWorkerConfigs(workspace, configs...); err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(dir, "member-")
	if err != nil {
		return nil, err
	}
	discard := func() { f.Close(); _ = os.Remove(f.Name()) }
	if err := lockMemberFile(f); err != nil {
		discard()
		return nil, err
	}
	if err := json.NewEncoder(f).Encode(d); err != nil {
		discard()
		return nil, err
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			// Serialize close/removal with enumeration, including on Windows,
			// where removal of an open lock handle is not permitted.
			g, err := lockRegistry(dir)
			if err != nil {
				_ = f.Close()
				return
			}
			defer closeRegistry(g)
			discard()
		})
	}, nil
}
