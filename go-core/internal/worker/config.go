package worker

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is .agentbus/worker.yaml (version 1.0).
type Config struct {
	Version     string          `yaml:"version"`
	WorkerID    string          `yaml:"worker_id"`
	Role        string          `yaml:"role"`
	ProducerID  string          `yaml:"producer_id"`
	CursorPath  string          `yaml:"cursor_path"`
	StatePath   string          `yaml:"state_path"`
	Subscribe   []SubscribeRule `yaml:"subscribe"`
	Watch       WatchConfig     `yaml:"watch"`
	OnTask      []OnTaskAction  `yaml:"on_task"`
	Budget      BudgetConfig    `yaml:"budget"`
	Dispatch    DispatchConfig  `yaml:"dispatch"`
	Dedupe      DedupeConfig    `yaml:"dedupe"`
	LeaseTTLSec int             `yaml:"lease_ttl_seconds"`
	WakeMode    string          `yaml:"wake_mode"`
	WebhookUrl  string          `yaml:"webhook_url"`
	// WebhookToken optional shared secret → X-AgentBus-Token + Authorization Bearer.
	WebhookToken string `yaml:"webhook_token"`
}

type SubscribeRule struct {
	Topic      string   `yaml:"topic"`
	From       []string `yaml:"from"`
	To         []string `yaml:"to"`
	Initiative []string `yaml:"initiative"`
}

type WatchConfig struct {
	Mode           string   `yaml:"mode"` // auto|fsnotify|poll
	PollFallbackMS int      `yaml:"poll_fallback_ms"`
	Paths          []string `yaml:"paths"`
}

type OnTaskAction struct {
	Write *WriteAction `yaml:"write"`
	Exec  *ExecAction  `yaml:"exec"`
}

type WriteAction struct {
	Path string `yaml:"path"`
}

type ExecAction struct {
	Command    []string `yaml:"command"`
	TimeoutSec int      `yaml:"timeout_sec"`
}

type BudgetConfig struct {
	MaxDispatchesPerHour  int  `yaml:"max_dispatches_per_hour"`
	MaxConcurrentExec     int  `yaml:"max_concurrent_exec"`
	IdleSleepAfterMinutes *int `yaml:"idle_sleep_after_minutes"`
	RequireWakeAfterSleep bool `yaml:"require_wake_after_sleep"`
}

type DispatchConfig struct {
	MaxEventAge string `yaml:"max_event_age"` // e.g. 24h
}

type DedupeConfig struct {
	ByIdempotencyKey bool `yaml:"by_idempotency_key"`
	ByEventID        bool `yaml:"by_event_id"`
}

// State is persisted sleep/run state.
type State struct {
	Sleeping            bool       `json:"sleeping"`
	SleptAt             *time.Time `json:"slept_at,omitempty"`
	LastMatchAt         *time.Time `json:"last_match_at,omitempty"`
	LastEventID         int64      `json:"last_event_id"`
	MatchesTotal        int64      `json:"matches_total"`
	Dispatches          int64      `json:"dispatches_total"`
	WebhookSuccessTotal int64      `json:"webhook_success_total"`
	WebhookFailTotal    int64      `json:"webhook_fail_total"`
}

// DefaultConfig returns implementer-oriented defaults.
//
// idle_sleep_after_minutes is null by default: auto-sleep after 30m caused
// dogfood failure (Agy handoffs #802/#803 while worker slept; Grok never
// saw push). Stale work is gated by max_event_age, not auto-sleep.
// Set idle_sleep_after_minutes: 30 in worker.yaml if you want stand-down hygiene.
func DefaultConfig() *Config {
	return &Config{
		Version:    "1.0",
		WorkerID:   "implementer-1",
		Role:       "implementer",
		ProducerID: "grok",
		CursorPath: ".agentbus/worker.cursor",
		StatePath:  ".agentbus/worker.state.json",
		Subscribe: []SubscribeRule{{
			Topic: "okf/handoff",
			From:  []string{"agy"},
			// Worker identities; event.to swarm/*/all still matches via filter broadcast rules.
			To: []string{"grok", "implementer"},
		}},
		Watch: WatchConfig{
			Mode:           "auto",
			PollFallbackMS: 1500,
			Paths: []string{
				".agentbus/events.db",
				".agentbus/events.db-wal",
			},
		},
		OnTask: []OnTaskAction{{
			Write: &WriteAction{Path: ".agentbus/WAKE.json"},
		}},
		Budget: BudgetConfig{
			MaxDispatchesPerHour:  60,
			MaxConcurrentExec:     1,
			IdleSleepAfterMinutes: nil, // stay awake for handoffs; use max_event_age for stale
			RequireWakeAfterSleep: true,
		},
		Dispatch: DispatchConfig{
			MaxEventAge: "24h",
		},
		Dedupe: DedupeConfig{
			ByIdempotencyKey: true,
			ByEventID:        true,
		},
		LeaseTTLSec: 300,
		WakeMode:    "file",
	}
}

func loadConfigFile(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg := DefaultConfig()
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, err
	}
	if cfg.WorkerID == "" {
		return nil, fmt.Errorf("worker_id required")
	}
	if len(cfg.Subscribe) == 0 {
		return nil, fmt.Errorf("subscribe rules required")
	}
	if cfg.Watch.PollFallbackMS <= 0 {
		cfg.Watch.PollFallbackMS = 1500
	}
	if cfg.Dispatch.MaxEventAge == "" {
		cfg.Dispatch.MaxEventAge = "24h"
	}
	if cfg.LeaseTTLSec <= 0 {
		cfg.LeaseTTLSec = 300
	}
	if cfg.WakeMode == "" {
		cfg.WakeMode = "file"
	}
	if cfg.WakeMode == "webhook" && cfg.WebhookUrl == "" {
		return nil, fmt.Errorf("webhook_url required when wake_mode is webhook")
	}
	return cfg, nil
}

// directoryCaseInsensitive tests the filesystem containing a destination. A failure
// to probe is an error: silently guessing could permit two workers to share a wake.
func directoryCaseInsensitive(dir string) (bool, error) {
	if runtime.GOOS == "windows" {
		return true, nil
	}
	f, err := os.CreateTemp(dir, ".agentbus-case-probe-a")
	if err != nil {
		return false, err
	}
	name := f.Name()
	defer os.Remove(name)
	if err := f.Close(); err != nil {
		return false, err
	}
	original, err := os.Stat(name)
	if err != nil {
		return false, err
	}
	alternate, err := os.Stat(filepath.Join(dir, strings.ToUpper(filepath.Base(name))))
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return os.SameFile(original, alternate), nil
}

// normalizeWakePath resolves symlinks, including existing final components, and
// normalizes case using the filesystem containing the nearest existing ancestor.
func normalizeWakePath(workspace, name string) (string, error) {
	path, err := filepath.Abs(ResolvePath(workspace, name))
	if err != nil {
		return "", err
	}
	parent := path
	var suffix []string
	for {
		resolved, err := filepath.EvalSymlinks(parent)
		if err == nil {
			info, err := os.Stat(resolved)
			if err != nil {
				return "", err
			}
			probeDir := resolved
			if !info.IsDir() {
				probeDir = filepath.Dir(resolved)
			}
			insensitive, err := directoryCaseInsensitive(probeDir)
			if err != nil {
				return "", fmt.Errorf("probe write.path %q: %w", path, err)
			}
			for i := len(suffix) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, suffix[i])
			}
			if insensitive {
				resolved = strings.ToLower(resolved)
			}
			return resolved, nil
		}
		if !os.IsNotExist(err) && !errors.Is(err, syscall.ENOTDIR) {
			return "", fmt.Errorf("resolve write.path %q: %w", path, err)
		}
		next := filepath.Dir(parent)
		if next == parent {
			return "", fmt.Errorf("resolve write.path %q: %w", path, err)
		}
		suffix = append(suffix, filepath.Base(parent))
		parent = next
	}
}

// ValidateWorkspaceWorkerConfigs rejects conflicting destinations across roles.
func ValidateWorkspaceWorkerConfigs(workspace string, configs ...*Config) error {
	type destination struct {
		path, owner string
		mailbox     bool
	}
	var paths []destination
	for _, cfg := range configs {
		owner := cfg.Role
		if owner == "" {
			owner = cfg.WorkerID
		}
		for _, action := range cfg.OnTask {
			if action.Write == nil || action.Write.Path == "" {
				continue
			}
			resolved := ResolvePath(workspace, action.Write.Path)
			for index, name := range []string{resolved, resolved + ".d"} {
				candidate, err := normalizeWakePath(workspace, name)
				if err != nil {
					return err
				}
				mailbox := index == 1
				for _, prior := range paths {
					same := candidate == prior.path
					ancestor := strings.HasPrefix(candidate, prior.path+string(filepath.Separator)) || strings.HasPrefix(prior.path, candidate+string(filepath.Separator))
					if (same && (prior.owner != owner || prior.mailbox != mailbox)) || ancestor {
						return fmt.Errorf("duplicate write.path or mailbox %q for workers/roles %q and %q", candidate, prior.owner, owner)
					}
				}
				paths = append(paths, destination{candidate, owner, mailbox})
			}
		}
	}
	return nil
}

// LoadConfigFile loads and validates one configuration without inspecting siblings.
func LoadConfigFile(path string) (*Config, error) { return loadConfigFile(path) }

func LoadConfig(path string) (*Config, error) {
	cfg, err := loadConfigFile(path)
	if err != nil {
		return nil, err
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	dir := filepath.Dir(abs)
	if filepath.Base(dir) != ".agentbus" {
		return cfg, nil
	}
	if err := ValidateWorkspaceSiblingConfigs(filepath.Dir(dir), cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

// ValidateWorkspaceSiblingConfigs compares a loaded config with all workspace workers.
func ValidateWorkspaceSiblingConfigs(workspace string, cfg *Config) error {
	dir := filepath.Join(workspace, ".agentbus")
	files, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return ValidateWorkspaceWorkerConfigs(workspace, cfg)
	}
	if err != nil {
		return err
	}
	configs := []*Config{cfg}
	for _, entry := range files {
		match, err := filepath.Match("worker*.yaml", entry.Name())
		if err != nil {
			return err
		}
		if !match {
			continue
		}
		info, err := os.Stat(filepath.Join(dir, entry.Name()))
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			continue
		}
		sibling := filepath.Join(dir, entry.Name())
		other, err := loadConfigFile(sibling)
		if err != nil {
			return fmt.Errorf("load sibling worker config %q: %w", sibling, err)
		}
		configs = append(configs, other)
	}
	return ValidateWorkspaceWorkerConfigs(workspace, configs...)
}

func (c *Config) MaxEventAge() time.Duration {
	d, err := time.ParseDuration(c.Dispatch.MaxEventAge)
	if err != nil {
		return 24 * time.Hour
	}
	return d
}

func ResolvePath(workspace, rel string) string {
	if filepath.IsAbs(rel) {
		return filepath.Clean(rel)
	}
	return filepath.Join(workspace, rel)
}

// WritePresetImplementer writes a default worker.yaml for AEs.
func WritePresetImplementer(workspace, to string) (string, error) {
	cfg := DefaultConfig()
	if to != "" {
		cfg.Subscribe[0].To = []string{to, "implementer", "swarm", "*", "all"}
		cfg.WorkerID = to + "-1"
		cfg.ProducerID = to
	}
	dir := filepath.Join(workspace, ".agentbus")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	path := filepath.Join(dir, "worker.yaml")
	b, err := yaml.Marshal(cfg)
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		return "", err
	}
	return path, nil
}
