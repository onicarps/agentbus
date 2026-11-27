package worker

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/onicarps/agentbus-go/internal/store"
)

// Progress records checkpoint observed action results, not external exactly-once
// effects. A crash between exec and this receipt still needs reconciliation.
type wakeProgress struct {
	WebhookBody                json.RawMessage `json:"webhook_body,omitempty"`
	WebhookDeliveryKey         string          `json:"webhook_delivery_key,omitempty"`
	Owner                      string          `json:"owner"`
	EventID                    int64           `json:"event_id"`
	Revision                   uint64          `json:"revision,omitempty"`
	Actions                    string          `json:"actions"`
	Executed                   map[string]bool `json:"executed"`
	InFlight                   string          `json:"in_flight,omitempty"`
	StartNonce                 string          `json:"start_nonce,omitempty"`
	StartResource              string          `json:"start_resource,omitempty"`
	StartPriorWebhookAttempted bool            `json:"start_prior_webhook_attempted,omitempty"`
	ClaimPending               bool            `json:"claim_pending,omitempty"`
	ExecError                  string          `json:"exec_error"`
	Paths                      []string        `json:"paths"`
	FilesPersisted             bool            `json:"files_persisted"`
	Complete                   bool            `json:"complete"`
	Result                     DispatchResult  `json:"result"`
}

func wakeProgressPath(workspace, owner string, eventID int64) string {
	return filepath.Join(workspace, ".agentbus", "wake-dispatch",
		fmt.Sprintf("%x", sha256.Sum256([]byte(owner))), fmt.Sprintf("%020d.json", eventID))
}

func loadWakeProgress(workspace, owner string, eventID int64) (*wakeProgress, error) {
	body, err := os.ReadFile(wakeProgressPath(workspace, owner, eventID))
	if os.IsNotExist(err) {
		return &wakeProgress{Owner: owner, EventID: eventID, Executed: map[string]bool{}}, nil
	}
	if err != nil {
		return nil, err
	}
	var p wakeProgress
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, err
	}
	if p.Owner != owner || p.EventID != eventID || p.Executed == nil {
		return nil, fmt.Errorf("invalid wake dispatch receipt event_id=%d", eventID)
	}
	return &p, nil
}

func saveWakeProgress(workspace string, p *wakeProgress) error {
	body, err := json.Marshal(p)
	if err != nil {
		return err
	}
	return writeWakeBytes(wakeProgressPath(workspace, p.Owner, p.EventID), body)
}

func (p *wakeProgress) execError() error {
	if p.ExecError != "" {
		return fmt.Errorf("%s", p.ExecError)
	}
	return nil
}

func (p *wakeProgress) deliverySettled() bool {
	return !p.Result.WebhookAttempted || p.Result.WebhookOK || p.Result.DeadLetterOK ||
		(p.FilesPersisted && len(p.Paths) > 0)
}

func ownerWakesPersisted(workspace, owner string, eventID int64, events ...store.Event) bool {
	p, err := loadWakeProgress(workspace, owner, eventID)
	if err != nil {
		return false
	}
	if p.InFlight != "" || !p.Complete || !p.deliverySettled() {
		return false
	}
	if err := syncWakeDir(filepath.Dir(wakeProgressPath(workspace, owner, eventID))); err != nil {
		return false
	}
	if len(p.Paths) == 0 {
		// Exec-only completion or a settled webhook attempt, never the
		// intermediate no-file state before POST.
		return true
	}
	if !p.FilesPersisted {
		return false
	}
	if len(events) != 1 || events[0].EventID != eventID {
		return false
	}
	cfg := &Config{WorkerID: owner}
	for _, path := range p.Paths {
		cfg.OnTask = append(cfg.OnTask, OnTaskAction{Write: &WriteAction{Path: path}})
	}
	wake := makeWakeFile(cfg, events[0])
	wake.Workspace, err = wakeWorkspace(workspace)
	if err != nil {
		return false
	}
	body, err := json.Marshal(wake)
	if err != nil {
		return false
	}
	return fileWakesPersisted(cfg, workspace, eventID, body)
}
