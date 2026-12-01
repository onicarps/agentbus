package worker

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/onicarps/agentbus-go/internal/store"
)

// Service is the non-LLM wake loop.
type Service struct {
	cfg       *Config
	workspace string
	store     *store.EventStore
	leases    *LeaseStore
	mu        sync.Mutex
	state     State
	stopCh    chan struct{}
	wakeCh    chan struct{}
	// Internal synchronization observations used by deterministic fixtures.
	beforeEvent func(store.Event)
	lockAttempt func()
}

func NewService(workspace string, cfg *Config) (*Service, error) {
	es, err := store.Open(workspace)
	if err != nil {
		return nil, err
	}
	ls, err := NewLeaseStore(es.DB(), workspace)
	if err != nil {
		_ = es.Close()
		return nil, err
	}
	s := &Service{
		cfg:       cfg,
		workspace: workspace,
		store:     es,
		leases:    ls,
		stopCh:    make(chan struct{}),
		wakeCh:    make(chan struct{}, 1),
	}
	_ = s.loadState()
	return s, nil
}

func (s *Service) Close() error {
	select {
	case <-s.stopCh:
	default:
		close(s.stopCh)
	}
	return s.store.Close()
}

func (s *Service) cursorPath() string {
	return ResolvePath(s.workspace, s.cfg.CursorPath)
}

func (s *Service) statePath() string {
	return ResolvePath(s.workspace, s.cfg.StatePath)
}

func (s *Service) loadState() error {
	b, err := os.ReadFile(s.statePath())
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	return json.Unmarshal(b, &s.state)
}

func (s *Service) saveState() error {
	path := s.statePath()
	// Another command may have published a newer skip while this service's
	// in-memory state was stale. Never overwrite its high-water mark.
	var saved State
	if body, err := os.ReadFile(path); err == nil {
		if err := json.Unmarshal(body, &saved); err != nil {
			return err
		}
		s.state.LastEventID = max(s.state.LastEventID, saved.LastEventID)
	} else if !os.IsNotExist(err) {
		return err
	}
	cur, err := LoadCursor(s.cursorPath())
	if err != nil {
		return err
	}
	s.state.LastEventID = max(s.state.LastEventID, cur)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(s.state, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(b, '\n'), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// Sleep pauses dispatch; cursor held (not advanced).
func (s *Service) Sleep() error {
	unlock, err := s.lockCursorDispatch(true)
	if err != nil {
		return err
	}
	defer unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state.Sleeping = true
	now := time.Now().UTC()
	s.state.SleptAt = &now
	return s.saveState()
}

// Wake resumes. skipBacklog=true fast-forwards cursor (PRD §14.1.1 default).
func (s *Service) Wake(skipBacklog bool) error {
	unlock, err := s.lockCursorDispatch(true)
	if err != nil {
		return err
	}
	defer unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if skipBacklog {
		// Refuse a malformed persisted state before committing an irreversible
		// cursor skip; the next drain must still be able to see that backlog.
		if err := s.loadState(); err != nil {
			return err
		}
		maxID, err := s.store.MaxEventID()
		if err != nil {
			return err
		}
		if err := SaveCursor(s.cursorPath(), maxID); err != nil {
			return err
		}
		s.state.LastEventID = max(s.state.LastEventID, maxID)
	}
	s.state.Sleeping = false
	s.state.SleptAt = nil
	if err := s.saveState(); err != nil {
		return err
	}
	s.kick()
	return nil
}

func (s *Service) kick() {
	select {
	case s.wakeCh <- struct{}{}:
	default:
	}
}

// StatusJSON returns operator-facing status.
func (s *Service) StatusJSON() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, _ := LoadCursor(s.cursorPath())
	s.state.LastEventID = max(s.state.LastEventID, cur)
	maxID, _ := s.store.MaxEventID()
	out := map[string]any{
		"worker_id":             s.cfg.WorkerID,
		"sleeping":              s.state.Sleeping,
		"cursor":                cur,
		"max_event_id":          maxID,
		"last_event_id":         s.state.LastEventID,
		"matches_total":         s.state.MatchesTotal,
		"dispatches_total":      s.state.Dispatches,
		"webhook_success_total": s.state.WebhookSuccessTotal,
		"webhook_fail_total":    s.state.WebhookFailTotal,
		"llm_invocations_hour":  0,
		"engine":                "go",
	}
	return json.MarshalIndent(out, "", "  ")
}

// Once drains new events once (CI/debug).
func (s *Service) Once() (int, error) {
	return s.drain()
}

func (s *Service) drain() (int, error) {
	s.mu.Lock()
	sleeping := s.state.Sleeping
	s.mu.Unlock()
	if sleeping {
		return 0, nil
	}

	cur, err := LoadCursor(s.cursorPath())
	if err != nil {
		return 0, err
	}
	now := time.Now().UTC()
	matched := 0
	topics := map[string]struct{}{}
	topicList := make([]string, 0, len(s.cfg.Subscribe))
	for _, r := range s.cfg.Subscribe {
		if _, ok := topics[r.Topic]; !ok {
			topics[r.Topic] = struct{}{}
			topicList = append(topicList, r.Topic)
		}
	}
	upper, err := s.store.MaxPublishedUpper(topicList, cur)
	if err != nil {
		return 0, err
	}
	// Merge one page per topic in global event order. Advancing a shared
	// cursor after a later topic must not hide an earlier topic on restart.
	pages := map[string][]store.Event{}
	for topic := range topics {
		pages[topic] = nil
	}
	for {
		var next *store.Event
		var nextTopic string
		for topic, page := range pages {
			if len(page) == 0 {
				res, err := s.store.PollThrough(topic, cur, upper, 100)
				if err != nil {
					return matched, err
				}
				page = res.Events
				if len(page) == 0 {
					delete(pages, topic)
					continue
				}
				pages[topic] = page
			}
			if next == nil || page[0].EventID < next.EventID {
				ev := page[0]
				next = &ev
				nextTopic = topic
			}
		}
		if next == nil {
			break
		}
		ev := *next
		pages[nextTopic] = pages[nextTopic][1:]
		cur = ev.EventID
		if s.beforeEvent != nil {
			s.beforeEvent(ev)
		}
		n, err := s.dispatchFetched(ev, now)
		matched += n
		if errors.Is(err, errWorkerSleeping) {
			return matched, nil
		}
		if err != nil {
			return matched, err
		}
	}
	return matched, nil
}

var errWorkerSleeping = errors.New("worker sleeping")

func (s *Service) lockCursorDispatch(exclusive bool) (func(), error) {
	path, err := resolveDestination(s.workspace, s.cfg.CursorPath)
	if err != nil {
		return nil, err
	}
	return lockDispatchPath(path+".dispatch.lock", s.lockAttempt, exclusive)
}

// Shared dispatch locks let same-role workers contend on SQLite leases without
// blocking each other's hooks, while Sleep/Wake take an exclusive lock to pause
// or skip backlog only after in-flight dispatches settle.
func (s *Service) dispatchFetched(ev store.Event, now time.Time) (matched int, err error) {
	unlock, err := s.lockCursorDispatch(false)
	if err != nil {
		return 0, err
	}
	defer unlock()
	saved, err := LoadCursor(s.cursorPath())
	if err != nil {
		return 0, err
	}
	s.mu.Lock()
	s.state.LastEventID = max(s.state.LastEventID, saved)
	s.mu.Unlock()
	if ev.EventID <= saved {
		return 0, nil
	}
	// Sleep may have won while this fetch waited for the cursor lock.
	s.mu.Lock()
	sleeping := s.state.Sleeping
	s.mu.Unlock()
	if sleeping {
		return 0, errWorkerSleeping
	}
	// Age eligibility is an admission decision, not a fetch-time snapshot.
	now = time.Now().UTC()
	if !Match(s.cfg, ev, now) {
		pending, err := s.hasEventProgress(ev)
		if err != nil {
			return 0, err
		}
		if !pending {
			if err := SaveCursor(s.cursorPath(), ev.EventID); err != nil {
				return matched, err
			}
			return 0, nil
		}
	}
	matched++
	s.mu.Lock()
	s.state.MatchesTotal++
	t := now
	s.state.LastMatchAt = &t
	s.mu.Unlock()

	role := s.cfg.Role
	if role == "" {
		role = s.cfg.WorkerID
	}
	ok, leaseID, err := s.leases.TryAcquire(ev.Topic, ev.EventID, s.cfg.WorkerID, role, s.cfg.LeaseTTLSec, ev)
	if err != nil {
		return matched, err
	}
	if !ok {
		// A lease is not a persistence receipt. Its owner may have
		// crashed before publishing the mailbox record.
		owner, err := s.leases.Owner(ev.Topic, ev.EventID, role)
		if err != nil || !ownerWakesPersisted(s.workspace, owner, ev.EventID, ev) {
			return matched, fmt.Errorf("wake lease busy event_id=%d; cursor held", ev.EventID)
		}
		// Same-role peer owns it — advance so we do not stall.
		if err := SaveCursor(s.cursorPath(), ev.EventID); err != nil {
			return matched, err
		}
		return matched, nil
	}

	// Non-persistence dispatch failures retain legacy poison-pill handling:
	// log, advance cursor, keep lease as short tombstone (no early release
	// on success — factory-droid CR #1 poison-pill + #3 crash window).
	fence := func(work func() error) error {
		return s.leases.withLease(ev.Topic, ev.EventID, s.cfg.WorkerID, role, leaseID, work)
	}
	outcomeFence := func(work func() error) error {
		return s.leases.withLeaseCommitOrRenew(ev.Topic, ev.EventID, s.cfg.WorkerID, role, leaseID, s.cfg.LeaseTTLSec, work)
	}
	dres, err := dispatchWithFence(s.cfg, s.workspace, ev, s.store, fence, outcomeFence, leaseDispatchFences(s.leases, ev, s.cfg.WorkerID, role, leaseID))
	if err != nil {
		var persistence *wakePersistenceError
		if errors.As(err, &persistence) {
			// Keep the cursor and the same-owner lease retryable.
			// A queued reference alone is not successful execution.
			return matched, err
		}
		log.Printf("dispatch event_id=%d: %v (advancing cursor)", ev.EventID, err)
		if err := fence(func() error { return SaveCursor(s.cursorPath(), ev.EventID) }); err != nil {
			return matched, err
		}
		s.mu.Lock()
		if dres.WebhookAttempted && !dres.WebhookOK {
			s.state.WebhookFailTotal++
			_ = s.saveState()
		}
		s.mu.Unlock()
		_ = leaseID
		return matched, nil
	}
	// Success: do NOT Release — lease TTL is dedupe tombstone until expiry.
	if err := fence(func() error { return SaveCursor(s.cursorPath(), ev.EventID) }); err != nil {
		return matched, err
	}
	s.mu.Lock()
	s.state.Dispatches++
	s.state.LastEventID = max(s.state.LastEventID, ev.EventID)
	if dres.WebhookAttempted {
		if dres.WebhookOK {
			s.state.WebhookSuccessTotal++
		} else {
			s.state.WebhookFailTotal++
		}
	}
	_ = s.saveState()
	s.mu.Unlock()
	return matched, nil
}

// Inspect only this worker and the relevant role's lease owner. Mismatched
// event identities have no reusable progress, while undecodable/legacy state
// remains an explicit reconciliation hold rather than an age-filter bypass.
func (s *Service) hasEventProgress(ev store.Event) (bool, error) {
	role := s.cfg.Role
	if role == "" {
		role = s.cfg.WorkerID
	}
	owners := []string{s.cfg.WorkerID}
	owner, err := s.leases.Owner(ev.Topic, ev.EventID, role)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if err == nil && owner != s.cfg.WorkerID {
		owners = append(owners, owner)
	}
	for _, owner := range owners {
		p, err := loadWakeProgress(s.workspace, owner, ev.EventID, ev)
		if err != nil {
			return false, &wakePersistenceError{err}
		}
		if p.Actions != "" || p.InFlight != "" || p.Complete || len(p.Executed) > 0 {
			return true, nil
		}
	}
	return false, nil
}

// Run blocks until Close (fsnotify + poll fallback).
func (s *Service) Run() error {
	mode := s.cfg.Watch.Mode
	if mode == "" || mode == "auto" {
		mode = "fsnotify"
	}

	var (
		watcher  *fsnotify.Watcher
		fsEvents <-chan fsnotify.Event
		fsErrors <-chan error
	)
	if mode == "fsnotify" {
		w, err := fsnotify.NewWatcher()
		if err != nil {
			log.Printf("fsnotify unavailable, falling back to poll: %v", err)
			mode = "poll"
		} else {
			watcher = w
			defer watcher.Close()
			fsEvents = watcher.Events
			fsErrors = watcher.Errors
			seen := map[string]struct{}{}
			for _, p := range s.cfg.Watch.Paths {
				full := ResolvePath(s.workspace, p)
				_ = os.MkdirAll(filepath.Dir(full), 0o755)
				dir := filepath.Dir(full)
				if _, ok := seen[dir]; ok {
					continue
				}
				seen[dir] = struct{}{}
				if err := watcher.Add(dir); err != nil {
					log.Printf("watch add %s: %v", dir, err)
				}
			}
		}
	}

	// Defensive poll loop: time.Sleep + unbuffered signal (not time.Ticker).
	// Unbuffered send paces ticks after drain completes; avoids dropped Ticker
	// ticks under slow drain. Complements fsnotify (which may miss events on
	// some hosts). Not a substitute for session-bridge / reason-plane attention.
	pollEvery := time.Duration(s.cfg.Watch.PollFallbackMS) * time.Millisecond
	if pollEvery <= 0 {
		pollEvery = 1500 * time.Millisecond
	}
	pollCh := make(chan struct{})
	go func() {
		for {
			time.Sleep(pollEvery)
			select {
			case pollCh <- struct{}{}:
			case <-s.stopCh:
				return
			}
		}
	}()

	var idleTimer *time.Timer
	var idleC <-chan time.Time
	if s.cfg.Budget.IdleSleepAfterMinutes != nil && *s.cfg.Budget.IdleSleepAfterMinutes > 0 {
		d := time.Duration(*s.cfg.Budget.IdleSleepAfterMinutes) * time.Minute
		idleTimer = time.NewTimer(d)
		idleC = idleTimer.C
		defer idleTimer.Stop()
	}

	resetIdle := func() {
		if idleTimer == nil || s.cfg.Budget.IdleSleepAfterMinutes == nil {
			return
		}
		if !idleTimer.Stop() {
			select {
			case <-idleTimer.C:
			default:
			}
		}
		idleTimer.Reset(time.Duration(*s.cfg.Budget.IdleSleepAfterMinutes) * time.Minute)
	}

	drainAndReset := func() {
		n, err := s.drain()
		if err != nil {
			log.Printf("drain: %v", err)
		}
		if n > 0 {
			resetIdle()
		}
	}
	drainAndReset()

	debounce := time.NewTimer(0)
	if !debounce.Stop() {
		<-debounce.C
	}
	pendingFS := false

	for {
		select {
		case <-s.stopCh:
			return nil
		case <-s.wakeCh:
			drainAndReset()
		case <-pollCh:
			drainAndReset()
		case _, ok := <-fsEvents:
			if !ok {
				fsEvents = nil
				continue
			}
			pendingFS = true
			debounce.Reset(80 * time.Millisecond)
		case <-debounce.C:
			if pendingFS {
				pendingFS = false
				drainAndReset()
			}
		case err, ok := <-fsErrors:
			if !ok {
				fsErrors = nil
				continue
			}
			log.Printf("fsnotify: %v", err)
		case <-idleC:
			s.mu.Lock()
			already := s.state.Sleeping
			s.mu.Unlock()
			if !already {
				// Do NOT fast-forward cursor on auto-sleep: events may still
				// arrive after sleep starts; wake --drain must see them.
				// Stale protection is max_event_age on Match().
				log.Printf("idle sleep after %dm (cursor held)", *s.cfg.Budget.IdleSleepAfterMinutes)
				_ = s.Sleep()
			}
			resetIdle()
		}
	}
}

// EnsurePID writes a pid file for the worker.
func EnsurePID(workspace, workerID string) (string, error) {
	path := filepath.Join(workspace, ".agentbus", "worker-"+workerID+".pid")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return "", err
	}
	return path, os.WriteFile(path, []byte(fmt.Sprintf("%d\n", os.Getpid())), 0o644)
}
