// Package store implements a single-writer SQLite event log for AgentBus Go core.
package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	wsguard "github.com/onicarps/agentbus-go/internal/workspace"
	_ "modernc.org/sqlite"
)

const (
	StatusPublished       = "PUBLISHED"
	StatusPendingApproval = "PENDING_APPROVAL"
	genesisHash           = "0000000000000000000000000000000000000000000000000000000000000000"
)

var errCaptureRequiresDurableJournal = errors.New("inbox capture requires durable journaling; request was not written or replayed; retry Publish on this store or reopen to repair")

// Event is one bus event row (parity subset with Python EventStore).
type Event struct {
	EventID        int64          `json:"event_id"`
	Topic          string         `json:"topic"`
	ProducerID     string         `json:"producer_id"`
	Timestamp      string         `json:"timestamp"`
	SchemaVersion  string         `json:"schema_version"`
	Payload        map[string]any `json:"payload"`
	CausationID    *int64         `json:"causation_id,omitempty"`
	IdempotencyKey *string        `json:"idempotency_key,omitempty"`
	Status         string         `json:"status"`
	TraceID        *string        `json:"trace_id,omitempty"`
	SpanID         *string        `json:"span_id,omitempty"`
	ParentSpanID   *string        `json:"parent_span_id,omitempty"`
}

// PublishRequest is an async write request handled by the single-writer loop.
type PublishRequest struct {
	Topic          string
	ProducerID     string
	SchemaVersion  string
	Payload        map[string]any
	CausationID    *int64
	IdempotencyKey *string
	TraceID        *string
	ParentSpanID   *string
	// Result is retained for source compatibility; Publish uses an internal channel.
	Result chan PublishResult
}

// PublishResult carries the writer result to Publish.
type PublishResult struct {
	Event     Event
	Duplicate bool
	Err       error
}

// PollResult matches Python poll envelope.
type PollResult struct {
	Events   []Event `json:"events"`
	LatestID int64   `json:"latest_id"`
	HasMore  bool    `json:"has_more"`
}

// EventStore is a SQLite-backed event log with a single writer goroutine.
type EventStore struct {
	db              *sql.DB
	restoreLockFile *os.File
	conns           *connTracker
	dbPath          string
	writeCh         chan PublishRequest
	writeSpace      chan struct{}
	wg              sync.WaitGroup
	closed          chan struct{}
	closeMu         sync.Mutex
	closedB         bool
	txWg            sync.WaitGroup
	borrowers       map[uint64]context.CancelFunc
	nextBorrower    uint64
	closeDone       chan struct{}
	closeErr        error
	// A rejected request is never replayed. Repair under connection ownership.
	captureRecoveryNeeded atomic.Bool
}

// Open creates or opens events.db under workspace/.agentbus and starts the writer.
func Open(workspace string) (*EventStore, error) {
	drv, err := registeredSQLiteDriver()
	if err != nil {
		return nil, err
	}
	return openWithDriver(workspace, drv)
}

func openWithDriver(workspace string, drv driver.Driver) (*EventStore, error) {
	return openWithDriverAndHook(workspace, drv, nil)
}

func openWithDriverAndHook(workspace string, drv driver.Driver, afterJournal func(*EventStore)) (*EventStore, error) {
	ws, err := filepath.Abs(workspace)
	if err != nil {
		return nil, err
	}
	if _, err := wsguard.AssertSupported(ws); err != nil {
		return nil, err
	}
	dir := filepath.Join(ws, ".agentbus")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lockFile, err := acquireRestoreLock(dir)
	if err != nil {
		return nil, err
	}
	opened := false
	defer func() {
		if !opened {
			_ = lockFile.Close()
		}
	}()
	dbPath := filepath.Join(dir, "events.db")
	if info, err := os.Lstat(dbPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("events database must not be a symlink")
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	conns := newConnTracker()
	connector, err := newTrackingConnector(drv, eventStoreDSN(dbPath), conns)
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(connector)
	// The deferred restore unlock must follow physical closure.
	closeDB := func() {
		_ = db.Close()
		conns.closeAndWait()
	}
	defer func() {
		if !opened {
			closeDB()
		}
	}()
	// Single connection — all writes serialize through writer goroutine anyway.
	db.SetMaxOpenConns(1)
	if err := checkSQLiteRuntime(db); err != nil {
		closeDB()
		return nil, err
	}
	journal, err := sqliteJournalMode()
	if err != nil {
		return nil, err
	}

	s := &EventStore{
		db:              db,
		restoreLockFile: lockFile,
		conns:           conns,
		dbPath:          dbPath,
		writeCh:         make(chan PublishRequest, 256),
		writeSpace:      make(chan struct{}),
		closed:          make(chan struct{}),
	}
	if err := s.configureJournal(true, journal); err != nil {
		closeDB()
		return nil, err
	}
	if afterJournal != nil {
		afterJournal(s)
	}
	if err := s.initSchema(); err != nil {
		closeDB()
		return nil, err
	}
	// Unsafe capture-free modes are applied only after migration committed.
	if err := s.configureJournal(false, journal); err != nil {
		closeDB()
		return nil, err
	}
	connector.enableJournalInit(journal, dir)
	s.wg.Add(1)
	go s.writerLoop()
	opened = true
	return s, nil
}

func sqliteBusyTimeout() int {
	busy := 5000
	if runtime.GOOS == "windows" {
		busy = 10000
	}
	if v := os.Getenv("AGENTBUS_SQLITE_BUSY_TIMEOUT"); v != "" {
		fmt.Sscanf(v, "%d", &busy)
	}
	return busy
}

func eventStoreDSN(dbPath string) string {
	// Preserve literal '?' and configure the existing timeout on connection
	// creation, BEFORE runtime inspection can encounter WAL recovery locks.
	uriPath := filepath.ToSlash(dbPath)
	if !strings.HasPrefix(uriPath, "/") {
		uriPath = "/" + uriPath
	}
	uri := &url.URL{Scheme: "file", Path: uriPath}
	query := url.Values{}
	query.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", sqliteBusyTimeout()))
	query.Add("_pragma", "synchronous(EXTRA)")
	uri.RawQuery = query.Encode()
	return uri.String()
}

// checkSQLiteRuntime rejects known-unsafe and unrecognized versions before WAL use.
func checkSQLiteRuntime(db *sql.DB) error {
	var version string
	if err := db.QueryRow("SELECT sqlite_version()").Scan(&version); err != nil {
		return fmt.Errorf("inspect SQLite runtime: %w", err)
	}
	if !safeSQLiteVersion(version) && os.Getenv("AGENTBUS_ALLOW_UNSAFE_SQLITE") != "1" {
		return fmt.Errorf("unsafe SQLite runtime %s: WAL-reset fix requires 3.44.6, 3.50.7, or >= 3.51.3; AGENTBUS_ALLOW_UNSAFE_SQLITE=1 is for development only", version)
	}
	return nil
}

func safeSQLiteVersion(version string) bool {
	var major, minor, patch int
	var extra string
	if n, _ := fmt.Sscanf(version, "%d.%d.%d%s", &major, &minor, &patch, &extra); n != 3 || major < 3 || minor < 0 || patch < 0 {
		return false
	}
	return major > 3 || minor > 51 || (minor == 51 && patch >= 3) ||
		(minor == 50 && patch >= 7) || (minor == 44 && patch >= 6)
}

func sqliteJournalMode() (string, error) {
	journal := "WAL"
	if runtime.GOOS == "windows" {
		journal = "MEMORY"
	}
	if v := os.Getenv("AGENTBUS_SQLITE_JOURNAL"); v != "" {
		journal = strings.ToUpper(strings.TrimSpace(v))
	}
	switch journal {
	case "WAL", "MEMORY", "DELETE", "TRUNCATE", "PERSIST", "OFF":
	default:
		return "", fmt.Errorf("invalid AGENTBUS_SQLITE_JOURNAL value %q", journal)
	}
	return journal, nil
}

func (s *EventStore) configurePRAGMAs() error {
	journal, err := sqliteJournalMode()
	if err != nil {
		return err
	}
	return s.configureJournal(false, journal)
}

func (s *EventStore) configureJournal(migrating bool, journal string) error {
	if _, err := s.db.Exec(fmt.Sprintf(`PRAGMA busy_timeout = %d`, sqliteBusyTimeout())); err != nil {
		return err
	}
	// EXTRA syncs journal deletion in DELETE mode and is equivalent to FULL in WAL.
	if _, err := s.db.Exec(`PRAGMA synchronous = EXTRA`); err != nil {
		return err
	}
	// Obtain the pool connection before the OS lock: a new physical connection
	// can itself perform journal initialization under the same lock.
	conn, err := s.db.Conn(context.Background())
	if err != nil {
		return err
	}
	defer conn.Close()
	if (journal == "MEMORY" || journal == "OFF") && s.dbPath != "" {
		unlock, err := acquireInitLock(context.Background(), filepath.Dir(s.dbPath))
		if err != nil {
			return err
		}
		defer unlock()
	}
	if journal == "MEMORY" || journal == "OFF" {
		var capture int
		if err := conn.QueryRowContext(context.Background(), `SELECT count(*) FROM sqlite_master WHERE type='table' AND name='inbox_capture_meta'`).Scan(&capture); err != nil {
			return err
		}
		if capture != 0 || migrating {
			// Retain an existing durable mode, especially WAL with active
			// readers. Forcing DELETE here would require an exclusive lock.
			if err := conn.QueryRowContext(context.Background(), `PRAGMA journal_mode`).Scan(&journal); err != nil {
				return err
			}
			journal = strings.ToUpper(journal)
			if journal == "MEMORY" || journal == "OFF" {
				journal = "DELETE"
			}
		}
	}
	var actual string
	if err := conn.QueryRowContext(context.Background(), fmt.Sprintf(`PRAGMA journal_mode = %s`, journal)).Scan(&actual); err != nil {
		return err
	}
	if !strings.EqualFold(actual, journal) {
		return fmt.Errorf("SQLite journal mode %q does not match requested %s", actual, journal)
	}
	return nil
}

func (s *EventStore) initSchema() error {
	ctx := context.Background()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	var journal string
	if err := conn.QueryRowContext(ctx, `PRAGMA journal_mode`).Scan(&journal); err != nil {
		return err
	}
	if strings.EqualFold(journal, "OFF") || strings.EqualFold(journal, "MEMORY") {
		if err := conn.QueryRowContext(ctx, `PRAGMA journal_mode=DELETE`).Scan(&journal); err != nil {
			return err
		}
		if !strings.EqualFold(journal, "DELETE") {
			return fmt.Errorf("startup migration requires durable rollback journaling, got %s", journal)
		}
	}
	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		return err
	}
	defer conn.ExecContext(ctx, `ROLLBACK`)
	// Installation can commit after configurePRAGMAs inspected capture. The
	// writer reservation keeps this check and every startup write indivisible
	// with respect to that migration, just as it does for publication.
	var capture int
	if err := conn.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_master WHERE type='table' AND name='inbox_capture_meta'`).Scan(&capture); err != nil {
		return err
	}
	if capture != 0 {
		if err := requireDurableCapture(ctx, conn); err != nil {
			return err
		}
	}
	_, err = conn.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS events (
  event_id INTEGER PRIMARY KEY AUTOINCREMENT,
  topic TEXT NOT NULL,
  producer_id TEXT NOT NULL,
  timestamp TEXT NOT NULL,
  schema_version TEXT NOT NULL,
  payload TEXT NOT NULL,
  causation_id INTEGER,
  idempotency_key TEXT UNIQUE,
  scoped_idempotency_key TEXT,
  status TEXT NOT NULL DEFAULT 'PUBLISHED',
  pending_until TEXT,
  rejection_reason TEXT,
  projected_to_log INTEGER NOT NULL DEFAULT 0,
  sla_timeout_minutes INTEGER,
  sla_deadline TEXT,
  sla_cleared INTEGER NOT NULL DEFAULT 0,
  trace_id TEXT,
  span_id TEXT,
  parent_span_id TEXT,
  identity_envelope TEXT,
  verification_status TEXT NOT NULL DEFAULT 'legacy_unverified',
  verification_reason TEXT,
  prev_hash TEXT,
  hash TEXT
);
CREATE INDEX IF NOT EXISTS idx_events_topic_id ON events(topic, event_id);
CREATE INDEX IF NOT EXISTS idx_events_trace_id ON events(trace_id);
CREATE TABLE IF NOT EXISTS schema_version (
  component TEXT PRIMARY KEY,
  version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS identity_nonces (
  key_id TEXT NOT NULL, nonce TEXT NOT NULL, timestamp TEXT NOT NULL,
  event_id INTEGER, PRIMARY KEY (key_id, nonce)
);
CREATE TABLE IF NOT EXISTS identity_key_high_water (
  key_id TEXT PRIMARY KEY, max_timestamp TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS artifacts (
  id INTEGER PRIMARY KEY AUTOINCREMENT, event_id INTEGER NOT NULL,
  type TEXT NOT NULL, name TEXT NOT NULL, content_blob TEXT NOT NULL,
  sha256 TEXT, size_bytes INTEGER,
  FOREIGN KEY (event_id) REFERENCES events(event_id)
);
CREATE TABLE IF NOT EXISTS meta (
  key TEXT PRIMARY KEY, value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS counters (
  name TEXT PRIMARY KEY, value INTEGER NOT NULL
);
`)
	if err != nil {
		return err
	}
	for name, ddl := range map[string]string{
		"scoped_idempotency_key": "ALTER TABLE events ADD COLUMN scoped_idempotency_key TEXT",
		"identity_envelope":      "ALTER TABLE events ADD COLUMN identity_envelope TEXT",
		"verification_status":    "ALTER TABLE events ADD COLUMN verification_status TEXT NOT NULL DEFAULT 'legacy_unverified'",
		"verification_reason":    "ALTER TABLE events ADD COLUMN verification_reason TEXT",
		"prev_hash":              "ALTER TABLE events ADD COLUMN prev_hash TEXT",
		"hash":                   "ALTER TABLE events ADD COLUMN hash TEXT",
	} {
		if err := s.ensureEventColumn(ctx, conn, name, ddl); err != nil {
			return err
		}
	}
	_, err = conn.ExecContext(ctx, `
CREATE UNIQUE INDEX IF NOT EXISTS idx_events_producer_idempotency
  ON events(producer_id, scoped_idempotency_key)
  WHERE scoped_idempotency_key IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_events_hash
  ON events(hash) WHERE hash IS NOT NULL;
`)
	if err != nil {
		return err
	}
	if err := s.initFastLedger(ctx, conn); err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx, `
INSERT INTO schema_version(component, version) VALUES('event_store', 21)
  ON CONFLICT(component) DO UPDATE SET version=MAX(version, 21);
`)
	if err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx, `COMMIT`)
	return err
}

func canonicalJSON(value any) ([]byte, error) {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	encoded := bytes.TrimSuffix(buffer.Bytes(), []byte("\n"))
	return restoreUnicodeSeparators(encoded), nil
}

func restoreUnicodeSeparators(encoded []byte) []byte {
	// encoding/json escapes U+2028/U+2029 even when HTML escaping is disabled;
	// Python's ensure_ascii=False does not. Replace only a real JSON Unicode
	// escape (an odd run of backslashes), not literal "\\u2028" payload text.
	out := make([]byte, 0, len(encoded))
	for index := 0; index < len(encoded); {
		if encoded[index] != '\\' {
			out = append(out, encoded[index])
			index++
			continue
		}
		end := index
		for end < len(encoded) && encoded[end] == '\\' {
			end++
		}
		count := end - index
		if count%2 == 1 && end+5 <= len(encoded) &&
			(string(encoded[end:end+5]) == "u2028" || string(encoded[end:end+5]) == "u2029") {
			out = append(out, encoded[index:end-1]...)
			if encoded[end+4] == '8' {
				out = append(out, []byte("\u2028")...)
			} else {
				out = append(out, []byte("\u2029")...)
			}
			index = end + 5
			continue
		}
		out = append(out, encoded[index:end]...)
		index = end
	}
	return out
}

func chainDigest(prevHash string, body map[string]any) (string, error) {
	if len(prevHash) != 64 {
		return "", fmt.Errorf("invalid previous hash")
	}
	encoded, err := canonicalJSON(body)
	if err != nil {
		return "", err
	}
	hash := sha256.New()
	_, _ = hash.Write([]byte(prevHash))
	_, _ = hash.Write([]byte{0x1f})
	_, _ = hash.Write(encoded)
	return fmt.Sprintf("%x", hash.Sum(nil)), nil
}

func hashBody(
	eventID int64, prevHash, topic, producerID, timestamp, schemaVersion, payload string,
	causationID any, idempotencyKey any, scopedIDKey any, slaTimeout any,
	traceID any, spanID any, parentSpanID any, identityEnvelope any,
	verificationStatus any, verificationReason any,
) map[string]any {
	return map[string]any{
		"event_id":               eventID,
		"prev_hash":              prevHash,
		"topic":                  topic,
		"producer_id":            producerID,
		"timestamp":              timestamp,
		"schema_version":         schemaVersion,
		"payload":                payload,
		"causation_id":           causationID,
		"idempotency_key":        idempotencyKey,
		"scoped_idempotency_key": scopedIDKey,
		"sla_timeout_minutes":    slaTimeout,
		"trace_id":               traceID,
		"span_id":                spanID,
		"parent_span_id":         parentSpanID,
		"identity_envelope":      identityEnvelope,
		"verification_status":    verificationStatus,
		"verification_reason":    verificationReason,
	}
}

func nullableString(value sql.NullString) any {
	if value.Valid {
		return value.String
	}
	return nil
}

func nullableInt(value sql.NullInt64) any {
	if value.Valid {
		return value.Int64
	}
	return nil
}

func checkpointBody(
	ctx context.Context, conn *sql.Conn, eventID int64, prevHash string,
) (map[string]any, error) {
	var topic, producer, timestamp, schemaVersion, payload string
	var causation, slaTimeout sql.NullInt64
	var idempotency, scopedID, traceID, spanID, parentSpanID sql.NullString
	var identityEnvelope, verificationStatus, verificationReason sql.NullString
	err := conn.QueryRowContext(ctx, `
SELECT topic, producer_id, timestamp, schema_version, payload,
       causation_id, idempotency_key, scoped_idempotency_key,
       sla_timeout_minutes, trace_id, span_id, parent_span_id,
       identity_envelope, verification_status, verification_reason
FROM events WHERE event_id = ?`, eventID).Scan(
		&topic, &producer, &timestamp, &schemaVersion, &payload,
		&causation, &idempotency, &scopedID, &slaTimeout, &traceID, &spanID,
		&parentSpanID, &identityEnvelope, &verificationStatus, &verificationReason,
	)
	if err != nil {
		return nil, err
	}
	return hashBody(
		eventID, prevHash, topic, producer, timestamp, schemaVersion, payload,
		nullableInt(causation), nullableString(idempotency), nullableString(scopedID),
		nullableInt(slaTimeout), nullableString(traceID), nullableString(spanID),
		nullableString(parentSpanID), nullableString(identityEnvelope),
		nullableString(verificationStatus), nullableString(verificationReason),
	), nil
}

func (s *EventStore) initFastLedger(ctx context.Context, conn *sql.Conn) error {
	var checkpoint string
	err := conn.QueryRowContext(
		ctx, `SELECT value FROM meta WHERE key = 'checkpoint_event_id'`,
	).Scan(&checkpoint)
	if err == sql.ErrNoRows {
		var checkpointID int64
		if err := conn.QueryRowContext(
			ctx, `SELECT COALESCE(MAX(event_id), 0) FROM events`,
		).Scan(&checkpointID); err != nil {
			return err
		}
		checkpointHash := genesisHash
		legacy := "0"
		if checkpointID > 0 {
			body, err := checkpointBody(ctx, conn, checkpointID, genesisHash)
			if err != nil {
				return err
			}
			checkpointHash, err = chainDigest(genesisHash, body)
			if err != nil {
				return err
			}
			legacy = "1"
		}
		for key, value := range map[string]string{
			"checkpoint_event_id": fmt.Sprintf("%d", checkpointID),
			"checkpoint_hash":     checkpointHash,
			"checkpoint_legacy":   legacy,
		} {
			if _, err := conn.ExecContext(
				ctx, `INSERT INTO meta(key, value) VALUES(?, ?)`, key, value,
			); err != nil {
				return err
			}
		}
	} else if err != nil {
		return err
	}

	var projectionVersion string
	err = conn.QueryRowContext(
		ctx, `SELECT value FROM meta WHERE key = 'counter_projection_version'`,
	).Scan(&projectionVersion)
	if err == sql.ErrNoRows {
		if _, err := conn.ExecContext(ctx, `DELETE FROM counters`); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, `
INSERT INTO counters(name, value) VALUES
 ('total_events', (SELECT COUNT(*) FROM events)),
 ('latest_event_id', (SELECT COALESCE(MAX(event_id), 0) FROM events)),
 ('pending_approval', (SELECT COUNT(*) FROM events WHERE status = 'PENDING_APPROVAL')),
 ('sla_active', (SELECT COUNT(*) FROM events WHERE status = 'PUBLISHED'
                  AND sla_cleared = 0 AND sla_deadline IS NOT NULL));
INSERT INTO counters(name, value)
 SELECT 'topic.' || topic, COUNT(*) FROM events GROUP BY topic;
INSERT INTO meta(key, value) VALUES('counter_projection_version', '1');
`); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	return nil
}

func (s *EventStore) ensureEventColumn(ctx context.Context, conn *sql.Conn, name, ddl string) error {
	rows, err := conn.QueryContext(ctx, `PRAGMA table_info(events)`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var cid, notnull, pk int
		var column, columnType string
		var defaultValue any
		if err := rows.Scan(&cid, &column, &columnType, &notnull, &defaultValue, &pk); err != nil {
			return err
		}
		if column == name {
			return rows.Close()
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx, ddl)
	return err
}

func captureJournalDurable(journal string, synchronous int) bool {
	if strings.EqualFold(journal, "WAL") {
		return synchronous >= 2
	}
	if strings.EqualFold(journal, "DELETE") || strings.EqualFold(journal, "TRUNCATE") || strings.EqualFold(journal, "PERSIST") {
		return synchronous >= 3
	}
	return false
}

// The caller must hold BEGIN IMMEDIATE until all guarded writes complete.
func requireDurableCapture(ctx context.Context, conn *sql.Conn) error {
	var capture int
	if err := conn.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_master WHERE type='table' AND name='inbox_capture_meta'`).Scan(&capture); err != nil {
		return err
	}
	if capture == 0 {
		return nil
	}
	var journal string
	if err := conn.QueryRowContext(ctx, `PRAGMA journal_mode`).Scan(&journal); err != nil {
		return err
	}
	var synchronous int
	if err := conn.QueryRowContext(ctx, `PRAGMA synchronous`).Scan(&synchronous); err != nil {
		return err
	}
	if !captureJournalDurable(journal, synchronous) {
		return errCaptureRequiresDurableJournal
	}
	return nil
}

func (s *EventStore) identityRestricted(topic string) bool {
	root := filepath.Join(s.Workspace(), ".agentbus", "identity", "trust-root.json")
	if _, err := os.Stat(root); err != nil {
		return false
	}
	return topic == "okf/handoff" || topic == "okf/approval" || len(topic) >= 7 && topic[:7] == "system/"
}

func (s *EventStore) writerLoop() {
	defer s.wg.Done()
	for {
		select {
		case <-s.closed:
			// drain remaining
			for {
				select {
				case req := <-s.writeCh:
					s.handlePublish(req)
				default:
					return
				}
			}
		case req := <-s.writeCh:
			s.closeMu.Lock()
			close(s.writeSpace)
			s.writeSpace = make(chan struct{})
			s.closeMu.Unlock()
			s.handlePublish(req)
		}
	}
}

func (s *EventStore) repairCapture(ctx context.Context, conn *sql.Conn) error {
	if s.captureRecoveryNeeded.Load() {
		// The previous guard rejected before any write. Configure this same
		// pooled connection outside a transaction; do not replace the store,
		// reset identity/cursors, or replay an ambiguously committed request.
		var journal string
		if err := conn.QueryRowContext(ctx, `PRAGMA journal_mode`).Scan(&journal); err != nil {
			return err
		}
		if strings.EqualFold(journal, "MEMORY") || strings.EqualFold(journal, "OFF") {
			if err := conn.QueryRowContext(ctx, `PRAGMA journal_mode=DELETE`).Scan(&journal); err != nil {
				return err
			}
		}
		if strings.EqualFold(journal, "MEMORY") || strings.EqualFold(journal, "OFF") {
			return fmt.Errorf("capture recovery did not establish durable journaling: %s", journal)
		}
		if _, err := conn.ExecContext(ctx, `PRAGMA synchronous=EXTRA`); err != nil {
			return err
		}
		s.captureRecoveryNeeded.Store(false)
	}
	return nil
}

func (s *EventStore) handlePublish(req PublishRequest) {
	res := PublishResult{}
	defer func() { req.Result <- res }()
	if s.identityRestricted(req.Topic) {
		res.Err = fmt.Errorf("403 Forbidden: restricted topic requires AgentID broker")
		return
	}

	if req.IdempotencyKey != nil && *req.IdempotencyKey != "" {
		existing, err := s.loadByIdempotency(req.ProducerID, *req.IdempotencyKey)
		if err != nil {
			res.Err = err
			return
		}
		if existing != nil {
			res.Event = *existing
			res.Duplicate = true
			return
		}
	}

	payloadJSON, err := json.Marshal(req.Payload)
	if err != nil {
		res.Err = err
		return
	}
	sv := req.SchemaVersion
	if sv == "" {
		sv = "1.0"
	}
	span := fmt.Sprintf("span-%x", time.Now().UnixNano())

	var causation any
	if req.CausationID != nil {
		causation = *req.CausationID
	}
	var idem any
	if req.IdempotencyKey != nil {
		idem = *req.IdempotencyKey
	}
	var trace, parent any
	if req.TraceID != nil {
		trace = *req.TraceID
	}
	if req.ParentSpanID != nil {
		parent = *req.ParentSpanID
	}

	ctx := context.Background()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		res.Err = err
		return
	}
	defer conn.Close()
	if err := s.repairCapture(ctx, conn); err != nil {
		res.Err = err
		return
	}
	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		res.Err = err
		return
	}
	ts := time.Now().UTC().Format("2006-01-02T15:04:05Z")
	committed := false
	defer func() {
		if !committed {
			if _, err := conn.ExecContext(ctx, `ROLLBACK`); err != nil {
				// A failed rollback may leave BEGIN IMMEDIATE active.
				// Discard before Close can return this session to the pool.
				_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			}
		}
	}()

	// Capture may have been installed after this connection was configured.
	// Check under the writer reservation so installation cannot race this guard.
	// Preserve this request's rejection. Repair before the next request; no
	// database write has occurred and nothing is automatically republished.
	if err := requireDurableCapture(ctx, conn); err != nil {
		if errors.Is(err, errCaptureRequiresDurableJournal) {
			s.captureRecoveryNeeded.Store(true)
		}
		res.Err = err
		return
	}

	var checkpointID int64
	var checkpointHash string
	if err := conn.QueryRowContext(ctx, `
SELECT CAST(i.value AS INTEGER), h.value
FROM meta i JOIN meta h
  ON i.key = 'checkpoint_event_id' AND h.key = 'checkpoint_hash'
`).Scan(&checkpointID, &checkpointHash); err != nil {
		res.Err = err
		return
	}
	prevHash := checkpointHash
	var headID int64
	var headHash sql.NullString
	err = conn.QueryRowContext(ctx, `
SELECT event_id, hash FROM events
WHERE event_id > ? ORDER BY event_id DESC LIMIT 1`, checkpointID).Scan(&headID, &headHash)
	if err != nil && err != sql.ErrNoRows {
		res.Err = err
		return
	}
	if err == nil {
		if !headHash.Valid {
			res.Err = fmt.Errorf("unhashed event at head: %d", headID)
			return
		}
		prevHash = headHash.String
	}

	r, err := conn.ExecContext(ctx, `
INSERT INTO events (
  topic, producer_id, timestamp, schema_version, payload,
  causation_id, idempotency_key, scoped_idempotency_key, status,
  span_id, trace_id, parent_span_id, prev_hash, hash
) VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, NULL)`,
		req.Topic, req.ProducerID, ts, sv, string(payloadJSON),
		causation, idem, StatusPublished, span, trace, parent, prevHash,
	)
	if err != nil {
		res.Err = err
		return
	}
	id, err := r.LastInsertId()
	if err != nil {
		res.Err = err
		return
	}
	body := hashBody(
		id, prevHash, req.Topic, req.ProducerID, ts, sv, string(payloadJSON),
		causation, nil, idem, nil, trace, span, parent, nil,
		"legacy_unverified", nil,
	)
	digest, err := chainDigest(prevHash, body)
	if err != nil {
		res.Err = err
		return
	}
	if _, err := conn.ExecContext(
		ctx, `UPDATE events SET hash = ? WHERE event_id = ?`, digest, id,
	); err != nil {
		res.Err = err
		return
	}
	updates := []struct {
		query string
		args  []any
	}{
		{
			`INSERT INTO counters(name, value) VALUES('total_events', 1)
  ON CONFLICT(name) DO UPDATE SET value = value + 1`,
			nil,
		},
		{
			`INSERT INTO counters(name, value) VALUES('latest_event_id', ?)
  ON CONFLICT(name) DO UPDATE SET value = excluded.value`,
			[]any{id},
		},
		{
			`INSERT INTO counters(name, value) VALUES(?, 1)
  ON CONFLICT(name) DO UPDATE SET value = value + 1`,
			[]any{"topic." + req.Topic},
		},
	}
	for _, update := range updates {
		if _, err := conn.ExecContext(ctx, update.query, update.args...); err != nil {
			res.Err = err
			return
		}
	}
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		res.Err = err
		return
	}
	committed = true
	ev := Event{
		EventID:        id,
		Topic:          req.Topic,
		ProducerID:     req.ProducerID,
		Timestamp:      ts,
		SchemaVersion:  sv,
		Payload:        req.Payload,
		CausationID:    req.CausationID,
		IdempotencyKey: req.IdempotencyKey,
		Status:         StatusPublished,
		SpanID:         &span,
		TraceID:        req.TraceID,
		ParentSpanID:   req.ParentSpanID,
	}
	res.Event = ev
}

func (s *EventStore) loadByIdempotency(producerID, key string) (*Event, error) {
	row := s.db.QueryRow(`
SELECT event_id, topic, producer_id, timestamp, schema_version, payload,
       causation_id, COALESCE(scoped_idempotency_key, idempotency_key), status,
       trace_id, span_id, parent_span_id
FROM events WHERE producer_id = ? AND (
  scoped_idempotency_key = ? OR
  (scoped_idempotency_key IS NULL AND idempotency_key = ?)
) ORDER BY event_id DESC LIMIT 1`, producerID, key, key)
	return scanEvent(row)
}

// Publish enqueues a write on the single-writer loop and waits for the result.
func (s *EventStore) Publish(ctx context.Context, req PublishRequest) (Event, bool, error) {
	// The writer owns this buffered channel so a canceled caller cannot block it.
	req.Result = make(chan PublishResult, 1)
	for {
		s.closeMu.Lock()
		if s.closedB {
			s.closeMu.Unlock()
			return Event{}, false, ErrStoreClosed
		}
		if err := ctx.Err(); err != nil {
			s.closeMu.Unlock()
			return Event{}, false, err
		}
		select {
		case s.writeCh <- req:
			s.closeMu.Unlock()
			goto submitted
		default:
			space := s.writeSpace
			s.closeMu.Unlock()
			select {
			case <-s.closed:
				return Event{}, false, ErrStoreClosed
			case <-ctx.Done():
				return Event{}, false, ctx.Err()
			case <-space:
			}
		}
	}
submitted:
	select {
	case <-ctx.Done():
		return Event{}, false, ctx.Err()
	case res := <-req.Result:
		return res.Event, res.Duplicate, res.Err
	}
}

// Poll returns events after sinceID for topic (PUBLISHED only for MVP parity).
func (s *EventStore) Poll(topic string, sinceID int64, limit int) (PollResult, error) {
	return s.PollThrough(topic, sinceID, 1<<63-1, limit)
}

// PollThrough bounds independently polled topics to one drain high-water mark.
func (s *EventStore) PollThrough(topic string, sinceID, upperID int64, limit int) (PollResult, error) {
	ctx, finish, err := s.beginWork(context.Background())
	if err != nil {
		return PollResult{}, err
	}
	defer finish()
	if s.identityRestricted(topic) {
		return PollResult{}, fmt.Errorf("403 Forbidden: restricted topic requires AgentID broker")
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 100 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT event_id, topic, producer_id, timestamp, schema_version, payload,
       causation_id, COALESCE(scoped_idempotency_key, idempotency_key), status,
       trace_id, span_id, parent_span_id
FROM events
WHERE topic = ? AND event_id > ? AND event_id <= ? AND status = ?
ORDER BY event_id ASC
LIMIT ?`, topic, sinceID, upperID, StatusPublished, limit+1)
	if err != nil {
		return PollResult{}, err
	}
	defer rows.Close()

	var events []Event
	for rows.Next() {
		ev, err := scanEventRows(rows)
		if err != nil {
			return PollResult{}, err
		}
		events = append(events, *ev)
	}
	if err := rows.Err(); err != nil {
		return PollResult{}, err
	}
	hasMore := false
	if len(events) > limit {
		hasMore = true
		events = events[:limit]
	}
	var latest int64 = sinceID
	if len(events) > 0 {
		latest = events[len(events)-1].EventID
	}
	return PollResult{Events: events, LatestID: latest, HasMore: hasMore}, nil
}

// Status returns a minimal health payload.
func (s *EventStore) Status() (map[string]any, error) {
	var count, maxID int64
	err := s.DB().QueryRow(`
SELECT COALESCE(MAX(CASE WHEN name = 'total_events' THEN value END), 0),
       COALESCE(MAX(CASE WHEN name = 'latest_event_id' THEN value END), 0)
FROM counters`).Scan(&count, &maxID)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"event_count":     count,
		"latest_event_id": maxID,
		"db_path":         s.dbPath,
		"engine":          "go",
	}, nil
}

// MaxEventID returns the highest event_id (0 if empty).
func (s *EventStore) MaxEventID() (int64, error) {
	var maxID int64
	err := s.DB().QueryRow(`SELECT COALESCE(MAX(event_id), 0) FROM events`).Scan(&maxID)
	return maxID, err
}

// MaxPublishedUpper returns the highest event_id strictly below any pending
// approval on topics above afterID, so shared cursors never skip an event that
// can still transition from PENDING_APPROVAL to PUBLISHED.
func (s *EventStore) MaxPublishedUpper(topics []string, afterID int64) (int64, error) {
	upper, err := s.MaxEventID()
	if err != nil || len(topics) == 0 || upper <= afterID {
		return upper, err
	}
	placeholders := make([]string, len(topics))
	args := make([]any, 0, len(topics)+2)
	args = append(args, afterID, StatusPendingApproval)
	for i, topic := range topics {
		placeholders[i] = "?"
		args = append(args, topic)
	}
	query := `SELECT COALESCE(MIN(event_id), 0) FROM events WHERE event_id > ? AND status = ? AND topic IN (` + strings.Join(placeholders, ",") + `)`
	var pendingID int64
	if err := s.DB().QueryRow(query, args...).Scan(&pendingID); err != nil {
		return 0, err
	}
	if pendingID > 0 && pendingID-1 < upper {
		upper = pendingID - 1
	}
	return upper, nil
}

// DB exposes managed database work for lease helpers (same events.db).
func (s *EventStore) DB() *Database { return &Database{store: s} }

// Workspace returns the workspace root inferred from db path.
func (s *EventStore) Workspace() string {
	return filepath.Dir(filepath.Dir(s.dbPath))
}

// Close stops the writer and closes the DB.
func (s *EventStore) Close() error {
	s.closeMu.Lock()
	if s.closedB {
		done := s.closeDone
		s.closeMu.Unlock()
		<-done
		return s.closeErr
	}
	s.closedB = true
	s.closeDone = make(chan struct{})
	close(s.closed)
	s.closeMu.Unlock()
	drained := make(chan struct{})
	go func() {
		s.wg.Wait()
		s.txWg.Wait()
		close(drained)
	}()
	timer := time.NewTimer(5 * time.Second)
	select {
	case <-drained:
		timer.Stop()
	case <-timer.C:
		s.closeMu.Lock()
		for _, cancel := range s.borrowers {
			cancel()
		}
		s.closeMu.Unlock()
		<-drained
	}
	s.closeErr = s.db.Close()
	// sql.DB.Close leaves checked-out and still-opening connections to finish
	// asynchronously. Retain restore exclusion until each is physically closed.
	s.conns.closeAndWait()
	if err := s.restoreLockFile.Close(); s.closeErr == nil {
		s.closeErr = err
	}
	close(s.closeDone)
	return s.closeErr
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanEvent(row rowScanner) (*Event, error) {
	var (
		ev             Event
		payloadStr     string
		causation      sql.NullInt64
		idem           sql.NullString
		trace, span, p sql.NullString
	)
	err := row.Scan(
		&ev.EventID, &ev.Topic, &ev.ProducerID, &ev.Timestamp, &ev.SchemaVersion, &payloadStr,
		&causation, &idem, &ev.Status, &trace, &span, &p,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	_ = json.Unmarshal([]byte(payloadStr), &ev.Payload)
	if ev.Payload == nil {
		ev.Payload = map[string]any{}
	}
	if causation.Valid {
		v := causation.Int64
		ev.CausationID = &v
	}
	if idem.Valid {
		v := idem.String
		ev.IdempotencyKey = &v
	}
	if trace.Valid {
		v := trace.String
		ev.TraceID = &v
	}
	if span.Valid {
		v := span.String
		ev.SpanID = &v
	}
	if p.Valid {
		v := p.String
		ev.ParentSpanID = &v
	}
	return &ev, nil
}

func scanEventRows(rows *sql.Rows) (*Event, error) {
	return scanEvent(rows)
}
