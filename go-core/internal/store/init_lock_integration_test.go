package store

import (
	"bufio"
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"modernc.org/sqlite"
)

// The installer signals only after its real OS lock attempt encounters the
// Go initializer. This tests both runtimes without relying on scheduler timing.
func TestCaptureInstallerSerializesUnsafeJournalInit(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	for _, mode := range []string{"MEMORY", "OFF"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
			ws := t.TempDir()
			initial, err := Open(ws)
			if err != nil {
				t.Fatal(err)
			}
			if err := initial.Close(); err != nil {
				t.Fatal(err)
			}
			dbPath := filepath.Join(ws, ".agentbus", "events.db")
			instrumented := &captureReadDriver{Driver: &sqlite.Driver{}}
			name := fmt.Sprintf("init-lock-%d", captureDriverID.Add(1))
			sql.Register(name, instrumented)
			db, err := sql.Open(name, dbPath)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			s := &EventStore{db: db, dbPath: dbPath}
			script := `import contextlib, os, sqlite3, sys
from agentbus import restore_lock
from agentbus.task_outbox import install_capture
original = restore_lock._lock
reported = False
def observed(fd, *, exclusive):
 global reported
 try:
  return original(fd, exclusive=exclusive)
 except OSError:
  if not reported:
   print('contended', flush=True); reported = True
  raise
restore_lock._lock = observed
conn = sqlite3.connect(sys.argv[1])
install_capture(conn, [('codex', 'agy')])
print('installed', flush=True)
`
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, python, "-c", script, dbPath)
			root, err := filepath.Abs("../../..")
			if err != nil {
				t.Fatal(err)
			}
			cmd.Env = append(os.Environ(), "PYTHONPATH="+filepath.Join(root, "src"))
			stdout, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			var stderr strings.Builder
			cmd.Stderr = &stderr
			var scanner *bufio.Scanner
			var handshakeErr error
			instrumented.beforeRead = func(_ context.Context, _ driver.Conn) {
				instrumented.beforeRead = nil
				if err := cmd.Start(); err != nil {
					handshakeErr = err
					return
				}
				t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
				scanner = bufio.NewScanner(stdout)
				if !scanner.Scan() || scanner.Text() != "contended" {
					handshakeErr = fmt.Errorf("installer did not contend: %s", scanner.Text())
				}
			}
			t.Setenv("AGENTBUS_SQLITE_JOURNAL", mode)
			if err := s.configurePRAGMAs(); err != nil {
				t.Fatal(err)
			}
			if handshakeErr != nil {
				if cmd.Process != nil {
					_ = cmd.Wait()
				}
				t.Fatalf("%v: %s", handshakeErr, stderr.String())
			}
			if scanner == nil {
				t.Fatal("initialization hook did not run")
			}
			if !scanner.Scan() || scanner.Text() != "installed" {
				_ = cmd.Wait()
				t.Fatalf("installer did not finish: %s", stderr.String())
			}
			if err := cmd.Wait(); err != nil {
				t.Fatalf("installer: %v: %s", err, stderr.String())
			}
			// A later unsafe initialization must observe capture and retain durable mode.
			if err := s.configurePRAGMAs(); err != nil {
				t.Fatal(err)
			}
			var actual string
			if err := db.QueryRow("PRAGMA journal_mode").Scan(&actual); err != nil {
				t.Fatal(err)
			}
			if strings.EqualFold(actual, "memory") || strings.EqualFold(actual, "off") {
				t.Fatalf("unsafe mode %s", actual)
			}
		})
	}
}
