package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestServeCaptureRecoveryProcess(t *testing.T) {
	if os.Getenv("AGENTBUS_SERVE_RECOVERY_HELPER") == "1" {
		main()
		os.Exit(0)
	}
}

func TestServingProcessRecoversCaptureWithoutRestart(t *testing.T) {
	for _, mode := range []string{"MEMORY", "OFF"} {
		t.Run(mode, func(t *testing.T) {
			workspace := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestServeCaptureRecoveryProcess$")
			command.Env = append(os.Environ(), "AGENTBUS_SERVE_RECOVERY_HELPER=1",
				"AGENTBUS_WORKSPACE="+workspace, "AGENTBUS_SQLITE_JOURNAL="+mode)
			var stderr bytes.Buffer
			command.Stderr = &stderr
			in, err := command.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			out, err := command.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := command.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				_ = in.Close()
				if err := command.Wait(); err != nil {
					t.Errorf("server exit: %v; stderr: %s", err, stderr.String())
				}
				cancel()
			}()
			reader := bufio.NewReader(out)
			call := func(id int, method string, params any) map[string]any {
				t.Helper()
				body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := fmt.Fprintf(in, "Content-Length: %d\r\n\r\n%s", len(body), body); err != nil {
					t.Fatal(err)
				}
				length := 0
				for {
					line, err := reader.ReadString('\n')
					if err != nil {
						t.Fatalf("stdio header: %v", err)
					}
					if line == "\r\n" {
						break
					}
					_, _ = fmt.Sscanf(line, "Content-Length: %d", &length)
				}
				if length <= 0 || length > maxRPCMessageBytes {
					t.Fatalf("invalid response length %d", length)
				}
				response := make([]byte, length)
				if _, err := io.ReadFull(reader, response); err != nil {
					t.Fatal(err)
				}
				var decoded struct {
					Result map[string]any `json:"result"`
				}
				if err := json.Unmarshal(response, &decoded); err != nil {
					t.Fatal(err)
				}
				return decoded.Result
			}
			// The response proves main opened its one long-lived store.
			if result := call(1, "initialize", nil); result["serverInfo"] == nil {
				t.Fatal("server did not initialize")
			}
			path := filepath.Join(workspace, ".agentbus", "events.db")
			uriPath := filepath.ToSlash(path)
			if !strings.HasPrefix(uriPath, "/") {
				uriPath = "/" + uriPath
			}
			dsn := (&url.URL{Scheme: "file", Path: uriPath}).String()
			installer, err := sql.Open("sqlite", dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer installer.Close()
			if _, err := installer.Exec(`PRAGMA journal_mode=DELETE;
CREATE TABLE inbox_capture_meta(singleton INTEGER PRIMARY KEY, version INTEGER NOT NULL);
INSERT INTO inbox_capture_meta VALUES(1,2);`); err != nil {
				t.Fatal(err)
			}
			params := map[string]any{"name": "agentbus_publish", "arguments": map[string]any{
				"topic": "test", "producer_id": "codex", "payload": map[string]any{"n": 1}, "idempotency_key": "same-request",
			}}
			rejected := call(2, "tools/call", params)
			if rejected["isError"] != true || !strings.Contains(mustJSON(rejected), "durable journaling") {
				t.Fatalf("expected original error response, got %v", rejected)
			}
			accepted := call(3, "tools/call", params)
			if accepted["isError"] != false || !strings.Contains(mustJSON(accepted), `\"duplicate\":false`) {
				t.Fatalf("live serving process did not recover: %v", accepted)
			}
			retried := call(4, "tools/call", params)
			if retried["isError"] != false || !strings.Contains(mustJSON(retried), `\"duplicate\":true`) {
				t.Fatalf("idempotent retry did not retain receipt: %v", retried)
			}
			var count int
			if err := installer.QueryRow(`SELECT count(*) FROM events`).Scan(&count); err != nil || count != 1 {
				t.Fatalf("unexpected committed events: %d %v", count, err)
			}
		})
	}
}
