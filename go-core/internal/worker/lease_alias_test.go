package worker

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLeaseAliasMigrationAndConflict(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		t.Run(map[bool]string{false: "migrate", true: "conflict"}[conflict], func(t *testing.T) {
			ws := t.TempDir()
			alias := filepath.Join(t.TempDir(), "link")
			if err := os.Symlink(ws, alias); err != nil {
				t.Skipf("symlink unavailable: %v", err)
			}
			s := reviewService(t, ws, "owner", "wake", nil)
			canonical := s.leases.resourcePath("topic", 42, "role")
			legacy := filepath.Join(alias, ".agentbus", "wake-locks", "topic", "42", "role")
			db := s.store.DB()
			if _, err := db.Exec(`INSERT INTO leases VALUES(?,?,?,?,?)`, "old", legacy, "owner", "2026-01-01T00:00:00Z", "2099-01-01T00:00:00Z"); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(`INSERT INTO wake_claim_starts VALUES(?,?,?,?)`, legacy, "owner", "nonce", "2026-01-01T00:00:00Z"); err != nil {
				t.Fatal(err)
			}
			if conflict {
				if _, err := db.Exec(`INSERT INTO leases VALUES(?,?,?,?,?)`, "new", canonical, "other", "2026-01-01T00:00:00Z", "2099-01-01T00:00:00Z"); err != nil {
					t.Fatal(err)
				}
			}
			_, err := NewLeaseStore(db, ws)
			if conflict != (err != nil) {
				t.Fatalf("conflict=%v err=%v", conflict, err)
			}
			if conflict && !strings.Contains(err.Error(), "conflicting legacy and canonical wake leases") {
				t.Fatalf("unexpected migration error: %v", err)
			}
			var count int
			if err := db.QueryRow(`SELECT count(*) FROM leases WHERE resource=?`, legacy).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if (count == 1) != conflict {
				t.Fatalf("legacy lease count=%d", count)
			}
			if err := db.QueryRow(`SELECT count(*) FROM wake_claim_starts WHERE resource=?`, canonical).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if (count == 0) != conflict {
				t.Fatalf("canonical start count=%d", count)
			}
			if err := db.QueryRow(`SELECT count(*) FROM wake_claim_starts WHERE resource=?`, legacy).Scan(&count); err != nil || count != 1 {
				t.Fatalf("legacy start count=%d err=%v", count, err)
			}
		})
	}
}
