package worker

import (
	"fmt"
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
			if !conflict {
				var id, owner string
				if err := db.QueryRow(`SELECT lease_id,owner_id FROM leases WHERE resource=?`, canonical).Scan(&id, &owner); err != nil || id != "old" || owner != "owner" {
					t.Fatalf("canonical lease id=%q owner=%q err=%v", id, owner, err)
				}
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

func TestLeaseAliasWithMarkersInAncestorAndTopic(t *testing.T) {
	root := t.TempDir()
	ws := filepath.Join(root, ".agentbus", "wake-locks", "workspace")
	if err := os.MkdirAll(ws, 0700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(root, "alias")
	if err := os.Symlink(ws, alias); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	s := reviewService(t, ws, "owner", "wake", nil)
	topic := filepath.Join("topic", ".agentbus", "wake-locks", "nested")
	canonical := s.leases.resourcePath(topic, 42, "role")
	legacy := filepath.Join(alias, ".agentbus", "wake-locks", topic, "42", "role")
	for i, resource := range []string{legacy, s.leases.resourcePath(topic, 43, "role")} {
		if _, err := s.store.DB().Exec(`INSERT INTO leases VALUES(?,?,?,?,?)`, fmt.Sprint(i), resource, "owner", "2026-01-01T00:00:00Z", "2099-01-01T00:00:00Z"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := NewLeaseStore(s.store.DB(), ws); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := s.store.DB().QueryRow(`SELECT count(*) FROM leases WHERE resource=?`, canonical).Scan(&n); err != nil || n != 1 {
		t.Fatalf("canonical count %d: %v", n, err)
	}
}

func TestLeaseAliasInsideCanonicalMarkerIsRejectedAsAmbiguous(t *testing.T) {
	ws := t.TempDir()
	s := reviewService(t, ws, "owner", "wake", nil)
	dir := filepath.Join(ws, ".agentbus", "wake-locks")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(dir, "alias")
	if err := os.Symlink(ws, alias); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	legacy := filepath.Join(alias, ".agentbus", "wake-locks", "topic", "42", "role")
	if _, err := s.store.DB().Exec(`INSERT INTO leases VALUES(?,?,?,?,?)`, "old", legacy, "owner", "2026-01-01T00:00:00Z", "2099-01-01T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
	if _, err := NewLeaseStore(s.store.DB(), ws); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("ambiguous lease accepted: %v", err)
	}
	if err := s.leases.reconcileLegacyResources(s.leases.resourcePath("topic", 42, "role")); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("targeted reconciliation accepted ambiguous lease: %v", err)
	}
}

func TestTargetedLeaseReconciliation(t *testing.T) {
	ws := t.TempDir()
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(ws, alias); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	s := reviewService(t, ws, "owner", "wake", nil)
	db := s.store.DB()
	for _, id := range []int{42, 43} {
		legacy := filepath.Join(alias, ".agentbus", "wake-locks", "topic", fmt.Sprint(id), "role")
		if _, err := db.Exec(`INSERT INTO leases VALUES(?,?,?,?,?)`, fmt.Sprint(id), legacy, "owner", "2026-01-01T00:00:00Z", "2099-01-01T00:00:00Z"); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.leases.reconcileLegacyResources(s.leases.resourcePath("topic", 42, "role")); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int{42, 43} {
		path := s.leases.resourcePath("topic", int64(id), "role")
		var n int
		if err := db.QueryRow(`SELECT count(*) FROM leases WHERE resource=?`, path).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if (n == 1) != (id == 42) {
			t.Fatalf("id=%d canonical count=%d", id, n)
		}
	}
}
