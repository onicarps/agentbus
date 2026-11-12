package store

import (
	"database/sql"
	"testing"
)

func TestSQLiteRuntimeIsSafe(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var version string
	if err := db.QueryRow("SELECT sqlite_version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if !safeSQLiteVersion(version) {
		t.Fatalf("SQLite runtime %s is unsafe", version)
	}
}

func TestSafeSQLiteVersion(t *testing.T) {
	for version, safe := range map[string]bool{
		"3.44.5": false, "3.44.6": true, "3.45.0": false,
		"3.50.6": false, "3.50.7": true, "3.51.2": false,
		"3.51.3": true, "3.53.0": true, "bad": false, "3.51.3-extra": false,
	} {
		if got := safeSQLiteVersion(version); got != safe {
			t.Errorf("safeSQLiteVersion(%q) = %t, want %t", version, got, safe)
		}
	}
}
