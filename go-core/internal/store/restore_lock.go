package store

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

func checkRestoreState(dir string) error {
	for _, name := range []string{"restore_journal.json", "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION"} {
		_, err := os.Lstat(filepath.Join(dir, name))
		if err == nil {
			return fmt.Errorf("unresolved restore state requires recovery before opening database: %s", name)
		}
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("check restore state: %w", err)
		}
	}
	return nil
}
