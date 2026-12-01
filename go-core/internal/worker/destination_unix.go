//go:build !windows

package worker

import (
	"os"
	"path/filepath"
	"strings"
)

func directoryCaseInsensitive(dir string) (bool, error) {
	probe, err := os.CreateTemp(dir, ".agentbus-case-probe-a")
	if err != nil {
		return false, err
	}
	name := probe.Name()
	defer os.Remove(name)
	if err := probe.Close(); err != nil {
		return false, err
	}
	info, err := os.Stat(name)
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
	return os.SameFile(info, alternate), nil
}
