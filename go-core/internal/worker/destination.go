package worker

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"

	"golang.org/x/text/unicode/norm"
)

// Do not Join/Clean the input before walking: link/.. means the parent of
// link's target, not the lexical parent of link.
func rawDestination(workspace, name string) string {
	if filepath.IsAbs(name) {
		return name
	}
	return workspace + string(filepath.Separator) + name
}

func pathComponents(path string) []string {
	return strings.FieldsFunc(path, func(r rune) bool { return r < 128 && os.IsPathSeparator(uint8(r)) })
}

func resolveDestination(workspace, name string) (string, error) {
	raw := rawDestination(workspace, name)
	if !filepath.IsAbs(raw) {
		cwd, err := os.Getwd()
		if err != nil {
			return "", err
		}
		raw = cwd + string(filepath.Separator) + raw
	}
	volume := filepath.VolumeName(raw)
	current := volume + string(filepath.Separator)
	pending := pathComponents(strings.TrimPrefix(raw, volume))
	links := 0
	for len(pending) > 0 {
		part := pending[0]
		pending = pending[1:]
		switch part {
		case ".":
			continue
		case "..":
			current = filepath.Dir(current)
			continue
		}
		next := filepath.Join(current, part)
		info, err := os.Lstat(next)
		if err != nil {
			if !os.IsNotExist(err) && !errors.Is(err, syscall.ENOTDIR) {
				return "", err
			}
			current = next
			continue
		}
		if info.Mode()&os.ModeSymlink == 0 {
			current = next
			continue
		}
		links++
		if links > 40 {
			return "", fmt.Errorf("too many symlinks resolving write.path %q", name)
		}
		target, err := os.Readlink(next)
		if err != nil {
			return "", err
		}
		if filepath.IsAbs(target) {
			volume = filepath.VolumeName(target)
			current = volume + string(filepath.Separator)
			target = strings.TrimPrefix(target, volume)
		}
		pending = append(pathComponents(target), pending...)
	}
	return current, nil
}

// Keys are separate from I/O spelling. Each component follows its containing
// directory's case rules; missing directories inherit the nearest existing one.
func normalizeWakePath(workspace, name string) (string, error) {
	path, err := resolveDestination(workspace, name)
	if err != nil {
		return "", err
	}
	volume := filepath.VolumeName(path)
	parent := volume + string(filepath.Separator)
	key := strings.ToLower(volume) + string(filepath.Separator)
	insensitive, err := directoryCaseInsensitive(parent)
	if err != nil {
		if runtime.GOOS == "windows" {
			// Windows normally folds names; a volume that cannot report its
			// flag must not reject an otherwise usable wake destination.
			insensitive = true
		} else if os.IsPermission(err) {
			// Root can be traversable but not writable, so it cannot host the
			// temporary case probe. Descendant directory probes still refine the
			// key before any workspace-controlled component is admitted.
			insensitive = false
		} else {
			return "", err
		}
	}
	for _, part := range pathComponents(strings.TrimPrefix(path, volume)) {
		component := part
		if runtime.GOOS == "darwin" {
			component = norm.NFC.String(component)
		}
		if insensitive {
			component = strings.ToLower(component)
		}
		key = filepath.Join(key, component)
		parent = filepath.Join(parent, part)
		info, err := os.Stat(parent)
		if os.IsNotExist(err) || errors.Is(err, syscall.ENOTDIR) {
			continue
		}
		if err != nil {
			return "", err
		}
		if info.IsDir() {
			insensitive, err = directoryCaseInsensitive(parent)
			if err != nil {
				if runtime.GOOS == "windows" {
					insensitive = true
				} else if os.IsPermission(err) {
					// Keep the inherited rule for a traversal-only ancestor.
				} else {
					return "", fmt.Errorf("inspect write.path directory %q: %w", parent, err)
				}
			}
		}
	}
	return key, nil
}
