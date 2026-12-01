package worker

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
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
	if runtime.GOOS != "windows" {
		dir := path
		for {
			info, statErr := os.Stat(dir)
			if statErr == nil {
				if !info.IsDir() {
					dir = filepath.Dir(dir)
				}
				insensitive, err := directoryCaseInsensitive(dir)
				if err != nil {
					return "", err
				}
				if insensitive {
					return strings.ToLower(path), nil
				}
				return path, nil
			}
			if !os.IsNotExist(statErr) && !errors.Is(statErr, syscall.ENOTDIR) {
				return "", statErr
			}
			next := filepath.Dir(dir)
			if next == dir {
				return "", statErr
			}
			dir = next
		}
	}
	volume := filepath.VolumeName(path)
	parent := volume + string(filepath.Separator)
	key := strings.ToLower(volume) + string(filepath.Separator)
	insensitive, err := directoryCaseInsensitive(parent)
	if err != nil {
		return "", err
	}
	for _, part := range pathComponents(strings.TrimPrefix(path, volume)) {
		component := part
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
				return "", fmt.Errorf("inspect write.path directory %q: %w", parent, err)
			}
		}
	}
	return key, nil
}
