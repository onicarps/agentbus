//go:build windows

package worker

import (
	"os"
	"path/filepath"
	"testing"
	"unsafe"

	"golang.org/x/sys/windows"
)

func setDirectoryCaseSensitive(t *testing.T, dir string, sensitive bool) {
	t.Helper()
	p, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		t.Fatal(err)
	}
	h, err := windows.CreateFile(p, windows.FILE_READ_ATTRIBUTES|windows.FILE_WRITE_ATTRIBUTES, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer windows.CloseHandle(h)
	var info struct{ Flags uint32 }
	if sensitive {
		info.Flags = windows.FILE_CS_FLAG_CASE_SENSITIVE_DIR
	}
	if err := windows.SetFileInformationByHandle(h, windows.FileCaseSensitiveInfo, (*byte)(unsafe.Pointer(&info)), uint32(unsafe.Sizeof(info))); err != nil {
		t.Skipf("filesystem/host does not permit case-sensitive directory flags: %v", err)
	}
}

func TestWindowsDestinationDirectoryCaseRules(t *testing.T) {
	for _, sensitive := range []bool{false, true} {
		t.Run(map[bool]string{false: "insensitive", true: "sensitive"}[sensitive], func(t *testing.T) {
			dir := t.TempDir()
			setDirectoryCaseSensitive(t, dir, sensitive)
			a := &Config{WorkerID: "a", Role: "a", OnTask: []OnTaskAction{{Write: &WriteAction{Path: filepath.Join(dir, "Wake")}}}}
			b := &Config{WorkerID: "b", Role: "b", OnTask: []OnTaskAction{{Write: &WriteAction{Path: filepath.Join(dir, "wake")}}}}
			if err := ValidateWorkspaceWorkerConfigs(dir, a, b); (err == nil) != sensitive {
				t.Fatalf("sensitive=%v err=%v", sensitive, err)
			}
			path, err := resolveDestination(dir, a.OnTask[0].Write.Path)
			if err != nil || filepath.Base(path) != "Wake" {
				t.Fatalf("I/O spelling=%q err=%v", path, err)
			}
			// A child's rule, not the nearest existing ancestor's rule,
			// governs its own children, not the spelling of its name.
			child := filepath.Join(dir, "Mixed")
			if err := os.Mkdir(child, 0700); err != nil {
				t.Fatal(err)
			}
			setDirectoryCaseSensitive(t, child, !sensitive)
			a.OnTask[0].Write.Path = filepath.Join(dir, "Mixed", "Wake")
			b.OnTask[0].Write.Path = filepath.Join(dir, "Mixed", "wake")
			if err := ValidateWorkspaceWorkerConfigs(dir, a, b); (err == nil) == sensitive {
				t.Fatalf("mixed-sensitive=%v err=%v", sensitive, err)
			}
		})
	}
}
