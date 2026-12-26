package job

import (
	"archive/tar"
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMissingOptionalFile(t *testing.T) {
	root := t.TempDir()
	for _, path := range []string{
		"work/action.yml", "actions/local/action.yaml", "act/workflow/SUMMARY.md",
		"act/workflow/envs.txt", "act/workflow/pathcmd.txt", "act/workflow/outputcmd.txt", "act/workflow/statecmd.txt",
	} {
		in := strings.NewReader(`{"Op":"pack","Path":"/shared/` + path + `"}` + "\n")
		var wire bytes.Buffer
		if err := Run(root, in, &wire); err != nil {
			t.Errorf("pack absent %s: %v", path, err)
			continue
		}
		if wire.Len() != 1024 {
			t.Errorf("pack absent %s: want closed empty tar, got %d bytes", path, wire.Len())
		}
		if _, err := tar.NewReader(&wire).Next(); err != io.EOF {
			t.Errorf("pack absent %s: %v", path, err)
		}
	}
}

func TestMissingRequiredFile(t *testing.T) {
	root := t.TempDir()
	if err := os.Symlink("missing", filepath.Join(root, "action.yml")); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{
		"action.yml", "Dockerfile", "work/SUMMARY.md", "envs.txt", "act/workflow/other.txt",
		"../action.yaml", "not-there/../action.yaml", "action.yaml/",
	} {
		in := strings.NewReader(`{"Op":"pack","Path":"/shared/` + path + `"}` + "\n")
		var wire bytes.Buffer
		if err := Run(root, in, &wire); err == nil || wire.Len() != 0 {
			t.Errorf("pack %s: got %d bytes, error %v", path, wire.Len(), err)
		}
	}
}

type replacingWriter struct {
	path string
}

func (w *replacingWriter) Write(data []byte) (int, error) {
	if w.path != "" {
		if err := os.Remove(w.path); err != nil {
			return 0, err
		}
		w.path = ""
	}
	return len(data), nil
}

func TestOptionalFileRemovedWhilePacking(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "action.yml")
	if err := os.WriteFile(path, []byte("action"), 0o600); err != nil {
		t.Fatal(err)
	}
	in := strings.NewReader(`{"Op":"pack","Path":"/shared/action.yml"}` + "\n")
	if err := Run(root, in, &replacingWriter{path}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("pack after removal: %v", err)
	}
}
