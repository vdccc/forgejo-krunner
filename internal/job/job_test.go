package job

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func archiveInput(t *testing.T, dest string, h tar.Header, data string) io.Reader {
	t.Helper()
	var input bytes.Buffer
	if err := json.NewEncoder(&input).Encode(Request{Op: "unpack", Path: dest}); err != nil {
		t.Fatal(err)
	}
	tw := tar.NewWriter(&input)
	h.Size = int64(len(data))
	if err := tw.WriteHeader(&h); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(tw, data); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return &input
}

func TestUnpackAndPack(t *testing.T) {
	root := t.TempDir()
	h := tar.Header{Name: "sub/script", Typeflag: tar.TypeReg, Mode: 0o750}
	data := "#!/bin/sh\necho 'line one'\n"
	input := archiveInput(t, "/shared/work", h, data)
	if err := Run(root, input, io.Discard); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	request := strings.NewReader(`{"Op":"pack","Path":"/shared/work/sub/script"}` + "\n")
	if err := Run(root, request, &out); err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(&out)
	first, err := tr.Next()
	if err != nil {
		t.Fatal(err)
	}
	if first.Name != "script" || first.Typeflag != tar.TypeReg || first.Mode&0o111 != 0o110 {
		t.Fatalf("unexpected first entry: %+v", first)
	}
	if got, err := io.ReadAll(tr); err != nil || string(got) != data {
		t.Fatalf("got body %q, err %v", got, err)
	}
	if _, err := tr.Next(); err != io.EOF {
		t.Fatalf("want only one entry, got %v", err)
	}
}

func TestRejectUnsafeEntries(t *testing.T) {
	root := t.TempDir()
	work := filepath.Join(root, "work")
	if err := os.Mkdir(work, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("..", filepath.Join(work, "up")); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(root, "outside")
	for _, h := range []tar.Header{
		{Name: "../outside", Typeflag: tar.TypeReg},
		{Name: outside, Typeflag: tar.TypeReg},
		{Name: "up/outside", Typeflag: tar.TypeReg},
		{Name: "../outside/", Typeflag: tar.TypeDir},
		{Name: "link", Typeflag: tar.TypeSymlink, Linkname: "../outside"},
		{Name: "hard", Typeflag: tar.TypeLink, Linkname: "../outside"},
		{Name: "pipe", Typeflag: tar.TypeFifo},
	} {
		if err := Run(root, archiveInput(t, "/shared/work", h, ""), io.Discard); err == nil {
			t.Errorf("accepted %q (type %c)", h.Name, h.Typeflag)
		}
	}
	if _, err := os.Lstat(outside); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("path outside destination touched: %v", err)
	}
}

func TestResetDoesNotTruncateHardLink(t *testing.T) {
	root := t.TempDir()
	other := filepath.Join(root, "other")
	if err := os.WriteFile(other, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(other, filepath.Join(root, "env")); err != nil {
		t.Fatal(err)
	}
	h := tar.Header{Name: "env", Typeflag: tar.TypeReg}
	if err := Run(root, archiveInput(t, "/shared", h, ""), io.Discard); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(other); err != nil || string(data) != "keep" {
		t.Fatalf("other file: %q, err %v", data, err)
	}
	if data, err := os.ReadFile(filepath.Join(root, "env")); err != nil || len(data) != 0 {
		t.Fatalf("reset file: %q, err %v", data, err)
	}
}

func TestRejectInvalidRequest(t *testing.T) {
	root := t.TempDir()
	for _, line := range []string{
		`{"Op":"unpack","Path":"/shared/work"}`,
		`{"Op":"unpack","Path":"work"}` + "\n",
		`{"Op":"unpack","Path":"/shared-other"}` + "\n",
		`{"Op":"unpack","Path":"/shared/../work"}` + "\n",
		`{"Op":"unpack","Path":"/shared"}` + strings.Repeat(" ", maxRequestBytes) + "\n",
	} {
		if err := Run(root, strings.NewReader(line), io.Discard); !errors.Is(err, errRequest) {
			t.Errorf("expected invalid request for %.50q, got %v", line, err)
		}
	}
}

func TestPackRejectsSymlink(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "other"), []byte("private"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("other", filepath.Join(root, "env")); err != nil {
		t.Fatal(err)
	}
	request := strings.NewReader(`{"Op":"pack","Path":"/shared/env"}` + "\n")
	var out bytes.Buffer
	if err := Run(root, request, &out); err == nil || out.Len() != 0 {
		t.Fatalf("packed symlink: err %v, %d output bytes", err, out.Len())
	}
}

func TestUnpackRejectsOversizeBeforeWriting(t *testing.T) {
	root := t.TempDir()
	var input bytes.Buffer
	input.WriteString(`{"Op":"unpack","Path":"/shared"}` + "\n")
	h := tar.Header{Name: "large", Typeflag: tar.TypeReg, Size: maxArchiveBytes + 1}
	if err := tar.NewWriter(&input).WriteHeader(&h); err != nil {
		t.Fatal(err)
	}
	if err := Run(root, &input, io.Discard); !errors.Is(err, errLimit) {
		t.Fatalf("expected size limit, got %v", err)
	}
	if _, err := os.Lstat(filepath.Join(root, "large")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("oversize file touched: %v", err)
	}
}
