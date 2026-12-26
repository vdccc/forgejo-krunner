package job

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"testing/iotest"
)

func execInput(t *testing.T, argv []string, env map[string]string) io.Reader {
	t.Helper()
	var input bytes.Buffer
	req := Request{Op: "exec", Path: Root + "/work", Command: argv, Env: env}
	if err := json.NewEncoder(&input).Encode(req); err != nil {
		t.Fatal(err)
	}
	input.WriteString("must not reach stdin\n")
	return &input
}

func TestLaunch(t *testing.T) {
	root := t.TempDir()
	script := `#!/bin/sh
if read -r line; then exit 10; fi
printf '%s\000\377' "$VALUE"
printf 'binary\000' >&2
printf '%s' "$1" > marker
exit 17
`
	if err := os.WriteFile(filepath.Join(root, "run-test"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{"PATH": root, "VALUE": "overlay"}
	in := execInput(t, []string{"run-test", "argument"}, env)
	var wire, stdout, stderr bytes.Buffer
	if err := Run(root, in, &wire); err != nil {
		t.Fatal(err)
	}
	result, err := DecodeExec(iotest.OneByteReader(&wire), func(isErr bool, data []byte) error {
		if isErr {
			stderr.Write(data)
		} else {
			stdout.Write(data)
		}
		return nil
	})
	if err != nil || result != (ExecResult{ExitCode: 17}) {
		t.Fatalf("result %+v, error %v", result, err)
	}
	if stdout.String() != "overlay\x00\xff" || stderr.String() != "binary\x00" {
		t.Fatalf("stdout %q, stderr %q", stdout.Bytes(), stderr.Bytes())
	}
	body, err := os.ReadFile(filepath.Join(root, "work", "marker"))
	if err != nil || string(body) != "argument" {
		t.Fatalf("marker %q, error %v", body, err)
	}
}

func TestTerminalEncoding(t *testing.T) {
	for _, tc := range []struct {
		argv []string
		want []byte
	}{
		{[]string{"sh", "-c", "exit 0"}, []byte{3, 0, 0, 0, 4, 0, 0, 0, 0}},
		{[]string{"sh", "-c", "exit 1"}, []byte{3, 0, 0, 0, 4, 0, 0, 0, 1}},
		{[]string{"sh", "-c", "kill -TERM $$"}, []byte{3, 0, 0, 0, 4, 0, 0, 0, 143}},
		{[]string{"krunner-no-such-program"}, []byte{4, 0, 0, 0, 0}},
		{[]string{"./not-installed"}, []byte{4, 0, 0, 0, 0}},
	} {
		var wire bytes.Buffer
		if err := Run(t.TempDir(), execInput(t, tc.argv, nil), &wire); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(wire.Bytes(), tc.want) {
			t.Fatalf("got %x, want %x", wire.Bytes(), tc.want)
		}
	}
}

type shortOnce bool

func (w *shortOnce) Write(p []byte) (int, error) {
	if !*w {
		*w = true
		return 0, nil
	}
	return len(p), nil
}

func TestOutputFailureOverridesChildExit(t *testing.T) {
	for _, script := range []string{"exit 0", "echo test; exit 17"} {
		in := execInput(t, []string{"sh", "-c", script}, nil)
		if err := Run(t.TempDir(), in, new(shortOnce)); !errors.Is(err, io.ErrShortWrite) {
			t.Fatal("short frame write reported success")
		}
	}
}

func TestSplitStream(t *testing.T) {
	var wire bytes.Buffer
	w := &frameWriter{out: &wire}
	data := bytes.Repeat([]byte{0, 255}, maxPayload+1)
	if _, err := (outputStream{w, frameStderr}).Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.send(frameExit, []byte{0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	_, err := DecodeExec(&wire, func(stderr bool, chunk []byte) error {
		if !stderr || len(chunk) > 32<<10 {
			t.Fatalf("bad chunk: stderr %t, bytes %d", stderr, len(chunk))
		}
		got.Write(chunk)
		return nil
	})
	if err != nil || !bytes.Equal(got.Bytes(), data) {
		t.Fatalf("split output corrupted: %v", err)
	}
}

func TestInvalidFrames(t *testing.T) {
	valid := []byte{1, 0, 0, 0, 1, 'a', 3, 0, 0, 0, 4, 0, 0, 0, 0}
	invalid := [][]byte{
		{5, 0, 0, 0, 0}, {1, 0, 0, 128, 1}, {2, 255, 255, 255, 255},
		{3, 0, 0, 0, 0}, {3, 0, 0, 0, 4, 255, 255, 255, 255}, {4, 0, 0, 0, 1, 0},
		append(valid, 0), append(valid, valid[6:]...), append(valid, valid[:6]...),
	}
	for n := range valid {
		invalid = append(invalid, valid[:n])
	}
	for _, wire := range invalid {
		if _, err := DecodeExec(bytes.NewReader(wire), discardFrame); !errors.Is(err, errFrame) {
			t.Errorf("accepted %x, error %v", wire, err)
		}
	}
	fail := func(bool, []byte) error { return io.ErrClosedPipe }
	if _, err := DecodeExec(bytes.NewReader(valid), fail); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("lost send failure: %v", err)
	}
}

func discardFrame(_ bool, data []byte) error {
	_, err := io.Discard.Write(data)
	return err
}

func BenchmarkExecFrames(b *testing.B) {
	var wire bytes.Buffer
	w := &frameWriter{out: &wire}
	payload := make([]byte, 16<<10)
	for _, kind := range []byte{frameStdout, frameStderr} {
		if err := w.send(kind, payload); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.send(frameExit, []byte{0, 0, 0, 17}); err != nil {
		b.Fatal(err)
	}
	var in bytes.Reader
	b.ReportAllocs()
	for b.Loop() {
		in.Reset(wire.Bytes())
		result, err := DecodeExec(&in, discardFrame)
		if err != nil || result.ExitCode != 17 {
			b.Fatal(result, err)
		}
	}
}
