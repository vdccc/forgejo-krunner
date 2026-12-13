// Package job implements the stdin protocol for a single job-container operation.
package job

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
)

const (
	Root            = "/shared"
	maxRequestBytes = 8 << 20
)

var (
	errRequest = errors.New("invalid job request")
	errLaunch  = errors.New("cannot launch command")
)

// Request is one newline-terminated JSON object, followed by raw tar for unpack.
type Request struct {
	Op      string
	Path    string
	Command []string
	Env     map[string]string
}

func closeReader(r io.Closer) { _ = r.Close() }

// Run maps the wire path /shared to root. A successful exec replaces this process.
func Run(root string, in io.Reader, out io.Writer) error {
	reader := bufio.NewReader(io.LimitReader(in, maxRequestBytes+1))
	line, err := reader.ReadBytes('\n')
	var req Request
	if err != nil || json.Unmarshal(line, &req) != nil {
		return errRequest
	}
	name, ok := relativePath(req.Path)
	if !ok {
		return errRequest
	}

	mount, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer closeReader(mount)

	switch req.Op {
	case "pack":
		return pack(mount, name, out)
	case "unpack":
		// Include any tar data buffered while reading the line, then lift its limit.
		return unpack(mount, name, io.MultiReader(reader, in))
	case "exec":
		return launch(mount, name, req)
	default:
		return errRequest
	}
}

func relativePath(path string) (string, bool) {
	if path == Root || path == Root+"/" {
		return ".", true
	}
	name, ok := strings.CutPrefix(path, Root+"/")
	return name, ok && filepath.IsLocal(name)
}

func launch(root *os.Root, name string, req Request) error {
	if len(req.Command) == 0 || req.Command[0] == "" {
		return errRequest
	}
	if err := root.MkdirAll(name, 0o755); err != nil {
		return err
	}
	dir, err := root.OpenFile(name, os.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return err
	}
	defer closeReader(dir)
	if err := dir.Chdir(); err != nil {
		return err
	}

	for key, value := range req.Env {
		if err := os.Setenv(key, value); err != nil {
			return errRequest
		}
	}
	program, err := exec.LookPath(req.Command[0])
	if err != nil {
		return errLaunch
	}

	// The command has no input stream. Do not pass through the control channel.
	null, err := os.Open(os.DevNull)
	if err != nil {
		return err
	}
	defer closeReader(null)
	if err := syscall.Dup3(int(null.Fd()), 0, 0); err != nil {
		return err
	}
	return syscall.Exec(program, req.Command, os.Environ())
}
