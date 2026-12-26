// Package job implements the stdin protocol for a single job-container operation.
package job

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
)

const (
	Root            = "/shared"
	maxRequestBytes = 8 << 20
)

var errRequest = errors.New("invalid job request")

// Request is one newline-terminated JSON object, followed by raw tar for unpack.
type Request struct {
	Op      string
	Path    string
	Command []string
	Env     map[string]string
}

func closeReader(r io.Closer) { _ = r.Close() }

// Run maps /shared to root for one operation. Only exec uses framed output.
func Run(root string, in io.Reader, out io.Writer) error {
	reader := bufio.NewReader(io.LimitReader(in, maxRequestBytes+1))
	line, err := reader.ReadBytes('\n')
	var req Request
	if err != nil || len(line) > maxRequestBytes || json.Unmarshal(line, &req) != nil {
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
		return launch(mount, name, req, out)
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
