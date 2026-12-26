package job

import (
	"encoding/binary"
	"errors"
	"io"
	"math"
	"sync"
)

const (
	frameStdout       = 1
	frameStderr       = 2
	frameExit         = 3
	frameLaunchFailed = 4
	maxPayload        = 32 << 10
)

var errFrame = errors.New("invalid exec frame stream")

type frameWriter struct {
	mu     sync.Mutex
	out    io.Writer
	header [5]byte
	err    error
}

func (w *frameWriter) write(data []byte) {
	n, err := w.out.Write(data)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	w.err = err
}

func (w *frameWriter) send(kind byte, data []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return w.err
	}
	w.header[0] = kind
	binary.BigEndian.PutUint32(w.header[1:], uint32(len(data)))
	w.write(w.header[:])
	if w.err == nil && len(data) != 0 {
		w.write(data)
	}
	return w.err
}

type outputStream struct {
	frames *frameWriter
	kind   byte
}

func (s outputStream) Write(p []byte) (int, error) {
	written := 0
	for len(p) > 0 {
		n := min(len(p), maxPayload)
		if err := s.frames.send(s.kind, p[:n]); err != nil {
			return written, err
		}
		written += n
		p = p[n:]
	}
	return written, nil
}

// ExecResult distinguishes a failure to start from a nonzero command exit.
// It is valid only after DecodeExec and the underlying transport both succeed.
type ExecResult struct {
	ExitCode     int32
	LaunchFailed bool
}

// DecodeExec transfers ownership of each bounded chunk to emit. A terminal
// frame is not completion until EOF proves no further output follows it.
func DecodeExec(in io.Reader, emit func(stderr bool, data []byte) error) (ExecResult, error) {
	var header [5]byte
	for {
		if _, err := io.ReadFull(in, header[:]); err != nil {
			return ExecResult{}, errFrame
		}
		kind := header[0]
		size := binary.BigEndian.Uint32(header[1:])
		if kind != frameStdout && kind != frameStderr {
			return terminal(in, kind, size)
		}
		if size > maxPayload {
			return ExecResult{}, errFrame
		}
		data := make([]byte, size)
		if _, err := io.ReadFull(in, data); err != nil {
			return ExecResult{}, errFrame
		}
		if err := emit(kind == frameStderr, data); err != nil {
			return ExecResult{}, err
		}
	}
}

func terminal(in io.Reader, kind byte, size uint32) (ExecResult, error) {
	var result ExecResult
	var payload [4]byte
	switch {
	case kind == frameExit && size == 4:
		if _, err := io.ReadFull(in, payload[:]); err != nil {
			return ExecResult{}, errFrame
		}
		code := binary.BigEndian.Uint32(payload[:])
		if code > math.MaxInt32 {
			return ExecResult{}, errFrame
		}
		result.ExitCode = int32(code)
	case kind == frameLaunchFailed && size == 0:
		result.LaunchFailed = true
	default:
		return ExecResult{}, errFrame
	}
	if _, err := io.ReadFull(in, payload[:1]); err != io.EOF {
		return ExecResult{}, errFrame
	}
	return result, nil
}
