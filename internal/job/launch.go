package job

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// LookPath uses the supervisor's environment. Honor a step's PATH without
// changing process-wide state or implicitly executing a file from the workspace.
func resolve(program, dir string, env map[string]string) (string, error) {
	if strings.Contains(program, "/") {
		return program, nil // Cmd.Start resolves explicit relative paths under Dir.
	}
	search, ok := env["PATH"]
	if !ok {
		return exec.LookPath(program)
	}
	for _, base := range filepath.SplitList(search) {
		candidate := filepath.Join(base, program)
		if !filepath.IsAbs(base) {
			if _, err := exec.LookPath(dir + "/" + candidate); err == nil {
				return "", exec.ErrDot
			}
			continue
		}
		if path, err := exec.LookPath(candidate); err == nil {
			return path, nil
		}
	}
	return "", exec.ErrNotFound
}

func launch(root *os.Root, name string, req Request, out io.Writer) error {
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

	// Pin the rooted directory through chdir in the Linux child, even if a
	// background process replaces the workspace path before Start.
	cwd := "/proc/self/fd/" + strconv.Itoa(int(dir.Fd()))
	frames := &frameWriter{out: out}
	program, err := resolve(req.Command[0], cwd, req.Env)
	if err != nil {
		return frames.send(frameLaunchFailed, nil)
	}
	cmd := &exec.Cmd{
		Path: program, Args: req.Command, Dir: cwd,
		Env:    append(os.Environ(), "PWD="+filepath.Join(root.Name(), name)),
		Stdout: outputStream{frames, frameStdout}, Stderr: outputStream{frames, frameStderr},
	}
	for key, value := range req.Env {
		if key == "" || strings.ContainsRune(key, '=') {
			return errRequest
		}
		cmd.Env = append(cmd.Env, key+"="+value)
	}
	// A nil Stdin connects the child to /dev/null, not the control channel.
	if err := cmd.Start(); err != nil {
		return frames.send(frameLaunchFailed, nil)
	}
	return frames.wait(cmd)
}

func (w *frameWriter) wait(cmd *exec.Cmd) error {
	// Wait joins both output pumps. A nonzero child exit can mask their
	// write error, so send also checks the first error recorded by either.
	if err := cmd.Wait(); err != nil {
		if _, ok := errors.AsType[*exec.ExitError](err); !ok {
			return err
		}
	}
	code := cmd.ProcessState.ExitCode()
	if code < 0 {
		code = 128 + int(cmd.ProcessState.Sys().(syscall.WaitStatus).Signal())
	}
	var payload [4]byte
	binary.BigEndian.PutUint32(payload[:], uint32(code))
	return w.send(frameExit, payload[:])
}
