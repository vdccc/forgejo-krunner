package job

import (
	"archive/tar"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

const (
	MaxArchiveBytes = 256 << 20
	maxEntries      = 10_000
)

var (
	errArchive = errors.New("unsupported archive entry")
	errLimit   = errors.New("archive limit exceeded")
)

func unpack(root *os.Root, name string, in io.Reader) error {
	if err := root.MkdirAll(name, 0o755); err != nil {
		return err
	}
	// Entries must stay under the requested directory, not just the mount.
	dest, err := root.OpenRoot(name)
	if err != nil {
		return err
	}
	defer closeReader(dest)

	// Bound metadata on the wire and logical file sizes (including sparse holes).
	wire := &io.LimitedReader{R: in, N: MaxArchiveBytes + 1}
	tr := tar.NewReader(wire)
	remaining := int64(MaxArchiveBytes)
	for count := 0; ; count++ {
		h, err := tr.Next()
		if wire.N == 0 {
			return errLimit
		}
		if err == io.EOF {
			// Wait for transport EOF, not just the tar end marker. The sender
			// may still be validating subsequent CopyIn frames.
			if _, err := io.Copy(io.Discard, wire); err != nil {
				return err
			}
			if wire.N == 0 {
				return errLimit
			}
			return nil
		}
		if err != nil {
			return err
		}
		if count >= maxEntries || h.Size > remaining {
			return errLimit
		}
		remaining -= h.Size
		if err := extract(dest, h, tr); err != nil {
			return err
		}
	}
}

func extract(dest *os.Root, h *tar.Header, body io.Reader) error {
	if !filepath.IsLocal(h.Name) {
		return errArchive
	}
	switch h.Typeflag {
	case tar.TypeDir:
		return dest.MkdirAll(h.Name, 0o755)
	case tar.TypeReg:
		if err := dest.MkdirAll(filepath.Dir(h.Name), 0o755); err != nil {
			return err
		}
	default:
		return errArchive
	}

	// Runner resets command files between steps. Replace rather than truncate
	// them so an existing hard link cannot redirect writes to another file.
	info, err := dest.Lstat(h.Name)
	if err == nil {
		if !info.Mode().IsRegular() {
			return errArchive
		}
		if err := dest.Remove(h.Name); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	f, err := dest.OpenFile(h.Name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = io.Copy(f, body)
	if mode := 0o600 | os.FileMode(h.Mode)&0o155; err == nil && mode != 0o600 {
		// Restore requested execute bits even under a restrictive umask.
		err = f.Chmod(mode)
	}
	return errors.Join(err, f.Close())
}

func optionalSource(name string) bool {
	if filepath.Clean(name) != name {
		return false
	}
	switch filepath.Base(name) {
	case "action.yml", "action.yaml":
		return true
	case "SUMMARY.md", "envs.txt", "pathcmd.txt", "outputcmd.txt", "statecmd.txt":
		return filepath.Dir(name) == "act/workflow"
	}
	return false
}

func unchanged(before, after os.FileInfo) bool {
	return os.SameFile(before, after) && before.Size() == after.Size() && before.ModTime().Equal(after.ModTime())
}

func pack(root *os.Root, name string, out io.Writer) error {
	before, err := root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) && optionalSource(name) {
		// Runner recognizes an empty archive as a missing optional file.
		return tar.NewWriter(out).Close()
	}
	if err != nil {
		return err
	}
	if !before.Mode().IsRegular() {
		return errArchive
	}
	// Do not block if a step replaces the file with a FIFO.
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer closeReader(f)
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !unchanged(before, info) {
		return errArchive
	}
	if info.Size() > MaxArchiveBytes {
		return errLimit
	}

	tw := tar.NewWriter(out)
	h := tar.Header{Name: filepath.Base(name), Mode: int64(info.Mode().Perm()), Size: info.Size()}
	if err := tw.WriteHeader(&h); err != nil {
		return err
	}
	if _, err := io.CopyN(tw, f, info.Size()); err != nil {
		return err
	}
	after, err := root.Lstat(name)
	if err != nil {
		return err
	}
	if !unchanged(info, after) {
		return errArchive
	}
	return tw.Close()
}
