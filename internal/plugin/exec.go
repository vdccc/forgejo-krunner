package plugin

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "code.forgejo.org/forgejo/runner/v13/act/plugin/proto/v1alpha"
	"github.com/vdccc/forgejo-krunner/internal/job"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/client-go/transport/spdy"
)

var commandSequence atomic.Uint64

type submission struct {
	pod     *v1.Pod
	id      uint64
	started time.Time
}

func beginSubmission(p *v1.Pod, op string) submission {
	s := submission{pod: p}
	if op == "exec" {
		s.id = commandSequence.Add(1)
		s.started = time.Now()
		slog.Info("command started", "pod", p.Name, "command_id", s.id)
	}
	return s
}

// Only the launcher name belongs in the Kubernetes request URI. Even POST
// encodes command arguments in the query string, visible in API audit logs.
func (b *backend) run(
	ctx context.Context, id string, req job.Request, streams remotecommand.StreamOptions,
) (submission, error) {
	clean := path.Clean(req.Path)
	if clean != job.Root && !strings.HasPrefix(clean, job.Root+"/") {
		return submission{}, status.Error(codes.InvalidArgument, "path outside /shared; configure container.workdir_parent: shared/workdir")
	}
	p, err := b.lookup(ctx, id)
	if err != nil {
		return submission{}, err
	}
	var input bytes.Buffer
	if err := json.NewEncoder(&input).Encode(req); err != nil {
		return submission{}, status.Error(codes.InvalidArgument, "invalid launcher request")
	}
	if streams.Stdin == nil {
		streams.Stdin = &input
	} else {
		streams.Stdin = io.MultiReader(&input, streams.Stdin)
	}

	opts := &v1.PodExecOptions{
		Container: containerName, Command: []string{"/usr/local/bin/krunner-job"},
		Stdin: true, Stdout: streams.Stdout != nil, Stderr: streams.Stderr != nil,
	}
	endpoint := b.rest.Post().Namespace(b.opts.Namespace).Resource("pods").
		Name(id).SubResource("exec")
	u := endpoint.VersionedParams(opts, scheme.ParameterCodec).URL()
	transport, upgrader, err := spdy.RoundTripperFor(b.config)
	if err != nil {
		return submission{}, status.Error(codes.Internal, "initialize Kubernetes transport")
	}
	exec, err := remotecommand.NewSPDYExecutorRejectRedirects(transport, upgrader, http.MethodPost, u)
	if err != nil {
		return submission{}, status.Error(codes.Internal, "initialize Kubernetes exec")
	}
	s := beginSubmission(p, req.Op)
	return s, exec.StreamWithContext(ctx, streams)
}

// client-go can ignore output writer errors, and its pumps can outlive
// StreamWithContext on cancellation. Only this goroutine may call gRPC Send.
func (b *backend) readOutput(ctx context.Context, id string, req job.Request, read func(io.Reader) error) (submission, error) {
	ctx, cancel := context.WithCancel(ctx)
	r, w := io.Pipe()
	var s submission
	var streamErr error
	var wg sync.WaitGroup
	wg.Go(func() {
		s, streamErr = b.run(ctx, id, req, remotecommand.StreamOptions{Stdout: w, Stderr: io.Discard})
		_ = w.Close()
	})
	err := read(r)
	_ = r.Close()
	cancel()
	wg.Wait()
	if streamErr != nil {
		return s, streamErr
	}
	return s, err
}

func terminal(result job.ExecResult) *pb.ExecOutput {
	if result.LaunchFailed {
		failed := &pb.ExecFailed{ErrorMessage: "cannot launch command"}
		return &pb.ExecOutput{Output: &pb.ExecOutput_ExecFailed{ExecFailed: failed}}
	}
	complete := &pb.ExecComplete{ExitCode: result.ExitCode}
	return &pb.ExecOutput{Output: &pb.ExecOutput_ExecComplete{ExecComplete: complete}}
}

func (b *backend) Exec(req *pb.ExecRequest, out grpc.ServerStreamingServer[pb.ExecOutput]) error {
	if req.GetUser() != "" || len(req.Command) == 0 || req.Command[0] == "" {
		return status.Error(codes.InvalidArgument, "expected command without user override")
	}
	dir := req.Workdir
	if !path.IsAbs(dir) {
		dir = path.Join(req.Env["GITHUB_WORKSPACE"], dir)
	}
	cmd := job.Request{Op: "exec", Path: dir, Command: req.Command, Env: req.Env}
	emit := func(stderr bool, data []byte) error {
		chunk := &pb.DataChunk{Stream: pb.DataChunk_STDOUT, Data: data}
		if stderr {
			chunk.Stream = pb.DataChunk_STDERR
		}
		return out.Send(&pb.ExecOutput{Output: &pb.ExecOutput_Data{Data: chunk}})
	}
	var result job.ExecResult
	s, err := b.readOutput(out.Context(), req.EnvironmentId, cmd, func(in io.Reader) error {
		var err error
		result, err = job.DecodeExec(in, emit)
		return err
	})
	if s.pod == nil {
		if canceled := out.Context().Err(); canceled != nil {
			b.cleanup(req.EnvironmentId)
			return canceled
		}
		return err // No command was submitted.
	}
	return b.finishCommand(out, s, result, err)
}

func (b *backend) finishCommand(
	out grpc.ServerStreamingServer[pb.ExecOutput], s submission, result job.ExecResult, err error,
) error {
	delivered := err == nil && out.Context().Err() == nil && out.Send(terminal(result)) == nil
	ms := time.Since(s.started).Milliseconds()
	if delivered {
		if result.LaunchFailed {
			slog.Info("command launch failed", "pod", s.pod.Name, "command_id", s.id, "duration_ms", ms)
			return nil
		}
		slog.Info("command completed", "pod", s.pod.Name, "command_id", s.id, "duration_ms", ms, "exit", result.ExitCode)
		return nil
	}
	slog.Info("command interrupted", "pod", s.pod.Name, "command_id", s.id, "duration_ms", ms)
	// Closing SPDY alone cannot guarantee termination of a silent command.
	b.discard(s.pod)
	if err := out.Context().Err(); err != nil {
		return err
	}
	return status.Error(codes.Unavailable, "Kubernetes exec interrupted; job discarded")
}
