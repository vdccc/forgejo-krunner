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

// Only the launcher name belongs in the Kubernetes request URI. Even POST
// encodes command arguments in the query string, visible in API audit logs.
func (b *backend) run(ctx context.Context, id string, req job.Request, streams remotecommand.StreamOptions) (*v1.Pod, error) {
	clean := path.Clean(req.Path)
	if clean != job.Root && !strings.HasPrefix(clean, job.Root+"/") {
		return nil, status.Error(codes.InvalidArgument, "path outside /shared; configure container.workdir_parent: shared/workdir")
	}
	p, err := b.lookup(ctx, id)
	if err != nil {
		return nil, err
	}
	var input bytes.Buffer
	if err := json.NewEncoder(&input).Encode(req); err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid launcher request")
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
		return nil, status.Error(codes.Internal, "initialize Kubernetes transport")
	}
	exec, err := remotecommand.NewSPDYExecutorRejectRedirects(transport, upgrader, http.MethodPost, u)
	if err != nil {
		return nil, status.Error(codes.Internal, "initialize Kubernetes exec")
	}
	return p, exec.StreamWithContext(ctx, streams)
}

// client-go can ignore output writer errors, and its pumps can outlive
// StreamWithContext on cancellation. Only this goroutine may call gRPC Send.
func (b *backend) readOutput(ctx context.Context, id string, req job.Request, read func(io.Reader) error) (*v1.Pod, error) {
	ctx, cancel := context.WithCancel(ctx)
	r, w := io.Pipe()
	var p *v1.Pod
	var streamErr error
	var wg sync.WaitGroup
	wg.Go(func() {
		p, streamErr = b.run(ctx, id, req, remotecommand.StreamOptions{Stdout: w, Stderr: io.Discard})
		_ = w.Close()
	})
	err := read(r)
	_ = r.Close()
	cancel()
	wg.Wait()
	if streamErr != nil {
		return p, streamErr
	}
	return p, err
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
	p, err := b.readOutput(out.Context(), req.EnvironmentId, cmd, func(in io.Reader) error {
		var err error
		result, err = job.DecodeExec(in, emit)
		return err
	})
	if p == nil {
		if canceled := out.Context().Err(); canceled != nil {
			b.cleanup(req.EnvironmentId)
			return canceled
		}
		return err // No command was submitted.
	}
	if err == nil && out.Context().Err() == nil && out.Send(terminal(result)) == nil {
		if result.LaunchFailed {
			slog.Info("command launch failed", "pod", p.Name)
			return nil
		}
		slog.Info("command completed", "pod", p.Name, "exit", result.ExitCode)
		return nil
	}
	// Closing SPDY alone cannot guarantee termination of a silent command.
	b.discard(p)
	if err := out.Context().Err(); err != nil {
		return err
	}
	return status.Error(codes.Unavailable, "Kubernetes exec interrupted; job discarded")
}
