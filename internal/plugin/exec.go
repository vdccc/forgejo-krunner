package plugin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
	kexec "k8s.io/client-go/util/exec"
)

// Only the launcher name belongs in the Kubernetes request URI. Even POST
// encodes command arguments in the query string, visible in API audit logs.
func (b *backend) run(ctx context.Context, id string, req job.Request, streams remotecommand.StreamOptions) error {
	clean := path.Clean(req.Path)
	if clean != job.Root && !strings.HasPrefix(clean, job.Root+"/") {
		return status.Error(codes.InvalidArgument, "path outside /shared; configure container.workdir_parent: shared/workdir")
	}
	if _, err := b.lookup(ctx, id); err != nil {
		return err
	}
	var input bytes.Buffer
	if err := json.NewEncoder(&input).Encode(req); err != nil {
		return status.Error(codes.InvalidArgument, "invalid launcher request")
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
	endpoint := b.rest.Post().Namespace(b.namespace).Resource("pods").
		Name(id).SubResource("exec")
	u := endpoint.VersionedParams(opts, scheme.ParameterCodec).URL()
	exec, err := remotecommand.NewSPDYExecutor(b.config, http.MethodPost, u)
	if err != nil {
		return status.Error(codes.Internal, "initialize Kubernetes exec")
	}
	return exec.StreamWithContext(ctx, streams)
}

type writer func([]byte) error

func (w writer) Write(p []byte) (int, error) {
	if err := w(p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func logStreams(out grpc.ServerStreamingServer[pb.ExecOutput]) remotecommand.StreamOptions {
	// client-go pumps stdout and stderr concurrently. gRPC allows one sender.
	var mu sync.Mutex
	log := func(stream pb.DataChunk_Stream) writer {
		return func(data []byte) error {
			mu.Lock()
			defer mu.Unlock()
			chunk := &pb.DataChunk{Stream: stream, Data: data}
			return out.Send(&pb.ExecOutput{Output: &pb.ExecOutput_Data{Data: chunk}})
		}
	}
	return remotecommand.StreamOptions{Stdout: log(pb.DataChunk_STDOUT), Stderr: log(pb.DataChunk_STDERR)}
}

func (b *backend) Exec(req *pb.ExecRequest, out grpc.ServerStreamingServer[pb.ExecOutput]) error {
	if req.GetUser() != "" || len(req.Command) == 0 {
		return status.Error(codes.InvalidArgument, "expected command without user override")
	}
	dir := req.Workdir
	if !path.IsAbs(dir) {
		dir = path.Join(req.Env["GITHUB_WORKSPACE"], dir)
	}
	cmd := job.Request{Op: "exec", Path: dir, Command: req.Command, Env: req.Env}
	err := b.run(out.Context(), req.EnvironmentId, cmd, logStreams(out))
	var code int32
	var exit kexec.ExitError
	switch {
	case out.Context().Err() != nil:
		// Closing SPDY alone does not guarantee termination of a silent command.
		b.cleanup(req.EnvironmentId)
		return out.Context().Err()
	case errors.As(err, &exit):
		code = int32(exit.ExitStatus())
	case err != nil:
		if _, ok := status.FromError(err); ok {
			return err
		}
		b.cleanup(req.EnvironmentId)
		return status.Error(codes.Unavailable, "Kubernetes exec interrupted; job discarded")
	}
	slog.Info("command completed", "pod", req.EnvironmentId, "exit", code)
	complete := &pb.ExecComplete{ExitCode: code}
	return out.Send(&pb.ExecOutput{Output: &pb.ExecOutput_ExecComplete{ExecComplete: complete}})
}
