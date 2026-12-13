package plugin

import (
	"io"

	pb "code.forgejo.org/forgejo/runner/v13/act/plugin/proto/v1alpha"
	"github.com/vdccc/forgejo-krunner/internal/job"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/client-go/tools/remotecommand"
)

type upload = grpc.ClientStreamingServer[pb.CopyInChunk, pb.CopyInResponse]

func copyChunks(w *io.PipeWriter, in upload, chunk *pb.CopyInChunk) error {
	remaining := 256 << 20
	for {
		remaining -= len(chunk.Data)
		if remaining < 0 {
			return status.Error(codes.ResourceExhausted, "tar exceeds 256 MiB")
		}
		if _, err := w.Write(chunk.Data); err != nil {
			return err
		}
		next, err := in.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if next.EnvironmentId != nil || next.DestPath != nil {
			return status.Error(codes.InvalidArgument, "repeated CopyIn metadata")
		}
		chunk = next
	}
}

func (b *backend) CopyIn(in upload) error {
	first, err := in.Recv()
	if err != nil && err != io.EOF {
		return err
	}
	if first.GetEnvironmentId() == "" || first.GetDestPath() == "" {
		return status.Error(codes.InvalidArgument, "missing CopyIn metadata")
	}

	// client-go does not propagate input reader errors. Track gRPC framing
	// separately, and unblock the sender if the container rejects an archive.
	r, w := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := copyChunks(w, in, first)
		done <- err
		_ = w.CloseWithError(err)
	}()
	req := job.Request{Op: "unpack", Path: first.GetDestPath()}
	err = b.run(in.Context(), first.GetEnvironmentId(), req, remotecommand.StreamOptions{Stdin: r, Stderr: io.Discard})
	_ = r.Close()
	select {
	case inputErr := <-done:
		if inputErr != nil && (inputErr != io.ErrClosedPipe || err == nil) {
			return inputErr
		}
	default:
		if err == nil {
			return status.Error(codes.DataLoss, "incomplete upload")
		}
	}
	if err != nil {
		return transferError(err)
	}
	return in.SendAndClose(&pb.CopyInResponse{})
}

func (b *backend) CopyOut(req *pb.CopyOutRequest, out grpc.ServerStreamingServer[pb.CopyOutChunk]) error {
	stdout := writer(func(data []byte) error {
		return out.Send(&pb.CopyOutChunk{Data: data})
	})
	pack := job.Request{Op: "pack", Path: req.SrcPath}
	err := b.run(out.Context(), req.EnvironmentId, pack, remotecommand.StreamOptions{Stdout: stdout, Stderr: io.Discard})
	if err != nil {
		return transferError(err)
	}
	return nil
}

func transferError(err error) error {
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Internal, "job file transfer failed; check file path, archive and pod status")
}
