package plugin

import (
	"context"
	"log/slog"
	"time"

	pb "code.forgejo.org/forgejo/runner/v13/act/plugin/proto/v1alpha"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
)

func (b *backend) delete(ctx context.Context, p *v1.Pod) error {
	err := b.pods.Delete(ctx, p.Name, metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: &p.UID},
	})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return status.Errorf(codes.Unavailable, "delete job pod: %v", err)
	}
	return wait.PollUntilContextCancel(ctx, 250*time.Millisecond, true, func(ctx context.Context) (bool, error) {
		current, err := b.pods.Get(ctx, p.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		return current.UID != p.UID, nil
	})
}

func (b *backend) Remove(_ context.Context, req *pb.RemoveRequest) (*pb.RemoveResponse, error) {
	// Runner may already have canceled the job, including an in-flight exec.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	p, err := b.lookup(ctx, req.EnvironmentId)
	if status.Code(err) == codes.NotFound {
		return &pb.RemoveResponse{}, nil
	}
	if err != nil {
		return nil, err
	}
	if err := b.delete(ctx, p); err != nil {
		return nil, err
	}
	slog.Info("removed job", "pod", p.Name)
	return &pb.RemoveResponse{}, nil
}

func (b *backend) cleanup(id string) {
	if _, err := b.Remove(context.Background(), &pb.RemoveRequest{EnvironmentId: id}); err != nil {
		slog.Error("job cleanup failed", "pod", id, "error", err)
	}
}

func (b *backend) sweep(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	pods, err := b.pods.List(ctx, metav1.ListOptions{LabelSelector: ownerLabel + "=" + owner})
	if err != nil {
		slog.Error("list managed jobs", "error", err)
		return
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		limit := maxLifetime
		if seconds := p.Spec.ActiveDeadlineSeconds; seconds != nil {
			limit = min(limit, time.Duration(*seconds)*time.Second)
		}
		// Pending Pods don't have a kubelet start time yet.
		if !terminated(p) && time.Since(p.CreationTimestamp.Time) < limit {
			continue
		}
		if err := b.delete(ctx, p); err != nil {
			slog.Error("expire job", "pod", p.Name, "error", err)
		}
	}
}
