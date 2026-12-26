// Package buildkit manages rootless workers in the installation's control namespace.
package buildkit

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"

	"github.com/vdccc/forgejo-krunner/internal/certificates"
	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// Manager reconciles one immutable infrastructure snapshot at a time.
type Manager struct {
	Client           kubernetes.Interface
	Identity         kube.Identity
	Image            string
	ImagePullSecrets []string
	TrustBundle      string
}

// Result.Ready is both the set of schedulable shards and the source of the
// status count. A failed shard does not invalidate its healthy siblings.
type Result struct {
	Ready           map[int32]bool
	Draining        int32
	Reason, Message string
}

type shard struct {
	*Manager
	pool   *poolapi.BuildKitPool
	index  int32
	name   string
	labels map[string]string
	observed
}

func (m *Manager) shard(p *poolapi.BuildKitPool, index int32) *shard {
	labels := m.Identity.Labels(kube.RoleBuildKit, p.Name, string(p.UID))
	labels[kube.ShardLabel] = strconv.FormatInt(int64(index), 10)
	return &shard{Manager: m, pool: p, index: index, name: kube.ShardName(p.Name, index), labels: labels}
}

func (s *shard) metadata(name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: s.Identity.Namespace, Labels: s.labels}
}

// Reconcile requires complete usage (including terminating attempts) and only
// authorized runner pool -> namespace pairs, including draining bindings.
func (m *Manager) Reconcile(ctx context.Context, p *poolapi.BuildKitPool, ca *certificates.Authority,
	bindings map[string]string, used map[int32]int32,
) (Result, error) {
	pool := *p
	// Validation fills placement and quantity defaults in place. Never mutate
	// a shared pool observation, including its partially specified maps.
	pool.Spec.Resources = *p.Spec.Resources.DeepCopy()
	pool.Spec.NodeSelector = maps.Clone(p.Spec.NodeSelector)
	pool.Spec.Tolerations = slices.Clone(p.Spec.Tolerations)
	if pool.Validate() != nil || !profile.ValidImageDigest(m.Image) {
		return Result{Reason: poolapi.ReasonInvalidSpec, Message: "Invalid builder configuration"}, nil
	}
	if p.DeletionTimestamp != nil || ca == nil {
		return Result{Reason: poolapi.ReasonDraining, Draining: p.Spec.Shards, Message: "Builder unavailable"}, nil
	}
	shards, err := m.inventory(ctx, &pool, pool.Spec.Shards)
	if err != nil {
		return Result{Reason: poolapi.ReasonProvisioningFailed, Message: "Cannot observe builder resources"}, err
	}
	for i := range pool.Spec.Shards {
		if shards[i] == nil {
			shards[i] = m.shard(&pool, i)
		}
	}
	storage, err := resource.ParseQuantity(pool.Spec.StorageSize)
	if err != nil {
		return Result{Reason: poolapi.ReasonInvalidSpec, Message: "Invalid cache size"}, err
	}
	result := Result{Ready: make(map[int32]bool, pool.Spec.Shards)}
	var failures []error
	for _, i := range slices.Sorted(maps.Keys(shards)) {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		s := shards[i]
		ready, err := s.reconcile(ctx, ca, bindings, storage, used[i] > 0)
		if err := result.record(s, ready, err); err != nil {
			failures = append(failures, err)
		}
	}
	result.finish(pool.Spec.Shards)
	return result, errors.Join(failures...)
}

func (r *Result) record(s *shard, ready bool, err error) error {
	switch {
	case errors.Is(err, core.ErrPending):
		r.Draining++
	case err != nil:
		if r.Reason == "" {
			r.Reason, r.Message = poolapi.ReasonProvisioningFailed, "Cannot configure worker "+s.name
			if failure, ok := errors.AsType[*storageError](err); ok {
				r.Reason, r.Message = failure.reason, failure.message+": "+s.name
			}
		}
		return fmt.Errorf("reconcile worker %s: %w", s.name, err)
	case ready:
		r.Ready[s.index] = true
	}
	return nil
}

func (r *Result) finish(want int32) {
	switch {
	case r.Reason != "":
		return
	case r.Draining > 0:
		r.Reason, r.Message = poolapi.ReasonDraining, "Waiting for worker drain"
	case len(r.Ready) < int(want):
		r.Reason, r.Message = poolapi.ReasonProvisioning, "Waiting for workers and cache volumes"
	default:
		r.Reason, r.Message = poolapi.ReasonReconciled, "All workers ready"
	}
}

func (s *shard) reconcile(ctx context.Context, ca *certificates.Authority, bindings map[string]string,
	storage resource.Quantity, busy bool,
) (bool, error) {
	if s.index >= s.pool.Spec.Shards {
		if busy {
			return false, core.ErrPending
		}
		return false, s.retire(ctx)
	}
	if err := s.ensureClaim(ctx, storage, busy); err != nil {
		return false, err
	}
	if err := kube.EnsurePolicy(ctx, s.Client, s.Identity, s.ingress(bindings)); err != nil {
		return false, fmt.Errorf("ingress: %w", err)
	}
	if err := s.ensureService(ctx, busy); err != nil {
		return false, fmt.Errorf("service: %w", err)
	}
	hash, err := ca.EnsureServer(ctx, s.pool.Name, string(s.pool.UID), s.index, busy)
	if err != nil {
		return false, fmt.Errorf("server certificate: %w", err)
	}
	if err := s.ensureDeployment(ctx, hash, s.gcCapacity(storage), busy); err != nil {
		return false, fmt.Errorf("deployment: %w", err)
	}
	// Do not block a placement fix just because the previous Pod could not
	// trigger binding of its WaitForFirstConsumer volume.
	if s.claim != nil && s.claim.Status.Phase != v1.ClaimBound && s.unschedulable() {
		return false, &storageError{poolapi.ReasonStorageProvisioningFailed, "Cache volume unavailable", core.ErrUnavailable}
	}
	if s.pool.Spec.Paused {
		return false, core.ErrPending
	}
	return s.ready(storage), nil
}

// A ready Pod alone may still be from the previous revision. Require one
// converged replica and its template's config and certificate fingerprints.
func (s *shard) ready(storage resource.Quantity) bool {
	if s.claim == nil || s.claim.Status.Phase != v1.ClaimBound ||
		s.claim.Status.Capacity.Storage().Cmp(storage) < 0 || s.service == nil ||
		s.deployment == nil || s.podCount != 1 || !s.currentWorker() {
		return false
	}
	d := s.deployment
	status := d.Status
	if status.ObservedGeneration != d.Generation || status.Replicas != 1 || status.UpdatedReplicas != 1 ||
		status.ReadyReplicas != 1 || status.AvailableReplicas != 1 {
		return false
	}
	for _, key := range [...]string{ConfigHashAnnotation, certificates.TLSHashAnnotation} {
		if hash := d.Spec.Template.Annotations[key]; hash == "" || s.pod.Annotations[key] != hash {
			return false
		}
	}
	for _, condition := range s.pod.Status.Conditions {
		if condition.Type == v1.PodReady {
			return condition.Status == v1.ConditionTrue
		}
	}
	return false
}

func (s *shard) currentWorker() bool {
	if s.pod.DeletionTimestamp != nil || s.pod.Status.Phase != v1.PodRunning {
		return false
	}
	for i := range s.pod.Spec.Containers {
		c := &s.pod.Spec.Containers[i]
		if c.Name == "buildkit" {
			return c.Image == s.Image
		}
	}
	return false
}
