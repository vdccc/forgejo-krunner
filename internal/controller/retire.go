package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/vdccc/forgejo-krunner/internal/buildkit"
	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/pools"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

const cleanupFinalizer = poolapi.Group + "/cleanup"

// No dependent may be created until the API server has acknowledged the
// finalizer. A stale snapshot cannot race a DELETE into an unguarded create.
func (c *Controller) ensureFinalizers(ctx context.Context, s *infrastructure) error {
	if c.quiesced {
		return nil
	}
	for _, r := range s.runners {
		// With no grant even bootstrap is forbidden. Do not trap a never
		// authorized CR behind a cleanup that would also require that grant.
		if s.manager.Mode == pools.Restricted && s.manager.Grants[r.pool.Name] == "" {
			continue
		}
		if err := c.ensureFinalizer(ctx, poolapi.RunnerPoolGVR, r.pool); err != nil {
			return err
		}
	}
	for _, b := range s.builders {
		if err := c.ensureFinalizer(ctx, poolapi.BuildKitPoolGVR, b.pool); err != nil {
			return err
		}
	}
	return nil
}

func (c *Controller) ensureFinalizer(ctx context.Context, gvr schema.GroupVersionResource, p metav1.Object) error {
	if p.GetDeletionTimestamp() != nil || slices.Contains(p.GetFinalizers(), cleanupFinalizer) {
		return nil
	}
	return c.patchFinalizers(ctx, gvr, p, append(slices.Clip(p.GetFinalizers()), cleanupFinalizer))
}

func (c *Controller) patchFinalizers(ctx context.Context, gvr schema.GroupVersionResource,
	p metav1.Object, next []string,
) error {
	if p.GetNamespace() != c.id.Namespace || p.GetLabels()[kube.ReleaseLabel] != c.id.ReleaseHash() ||
		p.GetUID() == "" || p.GetResourceVersion() == "" {
		return core.ErrConflict
	}
	if err := c.id.Check(ctx, c.client); err != nil {
		return err
	}
	patch, err := json.Marshal([]map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": p.GetUID()},
		{"op": "test", "path": "/metadata/resourceVersion", "value": p.GetResourceVersion()},
		{"op": "add", "path": "/metadata/finalizers", "value": next},
	})
	if err != nil {
		return err
	}
	client := c.dyn.Resource(gvr).Namespace(c.id.Namespace)
	updated, err := client.Patch(ctx, p.GetName(), types.JSONPatchType, patch, metav1.PatchOptions{})
	if err != nil {
		return fmt.Errorf("patch %s %s finalizer: %w", gvr.Resource, p.GetName(), err)
	}
	if updated.GetUID() != p.GetUID() || updated.GetGeneration() != p.GetGeneration() ||
		!slices.Equal(updated.GetFinalizers(), next) ||
		(p.GetDeletionTimestamp() == nil && updated.GetDeletionTimestamp() != nil) {
		return core.ErrConflict
	}
	p.SetResourceVersion(updated.GetResourceVersion())
	p.SetFinalizers(next)
	return nil
}

func retiring(p metav1.Object) bool {
	return p.GetDeletionTimestamp() != nil && slices.Contains(p.GetFinalizers(), cleanupFinalizer)
}

// Called by the serialized lifecycle worker after a complete remote sweep.
// Terminating reservations still occupy both their runner and their shard.
func (c *Controller) retire(ctx context.Context, s *infrastructure, live []core.Execution) error {
	var pending bool
	var failures []error
	record := func(kind, name string, err error) {
		if errors.Is(err, core.ErrPending) {
			pending = true
		} else if err != nil {
			failures = append(failures, fmt.Errorf("retire %s %s: %w", kind, name, err))
		}
	}
	for _, r := range s.runners {
		p := r.pool
		if !retiring(p) {
			continue
		}
		if slices.ContainsFunc(live, func(e core.Execution) bool { return e.Pool == p.Name }) {
			pending = true
			continue
		}
		record("RunnerPool", p.Name, c.retireRunner(ctx, s.manager, p))
	}
	// A terminating runner may still have an orphan job, and its old
	// assignment need not match its current spec. Resolve that drain first.
	if !pending && len(failures) == 0 {
		for _, b := range s.builders {
			if retiring(b.pool) {
				record("BuildKitPool", b.pool.Name, c.retireBuilder(ctx, s, b.pool, live))
			}
		}
	}
	if len(failures) == 0 && pending {
		return core.ErrPending
	}
	return errors.Join(failures...)
}

// Refresh the deletion intent, generation and finalizer set before touching
// resources. Status writes can advance resourceVersion during a drain.
func (c *Controller) retirementTarget(ctx context.Context, gvr schema.GroupVersionResource,
	p metav1.Object,
) (*unstructured.Unstructured, error) {
	current, err := c.dyn.Resource(gvr).Namespace(c.id.Namespace).Get(ctx, p.GetName(), metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if !retiring(current) || current.GetUID() != p.GetUID() || current.GetGeneration() != p.GetGeneration() ||
		current.GetNamespace() != c.id.Namespace || current.GetLabels()[kube.ReleaseLabel] != c.id.ReleaseHash() {
		return nil, core.ErrConflict
	}
	return current, nil
}

func (c *Controller) finishRetirement(ctx context.Context, gvr schema.GroupVersionResource, current metav1.Object) error {
	next := slices.DeleteFunc(current.GetFinalizers(), func(f string) bool { return f == cleanupFinalizer })
	return c.patchFinalizers(ctx, gvr, current, next)
}

func (c *Controller) retireRunner(ctx context.Context, manager *pools.Manager, p *poolapi.RunnerPool) error {
	current, err := c.retirementTarget(ctx, poolapi.RunnerPoolGVR, p)
	if err != nil {
		return err
	}
	p, err = poolapi.RunnerPoolFromUnstructured(current)
	if err != nil {
		return err
	}
	if err := runtimeGone(ctx, c.client, c.id, p.UID); err != nil {
		return err
	}
	err = manager.Retire(ctx, p)
	if errors.Is(err, core.ErrPending) {
		return c.recoverDrainingJobs(ctx, manager, p)
	}
	if err != nil {
		return err
	}
	if err := c.finishRetirement(ctx, poolapi.RunnerPoolGVR, current); err != nil {
		return err
	}
	if p.Status.JobNamespace != "" {
		slog.InfoContext(ctx, "Retained job namespace", "pool", p.Name,
			"namespace", p.Status.JobNamespace, "uid", p.Status.JobNamespaceUID)
	}
	return nil
}

// A grant may already be gone after an interrupted dynamic teardown.
// Never attempt job recovery without reauthorization.
func (c *Controller) recoverDrainingJobs(ctx context.Context, manager *pools.Manager, p *poolapi.RunnerPool) error {
	ns, err := manager.Authorize(ctx, p)
	if err != nil {
		return err
	}
	if err := c.store.RecoverJobs(ctx, map[string]string{ns: string(p.UID)}); err != nil {
		return err
	}
	return core.ErrPending
}

func (c *Controller) retireBuilder(ctx context.Context, s *infrastructure,
	p *poolapi.BuildKitPool, live []core.Execution,
) error {
	for _, e := range live {
		if e.Builder != nil && e.Builder.Pool == p.Name {
			return core.ErrPending
		}
	}
	current, err := c.retirementTarget(ctx, poolapi.BuildKitPoolGVR, p)
	if err != nil {
		return err
	}
	// A stale cache must not permit destruction of a shard whose reservation
	// or runner is already visible to the API server.
	consumers := labels.FormatLabels(map[string]string{kube.RoleLabel: kube.RoleRunner, kube.BuildKitPoolLabel: p.Name})
	if err := runtimeEmpty(ctx, c.client, c.id, consumers); err != nil {
		return err
	}
	if err := c.checkBuilderJobs(ctx, s, p.Name); err != nil {
		return err
	}
	manager := buildkit.Manager{Client: c.client, Identity: c.id}
	if err := manager.Retire(ctx, p); err != nil {
		return err
	}
	return c.finishRetirement(ctx, poolapi.BuildKitPoolGVR, current)
}

func (c *Controller) checkBuilderJobs(ctx context.Context, s *infrastructure, pool string) error {
	for _, r := range s.runners {
		if r.pool.DeletionTimestamp != nil || r.pool.Status.JobNamespace == "" && r.namespace == "" {
			continue
		}
		ns, err := s.manager.Authorize(ctx, r.pool)
		if err != nil {
			return err
		}
		selector := c.id.Labels(kube.RoleJob, r.pool.Name, string(r.pool.UID))
		opts := metav1.ListOptions{LabelSelector: labels.FormatLabels(selector) + "," + kube.BuilderLabel}
		jobs, err := c.client.CoreV1().Pods(ns).List(ctx, opts)
		if err != nil {
			return err
		}
		for i := range jobs.Items {
			builder := jobs.Items[i].Labels[kube.BuilderLabel]
			if i := strings.LastIndexByte(builder, '-'); i >= 0 && builder[:i] == pool {
				return core.ErrPending
			}
		}
	}
	return nil
}

func runtimeGone(ctx context.Context, client kubernetes.Interface, id kube.Identity, uid types.UID) error {
	if uid == "" {
		return core.ErrConflict
	}
	return runtimeEmpty(ctx, client, id, kube.PoolUIDLabel+"="+string(uid))
}

// Check the control-side evidence available both to the hook and to the
// controller. Never request an unrestricted Secret inventory.
func runtimeEmpty(ctx context.Context, client kubernetes.Interface, id kube.Identity, extra string) error {
	selector := labels.FormatLabels(map[string]string{kube.OwnerLabel: kube.OwnerValue, kube.InstallationLabel: id.Installation})
	selector += "," + kube.RoleLabel + " in (" + kube.RoleRunner + "," + kube.RoleBuildKit + ")"
	if extra != "" {
		selector += "," + extra
	}
	opts := metav1.ListOptions{LabelSelector: selector, Limit: 1}
	deployments, err := client.AppsV1().Deployments(id.Namespace).List(ctx, opts)
	if err != nil {
		return err
	}
	if len(deployments.Items) != 0 || deployments.Continue != "" {
		return core.ErrPending
	}
	pods, err := client.CoreV1().Pods(id.Namespace).List(ctx, opts)
	if err != nil {
		return err
	}
	if len(pods.Items) != 0 || pods.Continue != "" {
		return core.ErrPending
	}
	secrets, err := client.CoreV1().Secrets(id.Namespace).List(ctx, opts)
	if err != nil {
		return err
	}
	if len(secrets.Items) != 0 || secrets.Continue != "" {
		return core.ErrPending
	}
	return nil
}

func (c *Controller) maintenanceRequested(cm *v1.ConfigMap) (bool, error) {
	return maintenanceRequested(c.id, cm)
}

func maintenanceRequested(id kube.Identity, cm *v1.ConfigMap) (bool, error) {
	if cm == nil || cm.Namespace != id.Namespace || cm.Name != id.Release+"-maintenance" ||
		!id.HelmOwned(cm) || cm.DeletionTimestamp != nil || cm.UID == "" || cm.ResourceVersion == "" {
		return false, core.ErrConflict
	}
	request, operation, ack := cm.Data["request"], cm.Data["operation"], cm.Data["ack"]
	if request == "" && operation == "" && ack == "" {
		return false, nil
	}
	if request == "" || operation != "pre-delete" || ack != "" && ack != request {
		return false, core.ErrConflict
	}
	return true, nil
}

func (c *Controller) acknowledge(ctx context.Context, s *infrastructure, live []core.Execution) error {
	if !c.quiesced || len(s.runners)+len(s.builders)+len(live) != 0 {
		return core.ErrPending
	}
	configs := c.client.CoreV1().ConfigMaps(c.id.Namespace)
	cm, err := configs.Get(ctx, c.id.Release+"-maintenance", metav1.GetOptions{})
	if err != nil {
		return err
	}
	if requested, err := c.maintenanceRequested(cm); err != nil || !requested {
		return core.ErrConflict
	}
	if cm.Data["ack"] == cm.Data["request"] {
		return nil
	}
	if err := c.confirmDrained(ctx); err != nil {
		return err
	}
	if err := c.certs.Retire(ctx); err != nil {
		return err
	}
	if err := c.removeControlTrust(ctx); err != nil {
		return err
	}
	if err := c.id.Check(ctx, c.client); err != nil {
		return err
	}
	cm.Data["ack"] = cm.Data["request"]
	_, err = configs.Update(ctx, cm, metav1.UpdateOptions{})
	return err
}

func (c *Controller) confirmDrained(ctx context.Context) error {
	remote, err := c.lifecycle.Registry.ListRunners(ctx)
	if err != nil {
		return &core.AttemptError{Err: err}
	}
	for _, r := range remote {
		owned, err := c.store.CanReap(ctx, r)
		if err != nil {
			return err
		}
		if owned {
			return core.ErrPending
		}
	}
	// A pool may have appeared while the remote inventory was in flight.
	current, err := c.readPools(ctx)
	if err != nil {
		return err
	}
	if len(current.runners)+len(current.builders) != 0 {
		return core.ErrPending
	}
	return runtimeEmpty(ctx, c.client, c.id, "")
}

func (c *Controller) removeControlTrust(ctx context.Context) error {
	configs := c.client.CoreV1().ConfigMaps(c.id.Namespace)
	name := c.id.Release + "-trust"
	cm, err := configs.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if cm.DeletionTimestamp != nil {
		return core.ErrPending
	}
	want := c.id.Labels(kube.RoleController, "", "")
	if err := kube.DeleteOwned(ctx, c.id, cm, c.id.Namespace, name, cm.UID, want, configs.Delete); err != nil {
		return err
	}
	_, err = configs.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return core.ErrPending
}
