package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/uuid"
)

func (c *Controller) publish(ctx context.Context, s *infrastructure, live []core.Execution,
	waiting map[string]int32, queueErr error,
) error {
	// Use post-apply occupancy, including terminating reservations. The builder
	// manager's usage snapshot predates this pass's starts and releases.
	active := make(map[string]int32, len(s.runners))
	used := make(map[core.BuilderAssignment]int32)
	for _, e := range live {
		active[e.Pool]++
		if e.Builder != nil {
			used[*e.Builder]++
		}
	}
	var errs []error
	free := make(map[string]int32, len(s.builders))
	for name, b := range s.builders {
		status := builderStatus(b, used)
		free[name] = status.AvailableSlots
		if err := c.saveBuilder(ctx, b.pool, status); err != nil {
			errs = append(errs, err)
		}
	}

	issues := c.store.Issues()
	failures := c.lifecycle.RegistrationFailures()
	queue, inventory := discoveryReason(queueErr), c.health.inventoryFailure()
	for name, r := range s.runners {
		provider := forgejoReason(queue, inventory, failures[name])
		status := runnerStatus(r, provider, issues[name], active[name], free)
		status.QueueKnown = queueErr == nil
		if status.QueueKnown {
			status.WaitingJobs = waiting[name]
		}
		if err := c.saveRunner(ctx, r.pool, status); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func discoveryReason(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, core.ErrUnauthorized):
		return poolapi.ReasonForgejoAuthenticationFailed
	case errors.Is(err, core.ErrForbidden):
		return poolapi.ReasonInsufficientPermissions
	default:
		return poolapi.ReasonForgejoUnavailable
	}
}

func forgejoReason(queue, inventory string, registration error) string {
	post := discoveryReason(registration)
	for _, reason := range []string{poolapi.ReasonForgejoAuthenticationFailed, poolapi.ReasonInsufficientPermissions} {
		if queue == reason || inventory == reason || post == reason {
			return reason
		}
	}
	if queue != "" || inventory != "" {
		return poolapi.ReasonForgejoUnavailable
	}
	if registration != nil {
		return poolapi.ReasonRegistrationFailed
	}
	return ""
}

func runnerStatus(r *runnerState, provider string, issue kube.Issue,
	active int32, free map[string]int32,
) poolapi.RunnerPoolStatus {
	p := r.pool
	status := p.Status
	if r.namespace != "" {
		status.JobNamespace = r.namespace
	}
	status.ObservedGeneration = p.Generation
	status.ActiveRunners = active
	infra := r.reason
	if p.Spec.Paused || p.DeletionTimestamp != nil {
		infra = poolapi.ReasonDraining
	}
	reason := infra
	if provider != "" && (infra == "" || infra == poolapi.ReasonBuilderUnavailable) {
		reason = provider
	}

	status.AvailableSlots = 0
	if reason == "" {
		status.AvailableSlots = max(0, p.Spec.MaxConcurrent-active)
		if ref := p.Spec.BuildKitPool; ref != "" {
			status.AvailableSlots = min(status.AvailableSlots, free[ref])
		}
	}
	status.Conditions = mergeConditions(status.Conditions, p.Generation,
		condition(poolapi.ConditionReady, reason, ""),
		condition(poolapi.ConditionRunnerReady, issue.Reason, issue.Message),
		condition(poolapi.ConditionForgejoReady, provider, ""),
		condition(poolapi.ConditionInfrastructureReady, infra, ""))
	return status
}

func builderStatus(b *builderState, used map[core.BuilderAssignment]int32) poolapi.BuildKitPoolStatus {
	p := b.pool
	status := p.Status
	status.ObservedGeneration = p.Generation
	status.Shards, status.ReadyShards = p.Spec.Shards, int32(len(b.result.Ready))
	status.DrainingShards = b.result.Draining
	status.AvailableSlots = 0
	reason, message := b.result.Reason, b.result.Message
	if p.DeletionTimestamp != nil || p.Spec.Paused {
		reason, message = poolapi.ReasonDraining, ""
		status.DrainingShards = max(status.DrainingShards, status.Shards)
	} else {
		for shard := range b.result.Ready {
			n := used[core.BuilderAssignment{Pool: p.Name, Shard: shard}]
			status.AvailableSlots += max(0, p.Spec.SlotsPerShard-n)
		}
	}
	status.Conditions = mergeConditions(status.Conditions, p.Generation,
		condition(poolapi.ConditionReady, reason, message))
	return status
}

func conditionMessage(kind, reason string) string {
	switch reason {
	case poolapi.ReasonDraining:
		return "New assignments are paused while existing work drains"
	case poolapi.ReasonInvalidSpec:
		return "Check the pool specification, resource limits and image digest"
	case poolapi.ReasonDuplicateLabel:
		return "More than one runner pool claims this label"
	case poolapi.ReasonNamespaceConflict:
		return "Check the namespace grant and ownership of existing resources"
	case poolapi.ReasonInsufficientPermissions:
		if kind == poolapi.ConditionForgejoReady {
			return "Check the Forgejo token permissions for this scope"
		}
		return "Check namespace grants and service account permissions; for runners also check ForgejoReady"
	case poolapi.ReasonProvisioningFailed:
		return "Could not reconcile required pool resources"
	case poolapi.ReasonForgejoAuthenticationFailed:
		return "Check the mounted Forgejo API token"
	case poolapi.ReasonForgejoUnavailable:
		return "Could not verify the Forgejo queue or registration inventory"
	case poolapi.ReasonRegistrationFailed:
		return "Could not confirm runner registration; the controller will retry after recovery"
	case poolapi.ReasonBuilderUnavailable:
		return "No eligible shard in the selected BuildKit pool"
	default:
		return reason
	}
}

func condition(kind, reason, message string) metav1.Condition {
	status := metav1.ConditionFalse
	switch reason {
	case "", poolapi.ReasonReconciled:
		status, reason = metav1.ConditionTrue, poolapi.ReasonReconciled
	case poolapi.ReasonForgejoUnavailable:
		status = metav1.ConditionUnknown
	}
	if message == "" {
		message = conditionMessage(kind, reason)
	}
	return metav1.Condition{Type: kind, Status: status, Reason: reason, Message: message}
}

// Keep the old slice immutable, and avoid copying it on every idle queue poll.
func mergeConditions(old []metav1.Condition, generation int64, desired ...metav1.Condition) []metav1.Condition {
	conditions := old
	copied := false
	for _, next := range desired {
		prev := meta.FindStatusCondition(old, next.Type)
		if prev != nil && prev.ObservedGeneration == generation && prev.Status == next.Status &&
			prev.Reason == next.Reason && prev.Message == next.Message {
			continue
		}
		if !copied {
			conditions = make([]metav1.Condition, len(old), max(len(old), len(desired)))
			copy(conditions, old)
			copied = true
		}
		next.ObservedGeneration = generation
		meta.SetStatusCondition(&conditions, next)
	}
	return conditions
}

func (c *Controller) saveRunner(ctx context.Context, p *poolapi.RunnerPool, status poolapi.RunnerPoolStatus) error {
	if equality.Semantic.DeepEqual(p.Status, status) {
		return nil
	}
	desired := *p
	desired.Status = status
	u, err := poolapi.RunnerPoolToUnstructured(&desired)
	if err != nil {
		return err
	}
	rv, err := c.updateStatus(ctx, poolapi.RunnerPoolGVR, u, p.Status.Conditions, status.Conditions)
	if err != nil {
		return err
	}
	p.Status, p.ResourceVersion = status, rv
	slog.DebugContext(ctx, "updated runner pool", "pool", p.Name, "active", status.ActiveRunners)
	return nil
}

func (c *Controller) saveBuilder(ctx context.Context, p *poolapi.BuildKitPool, status poolapi.BuildKitPoolStatus) error {
	if equality.Semantic.DeepEqual(status, p.Status) {
		return nil
	}
	desired := *p
	desired.Status = status
	u, err := poolapi.BuildKitPoolToUnstructured(&desired)
	if err != nil {
		return err
	}
	rv, err := c.updateStatus(ctx, poolapi.BuildKitPoolGVR, u, p.Status.Conditions, status.Conditions)
	if err != nil {
		return err
	}
	p.Status, p.ResourceVersion = status, rv
	return nil
}

func (c *Controller) updateStatus(ctx context.Context, gvr schema.GroupVersionResource,
	u *unstructured.Unstructured, before, after []metav1.Condition,
) (string, error) {
	resource := c.dyn.Resource(gvr).Namespace(c.id.Namespace)
	updated, err := resource.UpdateStatus(ctx, u, metav1.UpdateOptions{})
	if err != nil {
		// A conflict requires another observation, not replaying an obsolete
		// status against a new resourceVersion and possibly a new generation.
		return "", fmt.Errorf("update %s %s status: %w", u.GetKind(), u.GetName(), err)
	}
	for _, next := range after {
		// Ready already summarizes Forgejo and infrastructure failures.
		if next.Type != poolapi.ConditionReady && next.Type != poolapi.ConditionRunnerReady {
			continue
		}
		prev := meta.FindStatusCondition(before, next.Type)
		if eventType := transitionEvent(prev, next); eventType != "" {
			c.recordTransition(ctx, updated, eventType, next)
		}
	}
	return updated.GetResourceVersion(), nil
}

func transitionEvent(prev *metav1.Condition, next metav1.Condition) string {
	if prev != nil && prev.Reason == next.Reason && prev.Status == next.Status {
		return ""
	}
	// Starting a Pod, provisioning storage and a requested drain are normal
	// transitions. Do not send a warning/recovery pair for every successful job.
	normal := []string{poolapi.ReasonRunnerPending, poolapi.ReasonProvisioning, poolapi.ReasonDraining}
	if next.Status == metav1.ConditionTrue {
		if prev != nil && prev.Status != metav1.ConditionTrue && !slices.Contains(normal, prev.Reason) {
			return v1.EventTypeNormal
		}
	} else if !slices.Contains(normal, next.Reason) {
		return v1.EventTypeWarning
	}
	return ""
}

func (c *Controller) recordTransition(ctx context.Context, u *unstructured.Unstructured,
	eventType string, next metav1.Condition,
) {
	now := metav1.Now()
	event := &v1.Event{
		ObjectMeta: metav1.ObjectMeta{Name: u.GetName() + "." + string(uuid.NewUUID()), Namespace: c.id.Namespace},
		InvolvedObject: v1.ObjectReference{
			APIVersion: u.GetAPIVersion(), Kind: u.GetKind(), Namespace: c.id.Namespace,
			Name: u.GetName(), UID: u.GetUID(), ResourceVersion: u.GetResourceVersion(),
		},
		Type: eventType, Reason: next.Reason, Message: next.Type + ": " + next.Message,
		Source:         v1.EventSource{Component: "forgejo-krunner"},
		FirstTimestamp: now, LastTimestamp: now, Count: 1,
	}
	if _, err := c.client.CoreV1().Events(c.id.Namespace).Create(ctx, event, metav1.CreateOptions{}); err != nil {
		slog.WarnContext(ctx, "could not record pool event", "pool", u.GetName(), "reason", next.Reason)
	}
}
