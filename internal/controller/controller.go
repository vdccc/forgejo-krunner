package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	v1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

type Config struct {
	Namespace        string
	ForgejoURL       string
	PluginImage      string
	RunnerImage      string
	BuildKitImage    string
	ImagePullSecrets []string
	ExtraEgress      []networkingv1.NetworkPolicyEgressRule
}

type Controller struct {
	client  kubernetes.Interface
	dyn     dynamic.Interface
	forgejo *Forgejo
	config  Config
}

func New(client kubernetes.Interface, dyn dynamic.Interface, forgejo *Forgejo, config Config) *Controller {
	return &Controller{client: client, dyn: dyn, forgejo: forgejo, config: config}
}

var (
	runnerPoolGVR   = schema.GroupVersionResource{Group: Group, Version: Version, Resource: "runnerpools"}
	buildkitPoolGVR = schema.GroupVersionResource{Group: Group, Version: Version, Resource: "buildkitpools"}
)

type runnerPoolState struct {
	pool               *RunnerPool
	invalidMessage     string
	duplicateLabel     bool
	namespaceConflict  bool
	builderUnavailable bool
	ready              bool
	activeRunners      int32
	waitingJobs        int32
	runnerReason       string
	runnerMessage      string
}

func (c *Controller) ReconcileOnce(ctx context.Context) error {
	started := time.Now()
	slog.Debug("reconcile started", "namespace", c.config.Namespace)
	runnerPools, err := c.listRunnerPools(ctx)
	if err != nil {
		slog.Error("list RunnerPools failed", "error", err)
		return fmt.Errorf("list RunnerPools: %w", err)
	}
	buildkitPools, err := c.listBuildKitPools(ctx)
	if err != nil {
		slog.Error("list BuildKitPools failed", "error", err)
		return fmt.Errorf("list BuildKitPools: %w", err)
	}
	slog.Debug("listed pools", "runnerPools", len(runnerPools), "buildkitPools", len(buildkitPools))

	labelCounts := make(map[string]int)
	for _, p := range runnerPools {
		if runnerPoolValidationMessage(p) == "" {
			labelCounts[p.Spec.Label]++
		}
	}
	states := make(map[string]*runnerPoolState, len(runnerPools))
	validPools := make([]*RunnerPool, 0, len(runnerPools))
	for _, p := range runnerPools {
		st := &runnerPoolState{pool: p}
		if msg := runnerPoolValidationMessage(p); msg != "" {
			st.invalidMessage = msg
			slog.Debug("runnerpool invalid", "pool", p.Name, "message", msg)
		} else if labelCounts[p.Spec.Label] > 1 {
			st.duplicateLabel = true
			slog.Debug("runnerpool duplicate label", "pool", p.Name, "label", p.Spec.Label)
		} else {
			validPools = append(validPools, p)
		}
		states[p.Name] = st
	}

	buildkitResults, err := c.reconcileBuildKitPools(ctx, buildkitPools, validPools)
	var errs []error
	if err != nil {
		errs = append(errs, err)
	}

	namespaceConflicts, err := c.reconcileRunnerPools(ctx, validPools, buildkitResults)
	if err != nil {
		errs = append(errs, err)
	}
	for name, conflict := range namespaceConflicts {
		if st, ok := states[name]; ok && conflict {
			st.namespaceConflict = true
			slog.Warn("runnerpool job namespace conflict", "pool", name, "namespace", jobNamespace(name))
		}
	}

	jobs, jobsErr := c.forgejo.ListJobs(ctx)
	jobsOK := jobsErr == nil
	if jobsErr != nil {
		slog.Error("list Forgejo jobs failed", "error", jobsErr)
		errs = append(errs, fmt.Errorf("list Forgejo jobs: %w", jobsErr))
	} else {
		slog.Debug("listed Forgejo jobs", "count", len(jobs))
	}

	dispatchable := make(map[string]bool)
	for _, p := range validPools {
		st := states[p.Name]
		if st.namespaceConflict {
			continue
		}
		if p.Spec.BuildKitPool != "" {
			br, ok := buildkitResults[p.Spec.BuildKitPool]
			if !ok || !br.Valid || br.ReadyShards < 1 {
				st.builderUnavailable = true
				slog.Debug("runnerpool not dispatchable: buildkit unavailable",
					"pool", p.Name, "buildkitPool", p.Spec.BuildKitPool,
					"resultPresent", ok, "valid", br.Valid, "readyShards", br.ReadyShards)
				continue
			}
		}
		st.ready = true
		dispatchable[p.Name] = true
		slog.Debug("runnerpool dispatchable", "pool", p.Name)
	}

	buildkitPoolMap := make(map[string]*BuildKitPool, len(buildkitPools))
	for _, p := range buildkitPools {
		buildkitPoolMap[p.Name] = p
	}
	activeCounts, waitingCounts, runnerIssues, err := c.reconcileRunners(ctx, validPools, dispatchable, buildkitPoolMap, buildkitResults, jobs, jobsOK)
	if err != nil {
		errs = append(errs, err)
	}

	if err := c.cleanupRemovedPools(ctx, runnerPools); err != nil {
		errs = append(errs, err)
	}

	for _, p := range runnerPools {
		st := states[p.Name]
		st.activeRunners = activeCounts[p.Name]
		st.waitingJobs = waitingCounts[p.Name]
		if issue, ok := runnerIssues[p.Name]; ok {
			st.runnerReason = issue.reason
			st.runnerMessage = issue.message
		}
		if err := c.updateRunnerPoolStatus(ctx, p, st); err != nil {
			errs = append(errs, fmt.Errorf("update RunnerPool %s status: %w", p.Name, err))
		}
	}
	for _, p := range buildkitPools {
		if err := c.updateBuildKitPoolStatus(ctx, p, buildkitResults[p.Name]); err != nil {
			errs = append(errs, fmt.Errorf("update BuildKitPool %s status: %w", p.Name, err))
		}
	}
	joined := errors.Join(errs...)
	slog.Debug("reconcile finished", "duration", time.Since(started), "errors", len(errs), "error", joined)
	return joined
}

func (c *Controller) listRunnerPools(ctx context.Context) ([]*RunnerPool, error) {
	list, err := c.dyn.Resource(runnerPoolGVR).Namespace(c.config.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]*RunnerPool, 0, len(list.Items))
	for i := range list.Items {
		p, err := RunnerPoolFromUnstructured(&list.Items[i])
		if err != nil {
			return nil, fmt.Errorf("convert RunnerPool %s: %w", list.Items[i].GetName(), err)
		}
		if p.Namespace == "" {
			p.Namespace = c.config.Namespace
		}
		out = append(out, p)
	}
	return out, nil
}

func (c *Controller) listBuildKitPools(ctx context.Context) ([]*BuildKitPool, error) {
	list, err := c.dyn.Resource(buildkitPoolGVR).Namespace(c.config.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]*BuildKitPool, 0, len(list.Items))
	for i := range list.Items {
		p, err := BuildKitPoolFromUnstructured(&list.Items[i])
		if err != nil {
			return nil, fmt.Errorf("convert BuildKitPool %s: %w", list.Items[i].GetName(), err)
		}
		if p.Namespace == "" {
			p.Namespace = c.config.Namespace
		}
		out = append(out, p)
	}
	return out, nil
}

func (c *Controller) updateRunnerPoolStatus(ctx context.Context, p *RunnerPool, st *runnerPoolState) error {
	pool := *p
	pool.Status = p.Status
	pool.Status.Conditions = append([]metav1.Condition(nil), p.Status.Conditions...)
	pool.Status.ObservedGeneration = p.Generation
	pool.Status.ActiveRunners = st.activeRunners
	pool.Status.WaitingJobs = st.waitingJobs
	if validDNSLabel(p.Name) {
		pool.Status.JobNamespace = jobNamespace(p.Name)
	} else {
		pool.Status.JobNamespace = ""
	}
	cond := metav1.Condition{Type: ConditionReady, ObservedGeneration: p.Generation}
	switch {
	case st.invalidMessage != "":
		cond.Status = metav1.ConditionFalse
		cond.Reason = ReasonInvalidSpec
		cond.Message = st.invalidMessage
	case st.duplicateLabel:
		cond.Status = metav1.ConditionFalse
		cond.Reason = ReasonDuplicateLabel
		cond.Message = fmt.Sprintf("runs-on label %s is used by another RunnerPool", p.Spec.Label)
	case st.namespaceConflict:
		cond.Status = metav1.ConditionFalse
		cond.Reason = ReasonNamespaceConflict
		cond.Message = fmt.Sprintf("namespace %s is not managed by %s", jobNamespace(p.Name), OwnerValue)
	case st.builderUnavailable:
		cond.Status = metav1.ConditionFalse
		cond.Reason = ReasonBuilderUnavailable
		cond.Message = fmt.Sprintf("buildkit pool %s is not ready", p.Spec.BuildKitPool)
	default:
		cond.Status = metav1.ConditionTrue
		cond.Reason = ReasonReconciled
		cond.Message = "RunnerPool reconciled"
	}
	if changed := meta.SetStatusCondition(&pool.Status.Conditions, cond); changed {
		slog.Info("runnerpool condition changed", "pool", p.Name, "type", cond.Type, "status", cond.Status, "reason", cond.Reason, "message", cond.Message)
	} else {
		slog.Debug("runnerpool condition unchanged", "pool", p.Name, "type", cond.Type, "status", cond.Status, "reason", cond.Reason)
	}
	runnerCond := metav1.Condition{
		Type:               ConditionRunnerReady,
		ObservedGeneration: p.Generation,
		Status:             metav1.ConditionTrue,
		Reason:             ReasonReconciled,
		Message:            "no runner Pod failures",
	}
	if st.runnerReason != "" {
		runnerCond.Status = metav1.ConditionFalse
		runnerCond.Reason = st.runnerReason
		runnerCond.Message = st.runnerMessage
	}
	if changed := meta.SetStatusCondition(&pool.Status.Conditions, runnerCond); changed {
		slog.Info("runnerpool condition changed", "pool", p.Name, "type", runnerCond.Type, "status", runnerCond.Status, "reason", runnerCond.Reason, "message", runnerCond.Message)
	} else {
		slog.Debug("runnerpool condition unchanged", "pool", p.Name, "type", runnerCond.Type, "status", runnerCond.Status, "reason", runnerCond.Reason)
	}
	slog.Debug("runnerpool status", "pool", p.Name, "activeRunners", st.activeRunners, "waitingJobs", st.waitingJobs, "observedGeneration", p.Generation)
	return c.updateStatus(ctx, runnerPoolGVR, "RunnerPool", &pool)
}

func (c *Controller) updateBuildKitPoolStatus(ctx context.Context, p *BuildKitPool, br buildkitResult) error {
	pool := *p
	pool.Status = p.Status
	pool.Status.Conditions = append([]metav1.Condition(nil), p.Status.Conditions...)
	pool.Status.ObservedGeneration = p.Generation
	pool.Status.Shards = p.Spec.Shards
	pool.Status.ReadyShards = br.ReadyShards
	cond := metav1.Condition{Type: ConditionReady, ObservedGeneration: p.Generation}
	switch {
	case !br.Valid:
		cond.Status = metav1.ConditionFalse
		cond.Reason = ReasonInvalidSpec
		cond.Message = br.Message
	case br.Reason != "":
		cond.Status = metav1.ConditionFalse
		cond.Reason = br.Reason
		cond.Message = br.Message
	case p.Spec.Shards > 0 && br.ReadyShards >= p.Spec.Shards:
		cond.Status = metav1.ConditionTrue
		cond.Reason = ReasonReconciled
		cond.Message = "all shards ready"
	default:
		cond.Status = metav1.ConditionFalse
		cond.Reason = ReasonProvisioning
		cond.Message = fmt.Sprintf("%d/%d shards ready", br.ReadyShards, p.Spec.Shards)
	}
	if changed := meta.SetStatusCondition(&pool.Status.Conditions, cond); changed {
		slog.Info("buildkitpool condition changed", "pool", p.Name, "type", cond.Type, "status", cond.Status, "reason", cond.Reason, "message", cond.Message)
	} else {
		slog.Debug("buildkitpool condition unchanged", "pool", p.Name, "type", cond.Type, "status", cond.Status, "reason", cond.Reason)
	}
	slog.Debug("buildkitpool status", "pool", p.Name, "shards", p.Spec.Shards, "readyShards", br.ReadyShards, "observedGeneration", p.Generation)
	return c.updateStatus(ctx, buildkitPoolGVR, "BuildKitPool", &pool)
}

func (c *Controller) updateStatus(ctx context.Context, gvr schema.GroupVersionResource, kind string, obj any) error {
	u, err := toStatusUnstructured(kind, c.config.Namespace, obj)
	if err != nil {
		return err
	}
	_, err = c.dyn.Resource(gvr).Namespace(c.config.Namespace).UpdateStatus(ctx, u, metav1.UpdateOptions{})
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		slog.Debug("status update skipped", "kind", kind, "namespace", c.config.Namespace, "reason", apierrors.ReasonForError(err))
		return nil
	}
	if err != nil {
		slog.Error("status update failed", "kind", kind, "namespace", c.config.Namespace, "error", err)
	}
	return err
}

func toStatusUnstructured(kind, namespace string, obj any) (*unstructured.Unstructured, error) {
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return nil, err
	}
	u := &unstructured.Unstructured{Object: m}
	u.SetAPIVersion(Group + "/" + Version)
	u.SetKind(kind)
	if u.GetNamespace() == "" {
		u.SetNamespace(namespace)
	}
	return u, nil
}

func runnerPoolValidationMessage(p *RunnerPool) string {
	if !validDNSLabel(p.Name) {
		return "metadata.name must be a lowercase DNS label of at most 40 characters"
	}
	switch {
	case !validRunnerLabel(p.Spec.Label):
		return "label must match ^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$"
	case !validImageDigest(p.Spec.Image):
		return "image must be pinned by @sha256 digest"
	case p.Spec.MaxConcurrent < 1 || p.Spec.MaxConcurrent > 64:
		return "maxConcurrent must be between 1 and 64"
	}
	return ""
}

func jobNamespace(poolName string) string {
	return JobNamespacePrefix + poolName
}

func runnerServiceAccount(poolName string) string {
	return RunnerServiceAccountPrefix + poolName
}

func buildkitShardName(buildkitPool string, index int32) string {
	return fmt.Sprintf("buildkit-%s-%d", buildkitPool, index)
}

func buildkitShardID(buildkitPool string, index int32) string {
	return fmt.Sprintf("%s-%d", buildkitPool, index)
}

func shardLabels(buildkitPool string, index int32) map[string]string {
	return map[string]string{
		OwnerLabel:        OwnerValue,
		RoleLabel:         RoleBuildKit,
		BuildKitPoolLabel: buildkitPool,
		ShardLabel:        fmt.Sprintf("%d", index),
	}
}

func podReady(p *v1.Pod) bool {
	if p.Status.Phase != v1.PodRunning {
		return false
	}
	for _, cond := range p.Status.Conditions {
		if cond.Type == v1.PodReady && cond.Status == v1.ConditionTrue {
			return true
		}
	}
	return false
}

func builderEgressPolicy(controllerNamespace, poolNamespace, buildkitPool string, index int32) *networkingv1.NetworkPolicy {
	port := intstr.FromInt32(1234)
	proto := v1.ProtocolTCP
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("builder-%s-%d", buildkitPool, index),
			Namespace: poolNamespace,
			Labels:    shardLabels(buildkitPool, index),
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{
				BuilderLabel: buildkitShardID(buildkitPool, index),
			}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
			Egress: []networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
						"kubernetes.io/metadata.name": controllerNamespace,
					}},
					PodSelector: &metav1.LabelSelector{MatchLabels: shardLabels(buildkitPool, index)},
				}},
				Ports: []networkingv1.NetworkPolicyPort{{Port: &port, Protocol: &proto}},
			}},
		},
	}
}
