package controller

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/pools"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/validate/content"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

// MaintenanceConfig specifies one bounded Helm hook. DesiredFile is the
// downward-API projection of the target revision, not the installed grants.
type MaintenanceConfig struct {
	Operation, Namespace, Release, DesiredFile string
	Timeout                                    time.Duration
}

type releaseSpec struct {
	managedPools
	Grants     map[string]string `json:"grants"`
	Mode       string            `json:"mode"`
	ForgejoURL string            `json:"forgejoURL"`
	Scope      string            `json:"scope"`
}

type hook struct {
	client    kubernetes.Interface
	dyn       dynamic.Interface
	id        kube.Identity
	operation string
	installed releaseSpec
	desired   releaseSpec
}

// Maintenance does not require Forgejo credentials for removal hooks. Only
// test receives jobs and registry; it never creates a runner Pod or a Secret.
func Maintenance(ctx context.Context, client kubernetes.Interface, dyn dynamic.Interface,
	jobs core.JobSource, registry core.RunnerRegistry, config MaintenanceConfig,
) error {
	if config.Timeout <= 0 || !slices.Contains([]string{"test", "pre-upgrade", "pre-delete"}, config.Operation) {
		return fmt.Errorf("invalid maintenance operation or timeout: %w", core.ErrConflict)
	}
	ctx, cancel := context.WithTimeout(ctx, config.Timeout)
	defer cancel()
	id, err := kube.LoadIdentity(ctx, client, config.Namespace, config.Release)
	if err != nil {
		return fmt.Errorf("cannot verify installation identity: %w", core.ErrConflict)
	}
	h := hook{client: client, dyn: dyn, id: id, operation: config.Operation}
	if err := h.configure(ctx, config.DesiredFile); err != nil {
		return err
	}
	cm, active, err := h.control(ctx)
	if err != nil {
		return err
	}
	if active && h.operation != "pre-delete" {
		return fmt.Errorf("installation is quiesced; finish or abort pre-delete first: %w", core.ErrConflict)
	}
	if h.operation == "test" {
		return h.test(ctx, jobs, registry)
	}
	return h.drain(ctx, cm, active)
}

func (h *hook) configure(ctx context.Context, file string) error {
	reader, err := os.Open(file)
	if err != nil {
		return fmt.Errorf("cannot read projected desired configuration: %w", core.ErrConflict)
	}
	// Annotation data is limited to 256 KiB by Kubernetes.
	data, err := io.ReadAll(io.LimitReader(reader, (256<<10)+1))
	if reader.Close() != nil || err != nil || len(data) > 256<<10 || !h.desired.decode(data, h.id.Namespace) {
		return fmt.Errorf("invalid desired release configuration: %w", core.ErrConflict)
	}
	name := h.id.Release + "-grants"
	grants, err := h.client.CoreV1().ConfigMaps(h.id.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil || grants.Name != name || grants.Namespace != h.id.Namespace ||
		!h.id.HelmOwned(grants) || grants.DeletionTimestamp != nil ||
		!h.installed.decode([]byte(grants.Data["desired.json"]), h.id.Namespace) {
		return fmt.Errorf("cannot verify installed release configuration: %w", core.ErrConflict)
	}
	old, next := &h.installed, &h.desired
	if old.Mode != next.Mode || old.ForgejoURL != next.ForgejoURL || old.Scope != next.Scope {
		return fmt.Errorf("changing provisioning mode, Forgejo URL or scope requires a drained migration: %w", core.ErrConflict)
	}
	for pool, ns := range old.Grants {
		if target, exists := next.Grants[pool]; exists && ns != target {
			return fmt.Errorf("cannot repoint namespace grant for %s: %w", pool, core.ErrConflict)
		}
	}
	if h.operation != "pre-upgrade" && (!maps.Equal(old.Grants, next.Grants) ||
		!slices.Equal(old.RunnerPools, next.RunnerPools) || !slices.Equal(old.BuildKitPools, next.BuildKitPools)) {
		return fmt.Errorf("hook does not match installed pool inventory: %w", core.ErrConflict)
	}
	return nil
}

func (s *releaseSpec) decode(data []byte, control string) bool {
	if json.Unmarshal(data, s) != nil || s.ForgejoURL == "" || s.Scope == "" ||
		s.RunnerPools == nil || s.BuildKitPools == nil || s.Grants == nil {
		return false
	}
	if s.Mode != pools.Restricted && s.Mode != pools.Dynamic || s.Mode == pools.Dynamic && len(s.Grants) != 0 {
		return false
	}
	used := make(map[string]bool, len(s.Grants))
	for pool, ns := range s.Grants {
		if !hookPoolName(pool) || len(content.IsDNS1123Label(ns)) != 0 || used[ns] ||
			ns == control || ns == "default" || strings.HasPrefix(ns, "kube-") {
			return false
		}
		used[ns] = true
	}
	for _, names := range [][]string{s.RunnerPools, s.BuildKitPools} {
		slices.Sort(names)
		for i, name := range names {
			if !hookPoolName(name) || i != 0 && names[i-1] == name {
				return false
			}
		}
	}
	for _, name := range s.RunnerPools {
		if s.Mode == pools.Restricted && s.Grants[name] == "" {
			return false
		}
	}
	return true
}

func hookPoolName(name string) bool {
	return len(name) <= 40 && len(content.IsDNS1123Label(name)) == 0
}

func (h *hook) control(ctx context.Context) (*v1.ConfigMap, bool, error) {
	cm, err := h.client.CoreV1().ConfigMaps(h.id.Namespace).Get(ctx, h.id.Release+"-maintenance", metav1.GetOptions{})
	if err != nil {
		return nil, false, fmt.Errorf("cannot read maintenance state: %w", core.ErrUnavailable)
	}
	active, err := maintenanceRequested(h.id, cm)
	return cm, active, err
}

func (h *hook) drain(ctx context.Context, cm *v1.ConfigMap, active bool) error {
	// Validate both kinds and all external dependencies before the first
	// mutation. A refused uninstall must not leave the controller quiesced.
	runners, err := h.removals(ctx, poolapi.RunnerPoolGVR, h.installed.RunnerPools, h.desired.RunnerPools)
	if err != nil {
		return err
	}
	builders, err := h.removals(ctx, poolapi.BuildKitPoolGVR, h.installed.BuildKitPools, h.desired.BuildKitPools)
	if err != nil {
		return err
	}
	if h.operation == "pre-delete" && !active {
		if err := h.id.Check(ctx, h.client); err != nil {
			return err
		}
		if cm.Data == nil {
			cm.Data = make(map[string]string, 2)
		}
		cm.Data["operation"], cm.Data["request"] = h.operation, rand.Text()
		configs := h.client.CoreV1().ConfigMaps(h.id.Namespace)
		if _, err := configs.Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
			return fmt.Errorf("cannot request installation drain: %w", core.ErrConflict)
		}
	}
	if err := h.remove(ctx, poolapi.RunnerPoolGVR, runners); err != nil {
		return err
	}
	if err := h.remove(ctx, poolapi.BuildKitPoolGVR, builders); err != nil {
		return err
	}
	if h.operation == "pre-delete" {
		return h.awaitAck(ctx, cm)
	}
	return nil
}

func (h *hook) removals(ctx context.Context, gvr schema.GroupVersionResource,
	installed, desired []string,
) ([]*unstructured.Unstructured, error) {
	client := h.dyn.Resource(gvr).Namespace(h.id.Namespace)
	opts := metav1.ListOptions{LabelSelector: kube.ReleaseLabel + "=" + h.id.ReleaseHash()}
	list, err := client.List(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("cannot list %s: %w", gvr.Resource, core.ErrUnavailable)
	}
	var remove []*unstructured.Unstructured
	seen := make(map[string]bool, len(list.Items))
	for i := range list.Items {
		p := &list.Items[i]
		name := p.GetName()
		seen[name] = true
		_, wasManaged := slices.BinarySearch(installed, name)
		_, keep := slices.BinarySearch(desired, name)
		if !wasManaged || !h.id.HelmOwned(p) {
			if err := h.protectExternal(gvr, name, keep || wasManaged); err != nil {
				return nil, err
			}
			continue
		}
		if keep && h.operation == "pre-upgrade" {
			continue
		}
		if err := h.checkTarget(ctx, p); err != nil {
			return nil, err
		}
		remove = append(remove, p)
	}
	// A missing release label is not evidence that an installed pool is gone.
	for _, name := range installed {
		if seen[name] {
			continue
		}
		if _, err := client.Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("cannot confirm %s %s ownership: %w", gvr.Resource, name, core.ErrConflict)
		}
		key := kube.PoolLabel
		if gvr == poolapi.BuildKitPoolGVR {
			key = kube.BuildKitPoolLabel
		}
		if err := runtimeEmpty(ctx, h.client, h.id, key+"="+name); err != nil {
			return nil, fmt.Errorf("cannot confirm %s %s removal: %w", gvr.Resource, name, err)
		}
	}
	return remove, nil
}

func (h *hook) protectExternal(gvr schema.GroupVersionResource, name string, collision bool) error {
	if h.operation == "pre-delete" {
		return fmt.Errorf("drain and remove external %s %s before uninstall: %w", gvr.Resource, name, core.ErrConflict)
	}
	if collision {
		return fmt.Errorf("cannot adopt or replace external %s %s: %w", gvr.Resource, name, core.ErrConflict)
	}
	if gvr == poolapi.RunnerPoolGVR && h.installed.Grants[name] != "" && h.desired.Grants[name] == "" {
		return fmt.Errorf("cannot revoke the grant of external RunnerPool %s: %w", name, core.ErrConflict)
	}
	return nil
}

func (h *hook) checkTarget(ctx context.Context, p *unstructured.Unstructured) error {
	if p.GetNamespace() != h.id.Namespace || p.GetUID() == "" || p.GetResourceVersion() == "" || !h.id.HelmOwned(p) {
		return core.ErrConflict
	}
	if !slices.Contains(p.GetFinalizers(), cleanupFinalizer) {
		if err := runtimeGone(ctx, h.client, h.id, p.GetUID()); err != nil {
			return fmt.Errorf("cannot confirm empty unfinalized pool %s: %w", p.GetName(), err)
		}
	}
	return nil
}

func (h *hook) remove(ctx context.Context, gvr schema.GroupVersionResource, targets []*unstructured.Unstructured) error {
	if len(targets) == 0 {
		return nil
	}
	client := h.dyn.Resource(gvr).Namespace(h.id.Namespace)
	for _, target := range targets {
		if err := h.id.Check(ctx, h.client); err != nil {
			return err
		}
		name := target.GetName()
		live, err := client.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil || live.GetUID() != target.GetUID() || !h.id.HelmOwned(live) {
			return fmt.Errorf("%s %s changed during drain: %w", gvr.Resource, name, core.ErrConflict)
		}
		if live.GetDeletionTimestamp() != nil {
			continue
		}
		if live.GetResourceVersion() != target.GetResourceVersion() {
			if err := h.checkTarget(ctx, live); err != nil {
				return err
			}
		}
		uid, version := live.GetUID(), live.GetResourceVersion()
		opts := metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &version}}
		if err := client.Delete(ctx, name, opts); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("cannot drain %s %s: %w", gvr.Resource, name, core.ErrConflict)
		}
	}
	for _, p := range targets {
		if err := h.awaitRemoval(ctx, client, p); err != nil {
			return fmt.Errorf("waiting for %s %s cleanup: %w", gvr.Resource, p.GetName(), err)
		}
	}
	return nil
}

func (h *hook) awaitRemoval(ctx context.Context, client dynamic.ResourceInterface, p *unstructured.Unstructured) error {
	err := wait.PollUntilContextCancel(ctx, time.Second, true, func(ctx context.Context) (bool, error) {
		live, err := client.Get(ctx, p.GetName(), metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil || live.GetUID() != p.GetUID() || !h.id.HelmOwned(live) {
			return false, core.ErrConflict
		}
		return false, nil
	})
	if err != nil {
		return err
	}
	if err := runtimeGone(ctx, h.client, h.id, p.GetUID()); err != nil {
		return err
	}
	if p.GetKind() == "RunnerPool" {
		ns, _, _ := unstructured.NestedString(p.Object, "status", "jobNamespace")
		uid, _, _ := unstructured.NestedString(p.Object, "status", "jobNamespaceUID")
		if ns != "" {
			slog.InfoContext(ctx, "Retained job namespace", "pool", p.GetName(), "namespace", ns, "uid", uid)
		}
	}
	return nil
}

func (h *hook) awaitAck(ctx context.Context, request *v1.ConfigMap) error {
	err := wait.PollUntilContextCancel(ctx, time.Second, true, func(ctx context.Context) (bool, error) {
		cm, active, err := h.control(ctx)
		if err != nil || !active || cm.UID != request.UID || cm.Data["request"] != request.Data["request"] {
			return false, core.ErrConflict
		}
		return cm.Data["ack"] == request.Data["request"], nil
	})
	if err != nil {
		return fmt.Errorf("waiting for installation cleanup acknowledgement: %w", err)
	}
	for _, gvr := range []schema.GroupVersionResource{poolapi.RunnerPoolGVR, poolapi.BuildKitPoolGVR} {
		opts := metav1.ListOptions{LabelSelector: kube.ReleaseLabel + "=" + h.id.ReleaseHash(), Limit: 1}
		list, err := h.dyn.Resource(gvr).Namespace(h.id.Namespace).List(ctx, opts)
		if err != nil || len(list.Items) != 0 || list.GetContinue() != "" {
			return fmt.Errorf("cannot confirm all %s drained: %w", gvr.Resource, core.ErrConflict)
		}
	}
	return h.id.Check(ctx, h.client)
}

func (h *hook) test(ctx context.Context, jobs core.JobSource, registry core.RunnerRegistry) error {
	uid := os.Getenv("KRUNNER_TEST_UID")
	if uid == "" || len(content.IsLabelValue(uid)) != 0 || jobs == nil || registry == nil {
		return fmt.Errorf("test requires Pod UID and Forgejo credentials: %w", core.ErrConflict)
	}
	for _, name := range h.installed.RunnerPools {
		if err := h.ready(ctx, poolapi.RunnerPoolGVR, name); err != nil {
			return err
		}
	}
	for _, name := range h.installed.BuildKitPools {
		if err := h.ready(ctx, poolapi.BuildKitPoolGVR, name); err != nil {
			return err
		}
	}
	if _, err := jobs.ListJobs(ctx); err != nil {
		return fmt.Errorf("check Forgejo queue: %w", &core.AttemptError{Err: err})
	}
	if err := h.id.Check(ctx, h.client); err != nil {
		return err
	}
	digest := sha256.Sum256([]byte(uid))
	name, marker := h.id.Registration(uid, hex.EncodeToString(digest[:12]))
	if err := testRegistration(ctx, registry, name, marker); err != nil {
		return fmt.Errorf("check Forgejo ephemeral registration: %w", &core.AttemptError{Err: err})
	}
	return nil
}

func (h *hook) ready(ctx context.Context, gvr schema.GroupVersionResource, name string) error {
	// A Deployment can stay available across a pool-only upgrade. Wait for
	// the new generation, without ever retrying the registration POST.
	var pending error
	err := wait.PollUntilContextCancel(ctx, time.Second, true, func(ctx context.Context) (bool, error) {
		err := h.checkReady(ctx, gvr, name)
		if errors.Is(err, core.ErrPending) {
			pending = err
			return false, nil
		}
		return err == nil, err
	})
	if err != nil && errors.Is(err, context.DeadlineExceeded) {
		return errors.Join(pending, err)
	}
	return err
}

func (h *hook) checkReady(ctx context.Context, gvr schema.GroupVersionResource, name string) error {
	u, err := h.dyn.Resource(gvr).Namespace(h.id.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil || !h.id.HelmOwned(u) || u.GetNamespace() != h.id.Namespace || u.GetDeletionTimestamp() != nil {
		return fmt.Errorf("cannot verify managed %s %s: %w", gvr.Resource, name, core.ErrConflict)
	}
	var paused bool
	var generation int64
	var conditions []metav1.Condition
	if gvr == poolapi.RunnerPoolGVR {
		p, err := poolapi.RunnerPoolFromUnstructured(u)
		if err != nil {
			return core.ErrConflict
		}
		paused, generation, conditions = p.Spec.Paused, p.Status.ObservedGeneration, p.Status.Conditions
	} else {
		p, err := poolapi.BuildKitPoolFromUnstructured(u)
		if err != nil {
			return core.ErrConflict
		}
		paused, generation, conditions = p.Spec.Paused, p.Status.ObservedGeneration, p.Status.Conditions
	}
	if paused {
		return nil
	}
	ready := meta.FindStatusCondition(conditions, poolapi.ConditionReady)
	if generation == 0 || generation != u.GetGeneration() || ready == nil ||
		ready.Status != metav1.ConditionTrue || ready.ObservedGeneration != generation {
		return fmt.Errorf("%s %s is not Ready at its current generation: %w", gvr.Resource, name, core.ErrPending)
	}
	return nil
}

// Never retry a POST. An unacknowledged registration is recoverable by the
// controller's two-sweep orphan path using this test Pod's exact marker.
func testRegistration(ctx context.Context, registry core.RunnerRegistry, name, marker string) (result error) {
	reg, err := registry.Register(ctx, name, marker)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
		defer cancel()
		err := registry.Unregister(cleanup, reg.ID)
		if err == nil {
			err = verifyRegistration(cleanup, registry, reg.ID, name, marker, false)
		}
		result = errors.Join(result, err)
	}()
	return verifyRegistration(ctx, registry, reg.ID, name, marker, true)
}

func verifyRegistration(ctx context.Context, registry core.RunnerRegistry, id, name, marker string, present bool) error {
	inventory, err := registry.ListRunners(ctx)
	if err != nil {
		return err
	}
	found := false
	for _, r := range inventory {
		if r.ID != id && r.Marker != marker {
			continue
		}
		if found || r.ID != id || !r.Ephemeral || r.Name != name || r.Marker != marker {
			return core.ErrConflict
		}
		found = true
	}
	if found != present {
		return core.ErrPending
	}
	return nil
}
