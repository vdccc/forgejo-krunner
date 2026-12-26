package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	control "github.com/vdccc/forgejo-krunner/internal/controller"
	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/pools"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func (m *migration) execute(ctx context.Context, o options) error {
	switch o.op {
	case "drain":
		return m.drain(ctx)
	case "resume":
		return m.resume(ctx)
	case "preflight":
		if err := m.legacy(ctx, true); err != nil {
			return err
		}
		return errors.Join(m.controllerGone(ctx), m.workersGone(ctx), m.quiet(ctx))
	}
	id, err := kube.LoadIdentity(ctx, m.client, m.id.Namespace, m.id.Release)
	if err != nil {
		return fmt.Errorf("missing or conflicting release anchor: %w", core.ErrConflict)
	}
	m.id = id
	var anchor string
	err = o.read("anchor.json", &anchor)
	if o.op == "cutover" && errors.Is(err, os.ErrNotExist) {
		if err := o.save("anchor.json", id.Installation); err != nil {
			return err
		}
	} else if err != nil || anchor != id.Installation {
		return fmt.Errorf("unexpected anchor UID: %w", core.ErrConflict)
	}
	switch o.op {
	case "cutover":
		return m.cutover(ctx, transfer)
	case "rollback":
		return m.cutover(ctx, restore)
	case "activate":
		if err := m.suspended(ctx); err != nil {
			return err
		}
		if err := m.quiet(ctx); err != nil {
			return err
		}
		if err := m.claims(ctx, transfer, false); err != nil {
			return err
		}
		return m.verify(ctx)
	case "verify":
		return m.verify(ctx)
	case "redrain":
		return m.redrain(ctx)
	case "reverse":
		return m.reverse(ctx)
	default:
		return errInput
	}
}

func (m *migration) checkedPool(ctx context.Context, r object, upgraded bool) (*unstructured.Unstructured, error) {
	u, err := m.resource(r).Get(ctx, r.Name, metav1.GetOptions{})
	if err != nil || u.GetUID() != r.UID || r.UID == "" || u.GetDeletionTimestamp() != nil || u.GetResourceVersion() == "" {
		return nil, failed("changed", r)
	}
	want := ""
	if upgraded {
		want = m.id.ReleaseHash()
	}
	got := u.GetLabels()[kube.ReleaseLabel]
	external := m.plan.external(r)
	if external && (!externalPool(u) || got != "" && got != want) || !external && (!m.plan.legacyHelm(u) || got != want) {
		return nil, failed("unexpected ownership on", r)
	}
	if !m.specMatches(r, u, upgraded && got != "") {
		return nil, failed("changed spec on", r)
	}
	return u, nil
}

func (p inventory) external(r object) bool {
	if r.Resource == "runnerpools" {
		_, ok := p.External.Runners[r.Name]
		return ok
	}
	return !p.Previous.DefaultBuilder.Enabled || p.Previous.DefaultBuilder.Name != r.Name
}

func (m *migration) specMatches(r object, u *unstructured.Unstructured, upgraded bool) bool {
	if r.Resource == "runnerpools" {
		p, err := poolapi.RunnerPoolFromUnstructured(u)
		if err != nil || p.Validate() != nil {
			return false
		}
		want := m.plan.Runners[r.Name]
		if upgraded {
			want.Image = m.plan.Job
			if m.plan.external(r) {
				want.Image = m.plan.External.Runners[r.Name]
			}
		}
		return want == (oldRunner{runnerSpec{p.Spec.Label, p.Spec.MaxConcurrent, p.Spec.BuildKitPool}, p.Spec.Image})
	}
	p, err := poolapi.BuildKitPoolFromUnstructured(u)
	if err != nil || p.Validate() != nil || p.Spec.CacheRetention != "Retain" {
		return false
	}
	return m.plan.Builders[r.Name] == (builderSpec{p.Spec.Shards, p.Spec.SlotsPerShard, p.Spec.StorageSize, p.Spec.StorageClassName})
}

func (m *migration) migratePool(ctx context.Context, r object, action claimAction, write bool) error {
	u, err := m.checkedPool(ctx, r, true)
	if err != nil || !write {
		return err
	}
	if m.plan.external(r) {
		labels := u.GetLabels()
		if labels == nil {
			labels = make(map[string]string)
		}
		image := m.plan.External.Runners[r.Name]
		labels[kube.ReleaseLabel] = m.id.ReleaseHash()
		if action == restore {
			delete(labels, kube.ReleaseLabel)
			image = m.plan.Runners[r.Name].Image
		}
		u.SetLabels(labels)
		if r.Resource == "runnerpools" {
			if err := unstructured.SetNestedField(u.Object, image, "spec", "image"); err != nil {
				return failed("invalid spec on", r)
			}
		}
		u, err = m.resource(r).Update(ctx, u, metav1.UpdateOptions{})
		if err != nil {
			return failed("cannot update mapped", r)
		}
	}
	// Never carry the old, unhashed status.jobNamespace into restricted
	// bootstrap. It would conflict with the new grant even for the same CR UID.
	if r.Resource == "runnerpools" {
		delete(u.Object, "status")
		if _, err := m.resource(r).UpdateStatus(ctx, u, metav1.UpdateOptions{}); err != nil {
			return failed("cannot reset job namespace on", r)
		}
	}
	return nil
}

func (m *migration) cutover(ctx context.Context, action claimAction) error {
	if err := m.oldControllerAbsent(ctx); err != nil {
		return err
	}
	if err := m.suspended(ctx); err != nil {
		return err
	}
	if err := m.quiet(ctx); err != nil {
		return err
	}
	for _, write := range []bool{false, true} {
		if err := m.id.Check(ctx, m.client); err != nil {
			return err
		}
		for _, r := range m.plan.Objects {
			if err := m.transition(ctx, r, action, write); err != nil {
				return err
			}
		}
		if err := m.claims(ctx, action, write); err != nil {
			return err
		}
	}
	return nil
}

func (m *migration) oldControllerAbsent(ctx context.Context) error {
	_, err := m.client.AppsV1().Deployments(m.id.Namespace).Get(ctx, controller, metav1.GetOptions{})
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("cannot confirm legacy controller removal: %w", core.ErrConflict)
	}
	_, err = m.client.RbacV1().ClusterRoleBindings().Get(ctx, "krunner-controller", metav1.GetOptions{})
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("cannot confirm broad binding removal: %w", core.ErrConflict)
	}
	return nil
}

func (m *migration) transition(ctx context.Context, r object, action claimAction, write bool) error {
	switch r.Use {
	case retained:
		_, err := m.live(ctx, r, false)
		return err
	case poolCR:
		return m.migratePool(ctx, r, action, write)
	case worker, generated:
		u, err := m.live(ctx, r, true)
		if err != nil || u == nil {
			return err
		}
		if r.Use == worker && !scaledDown(u) {
			return failed("worker is not stopped", r)
		}
		if write && action == transfer {
			return m.remove(ctx, r, u)
		}
	}
	return nil
}

func (m *migration) remove(ctx context.Context, r object, u *unstructured.Unstructured) error {
	// Inventory approval cannot turn a PVC, namespace or external Secret into
	// a delete target. Derive the allowlist from the validated pool topology.
	if !m.plan.disposable(r) || u.GetUID() != r.UID || r.UID == "" || u.GetResourceVersion() == "" {
		return failed("refusing to delete", r)
	}
	version := u.GetResourceVersion()
	opts := metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &r.UID, ResourceVersion: &version}}
	if err := m.resource(r).Delete(ctx, r.Name, opts); err != nil && !apierrors.IsNotFound(err) {
		return failed("compare-and-delete failed for", r)
	}
	return nil
}

type resourceKey struct{ resource, namespace, name string }

func (p *inventory) disposable(r object) bool {
	if p.disposableNames == nil {
		expected := inventory{target: p.target, Runners: p.Runners, Builders: p.Builders}
		expected.legacyObjects()
		p.disposableNames = make(map[resourceKey]bool, len(expected.Objects))
		for _, old := range expected.Objects {
			if old.Use == worker || old.Use == generated {
				p.disposableNames[resourceKey{old.Resource, old.Namespace, old.Name}] = true
			}
		}
	}
	return p.disposableNames[resourceKey{r.Resource, r.Namespace, r.Name}]
}

func (m *migration) verify(ctx context.Context) error {
	if err := m.oldControllerAbsent(ctx); err != nil {
		return err
	}
	for _, name := range m.plan.SecretNames {
		if err := m.requireSecret(ctx, m.id.Namespace, name); err != nil {
			return err
		}
	}
	for _, r := range m.plan.Objects {
		if r.Use != poolCR {
			continue
		}
		u, err := m.checkedPool(ctx, r, true)
		if err != nil || u.GetLabels()[kube.ReleaseLabel] != m.id.ReleaseHash() {
			return failed("missing release identity on", r)
		}
	}
	for _, ref := range m.plan.Previous.Pull {
		for name := range m.plan.Runners {
			ns := pools.JobNamespace(m.id, name)
			if err := m.requireSecret(ctx, ns, ref.Name); err != nil {
				return err
			}
		}
	}
	return m.claims(ctx, checkNew, false)
}

func (m *migration) requireSecret(ctx context.Context, ns, name string) error {
	r := object{Resource: "secrets", Namespace: ns, Name: name}
	u, err := m.metadata.Resource(r.gvr()).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil || u.DeletionTimestamp != nil || u.Labels[kube.OwnerLabel] == kube.OwnerValue {
		return failed("provision external", r)
	}
	return nil
}

// A live release can only go back through normal finalizer-backed retirement,
// never by scaling away its controller or stripping finalizers.
func (m *migration) redrain(ctx context.Context) error {
	if err := untilIdle(ctx, m.quiet); err != nil {
		return err
	}
	if err := m.claims(ctx, checkNew, false); err != nil {
		return err
	}
	if err := m.checkRetirement(ctx); err != nil {
		return err
	}
	grants, err := m.client.CoreV1().ConfigMaps(m.id.Namespace).Get(ctx, m.id.Release+"-grants", metav1.GetOptions{})
	if err != nil || !m.id.HelmOwned(grants) {
		return core.ErrConflict
	}
	file, err := os.CreateTemp("", "krunner-desired-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(file.Name()) }()
	_, err = file.WriteString(grants.Data["desired.json"])
	if closeErr := file.Close(); err != nil || closeErr != nil {
		return errors.Join(err, closeErr)
	}
	cfg := control.MaintenanceConfig{Operation: "pre-delete", Namespace: m.id.Namespace,
		Release: m.id.Release, DesiredFile: file.Name(), Timeout: 10 * time.Minute}
	return control.Maintenance(ctx, m.client, m.dyn, nil, nil, cfg)
}

func (m *migration) reverse(ctx context.Context) error {
	cm, err := m.client.CoreV1().ConfigMaps(m.id.Namespace).Get(ctx, m.id.Release+"-maintenance", metav1.GetOptions{})
	if err != nil || !m.id.HelmOwned(cm) || cm.Data["operation"] != "pre-delete" ||
		cm.Data["request"] == "" || cm.Data["ack"] != cm.Data["request"] {
		return fmt.Errorf("reverse cutover requires a completed installation drain: %w", core.ErrConflict)
	}
	if err := m.quiet(ctx); err != nil {
		return err
	}
	for _, r := range m.plan.Objects {
		if r.Use != poolCR || !m.plan.external(r) {
			continue
		}
		// The old controller deletes orphan legacy namespaces and caches.
		// Restore admin-owned CRs before allowing it to start again.
		u, err := m.resource(r).Get(ctx, r.Name, metav1.GetOptions{})
		if err != nil || u.GetDeletionTimestamp() != nil || !externalPool(u) ||
			u.GetLabels()[kube.ReleaseLabel] != "" || !m.specMatches(r, u, false) {
			return failed("administrator must restore the original unlabeled external", r)
		}
	}
	if err := m.claims(ctx, restore, false); err != nil {
		return err
	}
	return m.claims(ctx, restore, true)
}

// Do not let a normal pre-delete hook act on a recreated pool that happens
// to have the same Helm metadata. A retry may see already-retired CRs.
func (m *migration) checkRetirement(ctx context.Context) error {
	for _, r := range m.plan.Objects {
		if r.Use != poolCR {
			continue
		}
		u, err := m.resource(r).Get(ctx, r.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil || u.GetUID() != r.UID || !m.specMatches(r, u, true) {
			return failed("cannot verify retirement target", r)
		}
		if !m.id.HelmOwned(u) {
			return failed("administrator must retire external pool before reverse drain", r)
		}
	}
	return nil
}
