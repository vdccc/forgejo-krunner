package operator

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/operator/buildkit"
	"github.com/vdccc/forgejo-krunner/internal/operator/workload"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	netv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
)

const fieldManager = "forgejo-krunner-operator"

func (s *state) check(o client.Object) error {
	if o.GetLabels()[workload.OwnerLabel] != string(s.runner.UID) {
		return blocked("OwnershipConflict", "Refusing to modify an object owned by another runner")
	}
	return nil
}

func (s *state) ownedMeta(ns, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: ns, Labels: workload.Labels(s.runner.UID)}
}

func (s *state) namespace(ns *corev1.Namespace, record *types.UID) error {
	var current corev1.Namespace
	err := s.reader.Get(s.ctx, client.ObjectKeyFromObject(ns), &current)
	if apierrors.IsNotFound(err) {
		// An externally removed namespace can be recreated, never adopted by name.
		if err = s.Create(s.ctx, ns, client.FieldOwner(fieldManager)); err != nil {
			return err
		}
		current = *ns
	} else if err != nil {
		return err
	} else {
		if err = s.check(&current); err != nil {
			return err
		}
		if *record != "" && current.UID != *record {
			return blocked("NamespaceReplaced", "The generated namespace UID has changed")
		}
		if current.DeletionTimestamp != nil {
			return wait("Terminating", "Waiting for namespace removal")
		}
		if !mapsContained(ns.Labels, current.Labels) {
			old := current.DeepCopy()
			maps.Copy(current.Labels, ns.Labels)
			if err = s.Patch(s.ctx, &current, client.MergeFromWithOptions(old, client.MergeFromWithOptimisticLock{})); err != nil {
				return err
			}
		}
	}
	if current.UID == "" {
		return wait("CreatingNamespace", "Waiting for namespace identity")
	}
	if *record != current.UID {
		*record = current.UID
		// Commit the namespace identity before writing any children.
		return s.Status().Update(s.ctx, s.runner)
	}
	return nil
}

// A successful namespace Create can be followed by a crash before its UID
// checkpoint. No children have been written yet. Only recover our exact
// generated name and owner label, never a user-supplied namespace or UID.
func (s *state) recoverNamespace(name string, uid *types.UID) error {
	if *uid != "" {
		return nil
	}
	var ns corev1.Namespace
	if err := s.reader.Get(s.ctx, client.ObjectKey{Name: name}, &ns); err != nil {
		return client.IgnoreNotFound(err)
	}
	if ns.UID == "" || s.check(&ns) != nil {
		return nil
	}
	*uid = ns.UID
	return s.Status().Update(s.ctx, s.runner)
}

func mapsContained(wanted, have map[string]string) bool {
	for k, v := range wanted {
		if have[k] != v {
			return false
		}
	}
	return true
}

func (s *state) applyAll(objs []client.Object) error {
	for _, obj := range objs {
		if err := s.apply(obj); err != nil {
			if _, cache := obj.(*corev1.PersistentVolumeClaim); cache && (apierrors.IsInvalid(err) || apierrors.IsForbidden(err)) {
				return &pending{"CacheConfigurationRejected", "Keep the PVC; restore its storage class and a valid size. Check storage permissions, quota, CSI and PVC events; retrying", time.Minute}
			}
			return err
		}
	}
	return nil
}

// Create explicitly to prevent field adoption. On update use resourceVersion
// so an observed object replaced between GET and PATCH cannot be overwritten.
func emptyObject(o client.Object) client.Object {
	blank := reflect.New(reflect.TypeOf(o).Elem()).Interface().(client.Object)
	blank.GetObjectKind().SetGroupVersionKind(o.GetObjectKind().GroupVersionKind())
	return blank
}

func (s *state) apply(obj client.Object) error {
	if err := s.check(obj); err != nil {
		return err
	}
	existing := emptyObject(obj)
	err := s.reader.Get(s.ctx, client.ObjectKeyFromObject(obj), existing)
	if apierrors.IsNotFound(err) {
		return s.Create(s.ctx, obj, client.FieldOwner(fieldManager))
	}
	if err != nil {
		return err
	}
	if err = s.check(existing); err != nil {
		return err
	}
	if existing.GetDeletionTimestamp() != nil {
		return wait("Terminating", "Waiting for a dependent to disappear")
	}
	if secret, ok := obj.(*corev1.Secret); ok {
		current := existing.(*corev1.Secret)
		if current.Type == secret.Type && equality.Semantic.DeepEqual(current.Data, secret.Data) {
			return nil
		}
		current.Type = secret.Type
		current.Data = secret.Data
		return s.Update(s.ctx, current, client.FieldOwner(fieldManager))
	}
	// Preserve apiserver defaults, including allocated Service IPs and bound PVC
	// fields. Apply is a no-op on identical desired state. Avoid sending status.
	gvk, err := apiutil.GVKForObject(obj, s.Scheme())
	if err != nil {
		return err
	}
	obj.GetObjectKind().SetGroupVersionKind(gvk)
	obj.SetResourceVersion(existing.GetResourceVersion())
	raw, err := json.Marshal(obj)
	if err != nil {
		return err
	}
	var patch map[string]json.RawMessage
	if err = json.Unmarshal(raw, &patch); err != nil {
		return err
	}
	delete(patch, "status")
	raw, err = json.Marshal(patch)
	if err != nil {
		return err
	}
	return s.Patch(s.ctx, obj, client.RawPatch(types.ApplyPatchType, raw), client.FieldOwner(fieldManager), client.ForceOwnership)
}

func (s *state) remove(obj client.Object) error {
	key := client.ObjectKeyFromObject(obj)
	obj = emptyObject(obj)
	err := s.reader.Get(s.ctx, key, obj)
	if err != nil {
		return client.IgnoreNotFound(err)
	}
	if err = s.check(obj); err != nil {
		return err
	}
	uid := obj.GetUID()
	if uid == "" {
		return blocked("MissingUID", "Refusing to delete an object without a UID")
	}
	return client.IgnoreNotFound(s.Delete(s.ctx, obj, client.Preconditions{UID: &uid}))
}

func (s *state) deleteNamespace(name string, uid types.UID) error {
	var ns corev1.Namespace
	err := s.reader.Get(s.ctx, client.ObjectKey{Name: name}, &ns)
	if err != nil {
		return client.IgnoreNotFound(err)
	}
	if err = s.check(&ns); err != nil {
		return err
	}
	if uid == "" || ns.UID != uid {
		return blocked("NamespaceReplaced", "Namespace UID is not the recorded UID; refusing deletion")
	}
	if ns.DeletionTimestamp == nil {
		if err = s.Delete(s.ctx, &ns, client.Preconditions{UID: &uid}); err != nil {
			return client.IgnoreNotFound(err)
		}
	}
	return wait("DeletingNamespace", "Waiting for the managed namespace to be removed")
}

func (s *state) pullCredentials() error {
	for _, dest := range []struct {
		ns, name string
		ref      *string
	}{
		{s.config.Names.Jobs, "krunner-pull", &s.config.JobPullSecret},
		{s.runner.Namespace, s.config.Names.Runner + "-pull", &s.config.RunnerPullSecret},
	} {
		out := &corev1.Secret{ObjectMeta: s.ownedMeta(dest.ns, dest.name)}
		if s.grant.JobPullSecret == "" {
			if err := s.remove(out); err != nil {
				return err
			}
			continue
		}
		var auth corev1.Secret
		if err := s.reader.Get(s.ctx, client.ObjectKey{Namespace: s.CredentialNamespace, Name: s.grant.JobPullSecret}, &auth); err != nil {
			if apierrors.IsNotFound(err) {
				return blocked("InvalidPullSecret", "Restore the Docker registry Secret in the operator credential namespace")
			}
			return err
		}
		if auth.Type != corev1.SecretTypeDockerConfigJson || !json.Valid(auth.Data[corev1.DockerConfigJsonKey]) {
			return blocked("InvalidPullSecret", "Expected a Docker registry pull Secret")
		}
		out.Type = auth.Type
		out.Data = map[string][]byte{corev1.DockerConfigJsonKey: auth.Data[corev1.DockerConfigJsonKey]}
		if err := s.apply(out); err != nil {
			return err
		}
		*dest.ref = dest.name
	}
	return nil
}

func (s *state) syncBuilder() error {
	cfg := s.builder
	f := s.runner
	checkpoint := f.Status.BuildKit == nil || f.Status.BuilderNamespace == ""
	f.Status.BuildKit = f.Spec.BuildKit.DeepCopy()
	if checkpoint {
		// Checkpoint even when re-enabling a previously retained builder.
		f.Status.BuilderNamespace = cfg.Namespace
		if err := s.Status().Update(s.ctx, f); err != nil {
			return err
		}
	}
	if err := s.namespace(buildkit.Namespace(cfg), &f.Status.BuilderNamespaceUID); err != nil {
		return err
	}
	// Do not let cert-manager overwrite an unrelated Secret on name collision.
	for _, name := range []string{buildkit.ClientSourceName(cfg), buildkit.ServerSourceName(cfg), buildkit.CASecretName(cfg)} {
		obj := secretMeta(cfg.PKINamespace, name)
		if err := s.reader.Get(s.ctx, client.ObjectKeyFromObject(obj), obj); err == nil {
			if err = s.check(obj); err != nil {
				return err
			}
		} else if !apierrors.IsNotFound(err) {
			return err
		}
	}
	if err := s.applyAll(buildkit.PKI(cfg)); err != nil {
		return err
	}
	if err := s.applyAll(buildkit.Infrastructure(cfg)); err != nil {
		return err
	}
	var cli, server corev1.Secret
	for k, src := range map[string]*corev1.Secret{buildkit.ClientSourceName(cfg): &cli, buildkit.ServerSourceName(cfg): &server} {
		if err := s.reader.Get(s.ctx, client.ObjectKey{Namespace: cfg.PKINamespace, Name: k}, src); err != nil {
			if apierrors.IsNotFound(err) {
				return wait("IssuingCertificates", "Waiting for cert-manager to issue leaves")
			}
			return err
		}
	}
	if err := buildkit.ValidatePair(cfg, &cli, &server); err != nil {
		return wait("InvalidCertificates", "Waiting for valid BuildKit leaves with the same CA")
	}
	clientSecret, err := buildkit.CopySecret(cfg, &cli, false)
	if err != nil {
		return err
	}
	serverSecret, err := buildkit.CopySecret(cfg, &server, true)
	if err != nil {
		return err
	}
	// Only changing server material (including CA) needs to stop a builder.
	// A client-only reissue leaves running workflows and buildkitd untouched.
	// Fingerprint the desired pod spec, not the live one: the apiserver
	// defaults fields (notably probe intervals) that would force endless drains.
	dep := buildkit.Deployment(cfg, "", 1)
	template, err := json.Marshal(dep.Spec.Template.Spec)
	if err != nil {
		return err
	}
	revision := fmt.Sprintf("%x", sha256.Sum256(slices.Concat(server.Data["ca.crt"], server.Data["tls.crt"], template)))
	dep.Spec.Template.Annotations["krunner.vdccc.github.io/revision"] = revision
	var running appsv1.Deployment
	if err = s.reader.Get(s.ctx, client.ObjectKeyFromObject(dep), &running); err == nil {
		if err = s.check(&running); err != nil {
			return err
		}
		if running.Spec.Template.Annotations["krunner.vdccc.github.io/revision"] != revision || len(running.Spec.Template.Spec.Containers) != 1 || running.Spec.Template.Spec.Containers[0].Image != dep.Spec.Template.Spec.Containers[0].Image {
			if err = s.drain(); err != nil {
				return err
			}
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	if err = s.applyAll([]client.Object{serverSecret, clientSecret, dep}); err != nil {
		return err
	}
	// Read the claim after creating its consumer: WaitForFirstConsumer
	// storage classes cannot bind until the builder can be scheduled.
	rollout := s.available(dep)
	var p *pending
	if rollout != nil && (!errors.As(rollout, &p) || p.reason != "RollingOut") {
		return rollout
	}
	var claim corev1.PersistentVolumeClaim
	if err := s.reader.Get(s.ctx, client.ObjectKey{Namespace: cfg.Namespace, Name: "buildkit"}, &claim); err != nil {
		return err
	}
	if err := s.check(&claim); err != nil {
		return err
	}
	switch claim.Status.Phase {
	case corev1.ClaimLost:
		return blocked("CacheVolumeLost", "BuildKit PVC lost its volume; preserve the claim and check the PV and CSI recovery")
	case corev1.ClaimBound:
		if claim.DeletionTimestamp == nil {
			break
		}
		fallthrough
	default:
		return wait("CachePending", "Waiting for BuildKit PVC binding; check the claim, builder Pod scheduling and storage provisioner")
	}
	if rollout != nil {
		return rollout
	}
	f.Status.BuildKitEndpoint = "tcp://" + buildkit.ServiceName(cfg) + "." + cfg.Namespace + ".svc:1234"
	return nil
}

// A namespace may have been replaced between reconciliation and revocation.
// Never modify a replacement, even if somebody copied its labels.
func (s *state) recordedNamespace(name string, uid types.UID) (bool, error) {
	if uid == "" {
		return false, nil
	}
	var ns corev1.Namespace
	if err := s.reader.Get(s.ctx, client.ObjectKey{Name: name}, &ns); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if err := s.check(&ns); err != nil {
		return false, err
	}
	if ns.UID != uid {
		return false, blocked("NamespaceReplaced", "Cannot modify a replaced namespace")
	}
	// A terminating namespace is already being cleaned up. Do not try to
	// recreate a deny policy after namespace teardown has removed it.
	return ns.DeletionTimestamp == nil, nil
}

// Stop the daemon before withdrawing the plugin's access. Preserve the
// existing UUID claim while paused so another CR cannot start this identity.
func (s *state) pause() error {
	if err := s.drain(); err != nil {
		return err
	}
	if err := s.revokeJobs(); err != nil {
		return err
	}
	if s.runner.Spec.BuildKit == nil {
		return s.removeBuilder()
	}
	st := &s.runner.Status
	if st.BuildKit != nil && st.BuilderNamespaceUID != "" {
		if !s.EnableBuildKit {
			return blocked("CleanupBlocked", "Restore BuildKit permissions to quarantine this builder")
		}
		if err := s.quarantine(s.builder, false); err != nil {
			return err
		}
		st.BuildKitEndpoint = ""
		s.condition("BuildKitReady", false, "Stopped", "Builder stopped, cache preserved")
	}
	return nil
}

func (s *state) revokeJobs() error {
	st := &s.runner.Status
	ns := s.config.Names.Jobs
	ok, err := s.recordedNamespace(ns, st.JobNamespaceUID)
	if err != nil {
		return err
	}
	if ok {
		if err = s.remove(&rbacv1.RoleBinding{ObjectMeta: s.ownedMeta(ns, "job-manager")}); err != nil {
			return err
		}
		if err = s.denyNetwork(&netv1.NetworkPolicy{ObjectMeta: s.ownedMeta(ns, "jobs")}); err != nil {
			return err
		}
		if err = s.remove(secretMeta(ns, "krunner-pull")); err != nil {
			return err
		}
		if st.BuildKit != nil && s.EnableBuildKit {
			if err = s.remove(secretMeta(ns, buildkit.ClientDestinationName(s.builder))); err != nil {
				return err
			}
		}
	}
	return s.remove(secretMeta(s.runner.Namespace, s.config.Names.Runner+"-pull"))
}

func (s *state) denyNetwork(v *netv1.NetworkPolicy) error {
	v.Spec = netv1.NetworkPolicySpec{PolicyTypes: []netv1.PolicyType{netv1.PolicyTypeIngress, netv1.PolicyTypeEgress}}
	var current netv1.NetworkPolicy
	err := s.reader.Get(s.ctx, client.ObjectKeyFromObject(v), &current)
	if apierrors.IsNotFound(err) {
		return s.Create(s.ctx, v, client.FieldOwner(fieldManager))
	}
	if err != nil {
		return err
	}
	if err = s.check(&current); err != nil {
		return err
	}
	if !equality.Semantic.DeepEqual(current.Spec, v.Spec) {
		current.Spec = v.Spec
		return s.Update(s.ctx, &current, client.FieldOwner(fieldManager))
	}
	return nil
}

// Deny all traffic before scaling a revoked builder down, or removing it
// entirely during retained-cache cleanup. A deleted deployment can still
// have terminating pods while finalization runs.
func (s *state) quarantine(cfg buildkit.Config, remove bool) error {
	if ok, err := s.recordedNamespace(cfg.Namespace, s.runner.Status.BuilderNamespaceUID); err != nil || !ok {
		return err
	}
	m := s.ownedMeta(cfg.Namespace, buildkit.ServiceName(cfg))
	if err := s.denyNetwork(&netv1.NetworkPolicy{ObjectMeta: m}); err != nil {
		return err
	}
	dep := &appsv1.Deployment{ObjectMeta: m}
	if !remove {
		return s.stopDeployment(client.ObjectKeyFromObject(dep))
	}
	if err := s.remove(&corev1.Service{ObjectMeta: m}); err != nil {
		return err
	}
	if err := s.remove(dep); err != nil {
		return err
	}
	return s.remove(secretMeta(cfg.Namespace, buildkit.ServerDestinationName(cfg)))
}

func (s *state) removeBuilder() error {
	cfg := s.builder
	st := &s.runner.Status
	if st.BuildKit == nil {
		return nil
	}
	if err := s.recoverNamespace(cfg.Namespace, &st.BuilderNamespaceUID); err != nil {
		return err
	}
	if st.BuilderNamespaceUID == "" {
		st.BuilderNamespace = ""
		st.BuildKit = nil
		return nil
	}
	if !s.EnableBuildKit {
		return blocked("CleanupBlocked", "Restore operator BuildKit permissions to clean up managed certificates")
	}
	retain := st.BuildKit.RetainCache
	if retain {
		if err := s.quarantine(cfg, true); err != nil {
			return err
		}
	} else if err := s.deleteNamespace(cfg.Namespace, st.BuilderNamespaceUID); err != nil {
		return err
	}
	objs := buildkit.PKI(cfg)
	slices.Reverse(objs)
	for _, obj := range objs {
		if err := s.remove(obj); err != nil {
			return err
		}
	}
	for _, name := range []string{buildkit.ServerSourceName(cfg), buildkit.ClientSourceName(cfg), buildkit.CASecretName(cfg)} {
		if err := s.remove(secretMeta(cfg.PKINamespace, name)); err != nil {
			return err
		}
	}
	st.BuildKit = nil
	st.BuildKitEndpoint = ""
	meta.RemoveStatusCondition(&st.Conditions, "BuildKitReady")
	if !retain {
		st.BuilderNamespace = ""
		st.BuilderNamespaceUID = ""
	}
	return nil
}

func secretMeta(ns, name string) *metav1.PartialObjectMetadata {
	obj := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}
	obj.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	return obj
}

func (s *state) releaseClaim(name string) error {
	var claim corev1.ConfigMap
	if err := s.reader.Get(s.ctx, client.ObjectKey{Namespace: s.CredentialNamespace, Name: name}, &claim); err != nil {
		return client.IgnoreNotFound(err)
	}
	// The losing CR never acquired this claim and must still be deletable.
	if s.check(&claim) != nil {
		return nil
	}
	return s.remove(&claim)
}

func (s *state) cleanup() error {
	if err := s.drain(); err != nil {
		return err
	}
	st := &s.runner.Status
	if err := s.recoverNamespace(s.config.Names.Jobs, &st.JobNamespaceUID); err != nil {
		return err
	}
	if err := s.revokeJobs(); err != nil {
		return err
	}
	for _, o := range workload.RunnerResources(s.config) {
		if err := s.remove(o); err != nil {
			return err
		}
	}
	if err := s.remove(&corev1.ConfigMap{ObjectMeta: s.ownedMeta(s.runner.Namespace, s.config.Names.Runner+"-ca")}); err != nil {
		return err
	}
	reg := st.Registration
	if reg != nil && reg.Attempt != "" {
		if err := s.remove(secretMeta(s.runner.Namespace, reg.CredentialSecretName)); err != nil {
			return err
		}
	}
	if err := s.removeBuilder(); err != nil {
		return err
	}
	if st.JobNamespaceUID != "" {
		if err := s.deleteNamespace(s.config.Names.Jobs, st.JobNamespaceUID); err != nil {
			return err
		}
	}
	// The status journal, not the runner token, records ownership. Keep it
	// and the finalizer while the remote service is unreachable.
	if reg == nil {
		return nil
	}
	if reg.Attempt != "" {
		if err := s.retire(reg, false); err != nil {
			var p *pending
			if errors.As(err, &p) && p.reason == "CleanupBlocked" {
				return err
			}
			return &pending{"CleanupBlocked", "Local resources cleaned up. Restore the original API credential and CA; check Forgejo connectivity, repository ownership and Actions access. Retrying", time.Minute}
		}
	} else if reg.ClaimName != "" {
		return s.releaseClaim(reg.ClaimName)
	}
	return nil
}
