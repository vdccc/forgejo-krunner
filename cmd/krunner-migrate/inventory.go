package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strconv"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/pools"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
)

var poolResources = [...]schema.GroupVersionResource{poolapi.RunnerPoolGVR, poolapi.BuildKitPoolGVR}

const (
	controller = "controller"
	worker     = "worker"
	generated  = "generated"
	claim      = "claim"
	retained   = "retained"
	helm       = "helm"
	poolCR     = "pool"
)

type object struct {
	Resource  string            `json:"resource"`
	Namespace string            `json:"namespace"`
	Name      string            `json:"name"`
	UID       types.UID         `json:"uid"`
	Use       string            `json:"use"`
	Labels    map[string]string `json:"labels,omitempty"`
	Digest    string            `json:"digest,omitempty"`
	Cache     *cache            `json:"cache,omitempty"`
}

func (r object) gvr() schema.GroupVersionResource {
	g := schema.GroupVersionResource{Resource: r.Resource, Version: "v1"}
	switch r.Resource {
	case "deployments":
		g.Group = "apps"
	case "roles", "rolebindings", "clusterroles", "clusterrolebindings":
		g.Group = "rbac.authorization.k8s.io"
	case "networkpolicies":
		g.Group = "networking.k8s.io"
	case "runnerpools", "buildkitpools":
		g.Group, g.Version = poolapi.Group, poolapi.Version
	}
	return g
}

func (m *migration) resource(r object) dynamic.ResourceInterface {
	return m.dyn.Resource(r.gvr()).Namespace(r.Namespace)
}

func (p inventory) legacyHelm(u metav1.Object) bool {
	a := u.GetAnnotations()
	return u.GetLabels()[kube.OwnerLabel] == "Helm" && a["meta.helm.sh/release-name"] == p.Release &&
		a["meta.helm.sh/release-namespace"] == p.Namespace
}

func externalPool(u metav1.Object) bool {
	a := u.GetAnnotations()
	return u.GetLabels()[kube.OwnerLabel] != "Helm" && a["meta.helm.sh/release-name"] == "" &&
		a["meta.helm.sh/release-namespace"] == "" && len(u.GetOwnerReferences()) == 0
}

func (p *inventory) addPool(u *unstructured.Unstructured, labels map[string]bool) error {
	if u.GetNamespace() != p.Namespace || u.GetUID() == "" || u.GetDeletionTimestamp() != nil ||
		u.GetLabels()[kube.ReleaseLabel] != "" || len(u.GetFinalizers()) != 0 || len(u.GetOwnerReferences()) != 0 {
		return core.ErrConflict
	}
	ref := object{Namespace: p.Namespace, Name: u.GetName(), UID: u.GetUID(), Use: poolCR}
	switch u.GetKind() {
	case "RunnerPool":
		ref.Resource = "runnerpools"
		r, err := poolapi.RunnerPoolFromUnstructured(u)
		if err != nil {
			return errInput
		}
		if err := p.checkRunner(r, labels); err != nil {
			return err
		}
	case "BuildKitPool":
		ref.Resource = "buildkitpools"
		b, err := poolapi.BuildKitPoolFromUnstructured(u)
		if err != nil || b.Validate() != nil || b.Spec.CacheRetention != "Retain" {
			return fmt.Errorf("invalid builder: %w", errInput)
		}
		s := builderSpec{b.Spec.Shards, b.Spec.SlotsPerShard, b.Spec.StorageSize, b.Spec.StorageClassName}
		v := p.Previous.DefaultBuilder
		if v.Enabled && v.Name == b.Name {
			if !p.legacyHelm(u) || s != v.builderSpec {
				return fmt.Errorf("builder differs from installed Helm revision: %w", errInput)
			}
		} else if !slices.Contains(p.External.Builders, b.Name) || !externalPool(u) {
			return fmt.Errorf("unmapped external builder: %w", errInput)
		}
		p.Builders[b.Name] = s
	default:
		return errInput
	}
	p.Objects = append(p.Objects, ref)
	return nil
}

func (p *inventory) add(use, ns, resource, name string, labels map[string]string) {
	p.Objects = append(p.Objects, object{Use: use, Namespace: ns, Resource: resource, Name: name, Labels: labels})
}

func (p *inventory) legacyObjects() {
	p.add(retained, "", "namespaces", p.Namespace, nil)
	p.add(controller, p.Namespace, "deployments", controller, nil)
	p.add(helm, p.Namespace, "serviceaccounts", controller, nil)
	p.add(helm, p.Namespace, "configmaps", "runner-config", nil)
	p.add(helm, p.Namespace, "configmaps", "extra-egress", nil)
	p.add(helm, "", "clusterroles", "krunner-controller", nil)
	p.add(helm, "", "clusterrolebindings", "krunner-controller", nil)
	for _, pool := range slices.Sorted(maps.Keys(p.Runners)) {
		p.runnerObjects(pool)
	}
	for _, pool := range slices.Sorted(maps.Keys(p.Builders)) {
		for shard := range p.Builders[pool].Shards {
			name := kube.ShardName(pool, shard)
			labels := shardLabels(pool, shard)
			p.add(worker, p.Namespace, "deployments", name, labels)
			p.add(generated, p.Namespace, "services", name, labels)
			p.add(generated, p.Namespace, "networkpolicies", fmt.Sprintf("builder-%s-%d", pool, shard), labels)
			p.add(generated, p.Namespace, "secrets", name+"-server", labels)
			p.add(claim, p.Namespace, "persistentvolumeclaims", name, labels)
		}
	}
	if len(p.Builders) > 0 {
		p.add(generated, p.Namespace, "secrets", "buildkit-ca", map[string]string{
			kube.OwnerLabel: kube.OwnerValue, kube.RoleLabel: kube.RoleController,
		})
	}
}

func (p *inventory) runnerObjects(pool string) {
	ns := "krunner-jobs-" + pool
	sa := "krunner-runner-" + pool
	labels := map[string]string{kube.OwnerLabel: kube.OwnerValue, kube.PoolLabel: pool}
	job := maps.Clone(labels)
	job["pod-security.kubernetes.io/enforce"] = "restricted"
	job[kube.BuildKitPoolLabel] = p.Runners[pool].BuildKitPool
	p.add(retained, "", "namespaces", ns, job)
	p.add(generated, ns, "rolebindings", sa, labels)
	p.add(generated, ns, "roles", sa, labels)
	p.add(generated, ns, "serviceaccounts", profile.JobServiceAccount, labels)
	p.add(generated, ns, "resourcequotas", "krunner-jobs", labels)
	p.add(generated, ns, "networkpolicies", "jobs", labels)
	runner := maps.Clone(labels)
	runner[kube.RoleLabel] = kube.RoleRunner
	p.add(generated, p.Namespace, "serviceaccounts", sa, runner)
	if b := p.Runners[pool].BuildKitPool; b != "" {
		p.add(generated, ns, "secrets", profile.BuildKitClientSecret, labels)
		for i := range p.Builders[b].Shards {
			p.add(generated, ns, "networkpolicies", fmt.Sprintf("builder-%s-%d", b, i), shardLabels(b, i))
		}
	}
}

func shardLabels(pool string, shard int32) map[string]string {
	return map[string]string{
		kube.OwnerLabel: kube.OwnerValue, kube.RoleLabel: kube.RoleBuildKit,
		kube.BuildKitPoolLabel: pool, kube.ShardLabel: strconv.Itoa(int(shard)),
	}
}

func (m *migration) discover(ctx context.Context) error {
	p := &m.plan
	p.SecretNames = []string{"forgejo-token"}
	for _, secret := range p.Previous.Pull {
		p.SecretNames = append(p.SecretNames, secret.Name)
	}
	for _, name := range p.SecretNames {
		if err := m.requireSecret(ctx, p.Namespace, name); err != nil {
			return err
		}
	}
	p.legacyObjects()
	var signer string
	for i := range p.Objects {
		r := &p.Objects[i]
		if r.Use == poolCR {
			continue
		}
		u, err := m.resource(*r).Get(ctx, r.Name, metav1.GetOptions{})
		if err != nil || !p.owns(*r, u) {
			return failed("missing or conflicting legacy", *r)
		}
		r.UID = u.GetUID()
		if err := m.record(ctx, r, u); err != nil {
			return err
		}
		if r.Resource == "secrets" {
			if signer != "" && signer != r.Digest {
				return failed("inconsistent legacy BuildKit signer in", *r)
			}
			signer = r.Digest
		}
	}
	if err := m.checkTargets(ctx); err != nil {
		return err
	}
	return m.knownResources(ctx)
}

func (p inventory) owns(r object, u *unstructured.Unstructured) bool {
	if u.GetNamespace() != r.Namespace || u.GetName() != r.Name || u.GetUID() == "" ||
		u.GetResourceVersion() == "" || u.GetDeletionTimestamp() != nil || r.UID != "" && u.GetUID() != r.UID {
		return false
	}
	if r.Use == helm || r.Use == controller {
		return p.legacyHelm(u)
	}
	if r.Use == retained && r.Name == p.Namespace {
		return true
	}
	labels := u.GetLabels()
	if !externalPool(u) || labels[kube.InstallationLabel] != "" || labels[kube.PoolUIDLabel] != "" || labels[kube.ReleaseLabel] != "" {
		return false
	}
	for key, value := range r.Labels {
		if labels[key] != value {
			return false
		}
	}
	for _, key := range []string{kube.RoleLabel, kube.PoolLabel, kube.BuildKitPoolLabel, kube.ShardLabel} {
		if labels[key] != r.Labels[key] {
			return false
		}
	}
	return true
}

// Helm retains job namespaces. A rollback followed by another migration can
// reuse an empty, retained namespace of the same release, never adopt a foreign one.
func (m *migration) checkTargets(ctx context.Context) error {
	for name := range m.plan.Runners {
		ns := pools.JobNamespace(m.id, name)
		u, err := m.client.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil || !m.id.HelmOwned(u) || u.DeletionTimestamp != nil ||
			u.Labels["pod-security.kubernetes.io/enforce"] != "restricted" || u.Annotations["helm.sh/resource-policy"] != "keep" {
			return fmt.Errorf("job namespace %s is not a retained release namespace: %w", ns, core.ErrConflict)
		}
		if err := m.emptyNamespace(ctx, ns); err != nil {
			return err
		}
	}
	return nil
}

// Digest only managed content, not status, resourceVersion or the replica
// count changed by drain. Never serialize a Secret or hash its private data.
func fingerprint(u *unstructured.Unstructured) string {
	if u.GetKind() == "Secret" {
		// Pin the public signer shared by all approved leaves, not keys.
		key := "ca.crt"
		if u.GetName() == "buildkit-ca" {
			key = "tls.crt"
		}
		encoded, _, _ := unstructured.NestedString(u.Object, "data", key)
		return fmt.Sprintf("%x", sha256.Sum256([]byte(encoded)))
	}
	if u.GetKind() == "Namespace" {
		return ""
	}
	data := maps.Clone(u.Object)
	delete(data, "metadata")
	delete(data, "status")
	if u.GetKind() == "Deployment" {
		spec, _, _ := unstructured.NestedMap(data, "spec")
		delete(spec, "replicas")
		data["spec"] = spec
	}
	b, _ := json.Marshal(data)
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

// Pin every input used after inspection, including the rollback artifacts.
// The standalone handoff has just one operator-supplied JSON file.
func (o options) digest() (string, error) {
	dir, err := os.OpenRoot(o.dir)
	if err != nil {
		return "", err
	}
	defer func() { _ = dir.Close() }()
	if o.op == "handoff" {
		data, err := dir.ReadFile("handoff.json")
		return fmt.Sprintf("%x", sha256.Sum256(data)), err
	}
	sum := sha256.New()
	for _, file := range []string{"previous.tgz", "previous.json", "chart.tgz", "inventory.json", "values.json"} {
		f, err := dir.Open(file)
		if err != nil {
			return "", fmt.Errorf("read %s: %w", file, err)
		}
		hash := sha256.New()
		_, err = io.Copy(hash, f)
		_ = f.Close()
		if err != nil {
			return "", err
		}
		_, _ = fmt.Fprintf(sum, "%x  %s\n", hash.Sum(nil), file)
	}
	return fmt.Sprintf("%x", sum.Sum(nil)), nil
}
