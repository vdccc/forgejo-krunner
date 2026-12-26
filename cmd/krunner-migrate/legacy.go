package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"slices"
	"strings"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func (m *migration) record(ctx context.Context, r *object, u *unstructured.Unstructured) error {
	p := &m.plan
	switch r.Resource {
	case "deployments":
		var d appsv1.Deployment
		if runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &d) != nil || !p.legacyDeployment(*r, &d) {
			return failed("unexpected command, image or worker volumes in", *r)
		}
	case "rolebindings", "clusterrolebindings":
		if !p.binding(*r, u) {
			return failed("unexpected legacy subject or role in", *r)
		}
	case "persistentvolumeclaims":
		return p.recordClaim(r, u)
	case "secrets":
		if !m.legacyTLS(ctx, *r, u) {
			return failed("unverified generated TLS material in", *r)
		}
	}
	r.Digest = fingerprint(u)
	return nil
}

func (p inventory) binding(r object, u *unstructured.Unstructured) bool {
	var b rbac.RoleBinding
	if runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &b) != nil {
		return false
	}
	kind, name := "Role", r.Name
	if r.Resource == "clusterrolebindings" {
		kind, name = "ClusterRole", controller
	}
	want := rbac.Subject{Kind: "ServiceAccount", Namespace: p.Namespace, Name: name}
	return b.RoleRef == (rbac.RoleRef{APIGroup: rbac.GroupName, Kind: kind, Name: r.Name}) &&
		len(b.Subjects) == 1 && b.Subjects[0] == want
}

func (p inventory) legacyDeployment(r object, d *appsv1.Deployment) bool {
	s := &d.Spec.Template.Spec
	if d.Spec.Replicas == nil || *d.Spec.Replicas != 1 || d.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType ||
		len(s.Containers) != 1 || len(s.InitContainers) != 0 || s.AutomountServiceAccountToken == nil || *s.AutomountServiceAccountToken {
		return false
	}
	c := &s.Containers[0]
	if r.Use == worker {
		return c.Name == "buildkit" && c.Image == p.Previous.Builder && len(s.Volumes) == 2 &&
			s.Volumes[0].PersistentVolumeClaim != nil && s.Volumes[0].PersistentVolumeClaim.ClaimName == r.Name &&
			s.Volumes[1].Secret != nil && s.Volumes[1].Secret.SecretName == r.Name+"-server"
	}
	v := p.Previous
	args := []string{
		"--log-level", v.LogLevel, "--namespace", p.Namespace, "--forgejo-url", v.URL, "--forgejo-scope", v.Scope,
		"--forgejo-token-file", "/etc/krunner/forgejo-token", "--plugin-image", v.Plugin, "--runner-image", v.Runner,
		"--buildkit-image", v.Builder, "--extra-egress-file", "/etc/krunner/egress.json",
	}
	for _, secret := range v.Pull {
		args = append(args, "--image-pull-secret", secret.Name)
	}
	return c.Name == controller && c.Image == v.Plugin && s.ServiceAccountName == controller &&
		slices.Equal(c.Command, []string{"/usr/local/bin/forgejo-krunner-controller"}) && slices.Equal(c.Args, args)
}

// Early chart installs bootstrapped the signer with cert-manager. Accept the
// controller's retained copy only after both issuer and certificate are gone.
func (m *migration) retiredSigner(ctx context.Context, s *v1.Secret) bool {
	a := s.Annotations
	if s.Type != v1.SecretTypeTLS || s.Name != "buildkit-ca" || len(s.Data) != 3 ||
		!bytes.Equal(s.Data[profile.KeyCA], s.Data[profile.KeyCert]) ||
		a["cert-manager.io/certificate-name"] != s.Name ||
		a["cert-manager.io/issuer-kind"] != "Issuer" || a["cert-manager.io/issuer-name"] != "buildkit-bootstrap" {
		return false
	}
	for _, kind := range []string{"certificates", "issuers"} {
		gvr := schema.GroupVersionResource{Group: "cert-manager.io", Version: "v1", Resource: kind}
		items, err := m.dyn.Resource(gvr).Namespace(s.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			return false
		}
		for i := range items.Items {
			obj := &items.Items[i]
			name, _, _ := unstructured.NestedString(obj.Object, "spec", "secretName")
			ca, _, _ := unstructured.NestedString(obj.Object, "spec", "ca", "secretName")
			if name == s.Name || ca == s.Name || obj.GetName() == a["cert-manager.io/issuer-name"] {
				return false
			}
		}
	}
	return true
}

func (m *migration) legacyTLS(ctx context.Context, r object, u *unstructured.Unstructured) bool {
	var s v1.Secret
	if runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &s) != nil {
		return false
	}
	pair, err := tls.X509KeyPair(s.Data[profile.KeyCert], s.Data[profile.KeyKey])
	if err != nil || len(pair.Certificate) != 1 {
		return false
	}
	cert, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return false
	}
	const authority = "Forgejo KRunner BuildKit CA"
	if r.Name == "buildkit-ca" {
		owned := s.Type == v1.SecretTypeOpaque && len(s.Data) == 2 || m.retiredSigner(ctx, &s)
		return owned && cert.IsCA && cert.Subject.CommonName == authority && cert.CheckSignatureFrom(cert) == nil
	}
	block, _ := pem.Decode(s.Data[profile.KeyCA])
	if s.Type != v1.SecretTypeOpaque || block == nil || len(s.Data) != 3 || cert.IsCA {
		return false
	}
	ca, err := x509.ParseCertificate(block.Bytes)
	if err != nil || ca.Subject.CommonName != authority || cert.CheckSignatureFrom(ca) != nil {
		return false
	}
	if r.Name == profile.BuildKitClientSecret {
		return cert.Subject.CommonName == "krunner-"+r.Labels[kube.PoolLabel] && slices.Contains(cert.ExtKeyUsage, x509.ExtKeyUsageClientAuth)
	}
	host := strings.TrimSuffix(r.Name, "-server") + "." + r.Namespace + ".svc"
	return cert.Subject.CommonName == host && cert.VerifyHostname(host) == nil && slices.Contains(cert.ExtKeyUsage, x509.ExtKeyUsageServerAuth)
}

// Only enumerate metadata in the exact legacy namespaces. Out-of-inventory
// managed resources cannot be silently swept or left behind during cutover.
func (m *migration) knownResources(ctx context.Context) error {
	namespaces := []string{m.id.Namespace}
	for name := range m.plan.Runners {
		namespaces = append(namespaces, "krunner-jobs-"+name)
	}
	kinds := []string{"serviceaccounts", "networkpolicies", "secrets", "resourcequotas", "roles", "rolebindings",
		"deployments", "services", "persistentvolumeclaims", "runnerpools", "buildkitpools"}
	for _, ns := range namespaces {
		for _, kind := range kinds {
			if err := m.checkKind(ctx, ns, kind); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *migration) checkKind(ctx context.Context, ns, kind string) error {
	r := object{Namespace: ns, Resource: kind}
	opts := metav1.ListOptions{LabelSelector: kube.OwnerLabel + "=" + kube.OwnerValue}
	if kind == "runnerpools" || kind == "buildkitpools" {
		if ns != m.id.Namespace {
			return nil
		}
		opts.LabelSelector = ""
	}
	items, err := m.metadata.Resource(r.gvr()).Namespace(ns).List(ctx, opts)
	if err != nil {
		return failed("cannot list", r)
	}
	for i := range items.Items {
		item := &items.Items[i]
		if kind == "secrets" && item.Labels[kube.RoleLabel] == kube.RoleRunner {
			continue // Transient reservation, checked separately at the drain barrier.
		}
		if !slices.ContainsFunc(m.plan.Objects, func(old object) bool {
			return old.Resource == kind && old.Namespace == ns && old.Name == item.Name && old.UID == item.UID
		}) {
			r.Name = item.Name
			return failed("unexpected managed", r)
		}
	}
	return nil
}

func (m *migration) emptyNamespace(ctx context.Context, ns string) error {
	for _, kind := range []string{"pods", "rolebindings", "roles", "networkpolicies", "resourcequotas"} {
		r := object{Namespace: ns, Resource: kind}
		items, err := m.metadata.Resource(r.gvr()).Namespace(ns).List(ctx, metav1.ListOptions{Limit: 1})
		if err != nil || len(items.Items) != 0 {
			return fmt.Errorf("expected no %s in %s: %w", kind, ns, core.ErrConflict)
		}
	}
	return nil
}
