package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
)

func TestRetiredBootstrapSigner(t *testing.T) {
	certs := schema.GroupVersionResource{Group: "cert-manager.io", Version: "v1", Resource: "certificates"}
	issuers := certs
	issuers.Resource = "issuers"
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{certs: "CertificateList", issuers: "IssuerList"})
	m := migration{dyn: client}
	s := &v1.Secret{Type: v1.SecretTypeTLS, ObjectMeta: metav1.ObjectMeta{
		Name: "buildkit-ca", Namespace: "krunner", Annotations: map[string]string{
			"cert-manager.io/certificate-name": "buildkit-ca",
			"cert-manager.io/issuer-kind":      "Issuer",
			"cert-manager.io/issuer-name":      "buildkit-bootstrap",
		}},
		Data: map[string][]byte{"tls.crt": []byte("public"), "tls.key": []byte("private"), "ca.crt": []byte("other")},
	}
	if m.retiredSigner(t.Context(), s) {
		t.Fatal("foreign trust root accepted")
	}
	s.Data["ca.crt"] = s.Data["tls.crt"]
	if !m.retiredSigner(t.Context(), s) {
		t.Fatal("retired bootstrap issuer blocked handoff")
	}

	for _, gvr := range []schema.GroupVersionResource{certs, issuers} {
		spec := map[string]any{"secretName": s.Name}
		kind := "Certificate"
		if gvr == issuers {
			kind, spec = "Issuer", map[string]any{"ca": spec}
		}
		live := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "cert-manager.io/v1", "kind": kind, "spec": spec,
			"metadata": map[string]any{"name": "live", "namespace": s.Namespace},
		}}
		api := client.Resource(gvr).Namespace(s.Namespace)
		if _, err := api.Create(t.Context(), live, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		if m.retiredSigner(t.Context(), s) {
			t.Fatalf("active %s allowed signer retirement", kind)
		}
		if err := api.Delete(t.Context(), live.GetName(), metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestNoLegacySecretBackup(t *testing.T) {
	for _, data := range []string{
		`{"forgejoToken":"private"}`,
		`{"imagePullSecrets":[{"name":"pull","password":"private"}]}`,
		`{"forgejoURL":"https://user:private@example.test","forgejoScope":"admin"}`,
	} {
		var out bytes.Buffer
		err := validateValues(strings.NewReader(data), &out)
		if err == nil || strings.Contains(err.Error(), "private") || out.Len() != 0 {
			t.Fatal("sensitive values were accepted or exposed")
		}
	}
}

func oldInventory() inventory {
	p := inventory{target: target{Namespace: "krunner", Release: "ci"}}
	p.Previous.DefaultBuilder.Enabled = true
	p.Previous.DefaultBuilder.Name = "warm"
	p.Previous.DefaultBuilder.builderSpec = builderSpec{2, 1, "64Gi", "fast"}
	p.Previous.Pull = []v1.LocalObjectReference{{Name: "registry"}}
	p.Builders = map[string]builderSpec{"warm": p.Previous.DefaultBuilder.builderSpec}
	p.Runners = map[string]oldRunner{"custom": {runnerSpec{"linux-ci", 4, ""}, "old-job"}}
	return p
}

func TestPreserveActualBinding(t *testing.T) {
	p := oldInventory()
	for _, binding := range []string{"", "warm"} {
		r := p.Runners["custom"]
		r.BuildKitPool = binding
		p.Runners["custom"] = r
		data, err := json.Marshal(p.values(kube.Identity{}))
		if err != nil {
			t.Fatal(err)
		}
		var values struct {
			RunnerPools      map[string]oldRunner
			BuildKitPools    map[string]poolapi.BuildKitPoolSpec
			Controller       struct{ Suspended bool }
			ImagePullSecrets []v1.LocalObjectReference
		}
		if err := json.Unmarshal(data, &values); err != nil {
			t.Fatal(err)
		}
		if got := values.RunnerPools["custom"]; got.runnerSpec != r.runnerSpec || got.Image != "" {
			t.Fatalf("changed binding or retained incompatible job image: %+v", got)
		}
		b := values.BuildKitPools["warm"]
		if !values.Controller.Suspended || b.CacheRetention != "Retain" || b.StorageSize != "64Gi" ||
			b.StorageClassName != "fast" || b.Shards != 2 || values.ImagePullSecrets[0].Name != "registry" {
			t.Fatal("lost suspension, storage or pull configuration")
		}
	}
}

func TestDeleteRequiresLiveUIDAndVersion(t *testing.T) {
	p := oldInventory()
	p.legacyObjects()
	var ref object
	for _, r := range p.Objects {
		if r.Resource == "serviceaccounts" && r.Namespace == "krunner-jobs-custom" {
			ref = r
		}
	}
	ref.UID = "approved"
	calls := make(chan metav1.DeleteOptions, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var opts metav1.DeleteOptions
		if req.Method != http.MethodDelete || req.URL.Path != "/api/v1/namespaces/krunner-jobs-custom/serviceaccounts/krunner-job" ||
			json.NewDecoder(req.Body).Decode(&opts) != nil {
			t.Error("unexpected migration write")
		}
		calls <- opts
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Conflict","code":409}`))
	}))
	t.Cleanup(srv.Close)
	m := migration{plan: p, dyn: dynamic.NewForConfigOrDie(&rest.Config{Host: srv.URL})}
	u := &unstructured.Unstructured{}
	u.SetUID("replacement")
	u.SetResourceVersion("7")
	if err := m.remove(t.Context(), ref, u); !errors.Is(err, core.ErrConflict) || len(calls) != 0 {
		t.Fatal("attempted removal after replacement")
	}
	u.SetUID(ref.UID)
	if err := m.remove(t.Context(), ref, u); !errors.Is(err, core.ErrConflict) {
		t.Fatal("ignored deletion conflict")
	}
	select {
	case opts := <-calls:
		pre := opts.Preconditions
		if pre == nil || pre.UID == nil || *pre.UID != ref.UID || pre.ResourceVersion == nil || *pre.ResourceVersion != "7" {
			t.Fatal("request lacked UID and resourceVersion preconditions")
		}
	default:
		t.Fatal("approved deletion not attempted")
	}
}

func TestProtectedResourcesNeverDisposable(t *testing.T) {
	p := oldInventory()
	for _, r := range []object{
		{Resource: "secrets", Namespace: "krunner", Name: "forgejo-token"},
		{Resource: "secrets", Namespace: "krunner-jobs-custom", Name: "buildkit-client"},
		{Resource: "secrets", Namespace: "other", Name: "buildkit-ca"},
		{Resource: "persistentvolumeclaims", Namespace: "krunner", Name: "buildkit-warm-0"},
		{Resource: "namespaces", Name: "krunner-jobs-custom"},
	} {
		if p.disposable(r) {
			t.Fatalf("unapproved deletion: %+v", r)
		}
	}
}

func fixture(t *testing.T) (*migration, *v1.PersistentVolumeClaim, handoffClaim) {
	t.Helper()
	id := kube.Identity{Namespace: "krunner", Release: "ci", Installation: "next"}
	anchor := &v1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "ci-identity", Namespace: id.Namespace, UID: "next",
		Labels:      map[string]string{kube.OwnerLabel: "Helm", kube.ReleaseLabel: id.ReleaseHash()},
		Annotations: map[string]string{"meta.helm.sh/release-name": id.Release, "meta.helm.sh/release-namespace": id.Namespace}}, Immutable: new(true)}
	p := &poolapi.BuildKitPool{ObjectMeta: metav1.ObjectMeta{Name: "warm", Namespace: id.Namespace, UID: "new-pool",
		Labels: map[string]string{kube.ReleaseLabel: id.ReleaseHash()}},
		Spec: poolapi.BuildKitPoolSpec{Shards: 1, SlotsPerShard: 1, StorageSize: "64Gi", StorageClassName: "fast"}}
	u, err := poolapi.BuildKitPoolToUnstructured(p)
	if err != nil {
		t.Fatal(err)
	}
	r := handoffClaim{retainedUID: retainedUID{"buildkit-warm-0", "claim", "warm", p.UID, "old-pool"},
		cache: cache{Size: "64Gi", Class: "fast"}, Shard: new(int32(0))}
	c := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: r.Name, Namespace: id.Namespace,
		UID: r.UID, ResourceVersion: "3", Labels: shardLabels("warm", 0),
		Annotations: map[string]string{requestedClass: "fast", cacheConsumer: "old-pool"}}}
	c.Labels[kube.InstallationLabel] = "old"
	c.Labels["owner.example/sentinel"] = "keep"
	c.Spec.VolumeName = "storage"
	c.Spec.StorageClassName = new("fast")
	c.Spec.AccessModes = []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce}
	c.Spec.Resources.Requests = v1.ResourceList{v1.ResourceStorage: resource.MustParse("64Gi")}
	c.Status.Phase, c.Status.Capacity = v1.ClaimBound, c.Spec.Resources.Requests
	pv := &v1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "storage"}}
	pv.Spec.ClaimRef = &v1.ObjectReference{Name: r.Name, Namespace: id.Namespace, UID: c.UID}
	return &migration{id: id, client: fake.NewClientset(anchor, pv, c),
		dyn: dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), u)}, c, r
}

func TestRetainedClaimHandoff(t *testing.T) {
	m, before, r := fixture(t)
	for range 2 {
		if err := m.adoptClaim(t.Context(), "old", r, true); err != nil {
			t.Fatal(err)
		}
	}
	c, err := m.client.CoreV1().PersistentVolumeClaims(before.Namespace).Get(t.Context(), r.Name, metav1.GetOptions{})
	if err != nil || c.UID != before.UID || c.Labels[kube.InstallationLabel] != "next" || c.Annotations[cacheConsumer] != "new-pool" ||
		c.Labels["owner.example/sentinel"] != "keep" || c.Labels[kube.PoolUIDLabel] != "" {
		t.Fatal("claim was not retained with its original UID and unrelated labels")
	}
}

func TestHandoffRejectsMismatchOrActiveMount(t *testing.T) {
	m, c, r := fixture(t)
	for _, change := range []func(*handoffClaim){
		func(v *handoffClaim) { v.Class = "other" },
		func(v *handoffClaim) { v.Size = "16Gi" },
		func(v *handoffClaim) { v.UID = "replacement" },
		func(v *handoffClaim) { v.PreviousPoolUID = "foreign" },
		func(v *handoffClaim) { v.PoolUID = "unknown" },
		func(v *handoffClaim) { v.Shard = new(int32(1)) },
	} {
		bad := r
		change(&bad)
		if err := m.adoptClaim(t.Context(), "old", bad, true); err == nil {
			t.Fatalf("accepted wrong claim: %+v", bad)
		}
	}
	pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "foreign", Namespace: c.Namespace}}
	pod.Spec.Volumes = []v1.Volume{{VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: c.Name}}}}
	if _, err := m.client.CoreV1().Pods(c.Namespace).Create(t.Context(), pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := m.adoptClaim(t.Context(), "old", r, true); !errors.Is(err, errBusy) {
		t.Fatalf("active mount: %v", err)
	}
	live, err := m.client.CoreV1().PersistentVolumeClaims(c.Namespace).Get(t.Context(), c.Name, metav1.GetOptions{})
	if err != nil || live.Labels[kube.InstallationLabel] != "old" {
		t.Fatal("failed handoff mutated the claim")
	}
}
