package charttest

import (
	"encoding/json"
	"errors"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
)

const (
	ns         = "ci-system"
	release    = "fleet"
	controller = "fleet-controller"
	maintainer = "fleet-maintenance"
	forgeURL   = "https://forgejo.example.org/git"
	scope      = "repo:example/project"
)

var id = kube.Identity{Namespace: ns, Release: release}

type images struct{ Plugin, Job, Runner, BuildKit string }

type scenario struct {
	name, mode, account string
	runners             map[string]poolapi.RunnerPoolSpec
	builders            map[string]poolapi.BuildKitPoolSpec
	grants              map[string]string
}

func fixture(name string, refs images) scenario {
	s := scenario{name: name, mode: "restricted", account: controller, grants: map[string]string{}}
	s.runners = map[string]poolapi.RunnerPoolSpec{
		"ubuntu": {Label: "ubuntu-latest", MaxConcurrent: 1, Image: refs.Job, TimeoutSeconds: 2700},
	}
	if name == "builder" || name == "dynamic" || name == "unbound" {
		s.builders = map[string]poolapi.BuildKitPoolSpec{
			"default": {Shards: 1, SlotsPerShard: 1, StorageSize: "32Gi", CacheRetention: "Retain"},
		}
		ubuntu := s.runners["ubuntu"]
		ubuntu.BuildKitPool = "default"
		s.runners["ubuntu"] = ubuntu
	}
	switch name {
	case "empty", "external":
		s.runners = nil
	case "dynamic":
		s.mode = "dynamic"
	case "external-rbac":
		s.account = "provided"
	case "private":
		s.account = "custom-controller"
	case "unbound":
		s.runners = map[string]poolapi.RunnerPoolSpec{"solo": {Label: "single", MaxConcurrent: 1, Image: refs.Job}}
	case "multiple":
		s.runners = map[string]poolapi.RunnerPoolSpec{
			"one":   {Label: "first", MaxConcurrent: 3, Image: refs.Job, BuildKitPool: "fast", TimeoutSeconds: 600},
			"two":   {Label: "second", MaxConcurrent: 2, Image: refs.Job, Paused: true},
			"three": {Label: "third", MaxConcurrent: 1, Image: refs.Job, BuildKitPool: "external"},
		}
		s.builders = map[string]poolapi.BuildKitPoolSpec{
			"fast": {Shards: 2, SlotsPerShard: 3, StorageSize: "24Gi", StorageClassName: "ssd", CacheRetention: "Delete"},
		}
	}
	if s.mode == "restricted" {
		for pool := range s.runners {
			s.grants[pool] = "krunner-jobs-" + id.ReleaseHash()[:8] + "-" + pool
		}
	}
	if name == "external" {
		s.grants["other"] = "external-jobs"
	}
	if name == "private" {
		s.grants["ubuntu"] = "private-jobs"
	}
	return s
}

func TestChart(t *testing.T) {
	dir := os.Getenv("CHART_TEST_DIR")
	if dir == "" {
		dir = t.TempDir()
		cmd := exec.CommandContext(t.Context(), "bash", "../../scripts/test-chart.sh", "--render-source", dir)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("render source chart: %v\n%s", err, out)
		}
	}
	refs := packagedImages(t, dir)
	for _, name := range []string{
		"base", "base-crds", "builder", "dynamic", "suspended", "empty", "external", "external-rbac",
		"private", "multiple", "unbound", "excess-cpu", "excess-disk",
	} {
		t.Run(name, func(t *testing.T) {
			s := fixture(name, refs)
			m := decode(t, filepath.Join(dir, name+".yaml"))
			checkPools(t, m, s)
			checkRBAC(t, m, s)
			cfg := checkConfiguration(t, m, s)
			checkWorkloads(t, m, s, refs, cfg)
			for key := range m {
				t.Errorf("unexpected chart resource: %v", key)
			}
		})
	}
}

func packagedImages(t *testing.T, dir string) images {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "values.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var values struct{ Images images }
	if err := yaml.Unmarshal(data, &values); err != nil {
		t.Fatal(err)
	}
	refs, err := os.ReadFile(filepath.Join(dir, "refs"))
	if err != nil {
		t.Fatal(err)
	}
	got := values.Images
	if !profile.ValidImageDigest(got.Plugin) || !profile.ValidImageDigest(got.Job) ||
		string(refs) != got.Plugin+"\n"+got.Job+"\n" ||
		got.Runner != "data.forgejo.org/forgejo/runner:13.3.0@sha256:99467ac759767c1e47088d766dc452d70a64cd737b077e9a374cf97927c2f015" ||
		got.BuildKit != "moby/buildkit:v0.35.1-rootless@sha256:7d02292556e66feea6d2d89b7ec143503b57e4f59a4efc6b7ece8547e4d3e5be" {
		t.Fatalf("unexpected packaged image defaults: %+v", got)
	}
	return got
}

type resource struct{ kind, namespace, name string }
type manifests map[resource]json.RawMessage

func decode(t *testing.T, path string) manifests {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := file.Close(); err != nil {
			t.Error(err)
		}
	}()
	decoder := yaml.NewYAMLOrJSONDecoder(file, 4096)
	m := manifests{}
	for {
		var raw json.RawMessage
		err := decoder.Decode(&raw)
		if errors.Is(err, io.EOF) {
			return m
		}
		if err != nil {
			t.Fatal(err)
		}
		if len(raw) == 0 || string(raw) == "null" {
			continue
		}
		var meta metav1.PartialObjectMetadata
		if err := json.Unmarshal(raw, &meta); err != nil {
			t.Fatal(err)
		}
		key := resource{meta.Kind, meta.Namespace, meta.Name}
		if _, ok := m[key]; ok {
			t.Fatalf("duplicate resource %v", key)
		}
		checkMetadata(t, &meta)
		m[key] = raw
	}
}

func checkMetadata(t *testing.T, meta *metav1.PartialObjectMetadata) {
	t.Helper()
	api := "v1"
	switch meta.Kind {
	case "CustomResourceDefinition":
		api = "apiextensions.k8s.io/v1"
	case "Role", "ClusterRole", "RoleBinding", "ClusterRoleBinding":
		api = "rbac.authorization.k8s.io/v1"
	case "Deployment":
		api = "apps/v1"
	case "Job":
		api = "batch/v1"
	case "RunnerPool", "BuildKitPool":
		api = "krunner.forgejo.org/v1alpha1"
	}
	if meta.APIVersion != api {
		t.Errorf("%s %s: API %q, want %q", meta.Kind, meta.Name, meta.APIVersion, api)
	}
	if meta.Kind != "CustomResourceDefinition" && !id.HelmOwned(meta) {
		t.Errorf("missing release identity on %s %s", meta.Kind, meta.Name)
	}
	policy := meta.Annotations["helm.sh/resource-policy"]
	if (meta.Kind == "Namespace") != (policy == "keep") {
		t.Errorf("unexpected retention policy %q on %s %s", policy, meta.Kind, meta.Name)
	}
}

// Consume each expected object once: duplicates, missing and leftover resources all fail.
func take[T any](t *testing.T, m manifests, kind, namespace, name string) *T {
	t.Helper()
	key := resource{kind, namespace, name}
	raw, ok := m[key]
	if !ok {
		t.Fatalf("missing resource: %v", key)
	}
	delete(m, key)
	var obj T
	if err := json.Unmarshal(raw, &obj); err != nil {
		t.Fatalf("decode %v: %v", key, err)
	}
	return &obj
}

func checkPools(t *testing.T, m manifests, s scenario) {
	if s.name == "base-crds" {
		for _, kind := range []string{"RunnerPool", "BuildKitPool"} {
			name := strings.ToLower(kind) + "s.krunner.forgejo.org"
			type definition struct{ Spec struct{ Names struct{ Kind string } } }
			crd := take[definition](t, m, "CustomResourceDefinition", "", name)
			if crd.Spec.Names.Kind != kind {
				t.Errorf("CRD %s declares %q", name, crd.Spec.Names.Kind)
			}
		}
	}
	for name, want := range s.runners {
		pool := take[poolapi.RunnerPool](t, m, "RunnerPool", ns, name)
		got := pool.Spec
		if got.Image != want.Image || got.MaxConcurrent != want.MaxConcurrent || got.Label != want.Label ||
			got.BuildKitPool != want.BuildKitPool || got.Paused != want.Paused ||
			(want.TimeoutSeconds != 0 && got.TimeoutSeconds != want.TimeoutSeconds) {
			t.Errorf("runner %s spec: %+v", name, got)
		}
		if err := pool.Validate(); (err != nil) != strings.HasPrefix(s.name, "excess-") {
			t.Errorf("runner %s admission: %v", name, err)
		}
	}
	for name, want := range s.builders {
		pool := take[poolapi.BuildKitPool](t, m, "BuildKitPool", ns, name)
		got := pool.Spec
		if got.Shards != want.Shards || got.SlotsPerShard != want.SlotsPerShard || got.StorageSize != want.StorageSize ||
			got.StorageClassName != want.StorageClassName || got.CacheRetention != want.CacheRetention || pool.Validate() != nil {
			t.Errorf("builder %s spec: %+v", name, got)
		}
	}
}

func (s scenario) managed() map[string][]string {
	return map[string][]string{
		"runnerPools":   names(s.runners),
		"buildkitPools": names(s.builders),
	}
}

// Empty managed sets must serialize as [] rather than null.
func names[T any](pools map[string]T) []string {
	keys := slices.AppendSeq(make([]string, 0, len(pools)), maps.Keys(pools))
	slices.Sort(keys)
	return keys
}
