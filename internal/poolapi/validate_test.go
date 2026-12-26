package poolapi

import (
	"strings"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func runnerPool() RunnerPool {
	return RunnerPool{
		ObjectMeta: metav1.ObjectMeta{Name: "ubuntu"},
		Spec:       RunnerPoolSpec{Label: "ubuntu-latest", Image: jobImage, MaxConcurrent: 1},
	}
}

func builderPool() BuildKitPool {
	return BuildKitPool{
		ObjectMeta: metav1.ObjectMeta{Name: "cache"},
		Spec:       BuildKitPoolSpec{Shards: 1, SlotsPerShard: 1, StorageSize: "32Gi"},
	}
}

func TestRunnerPoolValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*RunnerPoolSpec)
	}{
		{"blank label", func(s *RunnerPoolSpec) { s.Label = "" }},
		{"invalid label", func(s *RunnerPoolSpec) { s.Label = "ubuntu/latest" }},
		{"label too long", func(s *RunnerPoolSpec) { s.Label = strings.Repeat("a", 64) }},
		{"tag only", func(s *RunnerPoolSpec) { s.Image = "registry.invalid/job:tag" }},
		{"malformed image", func(s *RunnerPoolSpec) { s.Image = "https://" + jobImage }},
		{"invalid reference", func(s *RunnerPoolSpec) { s.BuildKitPool = "wrong.name" }},
		{"zero limit", func(s *RunnerPoolSpec) { s.MaxConcurrent = 0 }},
		{"too many", func(s *RunnerPoolSpec) { s.MaxConcurrent = 65 }},
		{"too short", func(s *RunnerPoolSpec) { s.TimeoutSeconds = 59 }},
		{"too long", func(s *RunnerPoolSpec) { s.TimeoutSeconds = 86401 }},
		{"wrong arch", func(s *RunnerPoolSpec) { s.Runner.NodeSelector = map[string]string{v1.LabelArchStable: "arm64"} }},
		{"wrong os", func(s *RunnerPoolSpec) { s.Job.NodeSelector = map[string]string{v1.LabelOSStable: "windows"} }},
		{"runner cpu", func(s *RunnerPoolSpec) {
			s.Runner.Resources.Requests = v1.ResourceList{v1.ResourceCPU: resource.MustParse("1001m")}
		}},
		{"plugin memory", func(s *RunnerPoolSpec) {
			s.Plugin.Resources.Limits = v1.ResourceList{v1.ResourceMemory: resource.MustParse("63Mi")}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := runnerPool()
			tc.change(&p.Spec)
			if err := p.Validate(); err == nil {
				t.Fatal("accepted invalid runner spec")
			}
		})
	}
}

func TestBuildKitPoolValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*BuildKitPoolSpec)
	}{
		{"zero shards", func(s *BuildKitPoolSpec) { s.Shards = 0 }},
		{"many shards", func(s *BuildKitPoolSpec) { s.Shards = 17 }},
		{"no slots", func(s *BuildKitPoolSpec) { s.SlotsPerShard = -1 }},
		{"many slots", func(s *BuildKitPoolSpec) { s.SlotsPerShard = 17 }},
		{"wrong retention", func(s *BuildKitPoolSpec) { s.CacheRetention = "delete" }},
		{"malformed quantity", func(s *BuildKitPoolSpec) { s.StorageSize = "12GiB" }},
		{"negative storage", func(s *BuildKitPoolSpec) { s.StorageSize = "-1Gi" }},
		{"zero storage", func(s *BuildKitPoolSpec) { s.StorageSize = "0" }},
		{"wrong class", func(s *BuildKitPoolSpec) { s.StorageClassName = "Fast_SSD" }},
		{"wrong selector", func(s *BuildKitPoolSpec) { s.NodeSelector = map[string]string{"bad key": "test"} }},
		{"excess cpu", func(s *BuildKitPoolSpec) {
			s.Resources.Requests = v1.ResourceList{v1.ResourceCPU: resource.MustParse("3")}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := builderPool()
			tc.change(&p.Spec)
			if err := p.Validate(); err == nil {
				t.Fatal("accepted invalid builder spec")
			}
		})
	}
}

func TestPoolNames(t *testing.T) {
	for _, name := range []string{"", "Upper", "leading-", "-dash", "dot.dot", strings.Repeat("a", 41)} {
		runner, builder := runnerPool(), builderPool()
		runner.Name, builder.Name = name, name
		if runner.Validate() == nil || builder.Validate() == nil {
			t.Errorf("invalid pool name accepted: %q", name)
		}
	}
}
