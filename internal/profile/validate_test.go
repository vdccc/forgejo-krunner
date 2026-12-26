package profile

import (
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestJobRequiresCompleteProfile(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Job)
	}{
		{"missing cpu", func(j *Job) { delete(j.Resources.Requests, v1.ResourceCPU) }},
		{"missing disk", func(j *Job) { delete(j.Resources.Limits, v1.ResourceEphemeralStorage) }},
		{"missing platform", func(j *Job) { delete(j.NodeSelector, v1.LabelArchStable) }},
		{"missing workspace", func(j *Job) { j.WorkspaceSize = nil }},
		{"zero temporary", func(j *Job) { j.TmpSize = new(resource.Quantity) }},
		{"excess disk", func(j *Job) { j.WorkspaceSize = new(resource.MustParse("1793Mi")) }},
		{"zero cpu", func(j *Job) { j.Resources.Requests[v1.ResourceCPU] = resource.Quantity{} }},
		{"negative memory", func(j *Job) { j.Resources.Limits[v1.ResourceMemory] = resource.MustParse("-1Mi") }},
		{"extra resource", func(j *Job) { j.Resources.Limits["example.org/gpu"] = resource.MustParse("1") }},
		{"resource claim", func(j *Job) { j.Resources.Claims = []v1.ResourceClaim{{Name: "device"}} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var j Job
			j.ApplyDefaults()
			tc.change(&j)
			if err := j.Validate(); err == nil {
				t.Fatal("accepted an invalid launch profile")
			}
		})
	}
}

func TestJobSizesAndDefaultsAreIndependent(t *testing.T) {
	var j Job
	j.ApplyDefaults()
	j.WorkspaceSize = new(resource.MustParse("1792Mi"))
	j.Resources.Requests[v1.ResourceMemory] = resource.MustParse("768Mi")
	j.NodeSelector["disk"] = "ssd"
	if err := j.Validate(); err != nil {
		t.Fatalf("exact ephemeral-storage limit: %v", err)
	}
	if j.WorkspaceSize.Cmp(resource.MustParse("1792Mi")) != 0 {
		t.Fatal("validation changed the workspace size")
	}

	var next Job
	next.ApplyDefaults()
	if next.Resources.Requests.Memory().Cmp(resource.MustParse("256Mi")) != 0 || next.NodeSelector["disk"] != "" {
		t.Fatal("next job inherited previous overrides")
	}
}

func TestTolerations(t *testing.T) {
	for _, tolerance := range []v1.Toleration{
		{Key: "bad/key/format"},
		{Key: "key", Operator: "Invalid"},
		{Operator: v1.TolerationOpEqual},
		{Operator: v1.TolerationOpExists, Value: "extra"},
		{Key: "key", Value: "invalid value"},
		{Key: "key", Effect: "Invalid"},
		{Key: "key", TolerationSeconds: new(int64(0))},
		{Key: "key", Effect: v1.TaintEffectNoExecute, TolerationSeconds: new(int64(-1))},
	} {
		j := Job{Tolerations: []v1.Toleration{tolerance}}
		j.ApplyDefaults()
		if err := j.Validate(); err == nil {
			t.Errorf("invalid toleration accepted: %+v", tolerance)
		}
	}
}
