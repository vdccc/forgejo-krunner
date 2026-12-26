package kube

import (
	"strconv"

	v1 "k8s.io/api/core/v1"
)

// PullSecrets returns references only; registry credentials stay in their namespace.
func PullSecrets(names []string) []v1.LocalObjectReference {
	if len(names) == 0 {
		return nil
	}
	refs := make([]v1.LocalObjectReference, len(names))
	for i, name := range names {
		refs[i].Name = name
	}
	return refs
}

func RunnerServiceAccount(pool string) string {
	return "krunner-runner-" + pool
}

// ShardID is also the builder label on jobs assigned to this worker.
func ShardID(pool string, index int32) string {
	return pool + "-" + strconv.FormatInt(int64(index), 10)
}

func ShardName(pool string, index int32) string {
	return "buildkit-" + ShardID(pool, index)
}
