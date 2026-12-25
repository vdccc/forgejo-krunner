package controller

import (
	"sort"
	"strconv"

	v1 "k8s.io/api/core/v1"
)

// selectBuilder picks a ready shard with a free slot for job. It prefers the
// shard derived from RepoID for cache affinity, falling back to the least
// loaded eligible shard.
func selectBuilder(job Job, shards, slotsPerShard int32, ready map[int32]bool, active map[int32]int32) (int32, bool) {
	if shards <= 0 {
		return 0, false
	}
	eligible := make([]int32, 0, shards)
	for i := int32(0); i < shards; i++ {
		if ready[i] && active[i] < slotsPerShard {
			eligible = append(eligible, i)
		}
	}
	if len(eligible) == 0 {
		return 0, false
	}
	repoID := job.RepoID
	if repoID < 0 {
		repoID = -repoID
	}
	preferred := int32(repoID % int64(shards))
	for _, i := range eligible {
		if i == preferred {
			return i, true
		}
	}
	sort.Slice(eligible, func(a, b int) bool {
		if active[eligible[a]] != active[eligible[b]] {
			return active[eligible[a]] < active[eligible[b]]
		}
		return eligible[a] < eligible[b]
	})
	return eligible[0], true
}

// readyBuilderShards reports which shard indexes of buildkitPool have a ready Pod.
func readyBuilderShards(pods []v1.Pod, buildkitPool string, shards int32) map[int32]bool {
	ready := make(map[int32]bool, shards)
	if shards <= 0 {
		return ready
	}
	for i := range pods {
		pod := &pods[i]
		if pod.DeletionTimestamp != nil {
			continue
		}
		if pod.Labels[BuildKitPoolLabel] != buildkitPool {
			continue
		}
		idx, err := strconv.ParseInt(pod.Labels[ShardLabel], 10, 32)
		if err != nil || idx < 0 || int32(idx) >= shards {
			continue
		}
		if podReady(pod) {
			ready[int32(idx)] = true
		}
	}
	return ready
}
