package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type runnerJobKey struct {
	pool    string
	jobID   int64
	attempt int64
}

type runnerPresentKey struct {
	label   string
	jobID   int64
	attempt int64
}

const runnerOneJobScript = `until test -S /run/krunner/backend.sock; do sleep 1; done
exec forgejo-runner -c /etc/runner/config.yml one-job --url "$1" --uuid "$2" --token-url file:///etc/runner/token --label "$3" --wait --handle "$4"
`

func runnerSelector(role string) string {
	return fmt.Sprintf("%s=%s,%s=%s", OwnerLabel, OwnerValue, RoleLabel, role)
}

func runnerPodHash(pool string, jobID, attempt int64) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d\x00%d", pool, jobID, attempt)))
	return hex.EncodeToString(sum[:])[:12]
}

func (c *Controller) reconcileRunners(ctx context.Context, runnerPools []*RunnerPool, dispatchable map[string]bool, buildkitPools map[string]*BuildKitPool, buildkitResults map[string]buildkitResult, jobs []Job, jobsOK bool) (activeByPool map[string]int32, waitingByPool map[string]int32, err error) {
	var errs []error
	activeByPool = make(map[string]int32)
	waitingByPool = make(map[string]int32)

	poolsByName := make(map[string]*RunnerPool, len(runnerPools))
	for _, p := range runnerPools {
		poolsByName[p.Name] = p
	}

	presentLabels := make(map[runnerPresentKey]bool)
	var waitingJobs []Job
	if jobsOK {
		type jobIdentity struct{ id, attempt int64 }
		seenWaiting := make(map[jobIdentity]bool)
		for _, job := range jobs {
			for _, label := range job.RunsOn {
				presentLabels[runnerPresentKey{label: label, jobID: job.ID, attempt: job.Attempt}] = true
			}
			if job.Status == "waiting" && job.Handle != "" && !seenWaiting[jobIdentity{id: job.ID, attempt: job.Attempt}] {
				seenWaiting[jobIdentity{id: job.ID, attempt: job.Attempt}] = true
				waitingJobs = append(waitingJobs, job)
			}
		}
		sort.Slice(waitingJobs, func(a, b int) bool {
			if waitingJobs[a].ID != waitingJobs[b].ID {
				return waitingJobs[a].ID < waitingJobs[b].ID
			}
			return waitingJobs[a].Attempt < waitingJobs[b].Attempt
		})
		for _, job := range waitingJobs {
			for _, p := range runnerPools {
				if slices.Contains(job.RunsOn, p.Spec.Label) {
					waitingByPool[p.Name]++
				}
			}
		}
	}

	runnerList, err := c.client.CoreV1().Pods(c.config.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: runnerSelector(RoleRunner),
	})
	if err != nil {
		return activeByPool, waitingByPool, fmt.Errorf("list runner Pods: %w", err)
	}
	runnerPods := runnerList.Items

	var jobPods []v1.Pod
	jobPodsOK := true
	jobPodList, err := c.client.CoreV1().Pods("").List(ctx, metav1.ListOptions{
		LabelSelector: runnerSelector(RoleJob),
	})
	if err != nil {
		jobPodsOK = false
		errs = append(errs, fmt.Errorf("list job Pods: %w", err))
	} else {
		jobPods = jobPodList.Items
	}

	var builderPods []v1.Pod
	builderPodList, err := c.client.CoreV1().Pods(c.config.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: runnerSelector(RoleBuildKit),
	})
	if err != nil {
		errs = append(errs, fmt.Errorf("list builder Pods: %w", err))
	} else {
		builderPods = builderPodList.Items
	}

	// Cleanup pass: mark runner Pods to remove, then track the survivors.
	cleaned := make(map[string]bool)
	for i := range runnerPods {
		pod := &runnerPods[i]
		poolName := pod.Labels[PoolLabel]
		terminal := pod.Status.Phase == v1.PodSucceeded || pod.Status.Phase == v1.PodFailed
		poolMissing := poolsByName[poolName] == nil
		jobAbsent := false
		if jobsOK {
			id, idErr := strconv.ParseInt(pod.Annotations[JobIDAnnotation], 10, 64)
			attempt, attemptErr := strconv.ParseInt(pod.Annotations[JobAttemptAnnotation], 10, 64)
			if idErr != nil || attemptErr != nil {
				jobAbsent = true
			} else {
				label := ""
				if p := poolsByName[poolName]; p != nil {
					label = p.Spec.Label
				}
				if label == "" || !presentLabels[runnerPresentKey{label: label, jobID: id, attempt: attempt}] {
					jobAbsent = true
				}
			}
		}
		needClean := poolMissing || terminal || jobAbsent
		if !needClean {
			continue
		}
		cleaned[pod.Name] = true
		if pod.DeletionTimestamp == nil {
			uid := pod.UID
			delErr := c.client.CoreV1().Pods(c.config.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{
				GracePeriodSeconds: new(int64(0)),
				Preconditions:      &metav1.Preconditions{UID: &uid},
			})
			if delErr != nil && !apierrors.IsNotFound(delErr) {
				errs = append(errs, fmt.Errorf("delete runner Pod %s: %w", pod.Name, delErr))
			}
		}
		secErr := c.client.CoreV1().Secrets(c.config.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{})
		if secErr != nil && !apierrors.IsNotFound(secErr) {
			errs = append(errs, fmt.Errorf("delete runner token Secret %s: %w", pod.Name, secErr))
		}
		if regID, regErr := strconv.ParseInt(pod.Annotations[RegistrationIDAnnotation], 10, 64); regErr == nil && regID > 0 {
			if delRegErr := c.forgejo.DeleteRunner(ctx, regID); delRegErr != nil {
				errs = append(errs, fmt.Errorf("delete Forgejo registration %d: %w", regID, delRegErr))
			}
		}
	}

	// Active state derived from surviving runner Pods.
	activeKeys := make(map[runnerJobKey]bool)
	activeShard := make(map[string]map[int32]int32)
	activeRunnerNames := make(map[string]bool)
	liveRegIDs := make(map[int64]bool)
	survivingPods := make(map[string]bool)
	for i := range runnerPods {
		pod := &runnerPods[i]
		if cleaned[pod.Name] {
			continue
		}
		survivingPods[pod.Name] = true
		if pod.DeletionTimestamp != nil || pod.Status.Phase == v1.PodSucceeded || pod.Status.Phase == v1.PodFailed {
			continue
		}
		poolName := pod.Labels[PoolLabel]
		activeRunnerNames[pod.Name] = true
		activeByPool[poolName]++
		if id, idErr := strconv.ParseInt(pod.Annotations[JobIDAnnotation], 10, 64); idErr == nil {
			if attempt, attemptErr := strconv.ParseInt(pod.Annotations[JobAttemptAnnotation], 10, 64); attemptErr == nil {
				activeKeys[runnerJobKey{pool: poolName, jobID: id, attempt: attempt}] = true
			}
		}
		if shard, ok := pod.Annotations[BuildKitShardAnnotation]; ok {
			if ref, indexStr, cut := strings.Cut(shard, "/"); cut {
				if idx, idxErr := strconv.ParseInt(indexStr, 10, 32); idxErr == nil {
					if activeShard[ref] == nil {
						activeShard[ref] = make(map[int32]int32)
					}
					activeShard[ref][int32(idx)]++
				}
			}
		}
		if regID, regErr := strconv.ParseInt(pod.Annotations[RegistrationIDAnnotation], 10, 64); regErr == nil && regID > 0 {
			liveRegIDs[regID] = true
		}
	}

	if jobsOK {
		sortedPools := append([]*RunnerPool(nil), runnerPools...)
		sort.Slice(sortedPools, func(a, b int) bool { return sortedPools[a].Name < sortedPools[b].Name })

		for _, pool := range sortedPools {
			if !dispatchable[pool.Name] {
				continue
			}
			var poolWaiting []Job
			for _, job := range waitingJobs {
				if slices.Contains(job.RunsOn, pool.Spec.Label) {
					poolWaiting = append(poolWaiting, job)
				}
			}
			if len(poolWaiting) == 0 {
				continue
			}
			activeCount := activeByPool[pool.Name]

			ref := pool.Spec.BuildKitPool
			var shards, slots int32
			var ready map[int32]bool
			if ref != "" {
				bp := buildkitPools[ref]
				if bp == nil || !buildkitResults[ref].Valid || bp.Spec.Shards < 1 {
					continue
				}
				shards = bp.Spec.Shards
				slots = bp.Spec.SlotsPerShard
				ready = readyBuilderShards(builderPods, ref, shards)
			}

			for _, job := range poolWaiting {
				if activeCount >= pool.Spec.MaxConcurrent {
					break
				}
				key := runnerJobKey{pool: pool.Name, jobID: job.ID, attempt: job.Attempt}
				if activeKeys[key] {
					continue
				}

				var bound bool
				var shardIndex int32
				var host, builderID, shardAnnotation string
				if ref != "" {
					idx, ok := selectBuilder(job, shards, slots, ready, activeShard[ref])
					if !ok {
						break
					}
					bound = true
					shardIndex = idx
					host = fmt.Sprintf("tcp://%s.%s.svc:1234", buildkitShardName(ref, idx), c.config.Namespace)
					builderID = buildkitShardID(ref, idx)
					shardAnnotation = fmt.Sprintf("%s/%d", ref, idx)
				}

				regName := RunnerRegistrationPrefix + pool.Name + "-" + strconv.FormatInt(job.ID, 10) + "-" + strconv.FormatInt(job.Attempt, 10)
				reg, regErr := c.forgejo.CreateEphemeralRunner(ctx, regName)
				if regErr != nil {
					log.Printf("create ephemeral runner %s: %v", regName, regErr)
					errs = append(errs, fmt.Errorf("create ephemeral runner %s: %w", regName, regErr))
					continue
				}

				podName := RunnerPodPrefix + runnerPodHash(pool.Name, job.ID, job.Attempt)
				secretName := podName

				secret := &v1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name:      secretName,
						Namespace: c.config.Namespace,
						Labels: map[string]string{
							OwnerLabel: OwnerValue,
							RoleLabel:  RoleRunner,
							PoolLabel:  pool.Name,
						},
						Annotations: map[string]string{
							RegistrationIDAnnotation: strconv.FormatInt(reg.ID, 10),
							JobIDAnnotation:          strconv.FormatInt(job.ID, 10),
							JobAttemptAnnotation:     strconv.FormatInt(job.Attempt, 10),
						},
					},
					Data: map[string][]byte{KeyToken: []byte(reg.Token)},
				}
				_, secErr := c.client.CoreV1().Secrets(c.config.Namespace).Create(ctx, secret, metav1.CreateOptions{})
				if apierrors.IsAlreadyExists(secErr) {
					existing, getErr := c.client.CoreV1().Secrets(c.config.Namespace).Get(ctx, secretName, metav1.GetOptions{})
					if getErr == nil {
						existing.Data = secret.Data
						existing.Labels = secret.Labels
						existing.Annotations = secret.Annotations
						_, getErr = c.client.CoreV1().Secrets(c.config.Namespace).Update(ctx, existing, metav1.UpdateOptions{})
					}
					secErr = getErr
				}
				if secErr != nil {
					if delErr := c.forgejo.DeleteRunner(ctx, reg.ID); delErr != nil {
						errs = append(errs, fmt.Errorf("delete Forgejo registration %d: %w", reg.ID, delErr))
					}
					errs = append(errs, fmt.Errorf("ensure runner token Secret %s: %w", secretName, secErr))
					continue
				}

				pod := c.runnerPod(pool, job, reg, podName, bound, host, builderID, shardAnnotation)
				_, podErr := c.client.CoreV1().Pods(c.config.Namespace).Create(ctx, pod, metav1.CreateOptions{})
				if apierrors.IsAlreadyExists(podErr) {
					if delErr := c.client.CoreV1().Secrets(c.config.Namespace).Delete(ctx, secretName, metav1.DeleteOptions{}); delErr != nil && !apierrors.IsNotFound(delErr) {
						errs = append(errs, fmt.Errorf("delete runner token Secret %s: %w", secretName, delErr))
					}
					if delErr := c.forgejo.DeleteRunner(ctx, reg.ID); delErr != nil {
						errs = append(errs, fmt.Errorf("delete Forgejo registration %d: %w", reg.ID, delErr))
					}
					log.Printf("runner Pod %s already exists; treating as reservation", podName)
					activeKeys[key] = true
					activeCount++
					activeByPool[pool.Name]++
					if bound {
						if activeShard[ref] == nil {
							activeShard[ref] = make(map[int32]int32)
						}
						activeShard[ref][shardIndex]++
					}
					activeRunnerNames[podName] = true
					survivingPods[podName] = true
					continue
				}
				if podErr != nil {
					if delErr := c.client.CoreV1().Secrets(c.config.Namespace).Delete(ctx, secretName, metav1.DeleteOptions{}); delErr != nil && !apierrors.IsNotFound(delErr) {
						errs = append(errs, fmt.Errorf("delete runner token Secret %s: %w", secretName, delErr))
					}
					if delErr := c.forgejo.DeleteRunner(ctx, reg.ID); delErr != nil {
						errs = append(errs, fmt.Errorf("delete Forgejo registration %d: %w", reg.ID, delErr))
					}
					errs = append(errs, fmt.Errorf("create runner Pod %s: %w", podName, podErr))
					continue
				}

				activeKeys[key] = true
				activeCount++
				activeByPool[pool.Name]++
				if bound {
					if activeShard[ref] == nil {
						activeShard[ref] = make(map[int32]int32)
					}
					activeShard[ref][shardIndex]++
				}
				activeRunnerNames[podName] = true
				liveRegIDs[reg.ID] = true
				survivingPods[podName] = true
			}
		}
	}

	// Job Pod garbage collection.
	if jobPodsOK {
		for i := range jobPods {
			jobPod := &jobPods[i]
			terminal := jobPod.Status.Phase == v1.PodSucceeded || jobPod.Status.Phase == v1.PodFailed
			expired := !jobPod.CreationTimestamp.IsZero() && time.Since(jobPod.CreationTimestamp.Time) > 47*time.Minute
			runnerName := jobPod.Labels[RunnerLabel]
			orphan := runnerName == "" || !activeRunnerNames[runnerName]
			if !terminal && !expired && !orphan {
				continue
			}
			uid := jobPod.UID
			delErr := c.client.CoreV1().Pods(jobPod.Namespace).Delete(ctx, jobPod.Name, metav1.DeleteOptions{
				Preconditions: &metav1.Preconditions{UID: &uid},
			})
			if delErr != nil && !apierrors.IsNotFound(delErr) {
				errs = append(errs, fmt.Errorf("delete job Pod %s/%s: %w", jobPod.Namespace, jobPod.Name, delErr))
			}
		}
	}

	// Orphan Forgejo registration cleanup.
	forgejoRunners, listErr := c.forgejo.ListRunners(ctx)
	if listErr != nil {
		errs = append(errs, fmt.Errorf("list Forgejo runners: %w", listErr))
	} else {
		for _, r := range forgejoRunners {
			if !strings.HasPrefix(r.Name, RunnerRegistrationPrefix) {
				continue
			}
			if liveRegIDs[r.ID] {
				continue
			}
			if delErr := c.forgejo.DeleteRunner(ctx, r.ID); delErr != nil {
				errs = append(errs, fmt.Errorf("delete orphan Forgejo registration %d: %w", r.ID, delErr))
			}
		}
	}

	// Token Secret garbage collection.
	secretList, secListErr := c.client.CoreV1().Secrets(c.config.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: runnerSelector(RoleRunner),
	})
	if secListErr != nil {
		errs = append(errs, fmt.Errorf("list runner token Secrets: %w", secListErr))
	} else {
		for i := range secretList.Items {
			sec := &secretList.Items[i]
			poolName := sec.Labels[PoolLabel]
			if poolsByName[poolName] != nil && survivingPods[sec.Name] {
				continue
			}
			delErr := c.client.CoreV1().Secrets(c.config.Namespace).Delete(ctx, sec.Name, metav1.DeleteOptions{})
			if delErr != nil && !apierrors.IsNotFound(delErr) {
				errs = append(errs, fmt.Errorf("delete runner token Secret %s: %w", sec.Name, delErr))
			}
		}
	}

	return activeByPool, waitingByPool, errors.Join(errs...)
}

func (c *Controller) runnerPod(pool *RunnerPool, job Job, reg *Registration, podName string, bound bool, host, builderID, shardAnnotation string) *v1.Pod {
	annotations := map[string]string{
		JobIDAnnotation:          strconv.FormatInt(job.ID, 10),
		JobAttemptAnnotation:     strconv.FormatInt(job.Attempt, 10),
		JobHandleAnnotation:      job.Handle,
		RegistrationIDAnnotation: strconv.FormatInt(reg.ID, 10),
		RepoIDAnnotation:         strconv.FormatInt(job.RepoID, 10),
	}
	if bound {
		annotations[BuildKitShardAnnotation] = shardAnnotation
	}

	pluginArgs := []string{"--namespace", jobNamespace(pool.Name), "--image", pool.Spec.Image}
	if bound {
		pluginArgs = append(pluginArgs,
			"--buildkit-host", host,
			"--buildkit-client-secret", BuildKitClientSecret,
			"--builder-id", builderID,
		)
	}

	var pullSecrets []v1.LocalObjectReference
	for _, name := range c.config.ImagePullSecrets {
		pullSecrets = append(pullSecrets, v1.LocalObjectReference{Name: name})
	}

	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: c.config.Namespace,
			Labels: map[string]string{
				OwnerLabel: OwnerValue,
				RoleLabel:  RoleRunner,
				PoolLabel:  pool.Name,
			},
			Annotations: annotations,
		},
		Spec: v1.PodSpec{
			RestartPolicy:                 v1.RestartPolicyNever,
			TerminationGracePeriodSeconds: new(int64(2)),
			ActiveDeadlineSeconds:         new(int64(2760)),
			ServiceAccountName:            runnerServiceAccount(pool.Name),
			AutomountServiceAccountToken:  new(false),
			ImagePullSecrets:              pullSecrets,
			SecurityContext: &v1.PodSecurityContext{
				RunAsNonRoot: new(true),
				RunAsUser:    new(int64(1000)),
				RunAsGroup:   new(int64(1000)),
				FSGroup:      new(int64(1000)),
				SeccompProfile: &v1.SeccompProfile{
					Type: v1.SeccompProfileTypeRuntimeDefault,
				},
			},
			InitContainers: []v1.Container{{
				Name:          "plugin",
				Image:         c.config.PluginImage,
				Args:          pluginArgs,
				RestartPolicy: new(v1.ContainerRestartPolicyAlways),
				Env: []v1.EnvVar{{
					Name: "KRUNNER_RUNNER_ID",
					ValueFrom: &v1.EnvVarSource{
						FieldRef: &v1.ObjectFieldSelector{FieldPath: "metadata.name"},
					},
				}},
				SecurityContext: &v1.SecurityContext{
					AllowPrivilegeEscalation: new(false),
					ReadOnlyRootFilesystem:   new(true),
					Capabilities:             &v1.Capabilities{Drop: []v1.Capability{"ALL"}},
				},
				VolumeMounts: []v1.VolumeMount{
					{Name: "socket", MountPath: "/run/krunner"},
					{Name: "api", MountPath: "/var/run/secrets/kubernetes.io/serviceaccount", ReadOnly: true},
				},
			}},
			Containers: []v1.Container{{
				Name:    "runner",
				Image:   c.config.RunnerImage,
				Command: []string{"/bin/sh", "-ec"},
				Args: []string{
					runnerOneJobScript,
					"sh",
					c.config.ForgejoURL,
					reg.UUID,
					pool.Spec.Label + ":k8s://ubuntu",
					job.Handle,
				},
				SecurityContext: &v1.SecurityContext{
					AllowPrivilegeEscalation: new(false),
					Capabilities:             &v1.Capabilities{Drop: []v1.Capability{"ALL"}},
				},
				VolumeMounts: []v1.VolumeMount{
					{Name: "socket", MountPath: "/run/krunner"},
					{Name: "config", MountPath: "/etc/runner", ReadOnly: true},
				},
			}},
			Volumes: []v1.Volume{
				{
					Name:         "socket",
					VolumeSource: v1.VolumeSource{EmptyDir: &v1.EmptyDirVolumeSource{}},
				},
				{
					Name: "config",
					VolumeSource: v1.VolumeSource{
						Projected: &v1.ProjectedVolumeSource{
							Sources: []v1.VolumeProjection{
								{
									ConfigMap: &v1.ConfigMapProjection{
										LocalObjectReference: v1.LocalObjectReference{Name: RunnerConfigMap},
										Items:                []v1.KeyToPath{{Key: KeyConfig, Path: KeyConfig}},
									},
								},
								{
									Secret: &v1.SecretProjection{
										LocalObjectReference: v1.LocalObjectReference{Name: podName},
										Items:                []v1.KeyToPath{{Key: KeyToken, Path: KeyToken}},
									},
								},
							},
						},
					},
				},
				{
					Name: "api",
					VolumeSource: v1.VolumeSource{
						Projected: &v1.ProjectedVolumeSource{
							Sources: []v1.VolumeProjection{
								{
									ServiceAccountToken: &v1.ServiceAccountTokenProjection{
										Path:              "token",
										ExpirationSeconds: new(int64(3600)),
									},
								},
								{
									ConfigMap: &v1.ConfigMapProjection{
										LocalObjectReference: v1.LocalObjectReference{Name: "kube-root-ca.crt"},
										Items:                []v1.KeyToPath{{Key: "ca.crt", Path: "ca.crt"}},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	return pod
}
