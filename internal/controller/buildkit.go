package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	equality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

type bkPoolSpec struct {
	pool    *BuildKitPool
	storage resource.Quantity
}

func (c *Controller) reconcileBuildKitPools(ctx context.Context, pools []*BuildKitPool, runnerPools []*RunnerPool) (map[string]buildkitResult, error) {
	results := make(map[string]buildkitResult, len(pools))
	currentNames := make(map[string]bool, len(pools))
	valid := make(map[string]bkPoolSpec, len(pools))

	sorted := append([]*BuildKitPool(nil), pools...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })

	for _, p := range sorted {
		results[p.Name] = buildkitResult{}
		currentNames[p.Name] = true
	}
	for _, p := range sorted {
		qty, msg := bkValidatePool(p)
		if msg != "" {
			results[p.Name] = buildkitResult{Valid: false, Reason: ReasonInvalidSpec, Message: msg}
			continue
		}
		valid[p.Name] = bkPoolSpec{pool: p, storage: qty}
	}

	var errs []error
	for _, p := range sorted {
		spec, ok := valid[p.Name]
		if !ok {
			continue
		}
		res := buildkitResult{Valid: true, Shards: p.Spec.Shards}
		for index := int32(0); index < p.Spec.Shards; index++ {
			if err := c.bkEnsureShard(ctx, p, index, spec.storage, &res); err != nil {
				errs = append(errs, err)
			}
		}
		ready, err := c.bkCountReadyShards(ctx, p)
		if err != nil {
			errs = append(errs, fmt.Errorf("count ready shards for BuildKitPool %s: %w", p.Name, err))
		} else {
			res.ReadyShards = ready
		}
		results[p.Name] = res
	}

	for _, rp := range runnerPools {
		if rp.Spec.BuildKitPool == "" {
			continue
		}
		spec, ok := valid[rp.Spec.BuildKitPool]
		if !ok {
			continue
		}
		if err := c.bkEnsurePoolEgress(ctx, rp, spec.pool); err != nil {
			errs = append(errs, err)
		}
	}

	if err := c.bkCleanup(ctx, currentNames, valid, runnerPools); err != nil {
		errs = append(errs, err)
	}
	return results, errors.Join(errs...)
}

func bkValidatePool(p *BuildKitPool) (resource.Quantity, string) {
	if !validDNSLabel(p.Name) {
		return resource.Quantity{}, "metadata.name must be a lowercase DNS label of at most 40 characters"
	}
	if p.Spec.Shards < 1 || p.Spec.Shards > 16 {
		return resource.Quantity{}, "shards must be between 1 and 16"
	}
	if p.Spec.SlotsPerShard < 1 || p.Spec.SlotsPerShard > 16 {
		return resource.Quantity{}, "slotsPerShard must be between 1 and 16"
	}
	qty, err := resource.ParseQuantity(p.Spec.StorageSize)
	if err != nil {
		return resource.Quantity{}, fmt.Sprintf("storageSize %q is invalid: %v", p.Spec.StorageSize, err)
	}
	if qty.Sign() <= 0 {
		return resource.Quantity{}, "storageSize must be greater than zero"
	}
	return qty, ""
}

func (c *Controller) bkEnsureShard(ctx context.Context, p *BuildKitPool, index int32, storage resource.Quantity, res *buildkitResult) error {
	var errs []error
	name := buildkitShardName(p.Name, index)

	hash, err := c.ensureServerCertSecret(ctx, p.Name, index)
	if err != nil {
		errs = append(errs, fmt.Errorf("server certificate for %s: %w", name, err))
	}

	if err := c.bkEnsurePVC(ctx, p, index, storage, res); err != nil {
		errs = append(errs, fmt.Errorf("persistentvolumeclaim %s: %w", name, err))
	}
	if err := c.bkEnsureService(ctx, p, index); err != nil {
		errs = append(errs, fmt.Errorf("service %s: %w", name, err))
	}
	if hash != "" {
		if err := c.bkEnsureDeployment(ctx, p, index, hash); err != nil {
			errs = append(errs, fmt.Errorf("deployment %s: %w", name, err))
		}
	}
	if err := c.bkEnsureIngressPolicy(ctx, p, index); err != nil {
		errs = append(errs, fmt.Errorf("ingress networkpolicy %s: %w", name, err))
	}
	return errors.Join(errs...)
}

func (c *Controller) bkEnsurePVC(ctx context.Context, p *BuildKitPool, index int32, storage resource.Quantity, res *buildkitResult) error {
	name := buildkitShardName(p.Name, index)
	labels := shardLabels(p.Name, index)
	pvcs := c.client.CoreV1().PersistentVolumeClaims(c.config.Namespace)
	existing, err := pvcs.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		pvc := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.config.Namespace, Labels: labels},
			Spec: v1.PersistentVolumeClaimSpec{
				AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
				Resources:   v1.VolumeResourceRequirements{Requests: v1.ResourceList{v1.ResourceStorage: storage}},
			},
		}
		if p.Spec.StorageClassName != "" {
			sc := p.Spec.StorageClassName
			pvc.Spec.StorageClassName = &sc
		}
		_, err = pvcs.Create(ctx, pvc, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	existingQty := existing.Spec.Resources.Requests[v1.ResourceStorage]
	sameQty := existingQty.Cmp(storage) == 0
	if sameQty && tlsLabelsContain(existing.Labels, labels) {
		return nil
	}
	updated := existing.DeepCopy()
	updated.Labels = tlsMergeLabels(updated.Labels, labels)
	if !sameQty {
		if updated.Spec.Resources.Requests == nil {
			updated.Spec.Resources.Requests = v1.ResourceList{}
		}
		updated.Spec.Resources.Requests[v1.ResourceStorage] = storage
	}
	if _, err := pvcs.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		if res.Reason == "" {
			res.Reason = ReasonStorageUpdateFailed
			res.Message = err.Error()
		}
		return err
	}
	return nil
}

func (c *Controller) bkEnsureService(ctx context.Context, p *BuildKitPool, index int32) error {
	name := buildkitShardName(p.Name, index)
	labels := shardLabels(p.Name, index)
	desired := &v1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.config.Namespace, Labels: labels},
		Spec: v1.ServiceSpec{
			Type:     v1.ServiceTypeClusterIP,
			Selector: labels,
			Ports: []v1.ServicePort{{
				Name:       "grpc",
				Port:       1234,
				Protocol:   v1.ProtocolTCP,
				TargetPort: intstr.FromInt32(1234),
			}},
		},
	}
	services := c.client.CoreV1().Services(c.config.Namespace)
	existing, err := services.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = services.Create(ctx, desired, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	if existing.Spec.Type == desired.Spec.Type &&
		equality.Semantic.DeepEqual(existing.Spec.Selector, desired.Spec.Selector) &&
		equality.Semantic.DeepEqual(existing.Spec.Ports, desired.Spec.Ports) &&
		tlsLabelsContain(existing.Labels, labels) {
		return nil
	}
	updated := existing.DeepCopy()
	updated.Labels = tlsMergeLabels(updated.Labels, labels)
	updated.Spec.Type = desired.Spec.Type
	updated.Spec.Selector = desired.Spec.Selector
	updated.Spec.Ports = desired.Spec.Ports
	_, err = services.Update(ctx, updated, metav1.UpdateOptions{})
	return err
}

func (c *Controller) bkEnsureDeployment(ctx context.Context, p *BuildKitPool, index int32, tlsHash string) error {
	desired := bkDeployment(c.config, p.Name, index, tlsHash)
	deployments := c.client.AppsV1().Deployments(c.config.Namespace)
	existing, err := deployments.Get(ctx, desired.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = deployments.Create(ctx, desired, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	hash := desired.Spec.Template.Annotations[ConfigHashAnnotation]
	if hash != "" &&
		existing.Spec.Template.Annotations[ConfigHashAnnotation] == hash &&
		existing.Spec.Replicas != nil && *existing.Spec.Replicas == 1 &&
		tlsLabelsContain(existing.Labels, desired.Labels) {
		return nil
	}
	updated := existing.DeepCopy()
	updated.Labels = tlsMergeLabels(updated.Labels, desired.Labels)
	updated.Spec = desired.Spec
	_, err = deployments.Update(ctx, updated, metav1.UpdateOptions{})
	return err
}

func bkDeployment(config Config, buildkitPool string, index int32, tlsHash string) *appsv1.Deployment {
	name := buildkitShardName(buildkitPool, index)
	labels := shardLabels(buildkitPool, index)
	tlsMode := new(int32(0440))
	script := "sha256sum /tls/ca.crt /tls/tls.crt /tls/tls.key > /tmp/buildkit-tls.sha256\nexec rootlesskit buildkitd \"$@\"\n"
	port := intstr.FromInt32(1234)

	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: config.Namespace,
			Labels:    labels,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: new(int32(1)),
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType},
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: v1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      labels,
					Annotations: map[string]string{TLSHashAnnotation: tlsHash},
				},
				Spec: v1.PodSpec{
					AutomountServiceAccountToken: new(false),
					SecurityContext: &v1.PodSecurityContext{
						RunAsUser:  new(int64(1000)),
						RunAsGroup: new(int64(1000)),
						FSGroup:    new(int64(1000)),
					},
					Containers: []v1.Container{{
						Name:    "buildkit",
						Image:   config.BuildKitImage,
						Command: []string{"/bin/sh", "-ec", script, "buildkit"},
						Args: []string{
							"--addr=tcp://0.0.0.0:1234",
							"--tlscacert=/tls/ca.crt",
							"--tlscert=/tls/tls.crt",
							"--tlskey=/tls/tls.key",
							"--oci-worker-no-process-sandbox",
							"--oci-worker-gc=true",
							"--oci-worker-gc-keepstorage=2000,2000,14000",
						},
						SecurityContext: &v1.SecurityContext{
							SeccompProfile:  &v1.SeccompProfile{Type: v1.SeccompProfileTypeUnconfined},
							AppArmorProfile: &v1.AppArmorProfile{Type: v1.AppArmorProfileTypeUnconfined},
						},
						Resources: v1.ResourceRequirements{
							Requests: v1.ResourceList{
								v1.ResourceCPU:    resource.MustParse("250m"),
								v1.ResourceMemory: resource.MustParse("512Mi"),
							},
							Limits: v1.ResourceList{
								v1.ResourceCPU:    resource.MustParse("2"),
								v1.ResourceMemory: resource.MustParse("3Gi"),
							},
						},
						ReadinessProbe: &v1.Probe{
							ProbeHandler: v1.ProbeHandler{
								TCPSocket: &v1.TCPSocketAction{Port: port},
							},
						},
						LivenessProbe: &v1.Probe{
							ProbeHandler: v1.ProbeHandler{
								Exec: &v1.ExecAction{Command: []string{"sha256sum", "-c", "-s", "/tmp/buildkit-tls.sha256"}},
							},
							PeriodSeconds:    60,
							FailureThreshold: 2,
						},
						VolumeMounts: []v1.VolumeMount{
							{Name: "cache", MountPath: "/home/user/.local/share/buildkit"},
							{Name: "tls", MountPath: "/tls", ReadOnly: true},
						},
					}},
					Volumes: []v1.Volume{
						{
							Name: "cache",
							VolumeSource: v1.VolumeSource{
								PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: name},
							},
						},
						{
							Name: "tls",
							VolumeSource: v1.VolumeSource{
								Secret: &v1.SecretVolumeSource{
									SecretName:  name + "-server",
									DefaultMode: tlsMode,
								},
							},
						},
					},
				},
			},
		},
	}
	deployment.Spec.Template.Annotations[ConfigHashAnnotation] = bkConfigHash(deployment.Spec)
	return deployment
}

func bkConfigHash(spec appsv1.DeploymentSpec) string {
	data, err := json.Marshal(spec)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (c *Controller) bkEnsureIngressPolicy(ctx context.Context, p *BuildKitPool, index int32) error {
	port := intstr.FromInt32(1234)
	proto := v1.ProtocolTCP
	desired := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("builder-%s-%d", p.Name, index),
			Namespace: c.config.Namespace,
			Labels:    shardLabels(p.Name, index),
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: shardLabels(p.Name, index)},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{BuildKitPoolLabel: p.Name}},
					PodSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{BuilderLabel: buildkitShardID(p.Name, index)}},
				}},
				Ports: []networkingv1.NetworkPolicyPort{{Port: &port, Protocol: &proto}},
			}},
		},
	}
	return c.bkEnsureNetworkPolicy(ctx, desired)
}

func (c *Controller) bkEnsurePoolEgress(ctx context.Context, rp *RunnerPool, bp *BuildKitPool) error {
	ns := jobNamespace(rp.Name)
	namespace, err := c.client.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if namespace.Labels[OwnerLabel] != OwnerValue || namespace.Labels[PoolLabel] != rp.Name {
		return nil
	}
	var errs []error
	for index := int32(0); index < bp.Spec.Shards; index++ {
		policy := builderEgressPolicy(c.config.Namespace, ns, bp.Name, index)
		if err := c.bkEnsureNetworkPolicy(ctx, policy); err != nil {
			errs = append(errs, fmt.Errorf("egress networkpolicy %s/%s: %w", ns, policy.Name, err))
		}
	}
	return errors.Join(errs...)
}

func (c *Controller) bkEnsureNetworkPolicy(ctx context.Context, desired *networkingv1.NetworkPolicy) error {
	policies := c.client.NetworkingV1().NetworkPolicies(desired.Namespace)
	existing, err := policies.Get(ctx, desired.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = policies.Create(ctx, desired, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	if equality.Semantic.DeepEqual(existing.Spec, desired.Spec) && tlsLabelsContain(existing.Labels, desired.Labels) {
		return nil
	}
	updated := existing.DeepCopy()
	updated.Labels = tlsMergeLabels(updated.Labels, desired.Labels)
	updated.Spec = desired.Spec
	_, err = policies.Update(ctx, updated, metav1.UpdateOptions{})
	return err
}

func (c *Controller) bkCountReadyShards(ctx context.Context, p *BuildKitPool) (int32, error) {
	selector := fmt.Sprintf("%s=%s,%s=%s,%s=%s",
		OwnerLabel, OwnerValue, RoleLabel, RoleBuildKit, BuildKitPoolLabel, p.Name)
	list, err := c.client.CoreV1().Pods(c.config.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return 0, err
	}
	ready := make(map[int32]bool)
	for i := range list.Items {
		pod := &list.Items[i]
		if pod.DeletionTimestamp != nil || !podReady(pod) {
			continue
		}
		idx, err := strconv.ParseInt(pod.Labels[ShardLabel], 10, 32)
		if err != nil || idx < 0 || int32(idx) >= p.Spec.Shards {
			continue
		}
		ready[int32(idx)] = true
	}
	return int32(len(ready)), nil
}

func (c *Controller) bkCleanup(ctx context.Context, currentNames map[string]bool, valid map[string]bkPoolSpec, runnerPools []*RunnerPool) error {
	var errs []error
	selector := fmt.Sprintf("%s=%s,%s=%s", OwnerLabel, OwnerValue, RoleLabel, RoleBuildKit)

	shouldDelete := func(labels map[string]string) bool {
		pool := labels[BuildKitPoolLabel]
		if !currentNames[pool] {
			return true
		}
		spec, ok := valid[pool]
		if !ok {
			return false
		}
		idx, err := strconv.ParseInt(labels[ShardLabel], 10, 32)
		return err != nil || idx < 0 || int32(idx) >= spec.pool.Spec.Shards
	}

	listOpts := metav1.ListOptions{LabelSelector: selector}
	if list, err := c.client.AppsV1().Deployments(c.config.Namespace).List(ctx, listOpts); err != nil {
		errs = append(errs, err)
	} else {
		for i := range list.Items {
			d := &list.Items[i]
			if !shouldDelete(d.Labels) {
				continue
			}
			if err := c.client.AppsV1().Deployments(d.Namespace).Delete(ctx, d.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				errs = append(errs, err)
			}
		}
	}
	if list, err := c.client.CoreV1().Services(c.config.Namespace).List(ctx, listOpts); err != nil {
		errs = append(errs, err)
	} else {
		for i := range list.Items {
			s := &list.Items[i]
			if !shouldDelete(s.Labels) {
				continue
			}
			if err := c.client.CoreV1().Services(s.Namespace).Delete(ctx, s.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				errs = append(errs, err)
			}
		}
	}
	if list, err := c.client.CoreV1().Secrets(c.config.Namespace).List(ctx, listOpts); err != nil {
		errs = append(errs, err)
	} else {
		for i := range list.Items {
			s := &list.Items[i]
			if !shouldDelete(s.Labels) {
				continue
			}
			if err := c.client.CoreV1().Secrets(s.Namespace).Delete(ctx, s.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				errs = append(errs, err)
			}
		}
	}
	if list, err := c.client.CoreV1().PersistentVolumeClaims(c.config.Namespace).List(ctx, listOpts); err != nil {
		errs = append(errs, err)
	} else {
		for i := range list.Items {
			pvc := &list.Items[i]
			if !shouldDelete(pvc.Labels) {
				continue
			}
			if err := c.client.CoreV1().PersistentVolumeClaims(pvc.Namespace).Delete(ctx, pvc.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				errs = append(errs, err)
			}
		}
	}
	if list, err := c.client.NetworkingV1().NetworkPolicies(c.config.Namespace).List(ctx, listOpts); err != nil {
		errs = append(errs, err)
	} else {
		for i := range list.Items {
			np := &list.Items[i]
			if !shouldDelete(np.Labels) {
				continue
			}
			if err := c.client.NetworkingV1().NetworkPolicies(np.Namespace).Delete(ctx, np.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				errs = append(errs, err)
			}
		}
	}

	namespaces := make(map[string]*v1.Namespace)
	getNamespace := func(name string) *v1.Namespace {
		if ns, ok := namespaces[name]; ok {
			return ns
		}
		ns, err := c.client.CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			if !apierrors.IsNotFound(err) {
				errs = append(errs, err)
			}
			namespaces[name] = nil
			return nil
		}
		namespaces[name] = ns
		return ns
	}

	if list, err := c.client.NetworkingV1().NetworkPolicies(metav1.NamespaceAll).List(ctx, listOpts); err != nil {
		errs = append(errs, err)
	} else {
		for i := range list.Items {
			np := &list.Items[i]
			if np.Namespace == c.config.Namespace {
				continue
			}
			pool := np.Labels[BuildKitPoolLabel]
			remove := false
			if !currentNames[pool] {
				remove = true
			} else if spec, ok := valid[pool]; ok {
				idx, err := strconv.ParseInt(np.Labels[ShardLabel], 10, 32)
				switch {
				case err != nil || idx < 0 || int32(idx) >= spec.pool.Spec.Shards:
					remove = true
				default:
					ns := getNamespace(np.Namespace)
					if ns != nil && (ns.Labels[OwnerLabel] != OwnerValue || ns.Labels[BuildKitPoolLabel] != pool) {
						remove = true
					}
				}
			}
			if !remove {
				continue
			}
			if err := c.client.NetworkingV1().NetworkPolicies(np.Namespace).Delete(ctx, np.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				errs = append(errs, err)
			}
		}
	}

	// Remove client certificates belonging to deleted BuildKitPools.
	deletedSecretNamespaces := make(map[string]bool)
	for _, rp := range runnerPools {
		if rp.Spec.BuildKitPool != "" && !currentNames[rp.Spec.BuildKitPool] {
			deletedSecretNamespaces[jobNamespace(rp.Name)] = true
		}
	}
	if list, err := c.client.CoreV1().Namespaces().List(ctx, metav1.ListOptions{LabelSelector: BuildKitPoolLabel}); err != nil {
		errs = append(errs, err)
	} else {
		for i := range list.Items {
			ns := &list.Items[i]
			if pool := ns.Labels[BuildKitPoolLabel]; pool != "" && !currentNames[pool] {
				deletedSecretNamespaces[ns.Name] = true
			}
		}
	}
	for ns := range deletedSecretNamespaces {
		if err := c.client.CoreV1().Secrets(ns).Delete(ctx, BuildKitClientSecret, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
