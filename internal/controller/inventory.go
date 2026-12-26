package controller

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/cache"
)

// Config returns a read-only control-namespace object. The caller validates
// ownership appropriate to the source (Helm, runtime, or an external CA).
func (o *observer) Config(name string) (*v1.ConfigMap, error) {
	if err := o.controlStatus(); err != nil {
		return nil, err
	}
	if !o.configIDs[name] || name == "" {
		return nil, core.ErrConflict
	}
	return o.configs.Get(name)
}

func (o *observer) grants() (*v1.ConfigMap, error) {
	id := o.c.id
	anchor, err := o.Config(id.Release + "-identity")
	if err != nil {
		return nil, fmt.Errorf("observe installation anchor: %w", err)
	}
	if string(anchor.UID) != id.Installation || anchor.DeletionTimestamp != nil || !id.HelmOwned(anchor) ||
		anchor.Immutable == nil || !*anchor.Immutable || len(anchor.Data)+len(anchor.BinaryData) != 0 {
		return nil, fmt.Errorf("invalid installation anchor: %w", core.ErrConflict)
	}
	cm, err := o.configs.Get(id.Release + "-grants")
	if err != nil {
		return nil, fmt.Errorf("observe release grants: %w", err)
	}
	if cm.DeletionTimestamp != nil || !id.HelmOwned(cm) {
		return nil, fmt.Errorf("invalid release grants: %w", core.ErrConflict)
	}
	return cm, nil
}

func (o *observer) Managed() (managedPools, error) {
	cm, err := o.grants()
	if err != nil {
		return managedPools{}, err
	}
	var managed managedPools
	if json.Unmarshal([]byte(cm.Data["managed.json"]), &managed) != nil ||
		managed.RunnerPools == nil || managed.BuildKitPools == nil {
		return managedPools{}, fmt.Errorf("invalid managed pool inventory: %w", core.ErrConflict)
	}
	return managed, nil
}

func (o *observer) Pools() (*infrastructure, error) {
	cm, err := o.grants()
	if err != nil {
		return nil, err
	}
	return o.c.decodePools(o.poolObjects(o.runners), o.poolObjects(o.builders), cm.Data["grants.json"])
}

// Only the slice is local. decodePools converts to owned typed objects before
// any defaulting, reconciliation, or modification of status.
func (o *observer) poolObjects(index cache.Indexer) []unstructured.Unstructured {
	objects := index.List()
	items := make([]unstructured.Unstructured, 0, len(objects))
	hash := o.c.id.ReleaseHash()
	for _, obj := range objects {
		u := obj.(*unstructured.Unstructured)
		if u.GetNamespace() == o.c.id.Namespace && u.GetLabels()[kube.ReleaseLabel] == hash {
			items = append(items, *u)
		}
	}
	return items
}

// Executions feeds the single-writer Store without fetching credentials. A
// failed job watch still allows the worker to recover its control-plane view
// and revoke a stale grant, but Synced stays false until all watches recover.
func (o *observer) Executions() ([]core.Execution, error) {
	if _, err := o.grants(); err != nil {
		return nil, err
	}
	secrets, err := o.secrets.List(o.runner)
	if err != nil {
		return nil, fmt.Errorf("observe reservations: %w", err)
	}
	pods, err := o.pods.List(o.runner)
	if err != nil {
		return nil, fmt.Errorf("observe runners: %w", err)
	}
	return o.c.store.Observe(secrets, pods)
}

func builderIndexes() cache.Indexers {
	return cache.Indexers{
		kube.PoolUIDLabel: func(obj any) ([]string, error) {
			return indexKey(obj.(metav1.Object).GetLabels()[kube.PoolUIDLabel])
		},
		kube.BuilderLabel: func(obj any) ([]string, error) {
			l := obj.(metav1.Object).GetLabels()
			if pool, shard := l[kube.BuildKitPoolLabel], l[kube.ShardLabel]; pool != "" && shard != "" {
				return indexKey(pool + "-" + shard)
			}
			return indexKey(l[kube.BuilderLabel])
		},
	}
}

func executionIndexes() cache.Indexers {
	indexes := builderIndexes()
	indexes[kube.JobHandleAnnotation] = func(obj any) ([]string, error) {
		return indexKey(obj.(metav1.Object).GetAnnotations()[kube.JobHandleAnnotation])
	}
	indexes[kube.ReservationUIDAnnotation] = func(obj any) ([]string, error) {
		m := obj.(metav1.Object)
		if m.GetLabels()[kube.RoleLabel] == kube.RoleJob {
			return indexKey(m.GetLabels()[kube.ReservationUIDAnnotation])
		}
		if _, secret := obj.(*v1.Secret); secret && m.GetLabels()[kube.RoleLabel] == kube.RoleRunner {
			return indexKey(string(m.GetUID()))
		}
		return indexKey(m.GetAnnotations()[kube.ReservationUIDAnnotation])
	}
	indexes[kube.RunnerUIDLabel] = func(obj any) ([]string, error) {
		m := obj.(metav1.Object)
		if m.GetLabels()[kube.RoleLabel] == kube.RoleJob {
			return indexKey(m.GetLabels()[kube.RunnerUIDLabel])
		}
		if _, pod := obj.(*v1.Pod); pod && m.GetLabels()[kube.RoleLabel] == kube.RoleRunner {
			return indexKey(string(m.GetUID()))
		}
		return indexKey(m.GetAnnotations()[kube.RunnerUIDLabel])
	}
	return indexes
}

func indexKey(value string) ([]string, error) {
	if value == "" {
		return nil, nil
	}
	return []string{value}, nil
}

// A fresh metadata value also avoids keeping a pointer into a full SecretList.
// Never retain kubectl's last-applied annotation, which can embed Secret data.
func executionMeta(m metav1.ObjectMeta) metav1.ObjectMeta {
	a := m.Annotations
	m.ManagedFields, m.Annotations = nil, nil
	if m.Labels[kube.RoleLabel] != kube.RoleRunner {
		return m
	}
	m.Annotations = make(map[string]string, len(a))
	for _, key := range [...]string{
		kube.JobIDAnnotation, kube.JobAttemptAnnotation, kube.JobHandleAnnotation, kube.RepoIDAnnotation,
		kube.BuildKitShardAnnotation, kube.PhaseAnnotation, kube.RegistrationIDAnnotation, kube.RunnerUUIDAnnotation,
		kube.LabelAnnotation, kube.ImageAnnotation, kube.PoolGenerationAnnotation, kube.ReservationUIDAnnotation,
		kube.LaunchAnnotation, kube.StartedAnnotation, kube.DeadlineAnnotation, kube.RunnerUIDLabel,
	} {
		if value, ok := a[key]; ok {
			m.Annotations[key] = value
		}
	}
	return m
}

func (o *observer) trim(obj any) (any, error) {
	switch v := obj.(type) {
	case *v1.Secret:
		return &v1.Secret{ObjectMeta: executionMeta(v.ObjectMeta)}, nil
	case *v1.Pod:
		pod := &v1.Pod{ObjectMeta: executionMeta(v.ObjectMeta)}
		pod.Status.Phase = v.Status.Phase
		if v.Labels[kube.RoleLabel] == kube.RoleJob {
			return pod, nil
		}
		for _, c := range v.Status.Conditions {
			if c.Type == v1.PodReady || c.Type == v1.PodScheduled {
				pod.Status.Conditions = append(pod.Status.Conditions, v1.PodCondition{
					Type: c.Type, Status: c.Status, Reason: c.Reason,
				})
			}
		}
		pod.Status.ContainerStatuses = waitingContainers(v.Status.ContainerStatuses)
		pod.Status.InitContainerStatuses = waitingContainers(v.Status.InitContainerStatuses)
		return pod, nil
	case *v1.ConfigMap:
		if !o.configIDs[v.Name] {
			return &v1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: v.Namespace, Name: v.Name}}, nil
		}
	}
	return obj, nil
}

func waitingContainers(statuses []v1.ContainerStatus) []v1.ContainerStatus {
	var waiting []v1.ContainerStatus
	for i := range statuses {
		c := &statuses[i]
		if w := c.State.Waiting; w != nil && !c.Ready {
			waiting = append(waiting, v1.ContainerStatus{Name: c.Name,
				State: v1.ContainerState{Waiting: &v1.ContainerStateWaiting{Reason: w.Reason}}})
		}
	}
	return waiting
}

func (o *observer) eventKey(obj any) (poolKey, bool) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	m, ok := obj.(metav1.Object)
	if !ok {
		return poolKey{}, true // missing tombstone identity requires a resync
	}
	l := m.GetLabels()
	switch v := obj.(type) {
	case *unstructured.Unstructured:
		return poolKey{v.GetKind(), v.GetName()}, l[kube.ReleaseLabel] == o.c.id.ReleaseHash()
	case *v1.ConfigMap:
		return poolKey{"ConfigMap", v.Name}, o.configIDs[v.Name]
	}
	if l[kube.OwnerLabel] != kube.OwnerValue || l[kube.InstallationLabel] != o.c.id.Installation {
		return poolKey{}, false
	}
	switch l[kube.RoleLabel] {
	case kube.RoleJob:
		o.mu.RLock()
		w := o.jobs[m.GetNamespace()]
		o.mu.RUnlock()
		return poolKey{"Execution", l[kube.PoolLabel]}, w != nil && w.uid == l[kube.PoolUIDLabel]
	case kube.RoleRunner:
		return poolKey{"Execution", l[kube.PoolLabel]}, true
	case kube.RoleBuildKit:
		return poolKey{"BuildKitPool", l[kube.BuildKitPoolLabel]}, true
	default:
		return poolKey{}, true
	}
}

func (o *observer) notify(obj any) {
	if key, ok := o.eventKey(obj); ok {
		o.changed(key)
	}
}

func (o *observer) update(old, current any) {
	before, was := o.eventKey(old)
	after, now := o.eventKey(current)
	if was && (!now || before != after) {
		o.changed(before)
	}
	if now && (!was || before != after || inventoryChanged(old, current)) {
		o.changed(after)
	}
}

// ResourceVersion and managedFields alone do not change eligibility. For
// Secrets, however, a new revision may be the only sign of a changed key.
func inventoryChanged(old, current any) bool {
	a, b := old.(metav1.Object), current.(metav1.Object)
	if a.GetUID() != b.GetUID() || a.GetGeneration() != b.GetGeneration() ||
		!a.GetDeletionTimestamp().Equal(b.GetDeletionTimestamp()) || !slices.Equal(a.GetFinalizers(), b.GetFinalizers()) ||
		!maps.Equal(a.GetLabels(), b.GetLabels()) || !maps.Equal(a.GetAnnotations(), b.GetAnnotations()) {
		return true
	}
	equal := equality.Semantic.DeepEqual
	switch v := current.(type) {
	case *unstructured.Unstructured:
		return !equal(old.(*unstructured.Unstructured).Object["spec"], v.Object["spec"])
	case *v1.ConfigMap:
		prev := old.(*v1.ConfigMap)
		return !maps.Equal(prev.Data, v.Data) || !equal(prev.BinaryData, v.BinaryData) || !equal(prev.Immutable, v.Immutable)
	case *v1.Pod:
		return !equal(old.(*v1.Pod).Status, v.Status)
	case *appsv1.Deployment:
		prev := old.(*appsv1.Deployment)
		return !equal(prev.Spec, v.Spec) || !equal(prev.Status, v.Status)
	case *v1.Service:
		return !equal(old.(*v1.Service).Spec, v.Spec)
	case *v1.PersistentVolumeClaim:
		prev := old.(*v1.PersistentVolumeClaim)
		return !equal(prev.Spec, v.Spec) || !equal(prev.Status, v.Status)
	}
	return a.GetResourceVersion() != b.GetResourceVersion()
}
