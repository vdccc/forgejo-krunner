package kube

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
)

// ActiveProfiles returns the latest complete observation, keyed by reservation
// UID. Callers must not mutate this map or the profiles it contains.
func (s *Store) ActiveProfiles() map[string]profile.Job { return s.active }

// Issues exposes immutable, sanitized diagnostics by pool, replaced on observation.
func (s *Store) Issues() map[string]Issue { return s.issues }

func (s *Store) List(ctx context.Context) ([]core.Execution, error) {
	if err := s.id.Check(ctx, s.client); err != nil {
		return nil, err
	}
	selector := labels.SelectorFromSet(s.id.Labels(RoleRunner, "", ""))
	opts := metav1.ListOptions{LabelSelector: selector.String()}
	secrets, err := s.client.CoreV1().Secrets(s.id.Namespace).List(ctx, opts)
	if err != nil {
		return nil, secretError{err}
	}
	reservations := make([]*v1.Secret, len(secrets.Items))
	for i := range secrets.Items {
		secret := &secrets.Items[i]
		secret.Data = nil
		reservations[i] = secret
	}
	list, err := s.client.CoreV1().Pods(s.id.Namespace).List(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("list runner pods: %w", err)
	}
	pods := make([]*v1.Pod, len(list.Items))
	for i := range list.Items {
		pods[i] = &list.Items[i]
	}
	return s.Observe(reservations, pods)
}

// Observe joins complete, installation/role-filtered lister views. Secret
// metadata is sufficient. No cache objects are mutated or saved by the Store.
func (s *Store) Observe(secrets []*v1.Secret, pods []*v1.Pod) ([]core.Execution, error) {
	byName := make(map[string]*v1.Pod, len(pods))
	for _, pod := range pods {
		byName[pod.Name] = pod
	}
	obs := observation{now: s.now()}
	for _, secret := range secrets {
		if err := obs.include(s, &secret.ObjectMeta, byName[secret.Name]); err != nil {
			return nil, err
		}
		delete(byName, secret.Name)
	}
	// The Pod retains the launch snapshot and reservation UID. A missing
	// Secret must not make an occupied runner or builder slot appear free.
	for _, pod := range byName {
		m := pod.ObjectMeta
		m.UID = types.UID(m.Annotations[ReservationUIDAnnotation])
		if err := obs.include(s, &m, pod); err != nil {
			return nil, err
		}
	}
	s.active, s.issues = obs.active, obs.issues
	return obs.executions, nil
}

type observation struct {
	now        time.Time
	executions []core.Execution
	active     map[string]profile.Job
	issues     map[string]Issue
	latest     map[string]*v1.Pod
}

func (o *observation) include(s *Store, m *metav1.ObjectMeta, pod *v1.Pod) error {
	e, err := s.id.Execution(m)
	if err != nil {
		return err
	}
	p, err := launchInputs(m, e)
	if err != nil {
		return err
	}
	if pod != nil {
		if err := s.checkRunner(pod, e, m.Annotations[RunnerUIDLabel]); err != nil {
			return err
		}
		e.Phase = observedPhase(pod, e.Phase, o.now)
		if e.Phase == core.Running {
			o.diagnose(e.Pool, pod)
		}
	} else if e.Phase == core.Running {
		e.Phase = core.Starting // persisted intent; Stop must confirm live absence
	}
	if m.DeletionTimestamp != nil {
		e.Phase = core.Stopping
	}
	if o.active == nil {
		o.active = make(map[string]profile.Job)
	}
	o.active[e.UID] = p.Spec.Job
	o.executions = append(o.executions, e)
	return nil
}

func (s *Store) runnerLabels(e core.Execution) map[string]string {
	expected := s.id.Labels(RoleRunner, e.Pool, e.PoolUID)
	if b := e.Builder; b != nil {
		expected[BuildKitPoolLabel] = b.Pool
		expected[ShardLabel] = strconv.FormatInt(int64(b.Shard), 10)
	}
	return expected
}

func (s *Store) checkRunner(p *v1.Pod, e core.Execution, uid string) error {
	a := p.Annotations
	if a[ReservationUIDAnnotation] != e.UID || a[RegistrationIDAnnotation] != e.RegistrationID ||
		a[JobHandleAnnotation] != e.Job.Handle || (uid != "" && string(p.UID) != uid) {
		return core.ErrConflict
	}
	return s.id.CheckObject(p, s.id.Namespace, e.Key, p.UID, s.runnerLabels(e))
}

func observedPhase(p *v1.Pod, phase string, now time.Time) string {
	switch {
	case phase == core.Stopping || p.DeletionTimestamp != nil:
		return core.Stopping
	case finished(p, now):
		return core.Terminal
	default:
		return core.Running
	}
}

func finished(p *v1.Pod, now time.Time) bool {
	if p.Status.Phase == v1.PodSucceeded || p.Status.Phase == v1.PodFailed {
		return true
	}
	deadline, err := time.Parse(time.RFC3339Nano, p.Annotations[DeadlineAnnotation])
	return err == nil && !now.Before(deadline.Add(120*time.Second))
}
