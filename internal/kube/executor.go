package kube

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validate/content"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var _ core.Executor = (*Store)(nil)

func (s *Store) liveRunner(ctx context.Context, e core.Execution, uid string) (*v1.Pod, error) {
	pod, err := s.client.CoreV1().Pods(s.id.Namespace).Get(ctx, e.Key, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read runner pod: %w", err)
	}
	if err := s.checkRunner(pod, e, uid); err != nil {
		return nil, err
	}
	return pod, nil
}

// Start commits create intent before touching Pods. Only that successful CAS
// permits a create, even if a later GET sees neither a Pod nor a completion.
func (s *Store) Start(ctx context.Context, r core.Reservation) error {
	if err := s.id.Check(ctx, s.client); err != nil {
		return err
	}
	secret, err := s.lookup(ctx, r.Execution)
	if err != nil {
		return err
	}
	e, err := s.id.Execution(&secret.ObjectMeta)
	if err != nil || secret.DeletionTimestamp != nil || e.Generation != r.Generation ||
		(r.RegistrationID != "" && r.RegistrationID != e.RegistrationID) {
		return core.ErrConflict
	}
	pod, err := s.liveRunner(ctx, e, secret.Annotations[RunnerUIDLabel])
	if err != nil {
		return err
	}
	if e.Phase == core.Starting || e.Phase == core.Running {
		if pod == nil {
			return core.ErrAmbiguous
		}
		return nil
	}
	if e.Phase != core.Bound || pod != nil || len(secret.Data[KeyToken]) == 0 || len(secret.Data[KeyConfig]) == 0 {
		return core.ErrConflict
	}
	p, err := launchInputs(&secret.ObjectMeta, e)
	if err != nil || !p.valid(s.id) {
		return core.ErrConflict
	}
	current, ok := s.resolve(e.Pool)
	if !ok || current.PoolUID != e.PoolUID || current.Generation != e.Generation || current.Namespace != p.Namespace ||
		current.Label != p.Label || current.Image != p.Image || current.Builder != p.Builder {
		return core.ErrConflict
	}
	if s.BeforeLaunch != nil {
		if err := s.BeforeLaunch(ctx, e.Assignment); err != nil {
			return err
		}
	}
	s.mutations++
	return s.launch(ctx, secret, &p, e)
}

func (s *Store) launch(ctx context.Context, secret *v1.Secret, p *LaunchInputs, e core.Execution) error {
	now := s.now().UTC()
	deadline := now.Add(time.Duration(p.Spec.TimeoutSeconds+60) * time.Second)
	secret.Annotations[StartedAnnotation] = now.Format(time.RFC3339Nano)
	secret.Annotations[DeadlineAnnotation] = deadline.Format(time.RFC3339Nano)
	secret.Annotations[PhaseAnnotation] = core.Starting
	want, err := s.runnerPod(secret, p, e)
	if err != nil {
		return err
	}
	intent, err := s.persist(ctx, secret)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	pod, err := s.client.CoreV1().Pods(s.id.Namespace).Create(ctx, want, metav1.CreateOptions{})
	if err != nil {
		if !apierrors.IsAlreadyExists(err) && !uncertainWrite(err) {
			return fmt.Errorf("create runner pod: %w", secretError{err})
		}
		pod, err = s.liveRunner(ctx, e, "")
		if err != nil {
			return err
		}
		if pod == nil {
			return core.ErrAmbiguous
		}
	}
	if err := s.checkRunner(pod, e, ""); err != nil {
		return err
	}
	intent.Annotations[PhaseAnnotation] = core.Running
	intent.Annotations[RunnerUIDLabel] = string(pod.UID)
	_, err = s.persist(ctx, intent)
	return err
}

func (s *Store) persist(ctx context.Context, secret *v1.Secret) (*v1.Secret, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	live, err := s.client.CoreV1().Secrets(s.id.Namespace).Update(ctx, secret, metav1.UpdateOptions{})
	switch {
	case apierrors.IsConflict(err):
		return nil, fmt.Errorf("persist phase: %w: %w", core.ErrConflict, secretError{err})
	case err != nil && uncertainWrite(err):
		return nil, fmt.Errorf("persist phase: %w: %w", core.ErrAmbiguous, secretError{err})
	case err != nil:
		return nil, secretError{err}
	case live.UID != secret.UID || live.Annotations[PhaseAnnotation] != secret.Annotations[PhaseAnnotation]:
		return nil, core.ErrConflict
	}
	return live, nil
}

// Stop never infers disappearance from a DELETE acknowledgement. The runner
// must vanish before its sidecar can no longer create more environments.
func (s *Store) Stop(ctx context.Context, e core.Execution) error {
	s.mutations++
	if err := s.id.Check(ctx, s.client); err != nil {
		return err
	}
	secret, err := s.lookup(ctx, e)
	if apierrors.IsNotFound(err) {
		return s.stopUntracked(ctx, e)
	}
	if err != nil {
		return err
	}
	a := secret.Annotations
	if a[RegistrationIDAnnotation] != e.RegistrationID {
		return core.ErrConflict
	}
	pod, err := s.liveRunner(ctx, e, a[RunnerUIDLabel])
	if err != nil {
		return err
	}
	if !canStop(e.Phase, a[PhaseAnnotation], pod, s.now()) {
		return core.ErrPending
	}
	if pod != nil {
		a[RunnerUIDLabel] = string(pod.UID)
	}
	if a[PhaseAnnotation] != core.Stopping {
		a[PhaseAnnotation] = core.Stopping
		if _, err := s.persist(ctx, secret); err != nil {
			return err
		}
	}
	if pod != nil {
		return s.deleteRunner(ctx, e, pod)
	}
	if a[StartedAnnotation] == "" {
		return nil
	}
	p, err := launchInputs(&secret.ObjectMeta, e)
	if err != nil {
		return err
	}
	return s.stopJobs(ctx, e, p.Namespace, a[RunnerUIDLabel])
}

func canStop(observed, stored string, pod *v1.Pod, now time.Time) bool {
	switch observed {
	case core.Bound, core.Reserved:
		return pod == nil && stored == observed
	case core.Starting:
		return pod == nil && (stored == core.Starting || stored == core.Running)
	case core.Stopping:
		return stored == core.Stopping || (pod != nil && pod.DeletionTimestamp != nil)
	case core.Terminal:
		return pod == nil || finished(pod, now)
	case core.Running:
		return stored == core.Running || stored == core.Starting
	}
	return false
}

func (s *Store) stopUntracked(ctx context.Context, e core.Execution) error {
	pod, err := s.liveRunner(ctx, e, "")
	if err != nil {
		return err
	}
	if pod == nil {
		// Both local records disappeared since observation. Recheck jobs
		// only if the same pool still authorizes a namespace; otherwise
		// recovery and the remote sweep must finish on fresh inventories.
		p, ok := s.resolve(e.Pool)
		if !ok || p.PoolUID != e.PoolUID {
			return core.ErrPending
		}
		return s.stopJobs(ctx, e, p.Namespace, "")
	}
	if !canStop(e.Phase, pod.Annotations[PhaseAnnotation], pod, s.now()) {
		return core.ErrPending
	}
	return s.deleteRunner(ctx, e, pod)
}

func (s *Store) deleteRunner(ctx context.Context, e core.Execution, pod *v1.Pod) error {
	if pod.DeletionTimestamp == nil {
		pods := s.client.CoreV1().Pods(s.id.Namespace)
		if err := DeleteOwned(ctx, s.id, pod, s.id.Namespace, e.Key, pod.UID, s.runnerLabels(e), pods.Delete); err != nil {
			return fmt.Errorf("delete runner pod: %w", err)
		}
	}
	return core.ErrPending
}

// CanReap rejects mismatched names, foreign installations and incomplete
// markers. A replacement local attempt with the same digest is also protected.
func (s *Store) CanReap(ctx context.Context, r core.RemoteRunner) (bool, error) {
	digest, ok := strings.CutPrefix(r.Name, RunnerRegistrationPrefix)
	if !r.Ephemeral || !ok || !validDigest(digest) {
		return false, nil
	}
	marker, ok := strings.CutPrefix(r.Marker, RunnerDescriptionPrefix+s.id.Installation+":")
	uid, suffix, found := strings.Cut(marker, ":")
	if !ok || !found || uid == "" || len(content.IsLabelValue(uid)) != 0 || suffix != digest {
		return false, nil
	}
	key := RunnerPodPrefix + digest
	_, err := s.client.CoreV1().Secrets(s.id.Namespace).Get(ctx, key, metav1.GetOptions{})
	if err == nil {
		return false, nil
	}
	if !apierrors.IsNotFound(err) {
		return false, secretError{err}
	}
	_, err = s.client.CoreV1().Pods(s.id.Namespace).Get(ctx, key, metav1.GetOptions{})
	if !apierrors.IsNotFound(err) {
		return false, err
	}
	if err := s.id.Check(ctx, s.client); err != nil {
		return false, err
	}
	return true, nil
}

func validDigest(digest string) bool {
	if len(digest) != 24 || digest != strings.ToLower(digest) {
		return false
	}
	var sum [12]byte
	_, err := hex.Decode(sum[:], []byte(digest))
	return err == nil
}
