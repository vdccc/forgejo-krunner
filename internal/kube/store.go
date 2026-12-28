package kube

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

const (
	JobIDAnnotation          = prefix + "job-id"
	JobAttemptAnnotation     = prefix + "job-attempt"
	JobHandleAnnotation      = prefix + "job-handle"
	RepoIDAnnotation         = prefix + "repo-id"
	BuildKitShardAnnotation  = prefix + "buildkit-shard"
	PhaseAnnotation          = prefix + "phase"
	RegistrationIDAnnotation = prefix + "registration-id"
	RunnerUUIDAnnotation     = prefix + "runner-uuid"
	LabelAnnotation          = prefix + "label"
	ImageAnnotation          = prefix + "image"
	PoolGenerationAnnotation = prefix + "pool-generation"
	ReservationUIDAnnotation = prefix + "reservation-uid"
	JobNamespaceAnnotation   = prefix + "job-namespace"
	LaunchAnnotation         = prefix + "launch"
	StartedAnnotation        = prefix + "started"
	DeadlineAnnotation       = prefix + "deadline"

	RunnerPodPrefix          = "runner-"
	RunnerRegistrationPrefix = "krunner-e-"
	RunnerDescriptionPrefix  = "forgejo-krunner:"
	KeyToken                 = "token"
	KeyConfig                = "config.yml"
)

// LaunchInputs is the nonsecret pool snapshot pinned before registration.
type LaunchInputs struct {
	PoolUID          string                 `json:"poolUID"`
	Generation       int64                  `json:"generation"`
	Label            string                 `json:"label"`
	Image            string                 `json:"image"`
	Builder          string                 `json:"builder,omitempty"`
	Namespace        string                 `json:"namespace"`
	RunnerImage      string                 `json:"runnerImage"`
	PluginImage      string                 `json:"pluginImage"`
	ForgejoURL       string                 `json:"forgejoURL"`
	ImagePullSecrets []string               `json:"imagePullSecrets,omitempty"`
	TrustBundle      string                 `json:"trustBundle,omitempty"`
	BaseConfig       string                 `json:"baseConfig"`
	Spec             poolapi.RunnerPoolSpec `json:"spec"`
}

// Store uses live reads for mutation. The resolver supplies read-only snapshots
// of pools eligible for new work; recovery never depends on a pool still existing.
// A single lifecycle worker owns the Store and its observation snapshots.
type Store struct {
	client  kubernetes.Interface
	id      Identity
	resolve func(string) (LaunchInputs, bool)
	now     func() time.Time
	issues  map[string]Issue
	active  map[string]profile.Job
	// BeforeLaunch revalidates the planner's inputs immediately before a
	// reservation or a launch intent. Set once before the worker starts.
	BeforeLaunch func(context.Context, core.Assignment) error
	mutations    uint64
}

func NewStore(client kubernetes.Interface, id Identity, resolve func(string) (LaunchInputs, bool)) *Store {
	return &Store{client: client, id: id, resolve: resolve, now: time.Now}
}

// Mutations increments on attempted writes, including lost acknowledgements.
// Only the lifecycle worker may compare it across an Apply call.
func (s *Store) Mutations() uint64 { return s.mutations }

// ReservationKey is independent of pool selection so one handle cannot be
// registered twice after a pool rename or label change.
func (id Identity) ReservationKey(handle string) string {
	sum := sha256.Sum256([]byte(id.Installation + "\x00" + handle))
	return RunnerPodPrefix + hex.EncodeToString(sum[:12])
}

// Registration derives both identifiers from the same 24-digit lowercase digest.
func (id Identity) Registration(uid, digest string) (name, marker string) {
	return RunnerRegistrationPrefix + digest, RunnerDescriptionPrefix + id.Installation + ":" + uid + ":" + digest
}

func (s *Store) newSecret(ctx context.Context, a core.Assignment) (*v1.Secret, error) {
	p, ok := s.resolve(a.Pool)
	if !ok || p.PoolUID == "" || p.PoolUID != a.PoolUID || p.Generation < 1 || p.Generation != a.Generation {
		return nil, core.ErrConflict
	}
	job := a.Job
	if a.Pool == "" || job.Handle == "" || p.Label == "" || len(job.Labels) != 1 || job.Labels[0] != p.Label {
		return nil, core.ErrConflict
	}
	if !p.valid(s.id) {
		return nil, core.ErrConflict
	}
	p.BaseConfig = s.id.Release + "-runner-config"
	launch, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("encode launch settings: %w", err)
	}
	labels := s.id.Labels(RoleRunner, a.Pool, a.PoolUID)
	annotations := map[string]string{
		JobIDAnnotation:          strconv.FormatInt(job.ID, 10),
		JobAttemptAnnotation:     strconv.FormatInt(job.Attempt, 10),
		JobHandleAnnotation:      job.Handle,
		RepoIDAnnotation:         strconv.FormatInt(job.RepoID, 10),
		PoolGenerationAnnotation: strconv.FormatInt(p.Generation, 10),
		LabelAnnotation:          p.Label,
		ImageAnnotation:          p.Image,
		PhaseAnnotation:          core.Reserved,
		LaunchAnnotation:         string(launch),
	}
	if (p.Builder != "") != (a.Builder != nil) {
		return nil, core.ErrConflict
	}
	if b := a.Builder; b != nil {
		if b.Pool != p.Builder || b.Shard < 0 {
			return nil, core.ErrConflict
		}
		shard := strconv.FormatInt(int64(b.Shard), 10)
		labels[BuildKitPoolLabel], labels[ShardLabel] = b.Pool, shard
		annotations[BuildKitShardAnnotation] = b.Pool + "/" + shard
	}
	config, err := s.runnerConfig(ctx, p.BaseConfig, p.Spec.TimeoutSeconds)
	if err != nil {
		return nil, err
	}
	return &v1.Secret{ObjectMeta: metav1.ObjectMeta{
		Namespace: s.id.Namespace, Name: s.id.ReservationKey(job.Handle),
		Labels: labels, Annotations: annotations,
	}, Type: v1.SecretTypeOpaque, Data: map[string][]byte{KeyConfig: config}}, nil
}

// Reserve grants permission to register only on an acknowledged create. Even
// an exact read-back after a lost response may belong to another creator.
func (s *Store) Reserve(ctx context.Context, a core.Assignment) (core.Reservation, bool, error) {
	if err := s.id.Check(ctx, s.client); err != nil {
		return core.Reservation{}, false, err
	}
	want, err := s.newSecret(ctx, a)
	if err != nil {
		return core.Reservation{}, false, err
	}
	if pod, err := s.client.CoreV1().Pods(s.id.Namespace).Get(ctx, want.Name, metav1.GetOptions{}); err == nil {
		return s.existingRunner(ctx, pod, a)
	} else if !apierrors.IsNotFound(err) {
		return core.Reservation{}, false, fmt.Errorf("check runner name: %w", err)
	}
	secrets := s.client.CoreV1().Secrets(s.id.Namespace)
	if s.BeforeLaunch != nil {
		if err := s.BeforeLaunch(ctx, a); err != nil {
			return core.Reservation{}, false, err
		}
	}
	s.mutations++
	secret, err := secrets.Create(ctx, want, metav1.CreateOptions{})
	created := err == nil
	if err != nil {
		if !apierrors.IsAlreadyExists(err) && !uncertainWrite(err) {
			return core.Reservation{}, false, secretError{err}
		}
		secret, err = secrets.Get(ctx, want.Name, metav1.GetOptions{})
		if err != nil {
			return core.Reservation{}, false, fmt.Errorf("reserve: %w: %w", core.ErrAmbiguous, secretError{err})
		}
	}
	e, err := s.id.Execution(&secret.ObjectMeta)
	if err != nil || e.Job.Handle != a.Job.Handle || e.Pool != a.Pool || e.PoolUID != a.PoolUID {
		return core.Reservation{}, false, core.ErrConflict
	}
	if created && (e.Phase != core.Reserved || !unbound(secret) || secret.DeletionTimestamp != nil) {
		return core.Reservation{}, false, core.ErrConflict
	}
	return core.Reservation{Execution: e}, created, nil
}

// Never provision a credential under a pre-existing, unverified Pod.
func (s *Store) existingRunner(ctx context.Context, pod *v1.Pod, a core.Assignment) (core.Reservation, bool, error) {
	secret, err := s.client.CoreV1().Secrets(s.id.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return core.Reservation{}, false, core.ErrConflict
	}
	if err != nil {
		return core.Reservation{}, false, secretError{err}
	}
	e, err := s.id.Execution(&secret.ObjectMeta)
	if err != nil || e.Job.Handle != a.Job.Handle || e.PoolUID != a.PoolUID || e.Pool != a.Pool ||
		s.checkRunner(pod, e, secret.Annotations[RunnerUIDLabel]) != nil {
		return core.Reservation{}, false, core.ErrConflict
	}
	e.Phase = observedPhase(pod, e.Phase, s.now())
	return core.Reservation{Execution: e}, false, nil
}

// Execution decodes a reservation from metadata only, without retaining its
// credential or relying on current pool settings.
func (id Identity) Execution(m *metav1.ObjectMeta) (core.Execution, error) {
	var e core.Execution
	a := m.Annotations
	e.Pool, e.PoolUID = m.Labels[PoolLabel], m.Labels[PoolUIDLabel]
	if e.Pool == "" || e.PoolUID == "" || a[JobHandleAnnotation] == "" || a[LabelAnnotation] == "" {
		return core.Execution{}, core.ErrConflict
	}
	generation, err := strconv.ParseInt(a[PoolGenerationAnnotation], 10, 64)
	if err != nil || generation < 1 || !profile.ValidImageDigest(a[ImageAnnotation]) {
		return core.Execution{}, core.ErrConflict
	}
	e.Generation = generation
	e.Job, err = reservationJob(a)
	if err != nil {
		return core.Execution{}, err
	}
	expected := id.Labels(RoleRunner, e.Pool, e.PoolUID)
	if binding := a[BuildKitShardAnnotation]; binding != "" {
		pool, index, _ := strings.Cut(binding, "/")
		shard, err := strconv.ParseInt(index, 10, 32)
		if pool == "" || err != nil || shard < 0 {
			return core.Execution{}, core.ErrConflict
		}
		e.Builder = &core.BuilderAssignment{Pool: pool, Shard: int32(shard)}
		expected[BuildKitPoolLabel], expected[ShardLabel] = pool, index
	}
	e.Key = id.ReservationKey(e.Job.Handle)
	if err := id.CheckObject(m, id.Namespace, e.Key, m.UID, expected); err != nil {
		return core.Execution{}, err
	}
	e.UID, e.Since = string(m.UID), m.CreationTimestamp.Time
	e.Name, e.Marker = id.Registration(e.UID, strings.TrimPrefix(e.Key, RunnerPodPrefix))
	e.Phase, e.RegistrationID = a[PhaseAnnotation], a[RegistrationIDAnnotation]
	if !validBinding(e.Phase, e.RegistrationID, a[RunnerUUIDAnnotation]) {
		return core.Execution{}, core.ErrConflict
	}
	return e, nil
}

func reservationJob(a map[string]string) (core.Job, error) {
	id, idErr := strconv.ParseInt(a[JobIDAnnotation], 10, 64)
	attempt, attemptErr := strconv.ParseInt(a[JobAttemptAnnotation], 10, 64)
	repo, repoErr := strconv.ParseInt(a[RepoIDAnnotation], 10, 64)
	if idErr != nil || attemptErr != nil || repoErr != nil {
		return core.Job{}, core.ErrConflict
	}
	return core.Job{ID: id, Attempt: attempt, RepoID: repo,
		Handle: a[JobHandleAnnotation], Labels: []string{a[LabelAnnotation]}}, nil
}

func validBinding(phase, id, uuid string) bool {
	switch phase {
	case core.Reserved:
		return id == "" && uuid == ""
	case core.Bound, core.Starting, core.Running:
		return id != "" && uuid != ""
	case core.Stopping, core.Terminal:
		return (id != "") == (uuid != "")
	}
	return false
}

func (s *Store) lookup(ctx context.Context, e core.Execution) (*v1.Secret, error) {
	if e.UID == "" || e.Job.Handle == "" || e.Key != s.id.ReservationKey(e.Job.Handle) {
		return nil, core.ErrConflict
	}
	secret, err := s.client.CoreV1().Secrets(s.id.Namespace).Get(ctx, e.Key, metav1.GetOptions{})
	if err != nil {
		return nil, secretError{err}
	}
	live, err := s.id.Execution(&secret.ObjectMeta)
	if err != nil || live.UID != e.UID || live.Job.Handle != e.Job.Handle || live.Generation != e.Generation ||
		live.Pool != e.Pool || live.PoolUID != e.PoolUID || secret.ResourceVersion == "" {
		return nil, core.ErrConflict
	}
	return secret, nil
}

func unbound(secret *v1.Secret) bool {
	return len(secret.Data) == 1 && len(secret.Data[KeyConfig]) != 0
}

// Bind performs one resourceVersion-guarded transition. It never writes over a
// token, even if a caller repeats the same registration after a restart.
func (s *Store) Bind(ctx context.Context, r core.Reservation, reg core.Registration) error {
	if reg.ID == "" || reg.UUID == "" || reg.Token == "" {
		return core.ErrConflict
	}
	if err := s.id.Check(ctx, s.client); err != nil {
		return err
	}
	secret, err := s.lookup(ctx, r.Execution)
	if err != nil {
		return err
	}
	if secret.DeletionTimestamp != nil || secret.Annotations[PhaseAnnotation] != core.Reserved || !unbound(secret) {
		return core.ErrConflict
	}
	if _, err := s.client.CoreV1().Pods(s.id.Namespace).Get(ctx, r.Key, metav1.GetOptions{}); err == nil {
		return core.ErrConflict
	} else if !apierrors.IsNotFound(err) {
		return fmt.Errorf("check runner absence: %w", err)
	}
	s.mutations++
	secret.Annotations[PhaseAnnotation] = core.Bound
	secret.Annotations[RegistrationIDAnnotation] = reg.ID
	secret.Annotations[RunnerUUIDAnnotation] = reg.UUID
	secret.Data[KeyToken] = []byte(reg.Token)
	secret.Immutable = new(true)
	_, err = s.client.CoreV1().Secrets(s.id.Namespace).Update(ctx, secret, metav1.UpdateOptions{})
	switch {
	case err == nil:
		return nil
	case apierrors.IsConflict(err):
		return fmt.Errorf("bind: %w: %w", core.ErrConflict, secretError{err})
	case !uncertainWrite(err):
		return secretError{err}
	}

	live, readErr := s.lookup(ctx, r.Execution)
	if readErr != nil {
		return fmt.Errorf("bind: %w: %w", core.ErrAmbiguous, readErr)
	}
	if live.Annotations[PhaseAnnotation] != core.Bound || live.Annotations[RegistrationIDAnnotation] != reg.ID ||
		live.Annotations[RunnerUUIDAnnotation] != reg.UUID || string(live.Data[KeyToken]) != reg.Token {
		return fmt.Errorf("bind: %w: %w", core.ErrAmbiguous, secretError{err})
	}
	return nil
}

// Release follows confirmed remote and job cleanup by the lifecycle coordinator.
// A live runner Pod still holds the Secret, even while terminating.
func (s *Store) Release(ctx context.Context, e core.Execution) error {
	if err := s.id.Check(ctx, s.client); err != nil {
		return err
	}
	secret, err := s.lookup(ctx, e)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if secret.Annotations[RegistrationIDAnnotation] != e.RegistrationID {
		return core.ErrConflict
	}
	pod, err := s.client.CoreV1().Pods(s.id.Namespace).Get(ctx, e.Key, metav1.GetOptions{})
	if err == nil {
		if pod.Annotations[ReservationUIDAnnotation] != e.UID {
			return core.ErrConflict
		}
		return core.ErrPending
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("check runner absence: %w", err)
	}
	if secret.Annotations[StartedAnnotation] != "" {
		if secret.Annotations[PhaseAnnotation] != core.Stopping {
			return core.ErrPending
		}
		p, err := launchInputs(&secret.ObjectMeta, e)
		if err != nil {
			return err
		}
		if err := s.stopJobs(ctx, e, p.Namespace, secret.Annotations[RunnerUIDLabel]); err != nil {
			return err
		}
	}
	labels := s.runnerLabels(e)
	secrets := s.client.CoreV1().Secrets(s.id.Namespace)
	s.mutations++
	err = DeleteOwned(ctx, s.id, secret, s.id.Namespace, e.Key, types.UID(e.UID), labels, secrets.Delete)
	if err == nil {
		return nil
	}
	if errors.Is(err, core.ErrConflict) || !uncertainWrite(err) {
		return secretError{err}
	}
	_, readErr := s.lookup(ctx, e)
	if apierrors.IsNotFound(readErr) {
		return nil
	}
	if readErr != nil {
		return fmt.Errorf("release: %w: %w", core.ErrAmbiguous, readErr)
	}
	return fmt.Errorf("release: %w: %w", core.ErrAmbiguous, secretError{err})
}

func uncertainWrite(err error) bool {
	status, ok := errors.AsType[*apierrors.StatusError](err)
	return !ok || status.Status().Code >= 500 || apierrors.IsTimeout(err)
}

// Kubernetes admission errors can echo the submitted Secret, including its
// handle and token. Preserve the cause for classification, not for rendering.
type secretError struct{ cause error }

func (e secretError) Error() string {
	return "reservation Secret request failed: " + string(apierrors.ReasonForError(e.cause))
}

func (e secretError) Unwrap() error { return e.cause }
