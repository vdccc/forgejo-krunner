// Package operator provisions runners; it never receives or executes jobs.
package operator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	api "github.com/vdccc/forgejo-krunner/api/v1alpha1"
	"github.com/vdccc/forgejo-krunner/internal/forgejoapi"
	"github.com/vdccc/forgejo-krunner/internal/operator/buildkit"
	"github.com/vdccc/forgejo-krunner/internal/operator/workload"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const finalizer = "krunner.vdccc.github.io/runner-cleanup"
const orphanAnnotation = "krunner.vdccc.github.io/orphan-registration"

type Reconciler struct {
	client.Client
	Reader                                                                   client.Reader
	RunnerNamespaces                                                         []string
	CredentialNamespace, PluginImage, JobImage, BuildKitImage, ClusterDomain string
	EnableBuildKit                                                           bool
}

type InstanceReconciler struct{ client.Client }

func (r *InstanceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var i api.ForgejoInstance
	if err := r.Get(ctx, req.NamespacedName, &i); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	old := i.DeepCopy()
	c := metav1.Condition{Type: "Ready", Status: metav1.ConditionTrue, ObservedGeneration: i.Generation, Reason: "Configured", Message: "Configuration is valid; credentials are checked on use"}
	if !valid(&i) {
		c.Status = metav1.ConditionFalse
		c.Reason = "InvalidConfiguration"
		c.Message = "Expected an HTTPS base URL and exact, unique repository grants"
	}
	meta.SetStatusCondition(&i.Status.Conditions, c)
	i.Status.ObservedGeneration = i.Generation
	if equality.Semantic.DeepEqual(old.Status, i.Status) {
		return ctrl.Result{}, nil
	}
	return ctrl.Result{}, r.Status().Update(ctx, &i)
}

func valid(i *api.ForgejoInstance) bool {
	if forgejoapi.ValidateBaseURL(i.Spec.BaseURL) != nil {
		return false
	}
	seen := map[string]bool{}
	for _, g := range i.Spec.Grants {
		if forgejoapi.ValidateRepository(g.Repository) != nil || seen[g.Repository] || len(g.Namespaces) == 0 {
			return false
		}
		seen[g.Repository] = true
	}
	return true
}

type state struct {
	*Reconciler
	ctx      context.Context
	reader   client.Reader
	runner   *api.ForgejoRunner
	instance api.ForgejoInstance
	grant    api.RepositoryGrant
	config   workload.Config
	builder  buildkit.Config
}

type pending struct {
	reason, message string
	delay           time.Duration
}

func (p *pending) Error() string           { return p.reason + ": " + p.message }
func wait(reason, message string) error    { return &pending{reason, message, 5 * time.Second} }
func blocked(reason, message string) error { return &pending{reason, message, 0} }

func (s *state) condition(name string, ok bool, reason, msg string) {
	status := metav1.ConditionFalse
	if ok {
		status = metav1.ConditionTrue
	}
	meta.SetStatusCondition(&s.runner.Status.Conditions, metav1.Condition{Type: name, Status: status, ObservedGeneration: s.runner.Generation, Reason: reason, Message: msg})
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if !slices.Contains(r.RunnerNamespaces, req.Namespace) || req.Namespace == r.CredentialNamespace {
		return ctrl.Result{}, nil
	}
	reader := r.Reader
	if reader == nil {
		reader = r.Client
	}
	var f api.ForgejoRunner
	if err := reader.Get(ctx, req.NamespacedName, &f); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if f.UID == "" {
		return ctrl.Result{}, errors.New("runner lacks an identity")
	}
	if !controllerutil.ContainsFinalizer(&f, finalizer) {
		if !f.DeletionTimestamp.IsZero() {
			return ctrl.Result{}, nil
		}
		controllerutil.AddFinalizer(&f, finalizer)
		return ctrl.Result{RequeueAfter: time.Millisecond}, r.Update(ctx, &f)
	}
	old := f.DeepCopy()
	names := workload.NamesFor(f.Namespace, f.Name, f.UID)
	s := &state{Reconciler: r, reader: reader, ctx: ctx, runner: &f, config: workload.Config{Names: names, RunnerNamespace: f.Namespace, OwnerUID: f.UID, Label: f.Spec.Label, PluginImage: r.PluginImage, JobImage: r.JobImage, TokenKey: "token", Replicas: 1},
		builder: buildkit.Config{Name: names.Runner, Namespace: names.Builder, PKINamespace: r.CredentialNamespace, JobsNamespace: names.Jobs, OwnerUID: string(f.UID), ClusterDomain: r.ClusterDomain, Image: r.BuildKitImage}}
	f.Status.ObservedGeneration = f.Generation
	var err error
	if !f.DeletionTimestamp.IsZero() {
		err = s.cleanup()
		if err == nil {
			controllerutil.RemoveFinalizer(&f, finalizer)
			return ctrl.Result{}, r.Update(ctx, &f)
		}
	} else {
		err = s.sync()
	}
	result := ctrl.Result{}
	var p *pending
	switch {
	case err == nil:
		s.condition("Ready", true, "Available", "Runner deployment is available")
	case errors.As(err, &p):
		s.condition("Ready", false, p.reason, p.message)
		result.RequeueAfter = p.delay
		err = nil
	default:
		reason := "ReconcileFailed"
		if !f.DeletionTimestamp.IsZero() {
			reason = "CleanupBlocked"
		}
		s.condition("Ready", false, reason, "Unable to reconcile resources; retrying")
		// Server validation errors can echo Secret data. Do not send them to logs.
		err = fmt.Errorf("%s: %s", reason, apierrors.ReasonForError(err))
	}
	if !equality.Semantic.DeepEqual(old.Status, f.Status) {
		if updateErr := r.Status().Update(ctx, &f); updateErr != nil {
			return ctrl.Result{}, updateErr
		}
	}
	return result, err
}

func (s *state) authorize() error {
	f := s.runner
	key := client.ObjectKey{Name: f.Spec.InstanceRef}
	err := s.reader.Get(s.ctx, key, &s.instance)
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	i := &s.instance
	if err == nil && i.DeletionTimestamp.IsZero() && valid(i) && (f.Status.InstanceUID == "" || f.Status.InstanceUID == i.UID && f.Status.BaseURL == i.Spec.BaseURL) {
		for _, g := range i.Spec.Grants {
			if g.Repository != f.Spec.Repository || !slices.Contains(g.Namespaces, f.Namespace) {
				continue
			}
			if f.Spec.BuildKit != nil && (!g.AllowBuildKit || !s.EnableBuildKit) {
				break
			}
			reg := f.Spec.Registration
			allowed := reg.Managed && reg.ExistingSecret == nil && g.APITokenSecretName != ""
			if !reg.Managed && reg.ExistingSecret != nil {
				for _, a := range g.ExistingRunners {
					if a.Namespace == f.Namespace && a.SecretName == reg.ExistingSecret.Name && a.UUID != "" {
						allowed = true
						s.config.RunnerUUID = a.UUID
						break
					}
				}
			}
			if !allowed {
				break
			}
			s.grant = g
			f.Status.InstanceUID = i.UID
			f.Status.BaseURL = i.Spec.BaseURL
			s.config.ForgejoURL = i.Spec.BaseURL
			s.config.JobEgress = g.JobEgress
			s.builder.Egress = g.BuildKitEgress
			s.condition("Authorized", true, "Granted", "The instance permits this namespace and repository")
			return nil
		}
	}
	s.condition("Authorized", false, "ScopeDenied", "No matching instance grant for this identity or builder")
	if err := s.drain(); err != nil {
		return err
	}
	if err := s.revoke(); err != nil {
		return err
	}
	return blocked("ScopeDenied", "Runner stopped; check namespace, instance identity, repository and builder grants")
}

func (s *state) sync() error {
	f := s.runner
	if err := s.authorize(); err != nil {
		return err
	}
	if f.Spec.Suspend {
		if err := s.drain(); err != nil {
			return err
		}
		return blocked("Suspended", "Runner polling is suspended")
	}
	if f.Spec.BuildKit == nil && f.Status.BuildKit != nil {
		if err := s.drain(); err != nil {
			return err
		}
		if err := s.removeBuilder(); err != nil {
			return err
		}
		f.Status.BuildKit = nil
		f.Status.BuildKitEndpoint = ""
	}
	if bk := f.Spec.BuildKit; bk != nil {
		if bk.CacheSize != "" {
			if q, err := resource.ParseQuantity(bk.CacheSize); err != nil || q.Sign() <= 0 {
				return blocked("InvalidStorage", "Provide a positive cache size")
			}
		}
		s.builder.CacheSize = bk.CacheSize
		s.builder.StorageClassName = bk.StorageClassName
		s.builder.RetainCache = bk.RetainCache
		s.config.BuildKitOn = true
		s.config.BuildKitClientSecret = buildkit.ClientDestinationName(s.builder)
		f.Status.BuildKit = bk.DeepCopy()
	}
	if err := s.namespace(workload.JobNamespace(s.config), &f.Status.JobNamespaceUID); err != nil {
		return err
	}
	f.Status.JobNamespace = s.config.Names.Jobs
	if err := s.pullCredentials(); err != nil {
		return err
	}
	if err := s.applyAll(workload.JobResources(s.config)); err != nil {
		return err
	}
	if s.config.BuildKitOn {
		if err := s.syncBuilder(); err != nil {
			s.condition("BuildKitReady", false, "Pending", "Waiting for builder and validated TLS")
			return err
		}
		s.condition("BuildKitReady", true, "Available", "Builder is available with verified credentials")
	} else {
		meta.RemoveStatusCondition(&f.Status.Conditions, "BuildKitReady")
	}
	if err := s.credentials(); err != nil {
		s.condition("CredentialsReady", false, "Pending", "Waiting for a valid runner credential")
		return err
	}
	s.condition("CredentialsReady", true, "Configured", "Runner credential is available")
	objs := workload.RunnerResources(s.config)
	if err := s.applyAll(objs); err != nil {
		return err
	}
	return s.available(objs[len(objs)-1].(*appsv1.Deployment))
}

func (s *state) available(dep *appsv1.Deployment) error {
	var d appsv1.Deployment
	if err := s.reader.Get(s.ctx, client.ObjectKeyFromObject(dep), &d); err != nil {
		return err
	}
	if d.Generation != d.Status.ObservedGeneration || d.Status.AvailableReplicas != 1 || d.Status.UpdatedReplicas != 1 {
		return wait("RollingOut", "Waiting for the current deployment revision")
	}
	return nil
}

func (s *state) stopDeployment(key client.ObjectKey) error {
	var d appsv1.Deployment
	err := s.reader.Get(s.ctx, key, &d)
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if err == nil {
		if err := s.check(&d); err != nil {
			return err
		}
		if d.Spec.Replicas == nil || *d.Spec.Replicas != 0 {
			old := d.DeepCopy()
			d.Spec.Replicas = new(int32(0))
			if err := s.Patch(s.ctx, &d, client.MergeFromWithOptions(old, client.MergeFromWithOptimisticLock{})); err != nil {
				return err
			}
			return wait("Draining", "Stopping the deployment before changing dependencies")
		}
		if d.Status.ObservedGeneration < d.Generation || d.Status.Replicas != 0 {
			return wait("Draining", "Waiting for deployment shutdown")
		}
	}
	return nil
}

func (s *state) drain() error {
	key := client.ObjectKey{Namespace: s.runner.Namespace, Name: s.config.Names.Runner}
	if err := s.stopDeployment(key); err != nil {
		return err
	}
	// Deployment replica counts can already exclude a terminating pod.
	var pods corev1.PodList
	if err := s.reader.List(s.ctx, &pods, client.InNamespace(key.Namespace), client.MatchingLabels{workload.OwnerLabel: string(s.runner.UID)}); err != nil {
		return err
	}
	if len(pods.Items) > 0 {
		return wait("Draining", "Waiting for the runner and plugin to exit")
	}
	return nil
}
