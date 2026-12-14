package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/go-logr/logr"
	api "github.com/vdccc/forgejo-krunner/api/v1alpha1"
	"github.com/vdccc/forgejo-krunner/internal/operator"
	"github.com/vdccc/forgejo-krunner/internal/operator/workload"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	netv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type options struct {
	runners, credentialNamespace, podNamespace string
	pluginImage, jobImage, builderImage        string
	clusterDomain, probeAddress                string
	leaderElection, buildKit                   bool
}

var imageDigest = regexp.MustCompile(`^[^@\s]+@sha256:[a-f0-9]{64}$`)

func (o options) namespaces() ([]string, error) {
	out := strings.Split(o.runners, ",")
	if len(validation.IsDNS1123Label(o.credentialNamespace)) != 0 {
		return nil, errors.New("credential-namespace must be a Kubernetes namespace name")
	}
	if o.leaderElection && len(validation.IsDNS1123Label(o.podNamespace)) != 0 {
		return nil, errors.New("POD_NAMESPACE is required for leader election")
	}
	for i, ns := range out {
		ns = strings.TrimSpace(ns)
		if len(validation.IsDNS1123Label(ns)) != 0 || ns == o.credentialNamespace || ns == o.podNamespace {
			return nil, errors.New("runner-namespaces must name dedicated control namespaces outside the operator/credential namespaces")
		}
		out[i] = ns
	}
	slices.Sort(out)
	out = slices.Compact(out)
	if !imageDigest.MatchString(o.pluginImage) || !imageDigest.MatchString(o.jobImage) ||
		(o.buildKit && !imageDigest.MatchString(o.builderImage)) {
		return nil, errors.New("plugin, job, and enabled BuildKit images must be pinned by SHA-256 digest")
	}
	if len(validation.IsDNS1123Subdomain(o.clusterDomain)) != 0 {
		return nil, errors.New("cluster-domain must be a DNS name")
	}
	return out, nil
}

func certObject(kind string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(schema.GroupVersionKind{Group: "cert-manager.io", Version: "v1", Kind: kind})
	return obj
}

const (
	indexInstance = "krunner.instance"
	indexOwner    = "krunner.owner"
)

type events struct {
	client.Client
	credentialNamespace string
}

func (e events) requests(ctx context.Context, opts ...client.ListOption) []reconcile.Request {
	var runners api.ForgejoRunnerList
	if err := e.List(ctx, &runners, opts...); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "could not enqueue runners")
		return nil
	}
	out := make([]reconcile.Request, 0, len(runners.Items))
	for i := range runners.Items {
		out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&runners.Items[i])})
	}
	return out
}

func (e events) instance(ctx context.Context, obj client.Object) []reconcile.Request {
	return e.requests(ctx, client.MatchingFields{indexInstance: obj.GetName()})
}

func (e events) owned(ctx context.Context, obj client.Object) []reconcile.Request {
	if uid := obj.GetLabels()[workload.OwnerLabel]; uid != "" {
		return e.requests(ctx, client.MatchingFields{indexOwner: uid})
	}
	return nil
}

func (e events) input(ctx context.Context, obj client.Object) []reconcile.Request {
	if own := e.owned(ctx, obj); len(own) != 0 {
		return own
	}
	if obj.GetNamespace() != e.credentialNamespace {
		// Metadata only: input credentials are never read from the informer cache.
		var runners api.ForgejoRunnerList
		if err := e.List(ctx, &runners, client.InNamespace(obj.GetNamespace())); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "could not enqueue namespace runners")
			return nil
		}
		var out []reconcile.Request
		for i := range runners.Items {
			runner := &runners.Items[i]
			if ref := runner.Spec.Registration.ExistingSecret; ref != nil && ref.Name == obj.GetName() {
				out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(runner)})
			}
		}
		return out
	}
	var instances api.ForgejoInstanceList
	if err := e.List(ctx, &instances); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "could not enqueue credential dependents")
		return nil
	}
	var out []reconcile.Request
	for i := range instances.Items {
		inst := &instances.Items[i]
		match := inst.Spec.CAConfigMapName == obj.GetName()
		for _, grant := range inst.Spec.Grants {
			match = match || grant.APITokenSecretName == obj.GetName() || grant.JobPullSecret == obj.GetName()
		}
		if match {
			out = append(out, e.instance(ctx, inst)...)
		}
	}
	return out
}

func newManager(cfg *rest.Config, o options, namespaces []string, scheme *runtime.Scheme) (ctrl.Manager, error) {
	runnerCache := map[string]cache.Config{}
	inputCache := map[string]cache.Config{o.credentialNamespace: {}}
	for _, ns := range namespaces {
		runnerCache[ns] = cache.Config{}
		inputCache[ns] = cache.Config{}
	}
	byObject := map[client.Object]cache.ByObject{
		&api.ForgejoRunner{}: {Namespaces: runnerCache},
		&corev1.Secret{}:     {Namespaces: inputCache},
		&corev1.ConfigMap{}:  {Namespaces: inputCache},
	}
	if o.buildKit {
		pkiCache := map[string]cache.Config{o.credentialNamespace: {}}
		byObject[certObject("Certificate")] = cache.ByObject{Namespaces: pkiCache}
		byObject[certObject("Issuer")] = cache.ByObject{Namespaces: pkiCache}
	}
	return ctrl.NewManager(cfg, ctrl.Options{
		Scheme: scheme, Metrics: metrics.Options{BindAddress: "0"},
		HealthProbeBindAddress: o.probeAddress,
		LeaderElection:         o.leaderElection, LeaderElectionNamespace: o.podNamespace,
		LeaderElectionID: "forgejo-krunner-operator.krunner.vdccc.github.io",
		Cache:            cache.Options{ByObject: byObject, ReaderFailOnMissingInformer: true},
		Client:           client.Options{Cache: &client.CacheOptions{DisableFor: []client.Object{&corev1.Secret{}}}},
	})
}

func wire(ctx context.Context, mgr ctrl.Manager, o options, namespaces []string) error {
	indexer := mgr.GetFieldIndexer()
	if err := indexer.IndexField(ctx, &api.ForgejoRunner{}, indexInstance, func(obj client.Object) []string {
		return []string{obj.(*api.ForgejoRunner).Spec.InstanceRef}
	}); err != nil {
		return err
	}
	if err := indexer.IndexField(ctx, &api.ForgejoRunner{}, indexOwner, func(obj client.Object) []string {
		return []string{string(obj.GetUID())}
	}); err != nil {
		return err
	}
	if err := ctrl.NewControllerManagedBy(mgr).For(&api.ForgejoInstance{}).Complete(
		&operator.InstanceReconciler{Client: mgr.GetClient()},
	); err != nil {
		return err
	}
	event := events{Client: mgr.GetClient(), credentialNamespace: o.credentialNamespace}
	owned := handler.EnqueueRequestsFromMapFunc(event.owned)
	input := handler.EnqueueRequestsFromMapFunc(event.input)
	controller := ctrl.NewControllerManagedBy(mgr).For(&api.ForgejoRunner{}).
		Watches(&api.ForgejoInstance{}, handler.EnqueueRequestsFromMapFunc(event.instance)).
		WatchesMetadata(&corev1.Secret{}, input).
		WatchesMetadata(&corev1.ConfigMap{}, input).
		WatchesMetadata(&appsv1.Deployment{}, owned).
		WatchesMetadata(&corev1.Namespace{}, owned).
		WatchesMetadata(&corev1.ServiceAccount{}, owned).
		WatchesMetadata(&corev1.ResourceQuota{}, owned).
		WatchesMetadata(&netv1.NetworkPolicy{}, owned).
		WatchesMetadata(&rbacv1.RoleBinding{}, owned)
	if o.buildKit {
		controller = controller.WatchesMetadata(&corev1.PersistentVolumeClaim{}, owned).
			WatchesMetadata(&corev1.Service{}, owned).
			WatchesMetadata(certObject("Certificate"), owned).
			WatchesMetadata(certObject("Issuer"), owned)
	}
	return controller.Complete(&operator.Reconciler{
		Client: mgr.GetClient(), Reader: mgr.GetAPIReader(), RunnerNamespaces: namespaces,
		CredentialNamespace: o.credentialNamespace, PluginImage: o.pluginImage, JobImage: o.jobImage,
		BuildKitImage: o.builderImage, ClusterDomain: o.clusterDomain, EnableBuildKit: o.buildKit,
	})
}

func run(o options) error {
	ns, err := o.namespaces()
	if err != nil {
		return err
	}
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return err
	}
	if err := api.AddToScheme(scheme); err != nil {
		return err
	}
	cfg, err := ctrl.GetConfig()
	if err != nil {
		return err
	}
	mgr, err := newManager(cfg, o, ns, scheme)
	if err != nil {
		return err
	}
	ctx := ctrl.SetupSignalHandler()
	if err := wire(ctx, mgr, o, ns); err != nil {
		return err
	}
	if err := mgr.AddHealthzCheck("health", healthz.Ping); err != nil {
		return err
	}
	if err := mgr.AddReadyzCheck("ready", healthz.Ping); err != nil {
		return err
	}
	return mgr.Start(ctx)
}

func main() {
	o := options{podNamespace: os.Getenv("POD_NAMESPACE")}
	flag.StringVar(&o.runners, "runner-namespaces", "", "comma-separated, admin-managed runner control namespaces")
	flag.StringVar(&o.credentialNamespace, "credential-namespace", o.podNamespace, "admin-managed namespace containing credentials and private CAs")
	flag.StringVar(&o.pluginImage, "plugin-image", "", "digest-pinned existing Forgejo Runner plugin image")
	flag.StringVar(&o.jobImage, "job-image", "", "digest-pinned existing KRunner job image")
	flag.StringVar(&o.builderImage, "buildkit-image", "", "digest-pinned rootless BuildKit image")
	flag.StringVar(&o.clusterDomain, "cluster-domain", "cluster.local", "Kubernetes DNS suffix")
	flag.StringVar(&o.probeAddress, "health-probe-bind-address", ":8081", "health and readiness probe address")
	flag.BoolVar(&o.leaderElection, "leader-elect", true, "use a Kubernetes Lease for one active manager")
	flag.BoolVar(&o.buildKit, "enable-buildkit", false, "watch cert-manager resources and permit BuildKit for grants that allow it")
	flag.Parse()
	ctrl.SetLogger(logr.FromSlogHandler(slog.NewJSONHandler(os.Stderr, nil)))
	if err := run(o); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
