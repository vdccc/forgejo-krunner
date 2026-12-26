package controller

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
)

// The planning worker owns Start, WatchJobs and Executions. Informer callbacks
// only invalidate work; readers of the cache must not modify returned objects.
type observer struct {
	c       *Controller
	changed func(poolKey)
	wg      sync.WaitGroup

	control   []*resourceWatch
	runners   cache.Indexer
	builders  cache.Indexer
	configs   listers.ConfigMapNamespaceLister
	secrets   listers.SecretLister
	pods      listers.PodLister
	runner    labels.Selector
	configIDs map[string]bool

	mu   sync.RWMutex // Synced may run concurrently with grant changes.
	jobs map[string]*jobWatch
}

type jobWatch struct {
	*resourceWatch
	uid    string
	cancel context.CancelFunc
	done   chan struct{}
}

// HasSynced is sticky after the first LIST. Track watch health separately,
// including failures that client-go retries inside its reflector loop.
type resourceWatch struct {
	informer cache.SharedIndexInformer
	handler  cache.ResourceEventHandlerRegistration
	state    atomic.Int32
	streams  sync.WaitGroup
}

const (
	watchConnected int32 = iota + 1
	watchFailed
	watchDenied
)

func newObserver(c *Controller, changed func(poolKey)) (*observer, error) {
	id := c.id
	ns := id.Namespace
	o := &observer{c: c, changed: changed, jobs: make(map[string]*jobWatch),
		runner: labels.SelectorFromSet(id.Labels(kube.RoleRunner, "", "")),
		configIDs: map[string]bool{
			id.Release + "-identity": true, id.Release + "-grants": true,
			id.Release + "-maintenance": true, id.Release + "-runner-config": true,
			id.Release + "-trust": true, c.config.ForgejoCAConfigMap: true,
		}}
	release := kube.ReleaseLabel + "=" + id.ReleaseHash()
	owned := kube.OwnerLabel + "=" + kube.OwnerValue + "," + kube.InstallationLabel + "=" + id.Installation
	builder := labels.FormatLabels(id.Labels(kube.RoleBuildKit, "", ""))
	pods := owned + "," + kube.RoleLabel + " in (" + kube.RoleRunner + "," + kube.RoleBuildKit + ")"
	secrets := owned + "," + kube.RoleLabel + " in (" + kube.RoleRunner + "," + kube.RoleBuildKit + "," + kube.RoleController + ")"

	client := c.client.CoreV1()
	rp := c.dyn.Resource(poolapi.RunnerPoolGVR).Namespace(ns)
	bp := c.dyn.Resource(poolapi.BuildKitPoolGVR).Namespace(ns)
	runners := observeResource(o, rp, &unstructured.Unstructured{}, release, nil)
	builders := observeResource(o, bp, &unstructured.Unstructured{}, release, nil)
	configs := observeResource(o, client.ConfigMaps(ns), &v1.ConfigMap{}, "", nil)
	reservations := observeResource(o, client.Secrets(ns), &v1.Secret{}, secrets, executionIndexes())
	workers := observeResource(o, client.Pods(ns), &v1.Pod{}, pods, executionIndexes())
	o.control = []*resourceWatch{runners, builders, configs, reservations, workers,
		observeResource(o, c.client.AppsV1().Deployments(ns), &appsv1.Deployment{}, builder, builderIndexes()),
		observeResource(o, client.Services(ns), &v1.Service{}, builder, builderIndexes()),
		observeResource(o, client.PersistentVolumeClaims(ns), &v1.PersistentVolumeClaim{}, builder, builderIndexes()),
	}
	for _, w := range o.control {
		if err := o.configure(w); err != nil {
			return nil, err
		}
	}
	o.runners, o.builders = runners.informer.GetIndexer(), builders.informer.GetIndexer()
	o.configs = listers.NewConfigMapLister(configs.informer.GetIndexer()).ConfigMaps(ns)
	o.secrets = listers.NewSecretLister(reservations.informer.GetIndexer())
	o.pods = listers.NewPodLister(workers.informer.GetIndexer())
	return o, nil
}

type watchClient[L runtime.Object] interface {
	List(context.Context, metav1.ListOptions) (L, error)
	Watch(context.Context, metav1.ListOptions) (watch.Interface, error)
}

// Use the same namespace-bound client and selector for every page and every
// reconnect. A successful empty relist must recover without needing an Add.
func observeResource[L runtime.Object](o *observer, client watchClient[L], example runtime.Object,
	selector string, indexes cache.Indexers,
) *resourceWatch {
	w := &resourceWatch{}
	lw := &cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
			opts.LabelSelector = selector
			return client.List(ctx, opts)
		},
		WatchFuncWithContext: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
			opts.LabelSelector = selector
			stream, err := client.Watch(ctx, opts)
			if err != nil {
				o.watchError(ctx, w, err)
				return nil, err
			}
			if opts.SendInitialEvents == nil || !*opts.SendInitialEvents {
				o.connected(w)
			}
			return o.monitor(ctx, w, stream), nil
		},
	}
	source := cache.ToListWatcherWithWatchListSemantics(lw, o.c.client)
	w.informer = cache.NewSharedIndexInformer(source, example, 0, indexes)
	return w
}

func (o *observer) configure(w *resourceWatch) error {
	if err := w.informer.SetTransform(o.trim); err != nil {
		return fmt.Errorf("configure inventory transform: %w", err)
	}
	err := w.informer.SetWatchErrorHandlerWithContext(func(ctx context.Context, _ *cache.Reflector, err error) {
		o.watchError(ctx, w, err)
	})
	if err != nil {
		return fmt.Errorf("configure inventory errors: %w", err)
	}
	w.handler, err = w.informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: o.notify, UpdateFunc: o.update, DeleteFunc: o.notify,
	})
	if err != nil {
		return fmt.Errorf("configure inventory events: %w", err)
	}
	return nil
}

func (o *observer) connected(w *resourceWatch) {
	if w.state.Swap(watchConnected) >= watchFailed {
		o.changed(poolKey{})
	}
}

func (o *observer) watchError(ctx context.Context, w *resourceWatch, err error) {
	if ctx.Err() != nil {
		return
	}
	state := watchFailed
	if apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err) {
		state = watchDenied
	}
	if w.state.Swap(state) != state {
		o.changed(poolKey{})
	}
}

// Reflectors can consume in-stream Error events without invoking their error
// handler. Invalidate the snapshot before forwarding the failure. Unlike
// watch.Filter this relay also stops if the consumer leaves mid-delivery.
func (o *observer) monitor(ctx context.Context, w *resourceWatch, stream watch.Interface) watch.Interface {
	out := make(chan watch.Event)
	proxy := watch.NewProxyWatcher(out)
	w.streams.Go(func() {
		defer close(out)
		defer stream.Stop()
		stop := proxy.StopChan()
		for {
			var event watch.Event
			var ok bool
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			case event, ok = <-stream.ResultChan():
				if !ok {
					w.state.CompareAndSwap(watchConnected, 0)
					return
				}
			}

			o.checkEvent(ctx, w, &event)
			select {
			case out <- event:
			case <-stop:
				return
			case <-ctx.Done():
				return
			}
		}
	})
	return proxy
}

func (o *observer) checkEvent(ctx context.Context, w *resourceWatch, event *watch.Event) {
	switch event.Type {
	case watch.Error:
		err := apierrors.FromObject(event.Object)
		o.watchError(ctx, w, err)
		event.Object = &metav1.Status{Status: metav1.StatusFailure, Reason: apierrors.ReasonForError(err)}
	case watch.Bookmark:
		// In streaming-list mode an HTTP success is not a complete list.
		m, ok := event.Object.(metav1.Object)
		if ok && m.GetAnnotations()[metav1.InitialEventsAnnotationKey] == "true" {
			o.connected(w)
		}
	}
}

func (w *resourceWatch) run(ctx context.Context) {
	w.informer.RunWithContext(ctx)
	w.streams.Wait()
}

func (o *observer) Start(ctx context.Context) error {
	for _, w := range o.control {
		o.wg.Go(func() { w.run(ctx) })
	}
	return waitForInventory(ctx, func() error {
		// During startup a reflector may reject streaming-list negotiation
		// and retry with LIST/WATCH. Do not exit between those two requests.
		err := o.controlStatus()
		if err == core.ErrUnavailable {
			return core.ErrPending
		}
		return err
	})
}

// Wait joins all informers and their streams after cancellation.
func (o *observer) Wait() { o.wg.Wait() }

func waitForInventory(ctx context.Context, status func() error) error {
	return wait.PollUntilContextTimeout(ctx, 10*time.Millisecond, 30*time.Second, true,
		func(ctx context.Context) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			err := status()
			if err == core.ErrPending {
				return false, nil
			}
			return err == nil, err
		})
}

func (w *resourceWatch) status() error {
	switch w.state.Load() {
	case watchDenied:
		return core.ErrForbidden
	case watchFailed:
		return core.ErrUnavailable
	case watchConnected:
		if w.handler.HasSynced() && !w.informer.IsStopped() {
			return nil
		}
	}
	return core.ErrPending
}

func (o *observer) controlStatus() error {
	for _, w := range o.control {
		if err := w.status(); err != nil {
			return err
		}
	}
	return nil
}

func (o *observer) jobStatus() error {
	o.mu.RLock()
	defer o.mu.RUnlock()
	for _, w := range o.jobs {
		if err := w.status(); err != nil {
			return err
		}
	}
	return nil
}

func (o *observer) Synced() bool {
	_, err := o.grants()
	return err == nil && o.jobStatus() == nil
}

// WatchJobs takes the complete map of currently authorized namespaces to pool
// UIDs. A changed grant cannot inherit the previous pool's cached inventory.
func (o *observer) WatchJobs(ctx context.Context, namespaces map[string]string) error {
	for ns, w := range o.jobs {
		if namespaces[ns] != w.uid {
			w.cancel()
			<-w.done
			o.mu.Lock()
			delete(o.jobs, ns)
			o.mu.Unlock()
		}
	}
	for ns, uid := range namespaces {
		if ns == "" || ns == o.c.id.Namespace || uid == "" {
			return core.ErrConflict
		}
		if o.jobs[ns] != nil {
			continue
		}
		selector := labels.FormatLabels(o.c.id.Labels(kube.RoleJob, "", uid))
		pods := o.c.client.CoreV1().Pods(ns)
		w := observeResource(o, pods, &v1.Pod{}, selector, executionIndexes())
		if err := o.configure(w); err != nil {
			return err
		}
		jobCtx, cancel := context.WithCancel(ctx)
		job := &jobWatch{resourceWatch: w, uid: uid, cancel: cancel, done: make(chan struct{})}
		o.mu.Lock()
		o.jobs[ns] = job
		o.mu.Unlock()
		o.wg.Go(func() {
			defer close(job.done)
			w.run(jobCtx)
		})
	}
	return waitForInventory(ctx, o.jobStatus)
}
