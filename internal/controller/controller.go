// Package controller coordinates one installation. Only the planning worker
// mutates reservations; infrastructure observations are immutable after publish.
package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/buildkit"
	"github.com/vdccc/forgejo-krunner/internal/certificates"
	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/pools"
	"github.com/vdccc/forgejo-krunner/internal/scheduler"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

type Config struct {
	Namespace, Release, ProvisioningMode, ServiceAccount string
	ForgejoURL, PluginImage, RunnerImage, BuildKitImage  string
	ImagePullSecrets                                     []string
	ExtraEgress                                          []networkingv1.NetworkPolicyEgressRule
	ForgejoCAFile, ForgejoCAConfigMap                    string
	PollInterval, ResyncInterval, SweepInterval          time.Duration
}

type Controller struct {
	client                          kubernetes.Interface
	dyn                             dynamic.Interface
	jobs                            core.JobSource
	config                          Config
	id                              kube.Identity
	store                           *kube.Store
	lifecycle                       core.Lifecycle
	certs                           *certificates.Manager
	launch                          map[string]kube.LaunchInputs
	generation                      uint64
	health                          healthState
	managed                         managedPools
	lastObserved                    []core.Execution
	guard                           func(context.Context, core.Assignment) error
	current                         *infrastructure
	renewAt                         time.Time
	quiesced, inventoryFailed, idle bool
	lastPoll                        uint64
}

func New(ctx context.Context, client kubernetes.Interface, dyn dynamic.Interface,
	jobs core.JobSource, registry core.RunnerRegistry, config Config,
) (*Controller, error) {
	id, err := kube.LoadIdentity(ctx, client, config.Namespace, config.Release)
	if err != nil {
		return nil, err
	}
	if config.ProvisioningMode != "restricted" && config.ProvisioningMode != "dynamic" {
		return nil, fmt.Errorf("provisioning mode: %w", core.ErrConflict)
	}
	c := &Controller{client: client, dyn: dyn, jobs: jobs, config: config, id: id}
	c.health.Configure(config.PollInterval, config.SweepInterval)
	c.certs = certificates.New(client, id, time.Now)
	c.store = kube.NewStore(client, id, func(name string) (kube.LaunchInputs, bool) {
		in, ok := c.launch[name]
		return in, ok
	})
	c.store.BeforeLaunch = c.checkLaunch
	c.lifecycle = core.Lifecycle{Executor: c.store, Registry: registry, Now: time.Now}
	return c, nil
}

type runnerState struct {
	pool              *poolapi.RunnerPool
	namespace, reason string
	active            []core.Execution
}

type builderState struct {
	pool     *poolapi.BuildKitPool
	result   buildkit.Result
	bindings map[string]string
	used     map[int32]int32
}

type infrastructure struct {
	runners                                map[string]*runnerState
	builders                               map[string]*builderState
	namespaces                             map[string]string
	manager                                *pools.Manager
	prepared, deleting, fresh, recoverJobs bool
	trust                                  string
}

// ReconcileOnce uses live reads for deterministic reconciliation and recovery.
// Calls must not overlap each other or Run.
func (c *Controller) ReconcileOnce(ctx context.Context) error {
	if err := c.id.Check(ctx, c.client); err != nil {
		return err
	}
	state, err := c.readPools(ctx)
	if err != nil {
		return err
	}
	observed, err := c.store.List(ctx)
	if err != nil {
		return err
	}
	setupErr := c.prepare(ctx, state, observed)
	if !state.prepared {
		return setupErr
	}
	jobs, queueErr := c.jobs.ListJobs(ctx)
	c.generation++
	queue := core.Snapshot{Jobs: jobs, QueueGeneration: c.generation, QueueKnown: queueErr == nil}
	return errors.Join(setupErr, queueErr, c.apply(ctx, state, observed, queue, queueErr, true))
}

func (c *Controller) apply(ctx context.Context, state *infrastructure, observed []core.Execution,
	snapshot core.Snapshot, queueErr error, sweep bool,
) error {
	if c.lastPoll != snapshot.QueueGeneration {
		c.health.Queue(queueErr)
		c.lastPoll = snapshot.QueueGeneration
	}
	sweep = sweep || state.deleting || c.quiesced
	quiet := !sweep && len(observed) == 0 && len(snapshot.Jobs) == 0 && queueErr == nil && snapshot.QueueKnown
	if quiet && c.idle && !state.fresh {
		return nil
	}
	c.idle, state.fresh, c.current = false, false, state
	var sweepErr error
	if sweep {
		sweepErr = c.sweep(ctx, observed)
	}
	snapshot.Executions = observed
	c.fillSnapshot(state, &snapshot)
	plan := scheduler.Schedule(snapshot, scheduler.Affinity{})
	logQueue(snapshot, plan)
	before := c.store.Mutations()
	applyErr := c.lifecycle.Apply(ctx, snapshot, plan)
	if c.store.Mutations() != before {
		live, err := c.store.List(ctx)
		if err != nil {
			c.health.SetSynced(false)
			return errors.Join(applyErr, err)
		}
		observed = live
	}
	c.lastObserved = observed
	if errors.Is(applyErr, core.ErrAmbiguous) && !sweep {
		sweepErr = c.sweep(ctx, observed)
	}
	var jobsErr error
	if sweep || state.recoverJobs {
		jobsErr = c.store.RecoverJobs(ctx, state.namespaces)
		state.recoverJobs = jobsErr != nil
	}
	statusErr := c.publish(ctx, state, observed, plan.Waiting, queueErr)
	c.health.Pools(state, c.managed, c.lifecycle.RegistrationFailures())
	if statusErr != nil {
		c.health.SetSynced(false)
	}
	err := errors.Join(withoutPending(applyErr), withoutPending(sweepErr), withoutPending(jobsErr), statusErr)
	if err != nil || sweepErr != nil || jobsErr != nil {
		return err
	}
	c.idle = quiet
	return c.finishDrain(ctx, state, observed)
}

func withoutPending(err error) error {
	if err == core.ErrPending {
		return nil
	}
	return err
}

func (c *Controller) sweep(ctx context.Context, observed []core.Execution) error {
	err := c.lifecycle.Sweep(ctx, observed)
	c.inventoryFailed = withoutPending(err) != nil
	c.health.Inventory(withoutPending(err))
	return err
}

func (c *Controller) finishDrain(ctx context.Context, s *infrastructure, live []core.Execution) error {
	if s.deleting {
		return withoutPending(c.retire(ctx, s, live))
	}
	if c.quiesced && len(s.runners) == 0 && len(s.builders) == 0 && len(live) == 0 {
		return withoutPending(c.acknowledge(ctx, s, live))
	}
	return nil
}

func logQueue(snapshot core.Snapshot, plan core.Plan) {
	if !snapshot.QueueKnown {
		return
	}
	var waiting int
	for _, j := range snapshot.Jobs {
		if j.State == "waiting" {
			waiting++
		}
	}
	for _, n := range plan.Waiting {
		waiting -= int(n)
	}
	if waiting > 0 {
		slog.Debug("unmatched or duplicate queue entries", "count", waiting)
	}
	slog.Debug("queue planned", "jobs", len(snapshot.Jobs), "starts", len(plan.Start))
}

func (c *Controller) fillSnapshot(s *infrastructure, snapshot *core.Snapshot) {
	snapshot.Builders = make(map[string]core.Capacity, len(s.builders))
	for name, b := range s.builders {
		spec := b.pool.Spec
		snapshot.Builders[name] = core.Capacity{Pool: name, Shards: spec.Shards,
			Slots: spec.SlotsPerShard, Ready: b.result.Ready}
	}
	c.launch = make(map[string]kube.LaunchInputs, len(s.runners))
	snapshot.Pools = make([]core.Pool, 0, len(s.runners))
	for name, r := range s.runners {
		p := r.pool
		draining := c.quiesced || p.Spec.Paused || p.DeletionTimestamp != nil
		if b := s.builders[p.Spec.BuildKitPool]; b != nil {
			draining = draining || b.pool.Spec.Paused || b.pool.DeletionTimestamp != nil
		}
		pool := core.Pool{Name: name, UID: string(p.UID), Label: p.Spec.Label,
			Builder: p.Spec.BuildKitPool, Limit: p.Spec.MaxConcurrent, Generation: p.Generation,
			Eligible: r.reason == "" && !draining && !c.inventoryFailed, Draining: draining}
		snapshot.Pools = append(snapshot.Pools, pool)
		if !pool.Eligible {
			continue
		}
		c.launch[name] = kube.LaunchInputs{PoolUID: pool.UID, Generation: pool.Generation,
			TrustBundle: s.trust,
			Label:       pool.Label, Image: p.Spec.Image, Builder: pool.Builder, Namespace: r.namespace,
			RunnerImage: c.config.RunnerImage, PluginImage: c.config.PluginImage,
			ForgejoURL: c.config.ForgejoURL, ImagePullSecrets: c.config.ImagePullSecrets, Spec: p.Spec}
	}
}
