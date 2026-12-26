package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/buildkit"
	"github.com/vdccc/forgejo-krunner/internal/certificates"
	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/pools"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func (c *Controller) readPools(ctx context.Context) (*infrastructure, error) {
	ns := c.id.Namespace
	selector := metav1.ListOptions{LabelSelector: kube.ReleaseLabel + "=" + c.id.ReleaseHash()}
	runners, err := c.dyn.Resource(poolapi.RunnerPoolGVR).Namespace(ns).List(ctx, selector)
	if err != nil {
		return nil, fmt.Errorf("list runner pools: %w", err)
	}
	builders, err := c.dyn.Resource(poolapi.BuildKitPoolGVR).Namespace(ns).List(ctx, selector)
	if err != nil {
		return nil, fmt.Errorf("list builder pools: %w", err)
	}
	config, err := c.client.CoreV1().ConfigMaps(ns).Get(ctx, c.id.Release+"-grants", metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("get release grants: %w", err)
	}
	if !c.id.HelmOwned(config) {
		return nil, core.ErrConflict
	}
	return c.decodePools(runners.Items, builders.Items, config.Data["grants.json"])
}

func (c *Controller) decodePools(runners, builders []unstructured.Unstructured, grants string) (*infrastructure, error) {
	manager := &pools.Manager{Client: c.client, Identity: c.id, Mode: c.config.ProvisioningMode,
		ControllerServiceAccount: c.config.ServiceAccount, ImagePullSecrets: c.config.ImagePullSecrets,
		ExtraEgress: c.config.ExtraEgress}
	if json.Unmarshal([]byte(grants), &manager.Grants) != nil || manager.Grants == nil {
		return nil, fmt.Errorf("invalid release grants: %w", core.ErrConflict)
	}
	s := &infrastructure{manager: manager, namespaces: make(map[string]string),
		runners: make(map[string]*runnerState, len(runners)), builders: make(map[string]*builderState, len(builders))}
	labels := make(map[string]int, len(runners))
	for i := range runners {
		p, err := poolapi.RunnerPoolFromUnstructured(&runners[i])
		if err != nil {
			return nil, fmt.Errorf("decode runner pool %s: %w", runners[i].GetName(), err)
		}
		labels[p.Spec.Label]++
		s.runners[p.Name] = &runnerState{pool: p}
	}
	for _, r := range s.runners {
		p := r.pool
		switch {
		case p.Validate() != nil:
			r.reason = poolapi.ReasonInvalidSpec
		case labels[p.Spec.Label] > 1:
			r.reason = poolapi.ReasonDuplicateLabel
		}
	}
	for i := range builders {
		p, err := poolapi.BuildKitPoolFromUnstructured(&builders[i])
		if err != nil {
			return nil, fmt.Errorf("decode builder pool %s: %w", builders[i].GetName(), err)
		}
		b := &builderState{pool: p, bindings: make(map[string]string), used: make(map[int32]int32)}
		if p.Validate() != nil {
			b.result.Reason = poolapi.ReasonInvalidSpec
		}
		s.builders[p.Name] = b
	}
	return s, nil
}

func (c *Controller) prepare(ctx context.Context, s *infrastructure, observed []core.Execution) error {
	return c.prepareChanged(ctx, s, nil, observed, nil)
}

func (c *Controller) prepareChanged(ctx context.Context, s, previous *infrastructure,
	observed []core.Execution, dirty map[poolKey]bool,
) error {
	if err := c.id.Check(ctx, c.client); err != nil {
		return err
	}
	managed, err := c.verifyGrants(ctx, s)
	if err != nil {
		return err
	}
	stop, err := c.maintenance(ctx)
	if err != nil {
		return err
	}
	c.managed, c.quiesced = managed, stop
	if err := c.ensureFinalizers(ctx, s); err != nil {
		return err
	}
	if !stop {
		if err := c.prepareTrust(ctx, s); err != nil {
			return err
		}
	}
	s.fresh, s.recoverJobs = true, true
	for _, r := range s.runners {
		s.deleting = s.deleting || r.pool.DeletionTimestamp != nil
		if stop {
			r.reason = poolapi.ReasonDraining
		}
	}
	for _, b := range s.builders {
		s.deleting = s.deleting || b.pool.DeletionTimestamp != nil
		if stop {
			b.result.Reason = poolapi.ReasonDraining
		}
	}
	work := s.affected(previous, dirty, observed)
	err = c.provision(ctx, work, observed)
	s.prepared = true
	return err
}

func (c *Controller) provision(ctx context.Context, s *infrastructure, observed []core.Execution) error {
	s.manager.ActiveProfiles = c.store.ActiveProfiles()
	busy := false
	for _, e := range observed {
		if r := s.runners[e.Pool]; r != nil {
			r.active = append(r.active, e)
		}
		if a := e.Builder; a != nil {
			busy = true
			if b := s.builders[a.Pool]; b != nil {
				b.used[a.Shard]++
			}
		}
	}
	var errs []error
	for _, r := range s.runners {
		if err := c.bootstrap(ctx, s, r); err != nil {
			r.reason = setupReason(err)
			errs = append(errs, setupError(r.pool.Name, err))
		}
	}
	// A failed authorization check is not evidence that an active binding
	// disappeared. Freeze that builder rather than revoking its ingress.
	for _, e := range observed {
		if e.Builder == nil {
			continue
		}
		b := s.builders[e.Builder.Pool]
		if b != nil && b.bindings[e.Pool] == "" {
			b.result.Reason = poolapi.ReasonDraining
		}
	}
	var ca *certificates.Authority
	var caErr error
	if s.needsSigner() {
		ca, caErr = c.certs.EnsureCA(ctx, busy)
	}
	errs = append(errs, c.prepareBuilders(ctx, s, ca, caErr))
	for _, r := range s.runners {
		if err := s.prepareRunner(ctx, r, ca); err != nil {
			r.reason = setupReason(err)
			errs = append(errs, setupError(r.pool.Name, err))
		}
	}
	if ca != nil && (c.renewAt.IsZero() || !time.Now().Before(c.renewAt) || ca.RenewAt().Before(c.renewAt)) {
		c.renewAt = ca.RenewAt()
	}
	return errors.Join(errs...)
}

func (s *infrastructure) needsSigner() bool {
	for _, b := range s.builders {
		if b.pool.DeletionTimestamp == nil && b.result.Reason == "" {
			return true
		}
	}
	return false
}

func (c *Controller) bootstrap(ctx context.Context, s *infrastructure, r *runnerState) error {
	p := r.pool
	if r.reason != "" && len(r.active) == 0 {
		return nil
	}
	if p.DeletionTimestamp != nil || r.reason != "" {
		// Preserve existing access for the last consumers, without provisioning
		// anything on behalf of an invalid or terminating CR.
		if len(r.active) == 0 {
			return nil
		}
		ns, err := s.manager.Authorize(ctx, p)
		if err != nil {
			return err
		}
		r.namespace = ns
	} else {
		ns, uid, err := s.manager.Bootstrap(ctx, p)
		if err != nil {
			return err
		}
		if s.manager.Mode == "dynamic" && p.Status.JobNamespaceUID == "" {
			status := p.Status
			status.JobNamespace, status.JobNamespaceUID = ns, uid
			if err := c.saveRunner(ctx, p, status); err != nil {
				return err
			}
			if _, _, err := s.manager.Bootstrap(ctx, p); err != nil {
				return err
			}
		}
		r.namespace = ns
	}
	if r.namespace == "" {
		return nil
	}
	s.namespaces[r.namespace] = string(p.UID)
	if b := s.builders[p.Spec.BuildKitPool]; b != nil && r.reason == "" {
		b.bindings[p.Name] = r.namespace
	}
	for _, e := range r.active {
		if e.Builder != nil && s.builders[e.Builder.Pool] != nil {
			s.builders[e.Builder.Pool].bindings[p.Name] = r.namespace
		}
	}
	return nil
}

func (c *Controller) prepareBuilders(ctx context.Context, s *infrastructure, ca *certificates.Authority, caErr error) error {
	manager := buildkit.Manager{Client: c.client, Identity: c.id, Image: c.config.BuildKitImage,
		ImagePullSecrets: c.config.ImagePullSecrets, TrustBundle: s.trust}
	var errs []error
	for name, b := range s.builders {
		if b.result.Reason != "" {
			continue
		}
		if b.pool.DeletionTimestamp != nil || b.pool.Spec.Paused {
			b.result.Reason = poolapi.ReasonDraining
			continue
		}
		err := caErr
		if err == nil {
			b.result, err = manager.Reconcile(ctx, b.pool, ca, b.bindings, b.used)
		}
		if err != nil {
			if b.result.Reason == "" {
				b.result.Reason = setupReason(err)
			}
			errs = append(errs, setupError(name, err))
		}
	}
	return errors.Join(errs...)
}

func (s *infrastructure) prepareRunner(ctx context.Context, r *runnerState, ca *certificates.Authority) error {
	p := r.pool
	if p.Spec.Paused || p.DeletionTimestamp != nil {
		r.reason = poolapi.ReasonDraining
	}
	if r.reason != "" {
		return nil
	}
	var builder *poolapi.BuildKitPool
	if ref := p.Spec.BuildKitPool; ref != "" {
		b := s.builders[ref]
		if b != nil && b.result.Reason != poolapi.ReasonInvalidSpec && b.pool.DeletionTimestamp == nil && ca != nil {
			builder = b.pool
		}
		if builder == nil || len(b.result.Ready) == 0 {
			r.reason = poolapi.ReasonBuilderUnavailable
		}
		if b != nil && builder == nil {
			return nil
		}
	}
	return s.manager.Reconcile(ctx, p, r.namespace, builder, ca, r.active)
}

func setupReason(err error) string {
	switch {
	case errors.Is(err, core.ErrConflict):
		return poolapi.ReasonNamespaceConflict
	case errors.Is(err, core.ErrForbidden), apierrors.IsForbidden(err):
		return poolapi.ReasonInsufficientPermissions
	case errors.Is(err, core.ErrPending):
		return poolapi.ReasonDraining
	default:
		return poolapi.ReasonProvisioningFailed
	}
}

func setupError(name string, err error) error {
	if errors.Is(err, core.ErrPending) {
		return nil
	}
	return fmt.Errorf("provision %s: %w", name, err)
}
