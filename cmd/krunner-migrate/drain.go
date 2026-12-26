package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/pools"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/wait"
)

func untilIdle(ctx context.Context, check func(context.Context) error) error {
	err := wait.PollUntilContextCancel(ctx, 2*time.Second, true, func(ctx context.Context) (bool, error) {
		err := check(ctx)
		if errors.Is(err, errBusy) {
			return false, nil
		}
		return err == nil, err
	})
	if err != nil && ctx.Err() != nil {
		return errors.Join(errBusy, ctx.Err())
	}
	return err
}

func (m *migration) empty(ctx context.Context, ns, kind, selector string) error {
	r := object{Namespace: ns, Resource: kind}
	opts := metav1.ListOptions{LabelSelector: selector, Limit: 1}
	items, err := m.metadata.Resource(r.gvr()).Namespace(ns).List(ctx, opts)
	if err != nil {
		return failed("cannot check", r)
	}
	if len(items.Items) != 0 {
		return fmt.Errorf("%s in %s: %w", kind, ns, errBusy)
	}
	return nil
}

func (m *migration) noRunners(ctx context.Context) error {
	for _, resource := range []string{"pods", "secrets"} {
		if err := m.empty(ctx, m.id.Namespace, resource, kube.RoleLabel+"="+kube.RoleRunner); err != nil {
			return err
		}
	}
	return nil
}

func (m *migration) quiet(ctx context.Context) error {
	if err := m.noRunners(ctx); err != nil {
		return err
	}
	for name := range m.plan.Runners {
		if err := m.empty(ctx, "krunner-jobs-"+name, "pods", ""); err != nil {
			return err
		}
		if m.id.Installation != "" {
			if err := m.empty(ctx, pools.JobNamespace(m.id, name), "pods", ""); err != nil {
				return err
			}
		}
	}
	jobs, err := m.remote.ListJobs(ctx)
	if err != nil {
		return err
	}
	if len(jobs) != 0 {
		return errBusy
	}
	runners, err := m.remote.ListRunners(ctx)
	if err != nil {
		return err
	}
	for _, r := range runners {
		if strings.HasPrefix(r.Marker, "forgejo-krunner:"+m.id.Namespace+":") ||
			m.id.Installation != "" && strings.HasPrefix(r.Marker, "forgejo-krunner:"+m.id.Installation+":") {
			return errBusy
		}
	}
	return nil
}

func (m *migration) suspended(ctx context.Context) error {
	if err := m.id.Check(ctx, m.client); err != nil {
		return err
	}
	name := m.id.Release + "-controller"
	d, err := m.client.AppsV1().Deployments(m.id.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil || !m.id.HelmOwned(d) || d.DeletionTimestamp != nil || d.Spec.Replicas == nil || *d.Spec.Replicas != 0 ||
		d.Status.Replicas != 0 || d.Spec.Selector == nil || len(d.Spec.Selector.MatchLabels) == 0 {
		return fmt.Errorf("expected a suspended release controller: %w", core.ErrConflict)
	}
	if err := m.empty(ctx, m.id.Namespace, "pods", metav1.FormatLabelSelector(d.Spec.Selector)); err != nil {
		return err
	}
	return m.noRunners(ctx)
}

func (m *migration) live(ctx context.Context, r object, missingOK bool) (*unstructured.Unstructured, error) {
	u, err := m.resource(r).Get(ctx, r.Name, metav1.GetOptions{})
	if missingOK && apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil || r.UID == "" || !m.plan.owns(r, u) || fingerprint(u) != r.Digest {
		return nil, failed("changed or missing", r)
	}
	if r.Resource == "secrets" && !m.legacyTLS(ctx, r, u) {
		return nil, failed("changed TLS ownership in", r)
	}
	return u, nil
}

func (m *migration) legacy(ctx context.Context, stopped bool) error {
	if err := m.checkTargets(ctx); err != nil {
		return err
	}
	if err := m.knownResources(ctx); err != nil {
		return err
	}
	for _, name := range m.plan.SecretNames {
		if err := m.requireSecret(ctx, m.id.Namespace, name); err != nil {
			return err
		}
	}
	for _, r := range m.plan.Objects {
		switch r.Use {
		case poolCR:
			if _, err := m.checkedPool(ctx, r, false); err != nil {
				return err
			}
		case claim:
			if err := m.checkBound(ctx, r); err != nil {
				return err
			}
		default:
			u, err := m.live(ctx, r, false)
			if err != nil {
				return err
			}
			if stopped && r.Resource == "deployments" && !scaledDown(u) {
				return failed("unexpected replicas for", r)
			}
		}
	}
	return nil
}

func (m *migration) checkBound(ctx context.Context, r object) error {
	u, err := m.resource(r).Get(ctx, r.Name, metav1.GetOptions{})
	if err != nil || !m.plan.owns(r, u) || r.Cache == nil {
		return failed("changed", r)
	}
	old := *r.Cache
	if m.plan.recordClaim(&r, u) != nil || *r.Cache != old {
		return failed("changed cache size, class or volume for", r)
	}
	return nil
}

func scaledDown(u *unstructured.Unstructured) bool {
	n, ok, _ := unstructured.NestedInt64(u.Object, "spec", "replicas")
	return ok && n == 0
}

func (m *migration) scale(ctx context.Context, use string, replicas int64) error {
	for _, r := range m.plan.Objects {
		if r.Use != use {
			continue
		}
		u, err := m.live(ctx, r, false)
		if err != nil {
			return err
		}
		n, ok, _ := unstructured.NestedInt64(u.Object, "spec", "replicas")
		if !ok || (n != 0 && n != 1) {
			return failed("invalid replica count on", r)
		}
		if n == replicas {
			continue
		}
		if err := unstructured.SetNestedField(u.Object, replicas, "spec", "replicas"); err != nil {
			return failed("invalid deployment spec in", r)
		}
		if _, err := m.resource(r).Update(ctx, u, metav1.UpdateOptions{}); err != nil {
			return failed("cannot scale", r)
		}
	}
	return nil
}

func (m *migration) drain(ctx context.Context) error {
	if err := m.legacy(ctx, false); err != nil {
		return err
	}
	if err := untilIdle(ctx, m.quiet); err != nil {
		return err
	}
	if err := m.legacy(ctx, false); err != nil {
		return err
	}
	if err := m.scale(ctx, controller, 0); err != nil {
		return err
	}
	if err := untilIdle(ctx, m.controllerGone); err != nil {
		return err
	}
	if err := m.quiet(ctx); err != nil {
		// A job raced the scale-down. Let the original controller recover it;
		// do not stop the workers or continue on an unverified queue.
		return errors.Join(err, m.scale(ctx, controller, 1))
	}
	if err := m.scale(ctx, worker, 0); err != nil {
		return err
	}
	if err := untilIdle(ctx, m.workersGone); err != nil {
		return err
	}
	if err := m.quiet(ctx); err != nil {
		return errors.Join(err, m.resume(ctx))
	}
	return nil
}

func (m *migration) resume(ctx context.Context) error {
	if err := m.legacy(ctx, false); err != nil {
		return err
	}
	if err := m.scale(ctx, worker, 1); err != nil {
		return err
	}
	return m.scale(ctx, controller, 1)
}

func (m *migration) controllerGone(ctx context.Context) error {
	return m.empty(ctx, m.id.Namespace, "pods", kube.RoleLabel+"="+kube.RoleController)
}

func (m *migration) workersGone(ctx context.Context) error {
	if err := m.empty(ctx, m.id.Namespace, "pods", kube.RoleLabel+"="+kube.RoleBuildKit); err != nil {
		return err
	}
	return m.claims(ctx, checkLegacy, false)
}
