package pools

import (
	"context"
	"fmt"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const JobQuotaName = "krunner-jobs"

func (m *Manager) ensureQuota(ctx context.Context, p *poolapi.RunnerPool, ns string, active []core.Execution) error {
	hard, err := m.quota(p, active)
	if err != nil {
		return err
	}
	meta := m.jobMeta(p, ns, JobQuotaName)
	spec := v1.ResourceQuotaSpec{Hard: hard}
	client := m.Client.CoreV1().ResourceQuotas(ns)
	quota, err := client.Get(ctx, meta.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = client.Create(ctx, &v1.ResourceQuota{ObjectMeta: meta, Spec: spec}, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	if err := m.checkCurrent(quota, meta); err != nil {
		return err
	}
	if equality.Semantic.DeepEqual(quota.Spec, spec) {
		return nil
	}
	quota.Spec = spec
	_, err = client.Update(ctx, quota, metav1.UpdateOptions{})
	return err
}

// Account for each launch-time profile until it drains. Count a reservation
// even before it creates a Pod: it may be about to consume its pinned budget.
func (m *Manager) quota(p *poolapi.RunnerPool, active []core.Execution) (v1.ResourceList, error) {
	count := max(int64(p.Spec.MaxConcurrent), int64(len(active)))
	hard := v1.ResourceList{"count/pods": *resource.NewQuantity(count, resource.DecimalSI)}
	current := p.Spec.Job.Resources
	addQuota(hard, "requests.", current.Requests, count)
	addQuota(hard, "limits.", current.Limits, count)
	for _, execution := range active {
		if execution.PoolUID != string(p.UID) || execution.Pool != p.Name {
			return nil, core.ErrConflict
		}
		job, ok := m.ActiveProfiles[execution.UID]
		if !ok {
			return nil, fmt.Errorf("unknown active job profile: %w", core.ErrPending)
		}
		addExcess(hard, "requests.", current.Requests, job.Resources.Requests)
		addExcess(hard, "limits.", current.Limits, job.Resources.Limits)
	}
	return hard, nil
}

func addQuota(hard v1.ResourceList, prefix v1.ResourceName, resources v1.ResourceList, count int64) {
	for name, quantity := range resources {
		total := quantity.DeepCopy()
		total.Mul(count)
		hard[prefix+name] = total
	}
}

// Reserve the current profile even in a slot running a smaller job: a
// replacement may be admitted before the next infrastructure observation.
func addExcess(hard v1.ResourceList, prefix v1.ResourceName, current, pinned v1.ResourceList) {
	for name, quantity := range pinned {
		if quantity.Cmp(current[name]) <= 0 {
			continue
		}
		extra := quantity.DeepCopy()
		extra.Sub(current[name])
		total := hard[prefix+name]
		total.Add(extra)
		hard[prefix+name] = total
	}
}
