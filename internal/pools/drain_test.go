package pools

import (
	"errors"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/core"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestRetireRequiresConfirmedJobAbsence(t *testing.T) {
	for _, mode := range []string{Restricted, Dynamic} {
		t.Run(mode, func(t *testing.T) {
			f := setup(t, mode)
			f.bootstrap(t)
			f.bootstrap(t)
			f.idle(t)
			ctx := t.Context()
			job := &v1.Pod{ObjectMeta: f.jobMeta(f.pool, f.ns, "ci-active")}
			if _, err := f.client.CoreV1().Pods(f.ns).Create(ctx, job, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			f.client.ClearActions()
			if err := f.Retire(ctx, f.pool); !errors.Is(err, core.ErrPending) {
				t.Fatalf("live job must block drain: %v", err)
			}
			f.client.PrependReactor("list", "pods", forbid)
			if err := f.Retire(ctx, f.pool); !apierrors.IsForbidden(err) {
				t.Fatalf("unreadable jobs must block drain: %v", err)
			}
			f.assertReadOnly(t)
		})
	}
}
