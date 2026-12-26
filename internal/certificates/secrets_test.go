package certificates

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

func TestTransientReads(t *testing.T) {
	f := setup()
	f.reconcile(t)
	for _, name := range []string{BuildKitCASecret, serverName, clientName} {
		t.Run(name, func(t *testing.T) {
			before := f.get(t, name)
			failed := false
			f.client.PrependReactor("get", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
				if failed || action.(ktesting.GetAction).GetName() != name {
					return false, nil, nil
				}
				failed = true
				return true, nil, io.ErrUnexpectedEOF
			})
			f.client.ClearActions()
			ca, err := f.manager().EnsureCA(t.Context(), false)
			if err == nil {
				_, err = ca.EnsureServer(t.Context(), "shared", "builder-uid", 0, false)
			}
			if err == nil {
				err = ca.EnsureClient(t.Context(), jobs, "ubuntu", "runner-uid", false)
			}
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("expected transient read failure: %v", err)
			}
			f.reconcile(t)
			f.noWrites(t)
			if !bytes.Equal(f.get(t, name).Data[profile.KeyKey], before.Data[profile.KeyKey]) {
				t.Fatal("transient error rotated key")
			}
		})
	}
}

func TestLostWriteResponse(t *testing.T) {
	f := setup()
	tracker := f.client.Tracker()
	f.client.PrependReactor("create", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		s := action.(ktesting.CreateAction).GetObject().(*v1.Secret)
		if s.Name != BuildKitCASecret {
			return false, nil, nil
		}
		s.UID, s.ResourceVersion = "issued-uid", "1"
		if err := tracker.Create(action.GetResource(), s, s.Namespace); err != nil {
			t.Fatal(err)
		}
		return true, nil, io.ErrUnexpectedEOF
	})
	first := f.reconcile(t)
	f.now = f.now.Add(350 * 24 * time.Hour)
	f.client.PrependReactor("update", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		s := action.(ktesting.UpdateAction).GetObject().(*v1.Secret)
		if err := tracker.Update(action.GetResource(), s, s.Namespace); err != nil {
			t.Fatal(err)
		}
		return true, nil, io.ErrUnexpectedEOF
	})
	second := f.reconcile(t)
	if first == second || f.get(t, BuildKitCASecret).UID != "issued-uid" {
		t.Fatal("unacknowledged signer or leaf mutation not recovered")
	}
	f.client.ClearActions()
	if f.reconcile(t) != second {
		t.Fatal("replaced already-issued leaf")
	}
	f.noWrites(t)
}

func TestForeignSecrets(t *testing.T) {
	f := setup()
	f.reconcile(t)
	ca := f.signer(t)
	client := f.get(t, clientName)
	client.Labels[kube.PoolUIDLabel] = "old-pool"
	f.put(t, client)
	server := f.get(t, serverName)
	server.Labels[kube.ShardLabel] = "1"
	f.put(t, server)
	signer := f.get(t, BuildKitCASecret)
	signer.Labels[kube.InstallationLabel] = "other-installation"
	f.put(t, signer)

	f.client.ClearActions()
	if err := ca.EnsureClient(t.Context(), jobs, "ubuntu", "runner-uid", false); !errors.Is(err, core.ErrConflict) {
		t.Fatalf("wrong pool not rejected: %v", err)
	}
	if _, err := ca.EnsureServer(t.Context(), "shared", "builder-uid", 0, false); !errors.Is(err, core.ErrConflict) {
		t.Fatalf("wrong shard not rejected: %v", err)
	}
	if _, err := f.manager().EnsureCA(t.Context(), false); !errors.Is(err, core.ErrConflict) {
		t.Fatalf("foreign signer not rejected: %v", err)
	}
	if err := f.manager().Retire(t.Context()); !errors.Is(err, core.ErrConflict) {
		t.Fatalf("foreign signer delete not blocked: %v", err)
	}
	f.noWrites(t)
}

func TestWriteBoundaries(t *testing.T) {
	f := setup()
	ca := f.signer(t)
	f.client.PrependReactor("create", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		cause := errors.New("sensitive admission response")
		return true, nil, apierrors.NewForbidden(action.GetResource().GroupResource(), serverName, cause)
	})
	hash, err := ca.EnsureServer(t.Context(), "shared", "builder-uid", 0, false)
	if hash != "" || !apierrors.IsForbidden(err) || strings.Contains(err.Error(), "sensitive") {
		t.Fatal("failed issuance returned a generation, lost classification or disclosed response data")
	}
	if err := f.client.CoreV1().ConfigMaps(control).Delete(t.Context(), "test-identity", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	f.client.ClearActions()
	if err := ca.EnsureClient(t.Context(), jobs, "ubuntu", "runner-uid", false); !apierrors.IsNotFound(err) {
		t.Fatalf("missing anchor failed to stop client issuance: %v", err)
	}
	if err := f.manager().Retire(t.Context()); !apierrors.IsNotFound(err) {
		t.Fatalf("missing anchor failed to stop retirement: %v", err)
	}
	f.noWrites(t)
}

func TestRetire(t *testing.T) {
	f := setup()
	f.reconcile(t)
	ca := f.get(t, BuildKitCASecret)
	f.client.PrependReactor("delete", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		d := action.(ktesting.DeleteAction)
		p := d.GetDeleteOptions().Preconditions
		if d.GetName() != ca.Name || d.GetNamespace() != ca.Namespace || p == nil || p.UID == nil ||
			*p.UID != ca.UID || p.ResourceVersion == nil || *p.ResourceVersion != ca.ResourceVersion {
			t.Fatal("unexpected Secret delete target or preconditions")
		}
		return false, nil, nil
	})
	if err := f.manager().Retire(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, err := f.client.CoreV1().Secrets(control).Get(t.Context(), BuildKitCASecret, metav1.GetOptions{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected signer absent: %v", err)
	}
	f.client.ClearActions()
	if err := f.manager().Retire(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.noWrites(t)
}
