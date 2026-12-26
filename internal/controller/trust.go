package controller

import (
	"context"
	"fmt"
	"os"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/forgejo"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const systemBundle = "/etc/ssl/certs/ca-certificates.crt"

// Only the public certificate key is copied. The projected file is what the
// HTTP transport consumes; pause until kubelet has caught up with a rotation.
func (c *Controller) prepareTrust(ctx context.Context, s *infrastructure) error {
	if c.config.ForgejoCAConfigMap == "" {
		return nil
	}
	configs := c.client.CoreV1().ConfigMaps(c.id.Namespace)
	source, err := configs.Get(ctx, c.config.ForgejoCAConfigMap, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get private trust source: %w", err)
	}
	pem, err := os.ReadFile(c.config.ForgejoCAFile)
	if err != nil || source.DeletionTimestamp != nil || string(pem) != source.Data[profile.KeyCA] {
		return fmt.Errorf("trust projection unavailable: %w", core.ErrUnavailable)
	}
	if _, err := forgejo.TrustRoots(pem); err != nil {
		return err
	}
	bundle, err := os.ReadFile(systemBundle)
	if err != nil {
		return fmt.Errorf("read system certificate roots: %w", err)
	}
	bundle = append(bundle, '\n')
	s.manager.TrustBundle = append(bundle, pem...)
	s.trust = c.id.Release + "-trust"
	labels := c.id.Labels(kube.RoleController, "", "")
	data := map[string]string{profile.KeyCA: string(s.manager.TrustBundle)}
	cm, err := configs.Get(ctx, s.trust, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = configs.Create(ctx, &v1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
			Namespace: c.id.Namespace, Name: s.trust, Labels: labels}, Data: data}, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	if err := c.id.CheckObject(cm, c.id.Namespace, s.trust, cm.UID, labels); err != nil {
		return err
	}
	if cm.DeletionTimestamp != nil {
		return core.ErrConflict
	}
	if cm.Data[profile.KeyCA] == data[profile.KeyCA] {
		return nil
	}
	cm.Data = data
	_, err = configs.Update(ctx, cm, metav1.UpdateOptions{})
	return err
}
