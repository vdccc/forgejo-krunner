package charttest

import (
	"maps"
	"path"
	"testing"

	v1 "k8s.io/api/core/v1"
)

func checkVolumes(t *testing.T, pod *v1.PodSpec, c *v1.Container, op string, private bool) {
	const api = "/var/run/secrets/kubernetes.io/serviceaccount/"
	want := map[string]string{
		api + "token":  "serviceAccountToken",
		api + "ca.crt": "configMap:kube-root-ca.crt/ca.crt",
	}
	if op == "test" || op == "controller" {
		want["/etc/krunner/forgejo-token"] = "secret:forgejo-token/token"
		if private {
			want["/etc/krunner/forgejo-token"] = "secret:private-api/access"
			want["/etc/krunner/ca.crt"] = "configMap:trust/ca.crt"
		}
	}
	if op == "controller" {
		want["/etc/krunner/egress.json"] = "configMap:fleet-extra-egress/egress.json"
	} else {
		want["/etc/krunner/desired.json"] = "metadata.annotations['krunner.forgejo.org/desired']"
	}
	mounts := map[string]string{}
	for _, mount := range c.VolumeMounts {
		if !mount.ReadOnly || mount.SubPath != "" || mount.SubPathExpr != "" {
			t.Errorf("%s: %s must support read-only, live projection", op, mount.Name)
		}
		mounts[mount.Name] = mount.MountPath
	}
	got := map[string]string{}
	for _, vol := range pod.Volumes {
		root := mounts[vol.Name]
		if root == "" || vol.Projected == nil {
			t.Fatalf("%s: unexpected volume %s", op, vol.Name)
		}
		for _, src := range vol.Projected.Sources {
			file, value := projection(t, src)
			got[path.Join(root, file)] = value
		}
	}
	if !maps.Equal(got, want) {
		t.Errorf("%s: got projections %v, want %v", op, got, want)
	}
}

func projection(t *testing.T, src v1.VolumeProjection) (string, string) {
	t.Helper()
	switch {
	case src.ServiceAccountToken != nil:
		return src.ServiceAccountToken.Path, "serviceAccountToken"
	case src.ConfigMap != nil && len(src.ConfigMap.Items) == 1:
		item := src.ConfigMap.Items[0]
		return item.Path, "configMap:" + src.ConfigMap.Name + "/" + item.Key
	case src.Secret != nil && len(src.Secret.Items) == 1:
		item := src.Secret.Items[0]
		return item.Path, "secret:" + src.Secret.Name + "/" + item.Key
	case src.DownwardAPI != nil && len(src.DownwardAPI.Items) == 1:
		item := src.DownwardAPI.Items[0]
		if item.FieldRef != nil {
			return item.Path, item.FieldRef.FieldPath
		}
	}
	t.Fatal("expected one explicitly selected key per projected source")
	return "", ""
}
