package main

import (
	"strings"
	"testing"
)

func TestControllerArguments(t *testing.T) {
	image := "team/runner@sha256:" + strings.Repeat("a", 64)
	base := []string{"--release=ci", "--forgejo-url=https://git.example", "--forgejo-scope=user",
		"--plugin-image=" + image, "--runner-image=" + image, "--buildkit-image=" + image}
	invalid := []string{
		"--poll-interval=999ms", "--resync-interval=0s", "--sweep-interval=-1s",
		"--provisioning-mode=cluster", "--forgejo-ca-file=/etc/trust", "--image-pull-secret=../other",
	}
	for _, arg := range invalid {
		if _, err := parse(append(base, arg)); err == nil {
			t.Errorf("accepted %s", arg)
		}
	}

	o, err := parse(append(base, "--provisioning-mode=dynamic", "--poll-interval=1s", "--forgejo-ca-file=/etc/trust",
		"--forgejo-ca-configmap=private", "--image-pull-secret=one", "--image-pull-secret=two"))
	if err != nil || len(o.ImagePullSecrets) != 2 || o.ProvisioningMode != "dynamic" {
		t.Fatalf("valid controller flags: %v", err)
	}

	m, err := parse([]string{"maintenance", "--operation=pre-delete",
		"--desired-file=/desired", "--namespace=control", "--release=ci"})
	if err != nil || m.hook.Namespace != "control" || m.hook.Operation != "pre-delete" {
		t.Fatalf("pre-delete without credentials: %v", err)
	}
}
