// Package buildkit builds one runner's optional, private rootless builder.
package buildkit

import (
	"crypto/sha256"
	"fmt"

	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	DefaultImage   = "moby/buildkit:v0.35.1-rootless@sha256:7d02292556e66feea6d2d89b7ec143503b57e4f59a4efc6b7ece8547e4d3e5be"
	ownerLabel     = "krunner.vdccc.github.io/owner-uid"
	componentLabel = "app.kubernetes.io/component"
)

// Config contains resolved, administrator-approved settings, not raw CR input.
// The builder, signer, and untrusted job pods must occupy separate namespaces.
type Config struct {
	Name, Namespace, PKINamespace, JobsNamespace string
	OwnerUID                                     string
	StorageClassName                             *string
	CacheSize, ClusterDomain, Image              string
	Egress                                       []networkingv1.NetworkPolicyEgressRule
	RetainCache                                  bool
}

func labels(cfg Config) map[string]string {
	return map[string]string{ownerLabel: cfg.OwnerUID, componentLabel: "buildkit"}
}

func metadata(cfg Config, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: cfg.Namespace, Labels: labels(cfg)}
}

// Only the PKI namespace is shared. A recreated runner gets a new identity
// even if it reuses an existing runner name.
func prefix(cfg Config) string {
	sum := sha256.Sum256([]byte(cfg.OwnerUID))
	return fmt.Sprintf("krunner-%x", sum[:10])
}

func CASecretName(cfg Config) string      { return prefix(cfg) + "-ca" }
func ClientSourceName(cfg Config) string  { return prefix(cfg) + "-client" }
func ServerSourceName(cfg Config) string  { return prefix(cfg) + "-server" }
func ClientDestinationName(Config) string { return "buildkit-client" }
func ServerDestinationName(Config) string { return "buildkit-server" }
func ServiceName(Config) string           { return "buildkit" }

func serviceDNS(cfg Config) string { return ServiceName(cfg) + "." + cfg.Namespace + ".svc" }
