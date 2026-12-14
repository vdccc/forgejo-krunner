package buildkit

import (
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// PKI delegates all signing and renewal to cert-manager. Keep both Issuers
// namespaced, so no jobs can ask a cluster-wide signer for a client identity.
func PKI(cfg Config) []client.Object {
	bootstrap, ca := prefix(cfg)+"-bootstrap", CASecretName(cfg)
	server, clientName := ServerSourceName(cfg), ClientSourceName(cfg)
	domain := cfg.ClusterDomain
	if domain == "" {
		domain = "cluster.local"
	}
	return []client.Object{
		pkiObject(cfg, "Issuer", bootstrap, map[string]any{"selfSigned": map[string]any{}}),
		pkiObject(cfg, "Certificate", ca, map[string]any{
			"isCA": true, "commonName": ca, "secretName": ca,
			"duration": "87600h", "renewBefore": "4320h",
			"issuerRef": issuerRef(bootstrap), "privateKey": privateKey("Never"),
			"usages": []any{"cert sign", "crl sign"},
		}),
		pkiObject(cfg, "Issuer", ca, map[string]any{"ca": map[string]any{"secretName": ca}}),
		pkiObject(cfg, "Certificate", server, map[string]any{
			"secretName": server, "duration": "2160h", "renewBefore": "720h",
			"issuerRef": issuerRef(ca), "privateKey": privateKey("Always"),
			"dnsNames": []any{serviceDNS(cfg), serviceDNS(cfg) + "." + domain},
			"usages":   []any{"digital signature", "server auth"},
		}),
		pkiObject(cfg, "Certificate", clientName, map[string]any{
			"commonName": clientName, "secretName": clientName,
			"duration": "2160h", "renewBefore": "720h",
			"issuerRef": issuerRef(ca), "privateKey": privateKey("Always"),
			"usages": []any{"digital signature", "client auth"},
		}),
	}
}

func issuerRef(name string) map[string]any {
	return map[string]any{"name": name, "kind": "Issuer", "group": "cert-manager.io"}
}

func privateKey(policy string) map[string]any {
	return map[string]any{"algorithm": "ECDSA", "size": int64(256), "rotationPolicy": policy}
}

func pkiObject(cfg Config, kind, name string, spec map[string]any) client.Object {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cert-manager.io/v1", "kind": kind, "spec": spec,
	}}
	obj.SetNamespace(cfg.PKINamespace)
	obj.SetName(name)
	obj.SetLabels(labels(cfg))
	if kind == "Certificate" {
		// Tie Secret events and cleanup to the same UID as the Certificate.
		spec["secretTemplate"] = map[string]any{"labels": map[string]any{
			ownerLabel: cfg.OwnerUID, componentLabel: "buildkit",
		}}
	}
	return obj
}
