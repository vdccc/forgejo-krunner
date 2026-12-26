package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/vdccc/forgejo-krunner/internal/forgejo"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/pools"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	v1 "k8s.io/api/core/v1"
	networking "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/validate/content"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"
)

// Only the documented legacy value surface may enter the rollback archive.
// In particular, do not archive an arbitrary helm get values --all result.
type previous struct {
	URL           string                               `json:"forgejoURL"`
	Scope         string                               `json:"forgejoScope"`
	LogLevel      string                               `json:"logLevel"`
	Plugin        string                               `json:"pluginImage"`
	Job           string                               `json:"jobImage"`
	Runner        string                               `json:"runnerImage"`
	Builder       string                               `json:"buildkitImage"`
	Pull          []v1.LocalObjectReference            `json:"imagePullSecrets"`
	Egress        []networking.NetworkPolicyEgressRule `json:"extraJobEgress"`
	DefaultRunner struct {
		Enabled bool   `json:"enabled"`
		Name    string `json:"name"`
		runnerSpec
	} `json:"defaultPool"`
	DefaultBuilder struct {
		Enabled bool   `json:"enabled"`
		Name    string `json:"name"`
		builderSpec
	} `json:"defaultBuildkitPool"`
}

type runnerSpec struct {
	Label         string `json:"label"`
	MaxConcurrent int32  `json:"maxConcurrent"`
	BuildKitPool  string `json:"buildkitPool,omitempty"`
}

type builderSpec struct {
	Shards           int32  `json:"shards"`
	SlotsPerShard    int32  `json:"slotsPerShard"`
	StorageSize      string `json:"storageSize"`
	StorageClassName string `json:"storageClassName,omitempty"`
}

type mapping struct {
	Runners  map[string]string `json:"runnerPools"`
	Builders []string          `json:"buildkitPools"`
}

type inventory struct {
	target
	Revision        int                    `json:"revision"`
	Previous        previous               `json:"previous"`
	External        mapping                `json:"external"`
	Plugin          string                 `json:"plugin"`
	Job             string                 `json:"job"`
	Objects         []object               `json:"objects"`
	Runners         map[string]oldRunner   `json:"runners"`
	Builders        map[string]builderSpec `json:"builders"`
	SecretNames     []string               `json:"externalSecretNames"`
	disposableNames map[resourceKey]bool
}

type oldRunner struct {
	runnerSpec
	Image string `json:"image"`
}

func validateValues(r io.Reader, w io.Writer) error {
	var v previous
	if err := decode(r, &v); err != nil {
		return fmt.Errorf("unsupported legacy values (including unknown keys): %w", err)
	}
	if _, err := forgejo.New(v.URL, v.Scope, "/etc/krunner/forgejo-token", ""); err != nil {
		return err
	}
	if !profile.ValidImageDigest(v.Plugin) || !profile.ValidImageDigest(v.Runner) || !profile.ValidImageDigest(v.Builder) ||
		(v.DefaultRunner.Enabled || v.Job != "") && !profile.ValidImageDigest(v.Job) {
		return fmt.Errorf("legacy images must be digest pinned: %w", errInput)
	}
	for _, secret := range v.Pull {
		if len(content.IsDNS1123Subdomain(secret.Name)) != 0 {
			return fmt.Errorf("invalid pull Secret reference: %w", errInput)
		}
	}
	return json.NewEncoder(w).Encode(v)
}

func (m *migration) inspect(ctx context.Context, o options) error {
	p := &m.plan
	p.target, p.Revision = o.target, o.revision
	if err := o.read("previous.json", &p.Previous); err != nil {
		return err
	}
	if o.mapping != "" {
		if err := readFile(o.mapping, &p.External); err != nil {
			return fmt.Errorf("external pool mapping: %w", err)
		}
	}
	defaults, err := os.ReadFile(o.imageFile)
	if err != nil {
		return err
	}
	var chart struct{ Images struct{ Plugin, Job string } }
	if yaml.Unmarshal(defaults, &chart) != nil || !profile.ValidImageDigest(chart.Images.Job) ||
		!profile.ValidImageDigest(chart.Images.Plugin) {
		return fmt.Errorf("expected published chart with pinned plugin and launcher images: %w", errInput)
	}
	p.Plugin, p.Job = chart.Images.Plugin, chart.Images.Job
	if err := m.readPools(ctx); err != nil {
		return err
	}
	if err := m.discover(ctx); err != nil {
		return err
	}
	if err := o.save("inventory.json", p); err != nil {
		return err
	}
	return o.save("values.json", p.values(m.id))
}

func (p inventory) values(id kube.Identity) map[string]any {
	runners := make(map[string]runnerSpec)
	grants := make(map[string]map[string]any)
	for name, spec := range p.Runners {
		if _, external := p.External.Runners[name]; external {
			grants[name] = map[string]any{"namespace": pools.JobNamespace(id, name), "createNamespace": true}
			continue
		}
		// The legacy launcher cannot speak the new exec protocol. Inherit
		// images.job from the same package as the new controller/plugin.
		runners[name] = spec.runnerSpec
	}
	builders := make(map[string]any)
	b := p.Previous.DefaultBuilder
	if b.Enabled {
		builders[b.Name] = struct {
			builderSpec
			Retention string `json:"cacheRetention"`
		}{b.builderSpec, "Retain"}
	}
	v := p.Previous
	return map[string]any{
		"forgejo":          map[string]string{"url": v.URL, "scope": v.Scope},
		"images":           map[string]string{"runner": v.Runner, "buildkit": v.Builder},
		"controller":       map[string]any{"suspended": true, "logLevel": v.LogLevel},
		"rbac":             map[string]string{"mode": pools.Restricted},
		"runner":           map[string]bool{"enabled": false},
		"buildkit":         map[string]bool{"enabled": false},
		"runnerPools":      runners,
		"buildkitPools":    builders,
		"grants":           grants,
		"network":          map[string]any{"extraJobEgress": v.Egress},
		"imagePullSecrets": v.Pull,
	}
}

func (m *migration) readPools(ctx context.Context) error {
	p := &m.plan
	p.Runners = make(map[string]oldRunner)
	p.Builders = make(map[string]builderSpec)
	labels := make(map[string]bool)
	for _, gvr := range poolResources {
		list, err := m.dyn.Resource(gvr).Namespace(p.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			return fmt.Errorf("cannot list %s: %w", gvr.Resource, errInput)
		}
		for i := range list.Items {
			u := &list.Items[i]
			if err := p.addPool(u, labels); err != nil {
				return fmt.Errorf("%s %s: %w", gvr.Resource, u.GetName(), err)
			}
		}
	}
	if len(p.Runners) != count(p.Previous.DefaultRunner.Enabled, len(p.External.Runners)) ||
		len(p.Builders) != count(p.Previous.DefaultBuilder.Enabled, len(p.External.Builders)) {
		return fmt.Errorf("missing or multiply mapped pool: %w", errInput)
	}
	for name, runner := range p.Runners {
		if _, ok := p.Builders[runner.BuildKitPool]; !ok && runner.BuildKitPool != "" {
			return fmt.Errorf("runner %s references missing builder: %w", name, errInput)
		}
	}
	return nil
}

func count(enabled bool, external int) int {
	if enabled {
		return external + 1
	}
	return external
}

func (p inventory) checkRunner(r *poolapi.RunnerPool, labels map[string]bool) error {
	if err := r.Validate(); err != nil {
		return err
	}
	if labels[r.Spec.Label] || r.Status.JobNamespace != "krunner-jobs-"+r.Name {
		return fmt.Errorf("duplicate label or unconverged legacy job namespace: %w", errInput)
	}
	labels[r.Spec.Label] = true
	spec := oldRunner{runnerSpec{r.Spec.Label, r.Spec.MaxConcurrent, r.Spec.BuildKitPool}, r.Spec.Image}
	v := p.Previous.DefaultRunner
	if v.Enabled && r.Name == v.Name {
		if spec.runnerSpec != v.runnerSpec || spec.Image != p.Previous.Job || !p.legacyHelm(r) {
			return fmt.Errorf("runner differs from installed Helm revision: %w", errInput)
		}
	} else if !profile.ValidImageDigest(p.External.Runners[r.Name]) || !externalPool(r) {
		return fmt.Errorf("unmapped external runner; provide a matching launcher image: %w", errInput)
	}
	p.Runners[r.Name] = spec
	return nil
}
