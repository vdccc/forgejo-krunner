// Command krunner-migrate performs the live, UID-checked parts of the local
// migration. The shell driver owns Helm revisions, archives and approval.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/core"
	"github.com/vdccc/forgejo-krunner/internal/forgejo"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"k8s.io/apimachinery/pkg/api/validate/content"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/tools/clientcmd"
)

type target struct {
	Context   string `json:"context"`
	Namespace string `json:"namespace"`
	Release   string `json:"release"`
}

type options struct {
	target
	op, dir, token, ca, localURL, mapping, imageFile string
	approval                                         string
	revision                                         int
}

type migration struct {
	id       kube.Identity
	client   kubernetes.Interface
	dyn      dynamic.Interface
	metadata metadata.Interface
	remote   *forgejo.Client
	plan     inventory
}

var (
	errInput = errors.New("invalid migration input")
	errBusy  = errors.New("queue, registrations, pods or storage still active")
)

func main() {
	var o options
	flag.StringVar(&o.op, "operation", "inspect", "migration step")
	flag.StringVar(&o.Context, "context", "", "explicit kubeconfig context")
	flag.StringVar(&o.Namespace, "namespace", "", "control namespace")
	flag.StringVar(&o.Release, "release", "", "Helm release")
	flag.StringVar(&o.dir, "inventory", "", "private inventory directory")
	flag.StringVar(&o.approval, "approve", "", "operator-approved input digest")
	flag.StringVar(&o.mapping, "mapping", "", "explicit external CR mapping")
	flag.StringVar(&o.token, "token-file", "", "local scoped API token file")
	flag.StringVar(&o.ca, "ca-file", "", "additional public Forgejo CA")
	flag.StringVar(&o.localURL, "local-url", "", "trusted loopback port forward")
	flag.StringVar(&o.imageFile, "defaults", "", "packaged chart defaults")
	flag.IntVar(&o.revision, "revision", 0, "inspected Helm revision")
	flag.Parse()
	if err := run(o); err != nil {
		fmt.Fprintln(os.Stderr, "migration:", err)
		os.Exit(1)
	}
}

func run(o options) error {
	if o.Context == "" || o.dir == "" || len(content.IsDNS1123Label(o.Namespace)) != 0 ||
		len(content.IsDNS1123Label(o.Release)) != 0 || len(o.Release) > 53 {
		return errInput
	}
	if o.op == "values" {
		return validateValues(os.Stdin, os.Stdout)
	}
	if o.op != "inspect" {
		digest, err := o.digest()
		if err != nil {
			return err
		}
		if o.op == "approval" {
			fmt.Println(digest)
			return nil
		}
		if digest != o.approval {
			return fmt.Errorf("approved inventory digest required: %w", errInput)
		}
	}
	m, err := connect(o.target)
	if err != nil {
		return err
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	ctx, stop := context.WithTimeout(ctx, 12*time.Minute)
	defer stop()
	if o.op == "handoff" {
		var h handoff
		if err := o.read("handoff.json", &h); err != nil || h.target != o.target {
			return fmt.Errorf("handoff target: %w", errInput)
		}
		return m.handoff(ctx, h)
	}
	if o.Namespace != "krunner" {
		return fmt.Errorf("legacy chart requires namespace krunner: %w", errInput)
	}
	if o.op == "inspect" {
		return m.inspect(ctx, o)
	}
	if err := o.read("inventory.json", &m.plan); err != nil || m.plan.target != o.target {
		return fmt.Errorf("inventory target: %w", errInput)
	}
	m.remote, err = o.forgejo(m.plan.Previous)
	if err != nil {
		return err
	}
	return m.execute(ctx, o)
}

func connect(t target) (*migration, error) {
	loader := clientcmd.NewDefaultClientConfigLoadingRules()
	config := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loader, &clientcmd.ConfigOverrides{CurrentContext: t.Context})
	raw, err := config.RawConfig()
	if err != nil || raw.Contexts[t.Context] == nil {
		return nil, fmt.Errorf("explicit kubeconfig context not found: %w", errInput)
	}
	cfg, err := config.ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("cannot load kubeconfig context: %w", errInput)
	}
	cfg.Timeout = 30 * time.Second
	m := &migration{id: kube.Identity{Namespace: t.Namespace, Release: t.Release}}
	m.client, err = kubernetes.NewForConfig(cfg)
	if err == nil {
		m.dyn, err = dynamic.NewForConfig(cfg)
	}
	if err == nil {
		m.metadata, err = metadata.NewForConfig(cfg)
	}
	if err != nil {
		return nil, fmt.Errorf("cannot configure Kubernetes client: %w", errInput)
	}
	return m, nil
}

func (o options) forgejo(v previous) (*forgejo.Client, error) {
	base := v.URL
	if o.localURL != "" {
		local, err := url.Parse(o.localURL)
		original, parseErr := url.Parse(base)
		if err != nil || parseErr != nil || local.Hostname() != "127.0.0.1" || local.Port() == "" ||
			local.Path != original.Path || local.Scheme != original.Scheme {
			return nil, fmt.Errorf("expected same-scheme loopback port-forward with original path: %w", errInput)
		}
		base = o.localURL
	}
	return forgejo.New(base, v.Scope, o.token, o.ca)
}

func decode(r io.Reader, dst any) error {
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	if d.Decode(dst) != nil || d.Decode(new(struct{})) != io.EOF {
		return errInput
	}
	return nil
}

func readFile(path string, dst any) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return decode(f, dst)
}

func (o options) read(name string, dst any) error {
	return readFile(filepath.Join(o.dir, name), dst)
}

func (o options) save(name string, data any) error {
	b, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return err
	}
	path := filepath.Join(o.dir, name)
	if err := os.WriteFile(path+".tmp", b, 0o600); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

// Kubernetes errors can contain entire rejected inputs. Report only the
// operation and the safe resource address, never server text or credentials.
func failed(action string, ref object) error {
	return fmt.Errorf("%s %s %s/%s: %w", action, ref.Resource, ref.Namespace, ref.Name, core.ErrConflict)
}
