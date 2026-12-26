package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/controller"
	"github.com/vdccc/forgejo-krunner/internal/forgejo"
	"github.com/vdccc/forgejo-krunner/internal/logging"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

type options struct {
	controller.Config
	hook                                   controller.MaintenanceConfig
	maintenance                            bool
	scope, tokenFile, logLevel, egressFile string
}

var errConfig = errors.New("invalid controller configuration")

func parse(args []string) (*options, error) {
	o := &options{maintenance: len(args) > 0 && args[0] == "maintenance"}
	flags := flag.NewFlagSet("forgejo-krunner-controller", flag.ContinueOnError)
	flags.StringVar(&o.Namespace, "namespace", "krunner", "dedicated control namespace")
	flags.StringVar(&o.Release, "release", "", "Helm installation name")
	flags.StringVar(&o.logLevel, "log-level", "info", "debug, info, warn or error")
	flags.StringVar(&o.ForgejoURL, "forgejo-url", "", "Forgejo base URL")
	flags.StringVar(&o.scope, "forgejo-scope", "", "admin, user, org:<org> or repo:<owner>/<repo>")
	flags.StringVar(&o.tokenFile, "forgejo-token-file", "/etc/krunner/forgejo-token", "API token file")
	flags.StringVar(&o.ForgejoCAFile, "forgejo-ca-file", "", "projected private CA certificate file")
	if o.maintenance {
		args = args[1:]
		flags.StringVar(&o.hook.Operation, "operation", "", "pre-upgrade, pre-delete or test")
		flags.StringVar(&o.hook.DesiredFile, "desired-file", "", "desired release configuration")
		flags.DurationVar(&o.hook.Timeout, "timeout", 10*time.Minute, "maintenance deadline")
	} else {
		o.controllerFlags(flags)
	}
	if err := flags.Parse(args); err != nil {
		return nil, err
	}
	if flags.NArg() != 0 || o.Release == "" || len(validation.IsDNS1123Label(o.Namespace)) != 0 {
		return nil, errConfig
	}
	o.ForgejoURL = strings.TrimRight(strings.TrimSpace(o.ForgejoURL), "/")
	if o.maintenance {
		o.hook.Namespace, o.hook.Release = o.Namespace, o.Release
		if o.hook.Timeout <= 0 || o.hook.DesiredFile == "" {
			return nil, errConfig
		}
		return o, nil
	}
	return o, o.validate()
}

func (o *options) controllerFlags(f *flag.FlagSet) {
	f.StringVar(&o.ProvisioningMode, "provisioning-mode", "restricted", "restricted or dynamic")
	f.StringVar(&o.ServiceAccount, "service-account", "", "controller ServiceAccount name")
	f.StringVar(&o.ForgejoCAConfigMap, "forgejo-ca-configmap", "", "source of ca.crt")
	f.StringVar(&o.PluginImage, "plugin-image", "", "digest-pinned plugin image")
	f.StringVar(&o.RunnerImage, "runner-image", "", "digest-pinned stock Runner image")
	f.StringVar(&o.BuildKitImage, "buildkit-image", "", "digest-pinned BuildKit image")
	f.StringVar(&o.egressFile, "extra-egress-file", "", "JSON job egress rules")
	f.Func("image-pull-secret", "pull Secret name (repeatable)", func(value string) error {
		if len(validation.IsDNS1123Subdomain(value)) != 0 {
			return errConfig
		}
		o.ImagePullSecrets = append(o.ImagePullSecrets, value)
		return nil
	})
	f.DurationVar(&o.PollInterval, "poll-interval", 2*time.Second, "Forgejo queue poll interval")
	f.DurationVar(&o.ResyncInterval, "resync-interval", 10*time.Minute, "infrastructure resync interval")
	f.DurationVar(&o.SweepInterval, "sweep-interval", 5*time.Minute, "remote registration sweep interval")
}

func (o *options) validate() error {
	if o.PollInterval < time.Second || o.ResyncInterval <= 0 || o.SweepInterval <= 0 ||
		(o.ProvisioningMode != "restricted" && o.ProvisioningMode != "dynamic") ||
		(o.ForgejoCAConfigMap == "") != (o.ForgejoCAFile == "") ||
		!profile.ValidImageDigest(o.RunnerImage) || !profile.ValidImageDigest(o.PluginImage) ||
		!profile.ValidImageDigest(o.BuildKitImage) {
		return errConfig
	}
	if o.egressFile != "" {
		data, err := os.ReadFile(o.egressFile)
		if err != nil || json.Unmarshal(data, &o.ExtraEgress) != nil {
			return fmt.Errorf("job egress: %w", errConfig)
		}
	}
	return nil
}

func main() {
	o, err := parse(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil || logging.Configure(os.Stderr, o.logLevel) != nil {
		fmt.Fprintln(os.Stderr, errConfig)
		os.Exit(2)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err = o.run(ctx)
	cancel()
	if err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("controller stopped", "error", err)
		os.Exit(1)
	}
}

func (o *options) run(ctx context.Context) error {
	var provider *forgejo.Client
	if !o.maintenance || o.hook.Operation == "test" {
		var err error
		provider, err = forgejo.New(o.ForgejoURL, o.scope, o.tokenFile, o.ForgejoCAFile)
		if err != nil {
			return err
		}
	}
	config, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("in-cluster configuration: %w", err)
	}
	// A cold reconcile opens several watches and checks both namespace
	// grants at each launch fence. Avoid serializing these at client-go's 5 QPS.
	config.QPS, config.Burst = 30, 60
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return err
	}
	dyn, err := dynamic.NewForConfig(config)
	if err != nil {
		return err
	}
	if o.maintenance {
		return controller.Maintenance(ctx, client, dyn, provider, provider, o.hook)
	}
	ctrl, err := controller.New(ctx, client, dyn, provider, provider, o.Config)
	if err != nil {
		return err
	}
	return ctrl.Run(ctx)
}
