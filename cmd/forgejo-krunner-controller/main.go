package main

import (
	"context"
	"encoding/json"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/controller"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

var imageDigestRE = regexp.MustCompile(`^\S+@sha256:[0-9a-f]{64}$`)

type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }

func (s *stringList) Set(value string) error {
	*s = append(*s, value)
	return nil
}

func main() {
	var pullSecrets stringList
	namespace := flag.String("namespace", "krunner", "namespace for controller resources")
	forgejoURL := flag.String("forgejo-url", "", "Forgejo base URL")
	forgejoScope := flag.String("forgejo-scope", "", "Forgejo runner API scope: admin, user, org:<org>, repo:<owner>/<repo>")
	tokenFile := flag.String("forgejo-token-file", "/etc/krunner/forgejo-token", "file containing the Forgejo access token")
	pluginImage := flag.String("plugin-image", "", "runner/plugin image pinned by SHA-256 digest")
	runnerImage := flag.String("runner-image", "", "forgejo-runner image pinned by SHA-256 digest")
	buildkitImage := flag.String("buildkit-image", "", "BuildKit image pinned by SHA-256 digest")
	extraEgressFile := flag.String("extra-egress-file", "", "JSON file with extra job egress rules")
	flag.Var(&pullSecrets, "image-pull-secret", "image pull secret name (repeatable)")
	reconcileInterval := flag.Duration("reconcile-interval", 2*time.Second, "reconcile interval")
	flag.Parse()

	if strings.TrimSpace(*namespace) == "" ||
		strings.TrimSpace(*forgejoURL) == "" ||
		strings.TrimSpace(*forgejoScope) == "" ||
		strings.TrimSpace(*tokenFile) == "" ||
		!imageDigestRE.MatchString(*pluginImage) ||
		!imageDigestRE.MatchString(*runnerImage) ||
		!imageDigestRE.MatchString(*buildkitImage) ||
		*reconcileInterval <= 0 {
		flag.Usage()
		os.Exit(2)
	}

	tokenBytes, err := os.ReadFile(*tokenFile)
	if err != nil {
		slog.Error("read forgejo token file", "path", *tokenFile, "error", err)
		os.Exit(1)
	}
	token := strings.TrimSpace(string(tokenBytes))
	if token == "" {
		flag.Usage()
		os.Exit(2)
	}

	var extraEgress []networkingv1.NetworkPolicyEgressRule
	if *extraEgressFile != "" {
		data, err := os.ReadFile(*extraEgressFile)
		if err != nil {
			slog.Error("read extra egress file", "path", *extraEgressFile, "error", err)
			os.Exit(1)
		}
		if err := json.Unmarshal(data, &extraEgress); err != nil {
			slog.Error("parse extra egress file", "path", *extraEgressFile, "error", err)
			os.Exit(1)
		}
	}

	baseURL := strings.TrimRight(strings.TrimSpace(*forgejoURL), "/")
	forgejo, err := controller.NewForgejo(baseURL, *forgejoScope, token)
	if err != nil {
		slog.Error("configure forgejo client", "error", err)
		flag.Usage()
		os.Exit(2)
	}

	restConfig, err := rest.InClusterConfig()
	if err != nil {
		slog.Error("load in-cluster credentials", "error", err)
		os.Exit(1)
	}
	clientset, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		slog.Error("create Kubernetes client", "error", err)
		os.Exit(1)
	}
	dyn, err := dynamic.NewForConfig(restConfig)
	if err != nil {
		slog.Error("create dynamic client", "error", err)
		os.Exit(1)
	}

	ctrl := controller.New(clientset, dyn, forgejo, controller.Config{
		Namespace:        *namespace,
		ForgejoURL:       baseURL,
		PluginImage:      *pluginImage,
		RunnerImage:      *runnerImage,
		BuildKitImage:    *buildkitImage,
		ImagePullSecrets: []string(pullSecrets),
		ExtraEgress:      extraEgress,
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	run(ctx, ctrl, *reconcileInterval)
}

func run(ctx context.Context, ctrl *controller.Controller, interval time.Duration) {
	reconcile := func(ctx context.Context) {
		if err := ctrl.ReconcileOnce(ctx); err != nil {
			slog.Error("reconcile failed", "error", err)
		}
	}
	slog.Info("controller started", "interval", interval)
	reconcile(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			slog.Info("controller stopped")
			return
		case <-ticker.C:
			reconcile(ctx)
		}
	}
}
