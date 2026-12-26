package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/logging"
	"github.com/vdccc/forgejo-krunner/internal/plugin"
	"k8s.io/client-go/rest"
)

func main() {
	logLevel := flag.String("log-level", "info", "log level: debug, info, warn or error")
	socket := flag.String("socket", "/run/krunner/backend.sock", "private Runner socket")
	namespace := flag.String("namespace", "", "dedicated namespace for job Pods")
	image := flag.String("image", "", "ci-ubuntu image pinned by SHA-256 digest")
	jobProfile := flag.String("job-profile", "", "validated job profile JSON")
	clientSecret := flag.String("buildkit-client-secret", "", "job namespace TLS Secret for trusted BuildKit clients")
	buildkitHost := flag.String("buildkit-host", "", "BuildKit server address for trusted builders")
	builderID := flag.String("builder-id", "", "BuildKit builder shard ID")
	flag.Parse()
	if err := logging.Configure(os.Stderr, *logLevel); err != nil {
		fmt.Fprintln(os.Stderr, err)
		flag.Usage()
		os.Exit(2)
	}
	opts := plugin.Options{
		Namespace:      *namespace,
		Image:          *image,
		BuildkitSecret: *clientSecret,
		BuildkitHost:   *buildkitHost,
		BuilderID:      *builderID,
		Owner: kube.JobOwner{
			RunnerID:       os.Getenv("KRUNNER_RUNNER_ID"),
			RunnerUID:      os.Getenv("KRUNNER_RUNNER_UID"),
			Installation:   os.Getenv("KRUNNER_INSTALLATION"),
			Pool:           os.Getenv("KRUNNER_POOL"),
			PoolUID:        os.Getenv("KRUNNER_POOL_UID"),
			ReservationUID: os.Getenv("KRUNNER_RESERVATION_UID"),
		},
	}
	decoder := json.NewDecoder(strings.NewReader(*jobProfile))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&opts.Profile) != nil || decoder.Decode(new(struct{})) != io.EOF {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(*socket, opts); err != nil {
		slog.Error("plugin stopped", "error", err)
		os.Exit(1)
	}
}

func run(socket string, opts plugin.Options) error {
	config, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("load in-cluster credentials: %w", err)
	}
	server, err := plugin.New(config, opts)
	if err != nil {
		return fmt.Errorf("initialize Kubernetes backend: %w", err)
	}
	// The plugin exclusively owns this socket in a private, shared emptyDir.
	if fi, err := os.Lstat(socket); err == nil && fi.Mode()&os.ModeSocket != 0 {
		if err := os.Remove(socket); err != nil {
			return fmt.Errorf("remove stale socket: %w", err)
		}
	}
	syscall.Umask(0o117)
	listener, err := net.Listen("unix", socket)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", socket, err)
	}
	defer func() { _ = listener.Close() }()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		server.Stop()
	}()
	defer func() {
		cancel()
		<-done
	}()
	slog.Info("listening", "socket", socket, "namespace", opts.Namespace)
	if err := server.Serve(listener); err != nil && !errors.Is(err, net.ErrClosed) {
		return fmt.Errorf("serve Runner: %w", err)
	}
	return nil
}
