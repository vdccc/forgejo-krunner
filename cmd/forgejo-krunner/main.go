package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"regexp"
	"syscall"

	"github.com/vdccc/forgejo-krunner/internal/plugin"
	"k8s.io/client-go/rest"
)

var digest = regexp.MustCompile(`^\S+@sha256:[0-9a-f]{64}$`)

func main() {
	socket := flag.String("socket", "/run/krunner/backend.sock", "private Runner socket")
	namespace := flag.String("namespace", "", "dedicated namespace for job Pods")
	image := flag.String("image", "", "ci-ubuntu image pinned by SHA-256 digest")
	clientSecret := flag.String("buildkit-client-secret", "", "job namespace TLS Secret for trusted BuildKit clients")
	flag.Parse()
	if *namespace == "" || !digest.MatchString(*image) {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(*socket, *namespace, *image, *clientSecret); err != nil {
		slog.Error("plugin stopped", "error", err)
		os.Exit(1)
	}
}

func run(socket, namespace, image, clientSecret string) error {
	config, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("load in-cluster credentials: %w", err)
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
	defer cancel()
	server, err := plugin.New(ctx, config, namespace, image, clientSecret)
	if err != nil {
		return fmt.Errorf("initialize Kubernetes backend: %w", err)
	}
	go func() {
		<-ctx.Done()
		server.Stop()
	}()
	slog.Info("listening", "socket", socket, "namespace", namespace)
	if err := server.Serve(listener); err != nil && !errors.Is(err, net.ErrClosed) {
		return fmt.Errorf("serve Runner: %w", err)
	}
	return nil
}
