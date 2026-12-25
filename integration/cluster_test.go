package integration

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os/exec"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/cri-streaming/pkg/streaming/remotecommand"
	kexec "k8s.io/utils/exec"
)

// Stand in for the cluster only. Use Kubernetes' real server-side exec protocol
// and mount a fresh directory at /shared for the real job binary.
type cluster struct {
	t               *testing.T
	helper, root    string
	clientSecret    string
	expectedBuilder string
	expectedRunner  string
	expectedHost    string
	removed         chan struct{}
	mu              sync.Mutex
	pod             *v1.Pod
}

func (k *cluster) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	const pods = "/api/v1/namespaces/jobs/pods"
	if strings.HasSuffix(r.URL.Path, "/exec") {
		k.stream(w, r)
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	switch {
	case r.URL.Path == pods && r.Method == "GET":
		_ = enc.Encode(v1.PodList{})
	case r.URL.Path == pods && r.Method == "POST":
		k.create(w, r, enc)
	case k.pod == nil || path.Base(r.URL.Path) != k.pod.Name:
		w.WriteHeader(http.StatusNotFound)
		_ = enc.Encode(metav1.Status{Status: "Failure", Reason: metav1.StatusReasonNotFound, Code: 404})
	case r.Method == "DELETE":
		var opts metav1.DeleteOptions
		if json.NewDecoder(r.Body).Decode(&opts) != nil || opts.Preconditions == nil ||
			opts.Preconditions.UID == nil || *opts.Preconditions.UID != k.pod.UID {
			k.t.Error("attempted unconditional or wrong-UID pod deletion")
		}
		k.pod = nil
		close(k.removed)
		_ = enc.Encode(metav1.Status{Status: "Success"})
	case r.Method == "GET":
		_ = enc.Encode(k.pod)
	default:
		k.t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusBadRequest)
	}
}

func (k *cluster) create(w http.ResponseWriter, r *http.Request, enc *json.Encoder) {
	var p v1.Pod
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		k.t.Error(err)
		w.WriteHeader(400)
		return
	}
	if k.pod != nil || p.Spec.AutomountServiceAccountToken == nil || *p.Spec.AutomountServiceAccountToken {
		k.t.Error("multiple environments or build Pod with cluster credentials")
	}
	if p.Labels["krunner.forgejo.org/role"] != "job" {
		k.t.Errorf("missing job role label: %v", p.Labels)
	}
	k.checkOptionalLabel(p.Labels, "krunner.forgejo.org/builder", k.expectedBuilder)
	k.checkOptionalLabel(p.Labels, "krunner.forgejo.org/runner", k.expectedRunner)
	k.checkBuildkitHost(p.Spec.Containers[0].Env)
	k.checkClientCredentials(p.Spec)
	p.UID = "attempt-1"
	p.Status.Phase = v1.PodRunning
	p.Status.ContainerStatuses = []v1.ContainerStatus{{Name: "main", Ready: true}}
	k.pod = &p
	_ = enc.Encode(k.pod)
}

func (k *cluster) checkOptionalLabel(labels map[string]string, key, want string) {
	got, ok := labels[key]
	if want == "" && ok {
		k.t.Errorf("unexpected label %s=%s", key, got)
	}
	if want != "" && got != want {
		k.t.Errorf("label %s = %q, want %q", key, got, want)
	}
}

func (k *cluster) checkBuildkitHost(env []v1.EnvVar) {
	for _, e := range env {
		if e.Name != "BUILDKIT_HOST" {
			continue
		}
		if k.expectedHost == "" {
			k.t.Errorf("unexpected BUILDKIT_HOST=%q", e.Value)
		} else if e.Value != k.expectedHost {
			k.t.Errorf("BUILDKIT_HOST = %q, want %q", e.Value, k.expectedHost)
		}
		return
	}
	if k.expectedHost != "" {
		k.t.Errorf("missing BUILDKIT_HOST=%q", k.expectedHost)
	}
}

func (k *cluster) checkClientCredentials(spec v1.PodSpec) {
	for _, v := range spec.Volumes {
		if v.Secret == nil {
			continue
		}
		if k.clientSecret == "" || v.Secret.SecretName != k.clientSecret {
			k.t.Errorf("unexpected job credential %q", v.Secret.SecretName)
			return
		}
		paths := map[string]string{"ca.crt": "ca.pem", "tls.crt": "cert.pem", "tls.key": "key.pem"}
		for _, item := range v.Secret.Items {
			if paths[item.Key] != item.Path {
				k.t.Errorf("unexpected client file: %v", item)
			}
			delete(paths, item.Key)
		}
		for _, m := range spec.Containers[0].VolumeMounts {
			if m.Name == v.Name && m.MountPath == "/etc/buildkit" && m.ReadOnly && len(paths) == 0 {
				return
			}
		}
	}
	if k.clientSecret != "" {
		k.t.Error("missing read-only buildctl credentials")
	}
}

func (k *cluster) stream(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	k.mu.Lock()
	p := k.pod
	k.mu.Unlock()
	if p == nil || path.Base(path.Dir(r.URL.Path)) != p.Name || r.Method != "POST" ||
		q.Get("container") != "main" || len(q["command"]) != 1 || q.Get("command") != "/usr/local/bin/krunner-job" {
		k.t.Error("unexpected exec target or leaked step arguments")
		w.WriteHeader(400)
		return
	}
	opts := &remotecommand.Options{Stdin: q.Get("stdin") == "true", Stdout: q.Get("stdout") == "true", Stderr: q.Get("stderr") == "true"}
	remotecommand.ServeExec(w, r, k, p.Name, string(p.UID), "main", q["command"], opts,
		time.Minute, time.Second, []string{remotecommand.StreamProtocolV4Name})
}

func (k *cluster) ExecInContainer(ctx context.Context, _, _, _ string, argv []string,
	in io.Reader, out, stderr io.WriteCloser, _ bool, _ <-chan remotecommand.TerminalSize, _ time.Duration) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-k.removed:
			cancel()
		case <-ctx.Done():
		}
	}()
	cmd := exec.CommandContext(ctx, "bwrap", "--unshare-all", "--die-with-parent", "--clearenv",
		"--setenv", "PATH", "/usr/bin:/bin", "--dev", "/dev", "--proc", "/proc", "--tmpfs", "/tmp",
		"--ro-bind", "/usr", "/usr", "--ro-bind", "/bin", "/bin", "--ro-bind", "/lib", "/lib",
		"--ro-bind-try", "/lib64", "/lib64", "--bind", k.root, "/shared", "--ro-bind", k.helper, "/launcher", "/launcher")
	cmd.Stdin, cmd.Stdout, cmd.Stderr = in, out, stderr
	err := cmd.Run()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return kexec.CodeExitError{Err: err, Code: exit.ExitCode()}
	}
	return err
}
