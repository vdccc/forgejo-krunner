package integration

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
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
	deadlineSeconds int64
	removed         chan struct{}
	fault           string
	pullBlocked     bool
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
		k.t.Error("sidecar tried to list sibling Pods")
		w.WriteHeader(http.StatusForbidden)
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
		if k.pullBlocked {
			k.pullBlocked = false
			p := k.pod.DeepCopy()
			p.Status.Phase = v1.PodPending
			c := &p.Status.ContainerStatuses[0]
			c.Ready = false
			c.State.Waiting = &v1.ContainerStateWaiting{Reason: "ErrImagePull", Message: "private registry detail"}
			_ = enc.Encode(p)
			return
		}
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
	k.checkOptionalLabel(p.Labels, "krunner.forgejo.org/runner-uid", "runner-1")
	k.checkOptionalLabel(p.Labels, "krunner.forgejo.org/pool", "ubuntu")
	k.checkOptionalLabel(p.Labels, "krunner.forgejo.org/pool-uid", "pool-1")
	k.checkOptionalLabel(p.Labels, "krunner.forgejo.org/installation", "install-1")
	k.checkOptionalLabel(p.Labels, "krunner.forgejo.org/reservation-uid", "reservation-1")
	// Runner caps EnvironmentTimeout at the remaining context deadline.
	ttl := p.Spec.ActiveDeadlineSeconds
	if ttl == nil || *ttl < 1 || *ttl > k.deadlineSeconds {
		k.t.Error("job deadline exceeded the remaining Runner lifetime")
	}
	k.checkBuildkitHost(p.Spec.Containers[0].Env)
	k.checkClientCredentials(p.Spec)
	if !strings.Contains(p.Spec.Containers[0].Command[2], "/shared/tmp") {
		k.t.Error("job bootstrap did not initialize Runner temp")
	}
	if err := os.Mkdir(path.Join(k.root, "tmp"), 0o755); err != nil {
		k.t.Error(err)
	}
	p.UID, p.ResourceVersion = "attempt-1", "4"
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
		q.Get("container") != "main" || len(q["command"]) != 1 || q.Get("command") != "/usr/local/bin/krunner-job" ||
		q.Get("stdin") != "true" || q.Get("tty") == "true" {
		k.t.Error("unexpected exec target or leaked step arguments")
		w.WriteHeader(400)
		return
	}
	opts := &remotecommand.Options{Stdin: true, Stdout: q.Get("stdout") == "true", Stderr: q.Get("stderr") == "true"}
	stream := &execStream{cluster: k, ResponseWriter: w}
	remotecommand.ServeExec(stream, r, stream, p.Name, string(p.UID), "main", q["command"], opts,
		time.Minute, time.Second, []string{remotecommand.StreamProtocolV4Name})
}

type execStream struct {
	*cluster
	http.ResponseWriter
	conn net.Conn
}

func (s *execStream) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, buf, err := http.NewResponseController(s.ResponseWriter).Hijack()
	s.conn = conn
	return conn, buf, err
}

func (k *execStream) ExecInContainer(ctx context.Context, _, _, _ string, _ []string,
	in io.Reader, out, stderr io.WriteCloser, _ bool, _ <-chan remotecommand.TerminalSize, _ time.Duration) error {
	ctx, cancel := context.WithCancel(ctx)
	var watch sync.WaitGroup
	defer watch.Wait()
	defer cancel()
	watch.Go(func() {
		select {
		case <-k.removed:
			cancel()
		case <-ctx.Done():
		}
	})
	cmd := exec.CommandContext(ctx, "bwrap", "--unshare-all", "--die-with-parent", "--clearenv",
		"--setenv", "PATH", "/usr/bin:/bin", "--dev", "/dev", "--proc", "/proc", "--tmpfs", "/tmp",
		"--ro-bind", "/usr", "/usr", "--ro-bind", "/bin", "/bin", "--ro-bind", "/lib", "/lib",
		"--ro-bind-try", "/lib64", "/lib64", "--bind", k.root, "/shared", "--ro-bind", k.helper, "/launcher", "/launcher")
	cmd.Stdin, cmd.Stdout, cmd.Stderr = in, out, stderr
	var buffered bytes.Buffer
	if k.fault != "" {
		cmd.Stdout = &buffered
	}
	err := cmd.Run()
	if exit, ok := errors.AsType[*exec.ExitError](err); ok {
		return kexec.CodeExitError{Err: err, Code: exit.ExitCode()}
	}
	if err == nil && k.fault != "" {
		return k.interrupt(out, buffered.Bytes())
	}
	return err
}

// Fault cases run a silent command to completion in the real launcher.
// Change only what the client sees, including a lost SPDY status stream.
func (k *execStream) interrupt(out io.Writer, terminal []byte) error {
	if !bytes.Equal(terminal, []byte{3, 0, 0, 0, 4, 0, 0, 0, 0}) {
		k.t.Error("fault injection expected a single silent successful exit")
		return io.ErrUnexpectedEOF
	}
	switch k.fault {
	case "disconnect":
		return k.conn.Close()
	case "missing":
		return nil
	case "partial":
		terminal = terminal[:8]
	case "duplicate":
		terminal = append(terminal, terminal...)
	case "trailing":
		terminal = append(terminal, 1)
	case "unknown":
		terminal[0] = 9
	case "oversize":
		terminal = []byte{1, 0, 0, 128, 1}
	case "transport error after terminal":
		if _, err := out.Write(terminal); err != nil {
			return err
		}
		return kexec.CodeExitError{Err: io.ErrUnexpectedEOF, Code: 1}
	default:
		k.t.Error("unknown fault")
	}
	_, err := out.Write(terminal)
	return err
}
