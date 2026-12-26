package integration

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"code.forgejo.org/forgejo/runner/v13/act/container"
	"code.forgejo.org/forgejo/runner/v13/act/model"
	adapter "code.forgejo.org/forgejo/runner/v13/act/plugin"
	"code.forgejo.org/forgejo/runner/v13/act/runner"
	"github.com/sirupsen/logrus"
	"github.com/vdccc/forgejo-krunner/internal/plugin"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	"k8s.io/client-go/rest"
)

const workflow = `name: prototype
on: push
jobs:
  shell:
    runs-on: ubuntu-latest
    steps:
      - id: seed
        shell: sh
        run: |
          echo proof > marker
          echo SEEN=yes >> "$GITHUB_ENV"
          echo answer=42 >> "$GITHUB_OUTPUT"
          printf 'removed summary' > "$GITHUB_STEP_SUMMARY"
          rm "$GITHUB_STEP_SUMMARY"
          mkdir -p local
          cat > local/action.yaml <<'YAML'
          name: local fallback
          description: exercise the second manifest name
          runs:
            using: composite
            steps:
              - shell: sh
                run: echo yaml-only
          YAML
          echo seed-ready
      - uses: ./local
      - shell: sh
        working-directory: ${{ runner.temp }}
        run: |
          test "$PWD" = /shared/tmp
          : > /tmp/native-tool
          echo saved > temp-marker
      - shell: sh
        working-directory: ${{ runner.temp }}
        run: |
          test "$(cat temp-marker)" = saved
          echo temp-ok
      - shell: sh
        working-directory: subdir
        run: |
          test "$(cat ../marker)" = proof || exit 2
          test "$SEEN" = yes || exit 2
          test "${{ steps.seed.outputs.answer }}" = 42 || exit 2
          echo shared-ok
          echo expected-failure >&2
          exit 17
`

const cancelWorkflow = `name: cancel
on: push
jobs:
  shell:
    runs-on: ubuntu-latest
    steps:
      - shell: sh
        run: |
          echo cancel-ready
          exec sleep 300
`

type capture struct {
	lines chan string
}

func (c capture) WithJobLogger() *logrus.Logger {
	l := logrus.New()
	l.SetOutput(io.Discard)
	l.AddHook(c)
	return l
}

func (capture) Levels() []logrus.Level { return logrus.AllLevels }

func (c capture) Fire(e *logrus.Entry) error {
	c.lines <- e.Message
	return nil
}

func TestRunner(t *testing.T) {
	helper := filepath.Join(t.TempDir(), "krunner-job")
	cmd := exec.Command("go", "build", "-o", helper, "./cmd/krunner-job")
	cmd.Dir = ".."
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build launcher: %v: %s", err, output)
	}
	t.Run("state and exit", func(t *testing.T) { exercise(t, helper, workflow, false, plugin.Options{}) })
	t.Run("trusted builder", func(t *testing.T) {
		exercise(t, helper, workflow, false, plugin.Options{
			BuildkitHost: "tcp://buildkit-default-0.krunner.svc:1234", BuilderID: "default-0",
			BuildkitSecret: profile.BuildKitClientSecret,
		})
	})
	t.Run("builder binding", func(t *testing.T) {
		exercise(t, helper, workflow, false, plugin.Options{
			BuildkitHost: "tcp://buildkit-default-1.krunner.svc:1234", BuilderID: "default-1",
			BuildkitSecret: profile.BuildKitClientSecret,
		})
	})
	t.Run("cancel silent command", func(t *testing.T) { exercise(t, helper, cancelWorkflow, true, plugin.Options{}) })
	t.Run("binary and terminal results", func(t *testing.T) { commandResults(t, helper) })
	t.Run("missing and unknown files", func(t *testing.T) { archiveResults(t, helper) })
	for _, fault := range []string{
		"disconnect", "missing", "partial", "duplicate", "trailing",
		"unknown", "oversize", "transport error after terminal",
	} {
		t.Run(fault, func(t *testing.T) { interruptedCommand(t, helper, fault) })
	}
}

func startPlugin(t *testing.T, kube *cluster, opts plugin.Options) string {
	t.Helper()
	opts.Namespace = "jobs"
	opts.Image = "test-image@sha256:" + strings.Repeat("a", 64)
	opts.Owner.RunnerID = "runner-" + strings.Repeat("b", 24)
	opts.Owner.RunnerUID, opts.Owner.ReservationUID = "runner-1", "reservation-1"
	opts.Owner.Installation, opts.Owner.Pool, opts.Owner.PoolUID = "install-1", "ubuntu", "pool-1"
	opts.Profile.TimeoutSeconds = 120
	opts.Profile.Job.ApplyDefaults()
	kube.clientSecret = opts.BuildkitSecret
	kube.expectedBuilder = opts.BuilderID
	kube.expectedRunner = opts.Owner.RunnerID
	kube.expectedHost = opts.BuildkitHost
	api := httptest.NewServer(kube)
	t.Cleanup(api.Close)
	config := &rest.Config{Host: api.URL, QPS: -1}
	config.ContentType = "application/json"
	s, err := plugin.New(config, opts)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", filepath.Join(t.TempDir(), "ci.sock"))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.Serve(listener)
	}()
	t.Cleanup(func() {
		s.Stop()
		<-done
	})
	return "unix://" + listener.Addr().String()
}

func planFor(t *testing.T, address, text string) (func(context.Context) error, *model.Job) {
	t.Helper()
	planner, err := model.NewSingleWorkflowPlanner("test.yml", strings.NewReader(text))
	if err != nil {
		t.Fatal(err)
	}
	plan, err := planner.PlanAll()
	if err != nil {
		t.Fatal(err)
	}
	r, err := runner.New(&runner.Config{
		Workdir: "/shared/workdir/me/repo", LogOutput: true, EventName: "push",
		PresetGitHubContext:  &model.GithubContext{Repository: "me/repo", EventName: "push"},
		Plugins:              map[string]runner.PluginConfig{"k8s": {Address: address}},
		Platforms:            map[string]string{"ubuntu-latest": "k8s://ubuntu"},
		ContainerMaxLifetime: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	return r.NewPlanExecutor(plan), plan.Stages[0].Runs[0].Job()
}

func exercise(t *testing.T, helper, text string, interrupt bool, opts plugin.Options) {
	t.Helper()
	kube := &cluster{t: t, helper: helper, root: t.TempDir(), removed: make(chan struct{})}
	kube.deadlineSeconds = 15
	run, job := planFor(t, startPlugin(t, kube, opts), text)
	deadline, stop := context.WithTimeout(t.Context(), time.Duration(kube.deadlineSeconds)*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(deadline)
	defer cancel()
	log := capture{lines: make(chan string, 256)}
	finished := make(chan error, 1)
	go func() {
		finished <- run(runner.WithJobLoggerFactory(ctx, log))
		close(log.lines)
	}()

	var lines []string
	output := make(map[string]bool)
	for line := range log.lines {
		line = strings.TrimSpace(line)
		output[line] = true
		lines = append(lines, line)
		if interrupt && line == "cancel-ready" {
			cancel()
		}
	}
	err := <-finished
	transcript := strings.Join(lines, "\n")
	if interrupt {
		if ctx.Err() == nil || deadline.Err() != nil {
			t.Fatalf("did not cancel on streamed output: %v\n%s", err, transcript)
		}
	} else {
		if job.Result != "failure" || !strings.Contains(transcript, "exit code 17") {
			t.Fatalf("want failure with exit 17, got %q: %v\n%s", job.Result, err, transcript)
		}
		for _, want := range []string{"seed-ready", "yaml-only", "temp-ok", "shared-ok", "expected-failure"} {
			if !output[want] {
				t.Fatalf("missing streamed line %q\n%s", want, transcript)
			}
		}
	}
	select {
	case <-kube.removed:
	case <-deadline.Done():
		t.Fatalf("job Pod was not removed: %v\n%s", err, transcript)
	}
}

func environment(t *testing.T, kube *cluster, out, stderr io.Writer) container.ExecutionsEnvironment {
	t.Helper()
	kube.deadlineSeconds = 5
	address := startPlugin(t, kube, plugin.Options{})
	client, err := adapter.NewClient(t.Context(), address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	input := &container.NewContainerInput{
		WorkingDir: "/shared/work", Stdout: out, Stderr: stderr,
	}
	env := client.NewEnvironment(input, nil, "ubuntu", time.Minute)
	ctx, cancel := context.WithTimeout(t.Context(), time.Duration(kube.deadlineSeconds)*time.Second)
	defer cancel()
	if err := env.Create(nil, nil)(ctx); err != nil {
		t.Fatal(err)
	}
	if err := env.Start(false)(ctx); err != nil {
		t.Fatal(err)
	}
	return env
}

func commandResults(t *testing.T, helper string) {
	kube := &cluster{t: t, helper: helper, root: t.TempDir(), removed: make(chan struct{}), pullBlocked: true}
	var stdout, stderr bytes.Buffer
	env := environment(t, kube, &stdout, &stderr)
	if !strings.Contains(stdout.String(), "ErrImagePull") || strings.Contains(stdout.String(), "private") {
		t.Fatalf("bad pull progress: %q", stdout.String())
	}
	stdout.Reset()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	script := `printf 'out\000\377'; printf 'err\000\376' >&2`
	if err := env.Exec([]string{"sh", "-c", script}, nil, "", "")(ctx); err != nil {
		t.Fatal(err)
	}
	if stdout.String() != "out\x00\xff" || stderr.String() != "err\x00\xfe" {
		t.Fatalf("binary output corrupted: %q, %q", stdout.Bytes(), stderr.Bytes())
	}
	for _, tc := range []struct {
		argv []string
		want adapter.ExecError
	}{
		{[]string{"missing-krunner-executable"}, adapter.ExecError{Message: "cannot launch command"}},
		{[]string{"sh", "-c", "exit 1"}, adapter.ExecError{ExitCode: 1}},
		{[]string{"sh", "-c", "exit 17"}, adapter.ExecError{ExitCode: 17}},
	} {
		err := env.Exec(tc.argv, nil, "", "")(ctx)
		if got, ok := errors.AsType[*adapter.ExecError](err); !ok || *got != tc.want {
			t.Fatalf("command result %v, want %+v", err, tc.want)
		}
	}
	if err := env.Remove()(ctx); err != nil {
		t.Fatal(err)
	}
}

func interruptedCommand(t *testing.T, helper, fault string) {
	kube := &cluster{t: t, helper: helper, root: t.TempDir(), removed: make(chan struct{}), fault: fault}
	env := environment(t, kube, io.Discard, io.Discard)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	argv := []string{"sh", "-c", "echo once >> attempts"}
	err := env.Exec(argv, nil, "", "")(ctx)
	if _, terminal := errors.AsType[*adapter.ExecError](err); err == nil || terminal || ctx.Err() != nil {
		t.Fatalf("expected interrupted RPC, got %v", err)
	}
	select {
	case <-kube.removed:
	case <-ctx.Done():
		t.Fatal("interrupted RPC left the job pod running")
	}
	attempts, err := os.ReadFile(filepath.Join(kube.root, "work", "attempts"))
	if err != nil || string(attempts) != "once\n" {
		t.Fatalf("command attempts %q, error %v", attempts, err)
	}
}

func archiveResults(t *testing.T, helper string) {
	kube := &cluster{t: t, helper: helper, root: t.TempDir(), removed: make(chan struct{})}
	env := environment(t, kube, io.Discard, io.Discard)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	firstEntry := func(path string) error {
		r, err := env.GetContainerArchive(ctx, path)
		if err != nil {
			return err
		}
		defer func() { _ = r.Close() }()
		_, err = tar.NewReader(r).Next()
		return err
	}
	for _, path := range []string{"/shared/work/action.yml", "/shared/act/workflow/SUMMARY.md"} {
		if err := firstEntry(path); err != io.EOF {
			t.Fatalf("missing optional %s: %v", path, err)
		}
	}
	for _, path := range []string{"/shared/work/other", "/tmp/action.yml"} {
		if err := firstEntry(path); err == nil || err == io.EOF {
			t.Fatalf("nonoptional %s mistaken for missing optional file", path)
		}
	}
	if err := env.Remove()(ctx); err != nil {
		t.Fatal(err)
	}
	if err := firstEntry("/shared/work/action.yml"); err == nil || err == io.EOF {
		t.Fatal("unknown environment mistaken for a missing optional file")
	}
}
