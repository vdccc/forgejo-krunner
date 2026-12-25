package integration

import (
	"context"
	"io"
	"net"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"code.forgejo.org/forgejo/runner/v13/act/model"
	"code.forgejo.org/forgejo/runner/v13/act/runner"
	"github.com/sirupsen/logrus"
	"github.com/vdccc/forgejo-krunner/internal/plugin"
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
          echo seed-ready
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
			BuildkitHost: "tcp://buildkit.krunner.svc:1234", BuilderID: "default-0", BuildkitSecret: "ci-tls",
		})
	})
	t.Run("builder binding", func(t *testing.T) {
		exercise(t, helper, workflow, false, plugin.Options{
			BuildkitHost: "tcp://buildkit-default-1.krunner.svc:1234", BuilderID: "default-1",
			BuildkitSecret: "ci-tls", RunnerID: "runner-test",
		})
	})
	t.Run("cancel silent command", func(t *testing.T) { exercise(t, helper, cancelWorkflow, true, plugin.Options{}) })
}

func startPlugin(t *testing.T, kube *cluster, opts plugin.Options) string {
	t.Helper()
	opts.Namespace = "jobs"
	opts.Image = "test-image"
	kube.clientSecret = opts.BuildkitSecret
	kube.expectedBuilder = opts.BuilderID
	kube.expectedRunner = opts.RunnerID
	kube.expectedHost = opts.BuildkitHost
	api := httptest.NewServer(kube)
	t.Cleanup(api.Close)
	config := &rest.Config{Host: api.URL, QPS: -1}
	config.ContentType = "application/json"
	s, err := plugin.New(t.Context(), config, opts)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", filepath.Join(t.TempDir(), "ci.sock"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Stop)
	go func() { _ = s.Serve(listener) }()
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
	run, job := planFor(t, startPlugin(t, kube, opts), text)
	deadline, stop := context.WithTimeout(t.Context(), 15*time.Second)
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
		for _, want := range []string{"seed-ready", "shared-ok", "expected-failure"} {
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
