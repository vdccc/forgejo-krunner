package plugin

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	pb "code.forgejo.org/forgejo/runner/v13/act/plugin/proto/v1alpha"
	"github.com/vdccc/forgejo-krunner/internal/job"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/rest/fake"
)

type commandStream struct {
	grpc.ServerStream
	ctx      context.Context
	terminal *pb.ExecOutput
	sendErr  error
}

func (s *commandStream) Context() context.Context { return s.ctx }

func (s *commandStream) Send(output *pb.ExecOutput) error {
	s.terminal = output
	return s.sendErr
}

func commandLogs(t *testing.T) *bytes.Buffer {
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })
	var logs bytes.Buffer
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	return &logs
}

func checkCommand(t *testing.T, logs *bytes.Buffer, message, exit string) uint64 {
	t.Helper()
	lines := strings.Split(strings.TrimSuffix(logs.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected one start and one terminal event, got %d lines", len(lines))
	}
	_, start, _ := strings.Cut(lines[0], " ")
	_, end, _ := strings.Cut(lines[1], " ")
	var id uint64
	const prefix = `level=INFO msg="command started" pod=ci-test command_id=`
	if _, err := fmt.Sscanf(start, prefix+"%d", &id); err != nil || id == 0 || start != fmt.Sprint(prefix, id) {
		t.Fatal("missing or unexpected fields on command start")
	}
	want := fmt.Sprintf(`level=INFO msg=%q pod=ci-test command_id=%d duration_ms=275%s`, message, id, exit)
	if end != want {
		t.Fatal("incorrect terminal event, command identity, duration or unexpected fields")
	}
	logs.Reset()
	return id
}

func TestCommandTerminalEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := commandLogs(t)
		var previous uint64
		for _, tc := range []struct {
			result        job.ExecResult
			message, exit string
		}{
			{job.ExecResult{}, "command completed", " exit=0"},
			{job.ExecResult{ExitCode: 17}, "command completed", " exit=17"},
			{job.ExecResult{LaunchFailed: true}, "command launch failed", ""},
		} {
			out := &commandStream{ctx: t.Context()}
			s := beginSubmission(waiting(""), "exec")
			time.Sleep(275 * time.Millisecond)
			if err := new(backend).finishCommand(out, s, tc.result, nil); err != nil {
				t.Fatal("terminal delivery failed")
			}
			if tc.result.LaunchFailed {
				if out.terminal.GetExecFailed() == nil {
					t.Fatal("missing launch failure")
				}
			} else if complete := out.terminal.GetExecComplete(); complete == nil || complete.ExitCode != tc.result.ExitCode {
				t.Fatal("incorrect exit delivered")
			}
			id := checkCommand(t, logs, tc.message, tc.exit)
			if id <= previous {
				t.Fatal("command IDs must increase")
			}
			previous = id
		}
	})
}

func TestCommandDeliveryInterrupted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := commandLogs(t)
		for _, canceled := range []bool{false, true} {
			pod := waiting("")
			pods := &startupPods{states: []*v1.Pod{pod}}
			b := backend{opts: testOptions(), pods: pods}
			ctx, cancel := context.WithCancel(t.Context())
			out := &commandStream{ctx: ctx, sendErr: errors.New("private delivery detail")}
			s := beginSubmission(pod, "exec")
			time.Sleep(275 * time.Millisecond)
			if canceled {
				cancel()
			}
			err := b.finishCommand(out, s, job.ExecResult{}, nil)
			cancel()
			if canceled && (!errors.Is(err, context.Canceled) || out.terminal != nil) {
				t.Fatal("canceled command attempted delivery or lost cancellation")
			}
			if !canceled && (status.Code(err) != codes.Unavailable || out.terminal == nil) {
				t.Fatal("lost terminal delivery error")
			}
			if !pods.deleted {
				t.Fatal("interrupted command left pod running")
			}
			checkCommand(t, logs, "command interrupted", "")
		}
	})
}

type failedUpgrade struct{ logs *bytes.Buffer }

func (f failedUpgrade) RoundTrip(*http.Request) (*http.Response, error) {
	if strings.Contains(f.logs.String(), `msg="command started"`) {
		time.Sleep(275 * time.Millisecond)
	}
	return nil, errors.New("private transport detail")
}

func TestCommandSubmissionBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := commandLogs(t)
		pod := waiting("")
		pods := &startupPods{states: []*v1.Pod{pod}}
		client := &fake.RESTClient{GroupVersion: v1.SchemeGroupVersion, NegotiatedSerializer: scheme.Codecs.WithoutConversion()}
		cfg := &rest.Config{WrapTransport: func(http.RoundTripper) http.RoundTripper { return failedUpgrade{logs} }}
		b := backend{opts: testOptions(), pods: pods, rest: client, config: cfg}
		out := &commandStream{ctx: t.Context()}
		req := &pb.ExecRequest{EnvironmentId: pod.Name, Workdir: "/private", Command: []string{"private-command"}, Env: map[string]string{"TOKEN": "private-value"}}
		if status.Code(b.Exec(req, out)) != codes.InvalidArgument {
			t.Fatal("accepted invalid path")
		}
		req.Workdir = job.Root
		b.opts.Owner.RunnerUID = "sibling"
		if status.Code(b.Exec(req, out)) != codes.NotFound {
			t.Fatal("accepted sibling pod")
		}
		b.opts = testOptions()
		cfg.CAData = []byte("invalid certificate")
		if status.Code(b.Exec(req, out)) != codes.Internal {
			t.Fatal("expected transport setup failure")
		}
		cfg.CAData = nil
		for _, op := range []string{"pack", "unpack"} {
			beginSubmission(pod, op)
		}
		if logs.Len() != 0 || pods.deleted {
			t.Fatal("rejection or file operation triggered command handling")
		}

		if status.Code(b.Exec(req, out)) != codes.Unavailable || !pods.deleted || out.terminal != nil {
			t.Fatal("failed upgrade did not interrupt and discard the job")
		}
		checkCommand(t, logs, "command interrupted", "")
	})
}
