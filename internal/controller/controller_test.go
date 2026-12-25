package controller

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/logging"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
)

const (
	testNamespace      = "krunner"
	testForgejoScope   = "repo:root/test"
	testRunnersPath    = "/api/v1/repos/root/test/actions/runners"
	testJobNamespace   = "krunner-jobs-ubuntu"
	testRunnerPoolName = "ubuntu"
	testRunnerLabel    = "ubuntu-latest"
)

func testImage(name string) string {
	return "registry.example/owner/" + name + "@sha256:" + strings.Repeat("a", 64)
}

type fakeForgejoServer struct {
	mu sync.Mutex

	server *httptest.Server
	jobs   []Job

	runners                  []Runner
	nextID                   int64
	registrations            []string
	registrationDescriptions []string
	deletedIDs               []int64
	rejectedEphemeral        int
}

func newFakeForgejoServer(t *testing.T, jobs []Job, runners []Runner) *fakeForgejoServer {
	t.Helper()
	f := &fakeForgejoServer{
		jobs:    append([]Job(nil), jobs...),
		runners: append([]Runner(nil), runners...),
		nextID:  1000,
	}
	f.server = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.server.Close)
	return f
}

func writeJSONResponse(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func (f *fakeForgejoServer) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	path := r.URL.Path
	switch {
	case r.Method == http.MethodGet && path == testRunnersPath+"/jobs":
		writeJSONResponse(w, http.StatusOK, f.jobs)

	case r.Method == http.MethodPost && path == testRunnersPath:
		var body struct {
			Name        string `json:"name"`
			Ephemeral   bool   `json:"ephemeral"`
			Description string `json:"description"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if !body.Ephemeral {
			f.rejectedEphemeral++
			http.Error(w, "ephemeral must be true", http.StatusBadRequest)
			return
		}
		f.nextID++
		reg := Registration{
			ID:    f.nextID,
			UUID:  fmt.Sprintf("uuid-%d", f.nextID),
			Token: fmt.Sprintf("token-%d", f.nextID),
		}
		f.registrations = append(f.registrations, body.Name)
		f.registrationDescriptions = append(f.registrationDescriptions, body.Description)
		f.runners = append(f.runners, Runner{
			ID:          reg.ID,
			Name:        body.Name,
			UUID:        reg.UUID,
			Token:       reg.Token,
			Ephemeral:   true,
			Description: body.Description,
		})
		writeJSONResponse(w, http.StatusCreated, reg)

	case r.Method == http.MethodDelete && strings.HasPrefix(path, testRunnersPath+"/"):
		raw := strings.TrimPrefix(path, testRunnersPath+"/")
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			http.Error(w, "invalid runner id", http.StatusBadRequest)
			return
		}
		f.deletedIDs = append(f.deletedIDs, id)
		found := false
		kept := make([]Runner, 0, len(f.runners))
		for _, runner := range f.runners {
			if runner.ID == id {
				found = true
				continue
			}
			kept = append(kept, runner)
		}
		f.runners = kept
		if !found {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)

	case r.Method == http.MethodGet && path == testRunnersPath:
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		if page <= 1 {
			writeJSONResponse(w, http.StatusOK, f.runners)
		} else {
			writeJSONResponse(w, http.StatusOK, []Runner{})
		}

	default:
		http.Error(w, "unexpected request "+r.Method+" "+path, http.StatusNotFound)
	}
}

func (f *fakeForgejoServer) registrationCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.registrations)
}

func (f *fakeForgejoServer) registrationNames() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.registrations...)
}

func (f *fakeForgejoServer) descriptionSnapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.registrationDescriptions...)
}

func (f *fakeForgejoServer) deletedIDsSnapshot() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.deletedIDs...)
}

func (f *fakeForgejoServer) rejectedEphemeralCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.rejectedEphemeral
}

func (f *fakeForgejoServer) runnerNames() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.runners))
	for _, runner := range f.runners {
		out = append(out, runner.Name)
	}
	return out
}

type controllerFixture struct {
	t       *testing.T
	client  *k8sfake.Clientset
	dyn     *dynfake.FakeDynamicClient
	forgejo *fakeForgejoServer
	ctrl    *Controller
	config  Config
}

func newControllerFixture(t *testing.T, k8sObjects, crObjects []runtime.Object, jobs []Job, runners []Runner) *controllerFixture {
	t.Helper()
	client := k8sfake.NewSimpleClientset(k8sObjects...)
	scheme := runtime.NewScheme()
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		runnerPoolGVR:   "RunnerPoolList",
		buildkitPoolGVR: "BuildKitPoolList",
	}, crObjects...)
	fg := newFakeForgejoServer(t, jobs, runners)
	cfg := Config{
		Namespace:     testNamespace,
		ForgejoURL:    fg.server.URL,
		PluginImage:   testImage("plugin"),
		RunnerImage:   testImage("runner"),
		BuildKitImage: testImage("buildkit"),
	}
	forgejo, err := NewForgejo(cfg.ForgejoURL, testForgejoScope, "test-token")
	if err != nil {
		t.Fatalf("create Forgejo client: %v", err)
	}
	return &controllerFixture{
		t:       t,
		client:  client,
		dyn:     dyn,
		forgejo: fg,
		ctrl:    New(client, dyn, forgejo, cfg),
		config:  cfg,
	}
}

func (f *controllerFixture) reconcile() {
	f.t.Helper()
	if err := f.ctrl.ReconcileOnce(context.Background()); err != nil {
		f.t.Fatalf("ReconcileOnce returned error: %v", err)
	}
}

func (f *controllerFixture) runnerPool(name string) *RunnerPool {
	f.t.Helper()
	u, err := f.dyn.Resource(runnerPoolGVR).Namespace(testNamespace).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		f.t.Fatalf("get RunnerPool %s: %v", name, err)
	}
	p, err := RunnerPoolFromUnstructured(u)
	if err != nil {
		f.t.Fatalf("convert RunnerPool %s: %v", name, err)
	}
	return p
}

func (f *controllerFixture) buildkitPool(name string) *BuildKitPool {
	f.t.Helper()
	u, err := f.dyn.Resource(buildkitPoolGVR).Namespace(testNamespace).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		f.t.Fatalf("get BuildKitPool %s: %v", name, err)
	}
	p, err := BuildKitPoolFromUnstructured(u)
	if err != nil {
		f.t.Fatalf("convert BuildKitPool %s: %v", name, err)
	}
	return p
}

func (f *controllerFixture) runnerPods() []v1.Pod {
	f.t.Helper()
	list, err := f.client.CoreV1().Pods(testNamespace).List(context.Background(), metav1.ListOptions{
		LabelSelector: runnerSelector(RoleRunner),
	})
	if err != nil {
		f.t.Fatalf("list runner Pods: %v", err)
	}
	return list.Items
}

func testRunnerPoolCR(t *testing.T, name, label, image string, maxConcurrent int32, buildkitPool string) *unstructured.Unstructured {
	t.Helper()
	p := &RunnerPool{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, Generation: 1},
		Spec: RunnerPoolSpec{
			Label:         label,
			Image:         image,
			MaxConcurrent: maxConcurrent,
			BuildKitPool:  buildkitPool,
		},
	}
	u, err := RunnerPoolToUnstructured(p)
	if err != nil {
		t.Fatalf("convert RunnerPool %s: %v", name, err)
	}
	return u
}

func testBuildKitPoolCR(t *testing.T, name string, shards, slotsPerShard int32, storageSize string) *unstructured.Unstructured {
	t.Helper()
	p := &BuildKitPool{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, Generation: 1},
		Spec: BuildKitPoolSpec{
			Shards:        shards,
			SlotsPerShard: slotsPerShard,
			StorageSize:   storageSize,
		},
	}
	u, err := BuildKitPoolToUnstructured(p)
	if err != nil {
		t.Fatalf("convert BuildKitPool %s: %v", name, err)
	}
	return u
}

func testBuilderPod(name, buildkitPool string, shard int32) *v1.Pod {
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testNamespace,
			Labels: map[string]string{
				OwnerLabel:        OwnerValue,
				RoleLabel:         RoleBuildKit,
				BuildKitPoolLabel: buildkitPool,
				ShardLabel:        strconv.FormatInt(int64(shard), 10),
			},
		},
		Status: v1.PodStatus{
			Phase: v1.PodRunning,
			Conditions: []v1.PodCondition{{
				Type:   v1.PodReady,
				Status: v1.ConditionTrue,
			}},
		},
	}
}

func testSeededRunnerPod(name, pool string, jobID, attempt, registrationID int64, phase v1.PodPhase, uid types.UID) *v1.Pod {
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testNamespace,
			Labels: map[string]string{
				OwnerLabel: OwnerValue,
				RoleLabel:  RoleRunner,
				PoolLabel:  pool,
			},
			Annotations: map[string]string{
				JobIDAnnotation:          strconv.FormatInt(jobID, 10),
				JobAttemptAnnotation:     strconv.FormatInt(attempt, 10),
				RegistrationIDAnnotation: strconv.FormatInt(registrationID, 10),
			},
			UID: uid,
		},
		Status: v1.PodStatus{Phase: phase},
	}
}

func testSeededTokenSecret(name, pool string, registrationID, jobID, attempt int64) *v1.Secret {
	return &v1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testNamespace,
			Labels: map[string]string{
				OwnerLabel: OwnerValue,
				RoleLabel:  RoleRunner,
				PoolLabel:  pool,
			},
			Annotations: map[string]string{
				RegistrationIDAnnotation: strconv.FormatInt(registrationID, 10),
				JobIDAnnotation:          strconv.FormatInt(jobID, 10),
				JobAttemptAnnotation:     strconv.FormatInt(attempt, 10),
			},
		},
		Data: map[string][]byte{KeyToken: []byte("token-" + name)},
	}
}

func testSeededJobPod(name, runner string, phase v1.PodPhase, uid types.UID, created metav1.Time) *v1.Pod {
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testJobNamespace,
			Labels: map[string]string{
				OwnerLabel:  OwnerValue,
				RoleLabel:   RoleJob,
				RunnerLabel: runner,
			},
			UID:               uid,
			CreationTimestamp: created,
		},
		Status: v1.PodStatus{Phase: phase},
	}
}

func requireLabels(t *testing.T, what string, got, want map[string]string) {
	t.Helper()
	for key, value := range want {
		if got[key] != value {
			t.Fatalf("%s: label %s = %q, want %q", what, key, got[key], value)
		}
	}
}

func requireReadyCondition(t *testing.T, conditions []metav1.Condition, wantStatus metav1.ConditionStatus, wantReason string) metav1.Condition {
	t.Helper()
	for _, cond := range conditions {
		if cond.Type != ConditionReady {
			continue
		}
		if cond.Status != wantStatus {
			t.Fatalf("Ready condition status = %s, want %s (reason=%s message=%q)", cond.Status, wantStatus, cond.Reason, cond.Message)
		}
		if cond.Reason != wantReason {
			t.Fatalf("Ready condition reason = %s, want %s (message=%q)", cond.Reason, wantReason, cond.Message)
		}
		return cond
	}
	t.Fatalf("no Ready condition found in %+v", conditions)
	return metav1.Condition{}
}

func findCondition(t *testing.T, conditions []metav1.Condition, condType string) metav1.Condition {
	t.Helper()
	for _, cond := range conditions {
		if cond.Type == condType {
			return cond
		}
	}
	t.Fatalf("no %s condition found in %+v", condType, conditions)
	return metav1.Condition{}
}

func requireNotFound(t *testing.T, what string, err error) {
	t.Helper()
	if !apierrors.IsNotFound(err) {
		t.Fatalf("%s: expected NotFound, got %v", what, err)
	}
}

func requireArgPair(t *testing.T, what string, args []string, flag, want string) {
	t.Helper()
	for i := 0; i+1 < len(args); i++ {
		if args[i] == flag {
			if args[i+1] != want {
				t.Fatalf("%s: argument %s = %q, want %q (args=%v)", what, flag, args[i+1], want, args)
			}
			return
		}
	}
	t.Fatalf("%s: missing argument %s (args=%v)", what, flag, args)
}

func requireArgToken(t *testing.T, what string, args []string, want string) {
	t.Helper()
	for _, arg := range args {
		if arg == want {
			return
		}
	}
	t.Fatalf("%s: missing argument %q (args=%v)", what, want, args)
}

func requireMountPath(t *testing.T, what string, mounts []v1.VolumeMount, path string, wantReadOnly bool) {
	t.Helper()
	for _, mount := range mounts {
		if mount.MountPath != path {
			continue
		}
		if mount.ReadOnly != wantReadOnly {
			t.Fatalf("%s: mount %s readOnly = %v, want %v", what, path, mount.ReadOnly, wantReadOnly)
		}
		return
	}
	t.Fatalf("%s: missing mount %s (mounts=%+v)", what, path, mounts)
}

func findPodVolume(pod *v1.Pod, name string) (v1.Volume, bool) {
	for _, vol := range pod.Spec.Volumes {
		if vol.Name == name {
			return vol, true
		}
	}
	return v1.Volume{}, false
}

func stringSetEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	counts := make(map[string]int, len(a))
	for _, value := range a {
		counts[value]++
	}
	for _, value := range b {
		counts[value]--
		if counts[value] < 0 {
			return false
		}
	}
	return true
}

func stringSliceEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func requireSecretKeys(t *testing.T, secret *v1.Secret, keys ...string) {
	t.Helper()
	for _, key := range keys {
		if len(secret.Data[key]) == 0 {
			t.Fatalf("Secret %s/%s: key %s is missing or empty", secret.Namespace, secret.Name, key)
		}
	}
}

func parsePEMCertificate(t *testing.T, pemBytes []byte) *x509.Certificate {
	t.Helper()
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		t.Fatalf("no PEM certificate block found")
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	return cert
}

func certHasExtKeyUsage(cert *x509.Certificate, want x509.ExtKeyUsage) bool {
	for _, usage := range cert.ExtKeyUsage {
		if usage == want {
			return true
		}
	}
	return false
}

func isLowerHex64(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, r := range value {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

func TestReconcileDispatchAndBuilderSelection(t *testing.T) {
	ctx := context.Background()
	jobImage := testImage("job")

	f := newControllerFixture(t,
		[]runtime.Object{
			testBuilderPod("buildkit-default-0-x", "default", 0),
			testBuilderPod("buildkit-default-1-x", "default", 1),
		},
		[]runtime.Object{
			testBuildKitPoolCR(t, "default", 2, 1, "16Gi"),
			testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, jobImage, 2, "default"),
		},
		[]Job{
			{ID: 1, Attempt: 1, Handle: "h1", RepoID: 2, RunsOn: []string{testRunnerLabel}, Status: "waiting"},
			{ID: 2, Attempt: 1, Handle: "h2", RepoID: 2, RunsOn: []string{testRunnerLabel}, Status: "waiting"},
			{ID: 3, Attempt: 1, Handle: "h3", RepoID: 2, RunsOn: []string{testRunnerLabel}, Status: "waiting"},
		},
		nil,
	)
	f.reconcile()

	ns, err := f.client.CoreV1().Namespaces().Get(ctx, testJobNamespace, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get job namespace: %v", err)
	}
	requireLabels(t, "namespace "+testJobNamespace, ns.Labels, map[string]string{
		OwnerLabel:                           OwnerValue,
		PoolLabel:                            testRunnerPoolName,
		BuildKitPoolLabel:                    "default",
		"pod-security.kubernetes.io/enforce": "restricted",
	})

	jobSA, err := f.client.CoreV1().ServiceAccounts(testJobNamespace).Get(ctx, JobServiceAccount, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get job ServiceAccount: %v", err)
	}
	if jobSA.AutomountServiceAccountToken == nil || *jobSA.AutomountServiceAccountToken {
		t.Fatalf("job ServiceAccount automountServiceAccountToken = %v, want false", jobSA.AutomountServiceAccountToken)
	}

	if _, err := f.client.CoreV1().ServiceAccounts(testNamespace).Get(ctx, "krunner-runner-ubuntu", metav1.GetOptions{}); err != nil {
		t.Fatalf("get runner ServiceAccount: %v", err)
	}

	quota, err := f.client.CoreV1().ResourceQuotas(testJobNamespace).Get(ctx, JobQuotaName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get ResourceQuota: %v", err)
	}
	for name, want := range map[v1.ResourceName]string{
		v1.ResourceName("count/pods"): "2",
		v1.ResourceCPU:                "2",
		v1.ResourceMemory:             "2Gi",
		v1.ResourceEphemeralStorage:   "4Gi",
	} {
		got, ok := quota.Spec.Hard[name]
		if !ok {
			t.Fatalf("ResourceQuota hard %s missing (hard=%v)", name, quota.Spec.Hard)
		}
		if got.Cmp(resource.MustParse(want)) != 0 {
			t.Fatalf("ResourceQuota hard %s = %s, want %s", name, got.String(), want)
		}
	}

	role, err := f.client.RbacV1().Roles(testJobNamespace).Get(ctx, "krunner-runner-ubuntu", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get Role: %v", err)
	}
	podsRule, execRule := false, false
	for _, rule := range role.Rules {
		if len(rule.APIGroups) != 1 || rule.APIGroups[0] != "" || len(rule.Resources) != 1 {
			continue
		}
		switch rule.Resources[0] {
		case "pods":
			if stringSetEqual(rule.Verbs, []string{"create", "get", "list", "delete"}) {
				podsRule = true
			}
		case "pods/exec":
			if stringSetEqual(rule.Verbs, []string{"create"}) {
				execRule = true
			}
		}
	}
	if !podsRule || !execRule {
		t.Fatalf("Role rules = %+v, want pods create/get/list/delete and pods/exec create", role.Rules)
	}

	binding, err := f.client.RbacV1().RoleBindings(testJobNamespace).Get(ctx, "krunner-runner-ubuntu", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get RoleBinding: %v", err)
	}
	if binding.RoleRef.Kind != "Role" || binding.RoleRef.Name != "krunner-runner-ubuntu" {
		t.Fatalf("RoleBinding roleRef = %+v, want Role krunner-runner-ubuntu", binding.RoleRef)
	}
	subjectFound := false
	for _, subject := range binding.Subjects {
		if subject.Kind == "ServiceAccount" && subject.Name == "krunner-runner-ubuntu" && subject.Namespace == testNamespace {
			subjectFound = true
		}
	}
	if !subjectFound {
		t.Fatalf("RoleBinding subjects = %+v, want ServiceAccount krunner-runner-ubuntu in %s", binding.Subjects, testNamespace)
	}

	for _, name := range []string{JobNetworkPolicyName, "builder-default-0", "builder-default-1"} {
		if _, err := f.client.NetworkingV1().NetworkPolicies(testJobNamespace).Get(ctx, name, metav1.GetOptions{}); err != nil {
			t.Fatalf("get NetworkPolicy %s/%s: %v", testJobNamespace, name, err)
		}
	}

	clientSecret, err := f.client.CoreV1().Secrets(testJobNamespace).Get(ctx, BuildKitClientSecret, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get buildkit-client Secret: %v", err)
	}
	requireSecretKeys(t, clientSecret, KeyCA, KeyCert, KeyKey)

	pods := f.runnerPods()
	if len(pods) != 2 {
		t.Fatalf("got %d runner Pods, want 2", len(pods))
	}
	seenShards := make(map[string]bool, 2)
	seenJobs := make(map[string]bool, 2)
	for i := range pods {
		pod := &pods[i]
		requireLabels(t, "runner Pod "+pod.Name, pod.Labels, map[string]string{
			OwnerLabel: OwnerValue,
			RoleLabel:  RoleRunner,
			PoolLabel:  testRunnerPoolName,
		})

		jobID := pod.Annotations[JobIDAnnotation]
		attempt := pod.Annotations[JobAttemptAnnotation]
		handle := pod.Annotations[JobHandleAnnotation]
		registrationID := pod.Annotations[RegistrationIDAnnotation]
		repoID := pod.Annotations[RepoIDAnnotation]
		shard := pod.Annotations[BuildKitShardAnnotation]
		if jobID != "1" && jobID != "2" {
			t.Fatalf("runner Pod %s has job-id %q, want 1 or 2", pod.Name, jobID)
		}
		if attempt != "1" {
			t.Fatalf("runner Pod %s has job-attempt %q, want 1", pod.Name, attempt)
		}
		if handle != "h"+jobID {
			t.Fatalf("runner Pod %s has job-handle %q, want %q", pod.Name, handle, "h"+jobID)
		}
		if repoID != "2" {
			t.Fatalf("runner Pod %s has repo-id %q, want 2", pod.Name, repoID)
		}
		if !strings.HasPrefix(shard, "default/") {
			t.Fatalf("runner Pod %s has buildkit-shard %q, want default/<index>", pod.Name, shard)
		}
		shardIndex := strings.TrimPrefix(shard, "default/")
		if shardIndex != "0" && shardIndex != "1" {
			t.Fatalf("runner Pod %s has buildkit-shard %q, want default/0 or default/1", pod.Name, shard)
		}
		builderID := "default-" + shardIndex
		if seenShards[builderID] {
			t.Fatalf("runner Pod %s duplicates buildkit shard %s", pod.Name, builderID)
		}
		seenShards[builderID] = true
		seenJobs[jobID] = true
		if registrationID == "" {
			t.Fatalf("runner Pod %s is missing registration-id annotation", pod.Name)
		}

		if pod.Spec.ServiceAccountName != "krunner-runner-ubuntu" {
			t.Fatalf("runner Pod %s serviceAccountName = %q", pod.Name, pod.Spec.ServiceAccountName)
		}
		if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
			t.Fatalf("runner Pod %s automountServiceAccountToken = %v, want false", pod.Name, pod.Spec.AutomountServiceAccountToken)
		}
		if pod.Spec.RestartPolicy != v1.RestartPolicyNever {
			t.Fatalf("runner Pod %s restartPolicy = %s, want Never", pod.Name, pod.Spec.RestartPolicy)
		}
		if pod.Spec.TerminationGracePeriodSeconds == nil || *pod.Spec.TerminationGracePeriodSeconds != 2 {
			t.Fatalf("runner Pod %s terminationGracePeriodSeconds = %v, want 2", pod.Name, pod.Spec.TerminationGracePeriodSeconds)
		}
		if pod.Spec.ActiveDeadlineSeconds == nil || *pod.Spec.ActiveDeadlineSeconds != 2760 {
			t.Fatalf("runner Pod %s activeDeadlineSeconds = %v, want 2760", pod.Name, pod.Spec.ActiveDeadlineSeconds)
		}
		security := pod.Spec.SecurityContext
		if security == nil ||
			security.RunAsNonRoot == nil || !*security.RunAsNonRoot ||
			security.RunAsUser == nil || *security.RunAsUser != 1000 ||
			security.RunAsGroup == nil || *security.RunAsGroup != 1000 ||
			security.FSGroup == nil || *security.FSGroup != 1000 ||
			security.SeccompProfile == nil || security.SeccompProfile.Type != v1.SeccompProfileTypeRuntimeDefault {
			t.Fatalf("runner Pod %s securityContext = %+v, want non-root 1000/1000/fsGroup 1000 and RuntimeDefault seccomp", pod.Name, security)
		}

		if len(pod.Spec.InitContainers) != 1 {
			t.Fatalf("runner Pod %s has %d init containers, want 1", pod.Name, len(pod.Spec.InitContainers))
		}
		plugin := pod.Spec.InitContainers[0]
		if plugin.Name != "plugin" {
			t.Fatalf("runner Pod %s init container name = %q, want plugin", pod.Name, plugin.Name)
		}
		if plugin.RestartPolicy == nil || *plugin.RestartPolicy != v1.ContainerRestartPolicyAlways {
			t.Fatalf("runner Pod %s plugin restartPolicy = %v, want Always", pod.Name, plugin.RestartPolicy)
		}
		if plugin.Image != f.config.PluginImage {
			t.Fatalf("runner Pod %s plugin image = %q, want %q", pod.Name, plugin.Image, f.config.PluginImage)
		}
		requireArgPair(t, "plugin "+pod.Name, plugin.Args, "--namespace", testJobNamespace)
		requireArgPair(t, "plugin "+pod.Name, plugin.Args, "--image", jobImage)
		requireArgPair(t, "plugin "+pod.Name, plugin.Args, "--buildkit-host",
			fmt.Sprintf("tcp://buildkit-default-%s.%s.svc:1234", shardIndex, testNamespace))
		requireArgPair(t, "plugin "+pod.Name, plugin.Args, "--buildkit-client-secret", BuildKitClientSecret)
		requireArgPair(t, "plugin "+pod.Name, plugin.Args, "--builder-id", "default-"+shardIndex)

		runnerIDEnvFound := false
		for _, env := range plugin.Env {
			if env.Name != "KRUNNER_RUNNER_ID" {
				continue
			}
			runnerIDEnvFound = true
			if env.ValueFrom == nil || env.ValueFrom.FieldRef == nil || env.ValueFrom.FieldRef.FieldPath != "metadata.name" {
				t.Fatalf("runner Pod %s KRUNNER_RUNNER_ID env = %+v, want fieldRef metadata.name", pod.Name, env)
			}
		}
		if !runnerIDEnvFound {
			t.Fatalf("runner Pod %s is missing KRUNNER_RUNNER_ID env", pod.Name)
		}
		requireMountPath(t, "plugin "+pod.Name, plugin.VolumeMounts, "/run/krunner", false)
		requireMountPath(t, "plugin "+pod.Name, plugin.VolumeMounts, "/var/run/secrets/kubernetes.io/serviceaccount", true)

		if len(pod.Spec.Containers) != 1 {
			t.Fatalf("runner Pod %s has %d containers, want 1", pod.Name, len(pod.Spec.Containers))
		}
		runner := pod.Spec.Containers[0]
		if runner.Name != "runner" {
			t.Fatalf("runner Pod %s container name = %q, want runner", pod.Name, runner.Name)
		}
		if runner.Image != f.config.RunnerImage {
			t.Fatalf("runner Pod %s runner image = %q, want %q", pod.Name, runner.Image, f.config.RunnerImage)
		}
		if len(runner.Command) != 2 || runner.Command[0] != "/bin/sh" || runner.Command[1] != "-ec" {
			t.Fatalf("runner Pod %s runner command = %v, want [/bin/sh -ec]", pod.Name, runner.Command)
		}
		if len(runner.Args) != 6 {
			t.Fatalf("runner Pod %s runner args length = %d, want 6 (args=%v)", pod.Name, len(runner.Args), runner.Args)
		}
		if runner.Args[1] != "sh" {
			t.Fatalf("runner Pod %s runner args[1] = %q, want sh", pod.Name, runner.Args[1])
		}
		if runner.Args[2] != f.forgejo.server.URL {
			t.Fatalf("runner Pod %s runner args[2] = %q, want %q", pod.Name, runner.Args[2], f.forgejo.server.URL)
		}
		if wantUUID := "uuid-" + registrationID; runner.Args[3] != wantUUID {
			t.Fatalf("runner Pod %s runner args[3] = %q, want %q", pod.Name, runner.Args[3], wantUUID)
		}
		if runner.Args[4] != "ubuntu-latest:k8s://ubuntu" {
			t.Fatalf("runner Pod %s runner args[4] = %q, want ubuntu-latest:k8s://ubuntu", pod.Name, runner.Args[4])
		}
		if runner.Args[5] != handle {
			t.Fatalf("runner Pod %s runner args[5] = %q, want job handle %q", pod.Name, runner.Args[5], handle)
		}
		wantScript := `one-job --url "$1" --uuid "$2" --token-url file:///etc/runner/token --label "$3" --wait --handle "$4"`
		if !strings.Contains(runner.Args[0], wantScript) {
			t.Fatalf("runner Pod %s runner script = %q, want substring %q", pod.Name, runner.Args[0], wantScript)
		}
		requireMountPath(t, "runner "+pod.Name, runner.VolumeMounts, "/run/krunner", false)
		requireMountPath(t, "runner "+pod.Name, runner.VolumeMounts, "/etc/runner", true)

		socketVol, ok := findPodVolume(pod, "socket")
		if !ok || socketVol.VolumeSource.EmptyDir == nil {
			t.Fatalf("runner Pod %s socket volume = %+v, want emptyDir", pod.Name, socketVol)
		}
		configVol, ok := findPodVolume(pod, "config")
		if !ok || configVol.VolumeSource.Projected == nil {
			t.Fatalf("runner Pod %s config volume = %+v, want projected", pod.Name, configVol)
		}
		configMapSource, tokenSource := false, false
		for _, source := range configVol.VolumeSource.Projected.Sources {
			if source.ConfigMap != nil && source.ConfigMap.Name == RunnerConfigMap &&
				len(source.ConfigMap.Items) == 1 &&
				source.ConfigMap.Items[0].Key == KeyConfig && source.ConfigMap.Items[0].Path == KeyConfig {
				configMapSource = true
			}
			if source.Secret != nil && source.Secret.Name == pod.Name &&
				len(source.Secret.Items) == 1 &&
				source.Secret.Items[0].Key == KeyToken && source.Secret.Items[0].Path == KeyToken {
				tokenSource = true
			}
		}
		if !configMapSource || !tokenSource {
			t.Fatalf("runner Pod %s config volume sources = %+v, want runner-config and token Secret %s", pod.Name, configVol.VolumeSource.Projected.Sources, pod.Name)
		}

		apiVol, ok := findPodVolume(pod, "api")
		if !ok || apiVol.VolumeSource.Projected == nil {
			t.Fatalf("runner Pod %s api volume = %+v, want projected", pod.Name, apiVol)
		}
		saTokenSource, caSource := false, false
		for _, source := range apiVol.VolumeSource.Projected.Sources {
			if source.ServiceAccountToken != nil && source.ServiceAccountToken.Path == "token" &&
				source.ServiceAccountToken.ExpirationSeconds != nil && *source.ServiceAccountToken.ExpirationSeconds == 3600 {
				saTokenSource = true
			}
			if source.ConfigMap != nil && source.ConfigMap.Name == "kube-root-ca.crt" &&
				len(source.ConfigMap.Items) == 1 &&
				source.ConfigMap.Items[0].Key == "ca.crt" && source.ConfigMap.Items[0].Path == "ca.crt" {
				caSource = true
			}
		}
		if !saTokenSource || !caSource {
			t.Fatalf("runner Pod %s api volume sources = %+v, want serviceaccount token 3600 and kube-root-ca.crt", pod.Name, apiVol.VolumeSource.Projected.Sources)
		}

		tokenSecret, err := f.client.CoreV1().Secrets(testNamespace).Get(ctx, pod.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get token Secret %s: %v", pod.Name, err)
		}
		if len(tokenSecret.Data[KeyToken]) == 0 {
			t.Fatalf("token Secret %s has empty token", pod.Name)
		}
		requireLabels(t, "token Secret "+pod.Name, tokenSecret.Labels, map[string]string{
			OwnerLabel: OwnerValue,
			RoleLabel:  RoleRunner,
			PoolLabel:  testRunnerPoolName,
		})
		if tokenSecret.Annotations[RegistrationIDAnnotation] != registrationID ||
			tokenSecret.Annotations[JobIDAnnotation] != jobID ||
			tokenSecret.Annotations[JobAttemptAnnotation] != attempt {
			t.Fatalf("token Secret %s annotations = %v, want registration=%s job=%s attempt=%s", pod.Name, tokenSecret.Annotations, registrationID, jobID, attempt)
		}
	}
	if !seenShards["default-0"] || !seenShards["default-1"] {
		t.Fatalf("runner Pod builder shards = %v, want default-0 and default-1", seenShards)
	}
	if len(seenJobs) != 2 || !seenJobs["1"] || !seenJobs["2"] {
		t.Fatalf("runner Pod job IDs = %v, want 1 and 2", seenJobs)
	}

	names := f.forgejo.registrationNames()
	sort.Strings(names)
	if want := []string{"krunner-e-ubuntu-1-1", "krunner-e-ubuntu-2-1"}; !stringSliceEqual(names, want) {
		t.Fatalf("Forgejo registrations = %v, want %v", names, want)
	}
	descriptions := f.forgejo.descriptionSnapshot()
	sort.Strings(descriptions)
	if want := []string{"forgejo-krunner:krunner:ubuntu:1:1", "forgejo-krunner:krunner:ubuntu:2:1"}; !stringSliceEqual(descriptions, want) {
		t.Fatalf("Forgejo registration descriptions = %v, want %v", descriptions, want)
	}
	if f.forgejo.rejectedEphemeralCount() != 0 {
		t.Fatalf("fake Forgejo rejected %d non-ephemeral registrations", f.forgejo.rejectedEphemeralCount())
	}

	runnerPool := f.runnerPool(testRunnerPoolName)
	if runnerPool.Status.JobNamespace != testJobNamespace {
		t.Fatalf("RunnerPool jobNamespace = %q, want %q", runnerPool.Status.JobNamespace, testJobNamespace)
	}
	if runnerPool.Status.ActiveRunners != 2 {
		t.Fatalf("RunnerPool activeRunners = %d, want 2", runnerPool.Status.ActiveRunners)
	}
	if runnerPool.Status.WaitingJobs != 3 {
		t.Fatalf("RunnerPool waitingJobs = %d, want 3", runnerPool.Status.WaitingJobs)
	}
	requireReadyCondition(t, runnerPool.Status.Conditions, metav1.ConditionTrue, ReasonReconciled)

	buildkitPool := f.buildkitPool("default")
	if buildkitPool.Status.Shards != 2 || buildkitPool.Status.ReadyShards != 2 {
		t.Fatalf("BuildKitPool status shards=%d readyShards=%d, want 2/2", buildkitPool.Status.Shards, buildkitPool.Status.ReadyShards)
	}
	requireReadyCondition(t, buildkitPool.Status.Conditions, metav1.ConditionTrue, ReasonReconciled)

	f.reconcile()
	if got := f.forgejo.registrationCount(); got != 2 {
		t.Fatalf("after second reconcile: Forgejo registration count = %d, want 2", got)
	}
	if got := len(f.runnerPods()); got != 2 {
		t.Fatalf("after second reconcile: runner Pod count = %d, want 2", got)
	}
}

func TestReconcileCleanup(t *testing.T) {
	ctx := context.Background()

	f := newControllerFixture(t,
		[]runtime.Object{
			testSeededRunnerPod("runner-done", testRunnerPoolName, 10, 1, 11, v1.PodSucceeded, types.UID("uid-done")),
			testSeededRunnerPod("runner-canceled", testRunnerPoolName, 14, 1, 15, v1.PodRunning, types.UID("uid-canceled")),
			testSeededRunnerPod("runner-live", testRunnerPoolName, 12, 1, 13, v1.PodRunning, types.UID("uid-live")),
			testSeededTokenSecret("runner-done", testRunnerPoolName, 11, 10, 1),
			testSeededTokenSecret("runner-canceled", testRunnerPoolName, 15, 14, 1),
			testSeededTokenSecret("runner-live", testRunnerPoolName, 13, 12, 1),
			testSeededJobPod("ci-done", "runner-live", v1.PodSucceeded, types.UID("uid-j1"), metav1.Time{}),
			testSeededJobPod("ci-orphan", "runner-ghost", v1.PodRunning, types.UID("uid-j2"), metav1.Now()),
			testSeededJobPod("ci-live", "runner-live", v1.PodRunning, types.UID("uid-j3"), metav1.Now()),
		},
		[]runtime.Object{
			testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 2, ""),
		},
		[]Job{
			{ID: 12, Attempt: 1, Handle: "h12", RepoID: 1, RunsOn: []string{testRunnerLabel}, Status: "running"},
		},
		[]Runner{
			{ID: 11, Name: "krunner-e-ubuntu-10-1"},
			{ID: 13, Name: "krunner-e-ubuntu-12-1"},
			{ID: 15, Name: "krunner-e-ubuntu-14-1"},
			{ID: 99, Name: "krunner-e-ubuntu-99-1", Description: runnerRegistrationMarker(testNamespace, testRunnerPoolName, 99, 1)},
			{ID: 50, Name: "manual-runner"},
			{ID: 98, Name: "krunner-e-ubuntu-98-1", Description: "foreign"},
		},
	)
	f.reconcile()

	for _, name := range []string{"runner-done", "runner-canceled"} {
		_, err := f.client.CoreV1().Pods(testNamespace).Get(ctx, name, metav1.GetOptions{})
		requireNotFound(t, "runner Pod "+name, err)
		_, err = f.client.CoreV1().Secrets(testNamespace).Get(ctx, name, metav1.GetOptions{})
		requireNotFound(t, "token Secret "+name, err)
	}
	if _, err := f.client.CoreV1().Pods(testNamespace).Get(ctx, "runner-live", metav1.GetOptions{}); err != nil {
		t.Fatalf("runner-live Pod should remain: %v", err)
	}
	if _, err := f.client.CoreV1().Secrets(testNamespace).Get(ctx, "runner-live", metav1.GetOptions{}); err != nil {
		t.Fatalf("runner-live Secret should remain: %v", err)
	}

	for _, name := range []string{"ci-done", "ci-orphan"} {
		_, err := f.client.CoreV1().Pods(testJobNamespace).Get(ctx, name, metav1.GetOptions{})
		requireNotFound(t, "job Pod "+name, err)
	}
	if _, err := f.client.CoreV1().Pods(testJobNamespace).Get(ctx, "ci-live", metav1.GetOptions{}); err != nil {
		t.Fatalf("ci-live job Pod should remain: %v", err)
	}

	deletedIDs := f.forgejo.deletedIDsSnapshot()
	deleted := make(map[int64]bool, len(deletedIDs))
	for _, id := range deletedIDs {
		deleted[id] = true
	}
	for _, id := range []int64{11, 15, 99} {
		if !deleted[id] {
			t.Fatalf("expected Forgejo registration %d to be deleted; deleted=%v", id, deletedIDs)
		}
	}
	for _, id := range []int64{13, 50, 98} {
		if deleted[id] {
			t.Fatalf("Forgejo registration %d must not be deleted; deleted=%v", id, deletedIDs)
		}
	}
	names := f.forgejo.runnerNames()
	if !containsString(names, "manual-runner") {
		t.Fatalf("manual-runner missing from fake Forgejo runners: %v", names)
	}
	if !containsString(names, "krunner-e-ubuntu-98-1") {
		t.Fatalf("foreign registration krunner-e-ubuntu-98-1 missing from fake Forgejo runners: %v", names)
	}
	if !containsString(names, "krunner-e-ubuntu-12-1") {
		t.Fatalf("live registration krunner-e-ubuntu-12-1 missing from fake Forgejo runners: %v", names)
	}

	runnerPool := f.runnerPool(testRunnerPoolName)
	if runnerPool.Status.ActiveRunners != 1 {
		t.Fatalf("RunnerPool activeRunners = %d, want 1", runnerPool.Status.ActiveRunners)
	}
	if runnerPool.Status.WaitingJobs != 0 {
		t.Fatalf("RunnerPool waitingJobs = %d, want 0", runnerPool.Status.WaitingJobs)
	}
}

func TestRunnerDiagnostics(t *testing.T) {
	cases := []struct {
		name        string
		mutate      func(*v1.Pod)
		wantStatus  metav1.ConditionStatus
		wantReason  string
		wantMessage string
	}{
		{
			name: "unschedulable",
			mutate: func(pod *v1.Pod) {
				pod.Status.Conditions = []v1.PodCondition{{
					Type:   v1.PodScheduled,
					Status: v1.ConditionFalse,
					Reason: v1.PodReasonUnschedulable,
				}}
			},
			wantStatus:  metav1.ConditionFalse,
			wantReason:  ReasonRunnerUnschedulable,
			wantMessage: "Pod krunner/runner-live cannot schedule; check Linux amd64 capacity, taints and resource limits",
		},
		{
			name: "image pull blocked",
			mutate: func(pod *v1.Pod) {
				pod.Status.InitContainerStatuses = []v1.ContainerStatus{{
					Name:  "plugin",
					Ready: false,
					State: v1.ContainerState{Waiting: &v1.ContainerStateWaiting{Reason: "ErrImagePull"}},
				}}
			},
			wantStatus:  metav1.ConditionFalse,
			wantReason:  ReasonImagePullBlocked,
			wantMessage: "Cannot pull the image for the plugin container in Pod krunner/runner-live; check the published digest, registry and pull Secret",
		},
		{
			name: "container startup failed",
			mutate: func(pod *v1.Pod) {
				pod.Status.ContainerStatuses = []v1.ContainerStatus{{
					Name:  "runner",
					Ready: false,
					State: v1.ContainerState{Waiting: &v1.ContainerStateWaiting{Reason: "CreateContainerConfigError"}},
				}}
			},
			wantStatus:  metav1.ConditionFalse,
			wantReason:  ReasonContainerStartupFailed,
			wantMessage: "Cannot start the runner container in Pod krunner/runner-live; check Pod events, Secret and ConfigMap projections",
		},
		{
			name: "container restarting",
			mutate: func(pod *v1.Pod) {
				pod.Status.ContainerStatuses = []v1.ContainerStatus{{
					Name:  "runner",
					Ready: false,
					State: v1.ContainerState{Waiting: &v1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
				}}
			},
			wantStatus:  metav1.ConditionFalse,
			wantReason:  ReasonContainerRestarting,
			wantMessage: "The runner container in Pod krunner/runner-live is restarting; check its previous logs and termination reason",
		},
		{
			name:        "pending without failures",
			wantStatus:  metav1.ConditionFalse,
			wantReason:  ReasonRunnerPending,
			wantMessage: "Runner Pod krunner/runner-live is pending; check scheduling, image pulls and events",
		},
		{
			name: "running and ready",
			mutate: func(pod *v1.Pod) {
				pod.Status.Phase = v1.PodRunning
				pod.Status.InitContainerStatuses = []v1.ContainerStatus{{Name: "plugin", Ready: true}}
				pod.Status.ContainerStatuses = []v1.ContainerStatus{{Name: "runner", Ready: true}}
			},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  ReasonReconciled,
			wantMessage: "no runner Pod failures",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := testSeededRunnerPod("runner-live", testRunnerPoolName, 12, 1, 13, v1.PodPending, types.UID("uid-live"))
			if tc.mutate != nil {
				tc.mutate(pod)
			}

			f := newControllerFixture(t,
				[]runtime.Object{pod},
				[]runtime.Object{
					testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 2, ""),
				},
				[]Job{
					{ID: 12, Attempt: 1, Handle: "h12", RepoID: 1, RunsOn: []string{testRunnerLabel}, Status: "running"},
				},
				nil,
			)
			f.reconcile()

			runnerPool := f.runnerPool(testRunnerPoolName)
			requireReadyCondition(t, runnerPool.Status.Conditions, metav1.ConditionTrue, ReasonReconciled)
			cond := findCondition(t, runnerPool.Status.Conditions, ConditionRunnerReady)
			if cond.Status != tc.wantStatus || cond.Reason != tc.wantReason || cond.Message != tc.wantMessage {
				t.Fatalf("RunnerReady condition = {status=%s reason=%s message=%q}, want {status=%s reason=%s message=%q}",
					cond.Status, cond.Reason, cond.Message, tc.wantStatus, tc.wantReason, tc.wantMessage)
			}
			if got := len(f.runnerPods()); got != 1 {
				t.Fatalf("runner Pod count = %d, want 1", got)
			}
			if got := f.forgejo.registrationCount(); got != 0 {
				t.Fatalf("Forgejo registration count = %d, want 0", got)
			}
		})
	}
}

func TestReconcileDebugLogging(t *testing.T) {
	var out bytes.Buffer
	if err := logging.Configure(&out, "debug"); err != nil {
		t.Fatalf("configure debug logging: %v", err)
	}
	t.Cleanup(func() { _ = logging.Configure(io.Discard, "info") })

	f := newControllerFixture(t,
		nil,
		[]runtime.Object{
			testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, ""),
		},
		[]Job{
			{ID: 7, Attempt: 1, Handle: "h7", RepoID: 1, RunsOn: []string{testRunnerLabel}, Status: "waiting"},
		},
		nil,
	)
	f.reconcile()
	logged := out.String()
	for _, want := range []string{
		"reconcile started",
		"reconcile runners started",
		"waiting job",
		"creating ephemeral runner",
		"created ephemeral runner",
		"created runner token Secret",
		"created runner Pod",
		"reconcile finished",
	} {
		if !strings.Contains(logged, want) {
			t.Fatalf("debug log output missing %q:\n%s", want, logged)
		}
	}
	if strings.Contains(logged, "token-1001") {
		t.Fatalf("debug log output leaked runner token:\n%s", logged)
	}
}

func TestBuildKitGCKeepStorage(t *testing.T) {
	cases := []struct {
		size string
		want string
	}{
		{"16Gi", "1717,1717,12025"},
		{"20Gi", "2147,2147,15032"},
		{"32Gi", "3435,3435,24051"},
	}
	for _, tc := range cases {
		if got := bkGCKeepStorage(resource.MustParse(tc.size)); got != tc.want {
			t.Fatalf("bkGCKeepStorage(%s) = %q, want %q", tc.size, got, tc.want)
		}
	}
}

func TestBuildKitShards(t *testing.T) {
	t.Run("shards and client certificate", func(t *testing.T) {
		ctx := context.Background()
		f := newControllerFixture(t,
			nil,
			[]runtime.Object{
				testBuildKitPoolCR(t, "default", 2, 1, "16Gi"),
				testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "default"),
			},
			nil, nil,
		)
		f.reconcile()

		caSecret, err := f.client.CoreV1().Secrets(testNamespace).Get(ctx, BuildKitCASecret, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get CA Secret: %v", err)
		}
		requireSecretKeys(t, caSecret, KeyCert, KeyKey)
		caCert := parsePEMCertificate(t, caSecret.Data[KeyCert])
		if !caCert.IsCA {
			t.Fatalf("CA certificate IsCA = false")
		}
		caPub, ok := caCert.PublicKey.(*ecdsa.PublicKey)
		if !ok || caPub.Curve != elliptic.P256() {
			t.Fatalf("CA public key = %T, want ECDSA P-256", caCert.PublicKey)
		}

		buildkitSelector := runnerSelector(RoleBuildKit)
		if list, err := f.client.AppsV1().Deployments(testNamespace).List(ctx, metav1.ListOptions{LabelSelector: buildkitSelector}); err != nil {
			t.Fatalf("list Deployments: %v", err)
		} else if len(list.Items) != 2 {
			t.Fatalf("Deployment count = %d, want 2", len(list.Items))
		}
		if list, err := f.client.CoreV1().Services(testNamespace).List(ctx, metav1.ListOptions{LabelSelector: buildkitSelector}); err != nil {
			t.Fatalf("list Services: %v", err)
		} else if len(list.Items) != 2 {
			t.Fatalf("Service count = %d, want 2", len(list.Items))
		}
		if list, err := f.client.CoreV1().PersistentVolumeClaims(testNamespace).List(ctx, metav1.ListOptions{LabelSelector: buildkitSelector}); err != nil {
			t.Fatalf("list PVCs: %v", err)
		} else if len(list.Items) != 2 {
			t.Fatalf("PVC count = %d, want 2", len(list.Items))
		}
		if list, err := f.client.CoreV1().Secrets(testNamespace).List(ctx, metav1.ListOptions{LabelSelector: buildkitSelector}); err != nil {
			t.Fatalf("list server Secrets: %v", err)
		} else if len(list.Items) != 2 {
			t.Fatalf("server Secret count = %d, want 2", len(list.Items))
		}
		if list, err := f.client.NetworkingV1().NetworkPolicies(testNamespace).List(ctx, metav1.ListOptions{LabelSelector: buildkitSelector}); err != nil {
			t.Fatalf("list ingress NetworkPolicies: %v", err)
		} else if len(list.Items) != 2 {
			t.Fatalf("ingress NetworkPolicy count = %d, want 2", len(list.Items))
		}
		if list, err := f.client.NetworkingV1().NetworkPolicies(testJobNamespace).List(ctx, metav1.ListOptions{LabelSelector: buildkitSelector}); err != nil {
			t.Fatalf("list egress NetworkPolicies: %v", err)
		} else if len(list.Items) != 2 {
			t.Fatalf("egress NetworkPolicy count = %d, want 2", len(list.Items))
		}

		for i := int32(0); i < 2; i++ {
			name := fmt.Sprintf("buildkit-default-%d", i)

			serverSecret, err := f.client.CoreV1().Secrets(testNamespace).Get(ctx, name+"-server", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get server Secret %s-server: %v", name, err)
			}
			requireSecretKeys(t, serverSecret, KeyCA, KeyCert, KeyKey)
			serverCert := parsePEMCertificate(t, serverSecret.Data[KeyCert])
			wantDNS := []string{
				fmt.Sprintf("%s.%s.svc", name, testNamespace),
				fmt.Sprintf("%s.%s.svc.cluster.local", name, testNamespace),
			}
			if !stringSetEqual(serverCert.DNSNames, wantDNS) {
				t.Fatalf("server certificate %s DNSNames = %v, want %v", name, serverCert.DNSNames, wantDNS)
			}
			if !certHasExtKeyUsage(serverCert, x509.ExtKeyUsageServerAuth) {
				t.Fatalf("server certificate %s ExtKeyUsage = %v, want ServerAuth", name, serverCert.ExtKeyUsage)
			}
			if err := serverCert.CheckSignatureFrom(caCert); err != nil {
				t.Fatalf("server certificate %s not signed by CA: %v", name, err)
			}

			dep, err := f.client.AppsV1().Deployments(testNamespace).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get Deployment %s: %v", name, err)
			}
			if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 1 {
				t.Fatalf("Deployment %s replicas = %v, want 1", name, dep.Spec.Replicas)
			}
			if dep.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType {
				t.Fatalf("Deployment %s strategy = %s, want Recreate", name, dep.Spec.Strategy.Type)
			}
			if len(dep.Spec.Template.Spec.Containers) != 1 {
				t.Fatalf("Deployment %s container count = %d, want 1", name, len(dep.Spec.Template.Spec.Containers))
			}
			container := dep.Spec.Template.Spec.Containers[0]
			if container.Name != "buildkit" {
				t.Fatalf("Deployment %s container name = %q, want buildkit", name, container.Name)
			}
			if container.Image != f.config.BuildKitImage {
				t.Fatalf("Deployment %s container image = %q, want %q", name, container.Image, f.config.BuildKitImage)
			}
			requireArgToken(t, "Deployment "+name, container.Args, "--addr=tcp://0.0.0.0:1234")
			requireArgToken(t, "Deployment "+name, container.Args, "--tlscacert=/tls/ca.crt")
			requireArgToken(t, "Deployment "+name, container.Args, "--oci-worker-gc-keepstorage=1717,1717,12025")
			if container.SecurityContext == nil ||
				container.SecurityContext.SeccompProfile == nil || container.SecurityContext.SeccompProfile.Type != v1.SeccompProfileTypeUnconfined ||
				container.SecurityContext.AppArmorProfile == nil || container.SecurityContext.AppArmorProfile.Type != v1.AppArmorProfileTypeUnconfined {
				t.Fatalf("Deployment %s container securityContext = %+v, want unconfined seccomp and AppArmor", name, container.SecurityContext)
			}
			if container.LivenessProbe == nil || container.LivenessProbe.Exec == nil ||
				len(container.LivenessProbe.Exec.Command) == 0 || container.LivenessProbe.Exec.Command[0] != "sha256sum" {
				t.Fatalf("Deployment %s liveness probe = %+v, want exec sha256sum", name, container.LivenessProbe)
			}
			cacheFound, tlsFound := false, false
			for _, vol := range dep.Spec.Template.Spec.Volumes {
				if vol.Name == "cache" && vol.PersistentVolumeClaim != nil && vol.PersistentVolumeClaim.ClaimName == name {
					cacheFound = true
				}
				if vol.Name == "tls" && vol.Secret != nil && vol.Secret.SecretName == name+"-server" {
					tlsFound = true
				}
			}
			if !cacheFound || !tlsFound {
				t.Fatalf("Deployment %s volumes = %+v, want PVC %s and Secret %s-server", name, dep.Spec.Template.Spec.Volumes, name, name)
			}
			tlsHash := dep.Spec.Template.Annotations[TLSHashAnnotation]
			if !isLowerHex64(tlsHash) {
				t.Fatalf("Deployment %s annotation %s = %q, want 64 lowercase hex characters", name, TLSHashAnnotation, tlsHash)
			}

			if _, err := f.client.CoreV1().Services(testNamespace).Get(ctx, name, metav1.GetOptions{}); err != nil {
				t.Fatalf("get Service %s: %v", name, err)
			}
			pvc, err := f.client.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get PVC %s: %v", name, err)
			}
			if len(pvc.Spec.AccessModes) != 1 || pvc.Spec.AccessModes[0] != v1.ReadWriteOnce {
				t.Fatalf("PVC %s accessModes = %v, want [ReadWriteOnce]", name, pvc.Spec.AccessModes)
			}
			storage := pvc.Spec.Resources.Requests[v1.ResourceStorage]
			if storage.Cmp(resource.MustParse("16Gi")) != 0 {
				t.Fatalf("PVC %s storage request = %s, want 16Gi", name, storage.String())
			}
			if _, err := f.client.NetworkingV1().NetworkPolicies(testNamespace).Get(ctx, "builder-default-"+strconv.FormatInt(int64(i), 10), metav1.GetOptions{}); err != nil {
				t.Fatalf("get ingress NetworkPolicy builder-default-%d: %v", i, err)
			}
			if _, err := f.client.NetworkingV1().NetworkPolicies(testJobNamespace).Get(ctx, "builder-default-"+strconv.FormatInt(int64(i), 10), metav1.GetOptions{}); err != nil {
				t.Fatalf("get egress NetworkPolicy builder-default-%d: %v", i, err)
			}
		}

		clientSecret, err := f.client.CoreV1().Secrets(testJobNamespace).Get(ctx, BuildKitClientSecret, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get client Secret: %v", err)
		}
		requireSecretKeys(t, clientSecret, KeyCA, KeyCert, KeyKey)
		clientCert := parsePEMCertificate(t, clientSecret.Data[KeyCert])
		if clientCert.Subject.CommonName != "krunner-ubuntu" {
			t.Fatalf("client certificate CN = %q, want krunner-ubuntu", clientCert.Subject.CommonName)
		}
		if !certHasExtKeyUsage(clientCert, x509.ExtKeyUsageClientAuth) {
			t.Fatalf("client certificate ExtKeyUsage = %v, want ClientAuth", clientCert.ExtKeyUsage)
		}
		if err := clientCert.CheckSignatureFrom(caCert); err != nil {
			t.Fatalf("client certificate not signed by CA: %v", err)
		}

		buildkitPool := f.buildkitPool("default")
		if buildkitPool.Status.Shards != 2 || buildkitPool.Status.ReadyShards != 0 {
			t.Fatalf("BuildKitPool status shards=%d readyShards=%d, want 2/0", buildkitPool.Status.Shards, buildkitPool.Status.ReadyShards)
		}
		requireReadyCondition(t, buildkitPool.Status.Conditions, metav1.ConditionFalse, ReasonProvisioning)
	})

	t.Run("scale down removes extra shard", func(t *testing.T) {
		ctx := context.Background()
		f := newControllerFixture(t,
			nil,
			[]runtime.Object{
				testBuildKitPoolCR(t, "default", 2, 1, "16Gi"),
				testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "default"),
			},
			nil, nil,
		)
		f.reconcile()

		u, err := f.dyn.Resource(buildkitPoolGVR).Namespace(testNamespace).Get(ctx, "default", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get BuildKitPool unstructured: %v", err)
		}
		if err := unstructured.SetNestedField(u.Object, int64(1), "spec", "shards"); err != nil {
			t.Fatalf("set spec.shards: %v", err)
		}
		if _, err := f.dyn.Resource(buildkitPoolGVR).Namespace(testNamespace).Update(ctx, u, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("update BuildKitPool: %v", err)
		}
		f.reconcile()

		_, err = f.client.AppsV1().Deployments(testNamespace).Get(ctx, "buildkit-default-1", metav1.GetOptions{})
		requireNotFound(t, "Deployment buildkit-default-1", err)
		_, err = f.client.CoreV1().Services(testNamespace).Get(ctx, "buildkit-default-1", metav1.GetOptions{})
		requireNotFound(t, "Service buildkit-default-1", err)
		_, err = f.client.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "buildkit-default-1", metav1.GetOptions{})
		requireNotFound(t, "PVC buildkit-default-1", err)
		_, err = f.client.CoreV1().Secrets(testNamespace).Get(ctx, "buildkit-default-1-server", metav1.GetOptions{})
		requireNotFound(t, "Secret buildkit-default-1-server", err)
		_, err = f.client.NetworkingV1().NetworkPolicies(testNamespace).Get(ctx, "builder-default-1", metav1.GetOptions{})
		requireNotFound(t, "ingress NetworkPolicy builder-default-1", err)
		_, err = f.client.NetworkingV1().NetworkPolicies(testJobNamespace).Get(ctx, "builder-default-1", metav1.GetOptions{})
		requireNotFound(t, "egress NetworkPolicy builder-default-1", err)

		if _, err := f.client.AppsV1().Deployments(testNamespace).Get(ctx, "buildkit-default-0", metav1.GetOptions{}); err != nil {
			t.Fatalf("Deployment buildkit-default-0 should remain: %v", err)
		}
		if _, err := f.client.CoreV1().Services(testNamespace).Get(ctx, "buildkit-default-0", metav1.GetOptions{}); err != nil {
			t.Fatalf("Service buildkit-default-0 should remain: %v", err)
		}
		if _, err := f.client.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "buildkit-default-0", metav1.GetOptions{}); err != nil {
			t.Fatalf("PVC buildkit-default-0 should remain: %v", err)
		}
		if _, err := f.client.CoreV1().Secrets(testNamespace).Get(ctx, "buildkit-default-0-server", metav1.GetOptions{}); err != nil {
			t.Fatalf("Secret buildkit-default-0-server should remain: %v", err)
		}
		if _, err := f.client.NetworkingV1().NetworkPolicies(testNamespace).Get(ctx, "builder-default-0", metav1.GetOptions{}); err != nil {
			t.Fatalf("ingress NetworkPolicy builder-default-0 should remain: %v", err)
		}
		if _, err := f.client.NetworkingV1().NetworkPolicies(testJobNamespace).Get(ctx, "builder-default-0", metav1.GetOptions{}); err != nil {
			t.Fatalf("egress NetworkPolicy builder-default-0 should remain: %v", err)
		}

		buildkitPool := f.buildkitPool("default")
		if buildkitPool.Status.Shards != 1 {
			t.Fatalf("BuildKitPool status shards = %d, want 1", buildkitPool.Status.Shards)
		}
	})

	t.Run("invalid storage size creates nothing", func(t *testing.T) {
		ctx := context.Background()
		f := newControllerFixture(t,
			nil,
			[]runtime.Object{
				testBuildKitPoolCR(t, "default", 1, 1, "not-a-quantity"),
				testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "default"),
			},
			nil, nil,
		)
		f.reconcile()

		buildkitPool := f.buildkitPool("default")
		requireReadyCondition(t, buildkitPool.Status.Conditions, metav1.ConditionFalse, ReasonInvalidSpec)

		buildkitSelector := runnerSelector(RoleBuildKit)
		if list, err := f.client.AppsV1().Deployments(testNamespace).List(ctx, metav1.ListOptions{LabelSelector: buildkitSelector}); err != nil {
			t.Fatalf("list Deployments: %v", err)
		} else if len(list.Items) != 0 {
			t.Fatalf("Deployments with buildkit labels = %d, want 0", len(list.Items))
		}
		if list, err := f.client.CoreV1().Services(testNamespace).List(ctx, metav1.ListOptions{LabelSelector: buildkitSelector}); err != nil {
			t.Fatalf("list Services: %v", err)
		} else if len(list.Items) != 0 {
			t.Fatalf("Services with buildkit labels = %d, want 0", len(list.Items))
		}
		if list, err := f.client.CoreV1().PersistentVolumeClaims(testNamespace).List(ctx, metav1.ListOptions{LabelSelector: buildkitSelector}); err != nil {
			t.Fatalf("list PVCs: %v", err)
		} else if len(list.Items) != 0 {
			t.Fatalf("PVCs with buildkit labels = %d, want 0", len(list.Items))
		}
		if list, err := f.client.CoreV1().Secrets(testNamespace).List(ctx, metav1.ListOptions{LabelSelector: buildkitSelector}); err != nil {
			t.Fatalf("list Secrets: %v", err)
		} else if len(list.Items) != 0 {
			t.Fatalf("Secrets with buildkit labels = %d, want 0", len(list.Items))
		}
		if list, err := f.client.NetworkingV1().NetworkPolicies(testNamespace).List(ctx, metav1.ListOptions{LabelSelector: buildkitSelector}); err != nil {
			t.Fatalf("list ingress NetworkPolicies: %v", err)
		} else if len(list.Items) != 0 {
			t.Fatalf("ingress NetworkPolicies with buildkit labels = %d, want 0", len(list.Items))
		}
		if list, err := f.client.NetworkingV1().NetworkPolicies(testJobNamespace).List(ctx, metav1.ListOptions{LabelSelector: buildkitSelector}); err != nil {
			t.Fatalf("list egress NetworkPolicies: %v", err)
		} else if len(list.Items) != 0 {
			t.Fatalf("egress NetworkPolicies with buildkit labels = %d, want 0", len(list.Items))
		}
		_, err := f.client.CoreV1().Secrets(testJobNamespace).Get(ctx, BuildKitClientSecret, metav1.GetOptions{})
		requireNotFound(t, "client Secret buildkit-client", err)
	})

	t.Run("deployment config hash preserves extra pod settings", func(t *testing.T) {
		ctx := context.Background()
		f := newControllerFixture(t, nil, []runtime.Object{
			testBuildKitPoolCR(t, "default", 1, 1, "16Gi"),
		}, nil, nil)
		f.reconcile()

		deployments := f.client.AppsV1().Deployments(testNamespace)
		deployment, err := deployments.Get(ctx, "buildkit-default-0", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get BuildKit Deployment: %v", err)
		}
		if deployment.Spec.Template.Annotations[ConfigHashAnnotation] == "" {
			t.Fatalf("BuildKit Deployment is missing %s annotation", ConfigHashAnnotation)
		}
		container := &deployment.Spec.Template.Spec.Containers[0]
		container.Args = append(container.Args, "--config=/tmp/buildkit.toml")
		container.VolumeMounts = append(container.VolumeMounts, v1.VolumeMount{
			Name: "extra-config", MountPath: "/etc/buildkit-extra", ReadOnly: true,
		})
		deployment.Spec.Template.Spec.Volumes = append(deployment.Spec.Template.Spec.Volumes, v1.Volume{
			Name: "extra-config",
			VolumeSource: v1.VolumeSource{ConfigMap: &v1.ConfigMapVolumeSource{
				LocalObjectReference: v1.LocalObjectReference{Name: "buildkit-extra"},
			}},
		})
		if _, err := deployments.Update(ctx, deployment, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("add extra Deployment settings: %v", err)
		}

		f.reconcile()
		got, err := deployments.Get(ctx, "buildkit-default-0", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get BuildKit Deployment after reconcile: %v", err)
		}
		gotContainer := got.Spec.Template.Spec.Containers[0]
		if gotContainer.Args[len(gotContainer.Args)-1] != "--config=/tmp/buildkit.toml" {
			t.Fatalf("reconcile removed extra Deployment arg: %v", gotContainer.Args)
		}
		if len(gotContainer.VolumeMounts) != 3 || gotContainer.VolumeMounts[2].Name != "extra-config" {
			t.Fatalf("reconcile removed extra Deployment mount: %+v", gotContainer.VolumeMounts)
		}
		if len(got.Spec.Template.Spec.Volumes) != 3 || got.Spec.Template.Spec.Volumes[2].Name != "extra-config" {
			t.Fatalf("reconcile removed extra Deployment volume: %+v", got.Spec.Template.Spec.Volumes)
		}
	})
}

func TestValidation(t *testing.T) {
	jobImage := testImage("job")
	matchingJobs := []Job{
		{ID: 7, Attempt: 1, Handle: "h7", RepoID: 1, RunsOn: []string{testRunnerLabel}, Status: "waiting"},
	}

	t.Run("invalid image", func(t *testing.T) {
		ctx := context.Background()
		f := newControllerFixture(t,
			nil,
			[]runtime.Object{
				testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, "nginx:latest", 1, ""),
			},
			matchingJobs, nil,
		)
		f.reconcile()

		runnerPool := f.runnerPool(testRunnerPoolName)
		requireReadyCondition(t, runnerPool.Status.Conditions, metav1.ConditionFalse, ReasonInvalidSpec)
		_, err := f.client.CoreV1().Namespaces().Get(ctx, testJobNamespace, metav1.GetOptions{})
		requireNotFound(t, "namespace "+testJobNamespace, err)
		if pods := f.runnerPods(); len(pods) != 0 {
			t.Fatalf("runner Pod count = %d, want 0", len(pods))
		}
		if got := f.forgejo.registrationCount(); got != 0 {
			t.Fatalf("Forgejo registration count = %d, want 0", got)
		}
	})

	t.Run("invalid maxConcurrent", func(t *testing.T) {
		ctx := context.Background()
		f := newControllerFixture(t,
			nil,
			[]runtime.Object{
				testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, jobImage, 0, ""),
			},
			matchingJobs, nil,
		)
		f.reconcile()

		runnerPool := f.runnerPool(testRunnerPoolName)
		requireReadyCondition(t, runnerPool.Status.Conditions, metav1.ConditionFalse, ReasonInvalidSpec)
		_, err := f.client.CoreV1().Namespaces().Get(ctx, testJobNamespace, metav1.GetOptions{})
		requireNotFound(t, "namespace "+testJobNamespace, err)
		if pods := f.runnerPods(); len(pods) != 0 {
			t.Fatalf("runner Pod count = %d, want 0", len(pods))
		}
		if got := f.forgejo.registrationCount(); got != 0 {
			t.Fatalf("Forgejo registration count = %d, want 0", got)
		}
	})

	t.Run("duplicate labels", func(t *testing.T) {
		ctx := context.Background()
		f := newControllerFixture(t,
			nil,
			[]runtime.Object{
				testRunnerPoolCR(t, "a", testRunnerLabel, jobImage, 1, ""),
				testRunnerPoolCR(t, "b", testRunnerLabel, jobImage, 1, ""),
			},
			matchingJobs, nil,
		)
		f.reconcile()

		for _, name := range []string{"a", "b"} {
			runnerPool := f.runnerPool(name)
			cond := requireReadyCondition(t, runnerPool.Status.Conditions, metav1.ConditionFalse, ReasonDuplicateLabel)
			if want := "runs-on label ubuntu-latest is used by another RunnerPool"; cond.Message != want {
				t.Fatalf("RunnerPool %s duplicate label message = %q, want %q", name, cond.Message, want)
			}
		}
		for _, nsName := range []string{"krunner-jobs-a", "krunner-jobs-b"} {
			_, err := f.client.CoreV1().Namespaces().Get(ctx, nsName, metav1.GetOptions{})
			requireNotFound(t, "namespace "+nsName, err)
		}
		if pods := f.runnerPods(); len(pods) != 0 {
			t.Fatalf("runner Pod count = %d, want 0", len(pods))
		}
		if got := f.forgejo.registrationCount(); got != 0 {
			t.Fatalf("Forgejo registration count = %d, want 0", got)
		}
	})

	t.Run("missing buildkit pool", func(t *testing.T) {
		f := newControllerFixture(t,
			nil,
			[]runtime.Object{
				testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, jobImage, 1, "missing"),
			},
			matchingJobs, nil,
		)
		f.reconcile()

		runnerPool := f.runnerPool(testRunnerPoolName)
		cond := requireReadyCondition(t, runnerPool.Status.Conditions, metav1.ConditionFalse, ReasonBuilderUnavailable)
		if want := "buildkit pool missing is not ready"; cond.Message != want {
			t.Fatalf("RunnerPool missing buildkit message = %q, want %q", cond.Message, want)
		}
		if pods := f.runnerPods(); len(pods) != 0 {
			t.Fatalf("runner Pod count = %d, want 0", len(pods))
		}
		if got := f.forgejo.registrationCount(); got != 0 {
			t.Fatalf("Forgejo registration count = %d, want 0", got)
		}
	})
}
