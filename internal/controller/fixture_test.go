package controller

import (
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vdccc/forgejo-krunner/internal/forgejo"
	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/pools"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

const (
	testNamespace      = "krunner"
	testForgejoScope   = "repo:root/test"
	testRunnersPath    = "/api/v1/repos/root/test/actions/runners"
	testRelease        = "ci"
	testRunnerPoolName = "ubuntu"
	testRunnerLabel    = "ubuntu-latest"
)

var testIdentity = kube.Identity{Namespace: testNamespace, Release: testRelease, Installation: "11111111-2222-4333-8444-555555555555"}
var testJobNamespace = pools.JobNamespace(testIdentity, testRunnerPoolName)

func testImage(name string) string {
	return "registry.example/owner/" + name + "@sha256:" + strings.Repeat("a", 64)
}

type fixtureJob struct {
	ID      int64    `json:"id"`
	Attempt int64    `json:"attempt"`
	Handle  string   `json:"handle"`
	RepoID  int64    `json:"repo_id"`
	RunsOn  []string `json:"runs_on"`
	Status  string   `json:"status"`
}

type fixtureRegistration struct {
	ID    int64  `json:"id"`
	UUID  string `json:"uuid"`
	Token string `json:"token"`
}

type fixtureRunner struct {
	ID          int64  `json:"id"`
	Name        string `json:"name"`
	UUID        string `json:"uuid,omitempty"`
	Ephemeral   bool   `json:"ephemeral,omitempty"`
	Description string `json:"description,omitempty"`
}

type fakeForgejoServer struct {
	mu sync.Mutex

	loseRegistration bool
	denied           map[string]bool

	server *httptest.Server
	jobs   []fixtureJob

	runners                  []fixtureRunner
	nextID                   int64
	registrations            []string
	registrationDescriptions []string
	deletedIDs               []int64
	rejectedEphemeral        int
}

func newFakeForgejoServer(t testing.TB, jobs []fixtureJob, runners []fixtureRunner) *fakeForgejoServer {
	t.Helper()
	f := &fakeForgejoServer{
		denied:  make(map[string]bool),
		jobs:    slices.Clone(jobs),
		runners: slices.Clone(runners),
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

	if f.denied[r.Method] {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	path := r.URL.Path
	switch {
	case r.Method == http.MethodGet && path == testRunnersPath+"/jobs":
		writeJSONResponse(w, http.StatusOK, f.jobs)

	case r.Method == http.MethodPost && path == testRunnersPath:
		f.register(w, r)

	case r.Method == http.MethodDelete && strings.HasPrefix(path, testRunnersPath+"/"):
		f.unregister(w, path)

	case r.Method == http.MethodGet && path == testRunnersPath:
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		if page <= 1 && len(f.runners) > 0 {
			writeJSONResponse(w, http.StatusOK, f.runners)
		} else {
			writeJSONResponse(w, http.StatusOK, []fixtureRunner{})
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
	return slices.Clone(f.registrations)
}

func (f *fakeForgejoServer) descriptionSnapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.registrationDescriptions)
}

func (f *fakeForgejoServer) deletedIDsSnapshot() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.deletedIDs)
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

func (f *fakeForgejoServer) register(w http.ResponseWriter, r *http.Request) {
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
	reg := fixtureRegistration{
		ID:    f.nextID,
		UUID:  fmt.Sprintf("uuid-%d", f.nextID),
		Token: fmt.Sprintf("token-%d", f.nextID),
	}
	f.registrations = append(f.registrations, body.Name)
	f.registrationDescriptions = append(f.registrationDescriptions, body.Description)
	f.runners = append(f.runners, fixtureRunner{
		ID:          reg.ID,
		Name:        body.Name,
		UUID:        reg.UUID,
		Ephemeral:   true,
		Description: body.Description,
	})
	if f.loseRegistration {
		f.loseRegistration = false
		panic(http.ErrAbortHandler) // close without sending the committed registration
	}
	writeJSONResponse(w, http.StatusCreated, reg)
}

func (f *fakeForgejoServer) unregister(w http.ResponseWriter, path string) {
	raw := strings.TrimPrefix(path, testRunnersPath+"/")
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		http.Error(w, "invalid runner id", http.StatusBadRequest)
		return
	}
	f.deletedIDs = append(f.deletedIDs, id)
	for i, runner := range f.runners {
		if runner.ID == id {
			f.runners = slices.Delete(f.runners, i, i+1)
			w.WriteHeader(http.StatusNoContent)
			return
		}
	}
	w.WriteHeader(http.StatusNotFound)
}

// fixtureAPI records attempted mutations, including rejected writes and lost
// acknowledgements. Configure faults before reconciling; both clients share it.
type fixtureAPI struct {
	mu         sync.Mutex
	sequence   uint64
	created    metav1.Time
	denied     map[string]bool // e.g. "create pods" or "update runnerpools/status"
	loseCreate map[string]bool // drop the next successful reply per resource
	writes     []string
}

func newFixtureAPI(groups ...[]runtime.Object) *fixtureAPI {
	api := &fixtureAPI{
		created:    metav1.NewTime(time.Now().UTC().Truncate(time.Second)),
		denied:     make(map[string]bool),
		loseCreate: make(map[string]bool),
	}
	for _, objects := range groups {
		for _, obj := range objects {
			api.stamp(obj.(metav1.Object))
		}
	}
	return api
}

func (api *fixtureAPI) stamp(obj metav1.Object) {
	api.sequence++
	if obj.GetUID() == "" {
		obj.SetUID(types.UID(fmt.Sprintf("00000000-0000-4000-8000-%012x", api.sequence)))
	}
	if obj.GetResourceVersion() == "" {
		obj.SetResourceVersion(strconv.FormatUint(api.sequence, 10))
	}
	if obj.GetCreationTimestamp().Time.IsZero() {
		obj.SetCreationTimestamp(api.created)
	}
}

func (api *fixtureAPI) react(tracker ktesting.ObjectTracker) ktesting.ReactionFunc {
	apply := ktesting.ObjectReaction(tracker)
	return func(action ktesting.Action) (bool, runtime.Object, error) {
		api.mu.Lock()
		defer api.mu.Unlock()

		resource := action.GetResource().Resource
		if sub := action.GetSubresource(); sub != "" {
			resource += "/" + sub
		}
		key := action.GetVerb() + " " + resource
		switch action.GetVerb() {
		case "create", "update", "patch", "delete", "delete-collection":
			api.writes = append(api.writes, key)
		}
		if api.denied[key] {
			return true, nil, apierrors.NewForbidden(action.GetResource().GroupResource(), "", errDenied)
		}
		if action.GetVerb() == "update" {
			obj := action.(ktesting.UpdateAction).GetObject().(metav1.Object)
			if u, ok := obj.(*unstructured.Unstructured); ok && action.GetSubresource() == "status" {
				if err := preserveSpec(tracker, action, u); err != nil {
					return true, nil, err
				}
			}
			api.sequence++
			obj.SetResourceVersion(strconv.FormatUint(api.sequence, 10))
			return apply(action)
		}
		if action.GetVerb() != "create" || action.GetSubresource() != "" {
			return false, nil, nil
		}

		obj := action.(ktesting.CreateAction).GetObject().(metav1.Object)
		api.stamp(obj)
		if !api.loseCreate[resource] {
			return false, nil, nil
		}
		handled, result, err := apply(action)
		if err != nil {
			return handled, result, err
		}
		delete(api.loseCreate, resource)
		return true, nil, apierrors.NewTimeoutError("create response lost", 0)
	}
}

// The dynamic fake otherwise replaces spec and finalizers on status writes.
func preserveSpec(tracker ktesting.ObjectTracker, action ktesting.Action, u *unstructured.Unstructured) error {
	gvr := action.GetResource()
	old, err := tracker.Get(gvr, u.GetNamespace(), u.GetName())
	if err != nil {
		return err
	}
	live := old.(*unstructured.Unstructured)
	if live.GetUID() != u.GetUID() || live.GetResourceVersion() != u.GetResourceVersion() {
		return apierrors.NewConflict(gvr.GroupResource(), u.GetName(), errors.New("stale pool"))
	}
	live.Object["status"] = u.Object["status"]
	u.Object = live.Object
	return nil
}

var errDenied = errors.New("verb denied by fixture")

func testHandle(jobID, attempt int64) string {
	key := fmt.Sprintf("%d:%d", jobID, attempt)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(key)))
}

type controllerFixture struct {
	t       testing.TB
	api     *fixtureAPI
	client  *k8sfake.Clientset
	dyn     *dynfake.FakeDynamicClient
	forgejo *fakeForgejoServer
	ctrl    *Controller
	config  Config
}

func newControllerFixture(t testing.TB, k8sObjects, crObjects []runtime.Object,
	jobs []fixtureJob, runners []fixtureRunner,
) *controllerFixture {
	t.Helper()
	return newInstallation(t, "dynamic", k8sObjects, crObjects, jobs, runners)
}

func newInstallation(t testing.TB, mode string, k8sObjects, crObjects []runtime.Object,
	jobs []fixtureJob, runners []fixtureRunner,
) *controllerFixture {
	t.Helper()
	k8sObjects = append(k8sObjects, bootstrapObjects(mode)...)
	api := newFixtureAPI(k8sObjects, crObjects)
	client := k8sfake.NewSimpleClientset(k8sObjects...)
	scheme := runtime.NewScheme()
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		poolapi.RunnerPoolGVR:   "RunnerPoolList",
		poolapi.BuildKitPoolGVR: "BuildKitPoolList",
	}, crObjects...)
	client.PrependReactor("*", "*", api.react(client.Tracker()))
	dyn.PrependReactor("*", "*", api.react(dyn.Tracker()))

	fg := newFakeForgejoServer(t, jobs, runners)
	cfg := Config{
		Release: testRelease, ProvisioningMode: mode,
		PollInterval: 2 * time.Second, ResyncInterval: 10 * time.Minute, SweepInterval: 5 * time.Minute,
		Namespace:     testNamespace,
		ForgejoURL:    fg.server.URL,
		PluginImage:   testImage("plugin"),
		RunnerImage:   testImage("runner"),
		BuildKitImage: testImage("buildkit"),
	}
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0600); err != nil {
		t.Fatal(err)
	}
	provider, err := forgejo.New(cfg.ForgejoURL, testForgejoScope, tokenFile, "")
	if err != nil {
		t.Fatalf("create Forgejo client: %v", err)
	}
	ctrl, err := New(t.Context(), client, dyn, provider, provider, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return &controllerFixture{
		t:       t,
		api:     api,
		client:  client,
		dyn:     dyn,
		forgejo: fg,
		ctrl:    ctrl,
		config:  cfg,
	}
}

func (f *controllerFixture) reconcile() {
	f.t.Helper()
	if err := f.ctrl.ReconcileOnce(f.t.Context()); err != nil {
		f.t.Fatalf("ReconcileOnce returned error: %v", err)
	}
}

func (f *controllerFixture) runnerPool(name string) *poolapi.RunnerPool {
	f.t.Helper()
	u, err := f.dyn.Resource(poolapi.RunnerPoolGVR).Namespace(testNamespace).Get(f.t.Context(), name, metav1.GetOptions{})
	if err != nil {
		f.t.Fatalf("get RunnerPool %s: %v", name, err)
	}
	p, err := poolapi.RunnerPoolFromUnstructured(u)
	if err != nil {
		f.t.Fatalf("convert RunnerPool %s: %v", name, err)
	}
	return p
}

func (f *controllerFixture) buildkitPool(name string) *poolapi.BuildKitPool {
	f.t.Helper()
	u, err := f.dyn.Resource(poolapi.BuildKitPoolGVR).Namespace(testNamespace).Get(f.t.Context(), name, metav1.GetOptions{})
	if err != nil {
		f.t.Fatalf("get BuildKitPool %s: %v", name, err)
	}
	p, err := poolapi.BuildKitPoolFromUnstructured(u)
	if err != nil {
		f.t.Fatalf("convert BuildKitPool %s: %v", name, err)
	}
	return p
}

func (f *controllerFixture) runnerPods() []v1.Pod {
	f.t.Helper()
	list, err := f.client.CoreV1().Pods(testNamespace).List(f.t.Context(), metav1.ListOptions{
		LabelSelector: kube.RoleLabel + "=" + kube.RoleRunner,
	})
	if err != nil {
		f.t.Fatalf("list runner Pods: %v", err)
	}
	return list.Items
}

func testRunnerPoolCR(t testing.TB, name, label, image string,
	maxConcurrent int32, buildkitPool string,
) *unstructured.Unstructured {
	t.Helper()
	p := &poolapi.RunnerPool{
		ObjectMeta: helmMetadata(name),
		Spec: poolapi.RunnerPoolSpec{
			Label:         label,
			Image:         image,
			MaxConcurrent: maxConcurrent,
			BuildKitPool:  buildkitPool,
		},
	}
	u, err := poolapi.RunnerPoolToUnstructured(p)
	if err != nil {
		t.Fatalf("convert RunnerPool %s: %v", name, err)
	}
	return u
}

func testBuildKitPoolCR(t *testing.T, name string, shards, slotsPerShard int32, storageSize string) *unstructured.Unstructured {
	t.Helper()
	p := &poolapi.BuildKitPool{
		ObjectMeta: helmMetadata(name),
		Spec: poolapi.BuildKitPoolSpec{
			Shards:        shards,
			SlotsPerShard: slotsPerShard,
			StorageSize:   storageSize,
		},
	}
	u, err := poolapi.BuildKitPoolToUnstructured(p)
	if err != nil {
		t.Fatalf("convert BuildKitPool %s: %v", name, err)
	}
	return u
}

func requireLabels(t *testing.T, what string, got, want map[string]string) {
	t.Helper()
	for key, value := range want {
		if got[key] != value {
			t.Fatalf("%s: label %s = %q, want %q", what, key, got[key], value)
		}
	}
}

func requireReadyCondition(t *testing.T, conditions []metav1.Condition,
	wantStatus metav1.ConditionStatus, wantReason string,
) metav1.Condition {
	t.Helper()
	for _, cond := range conditions {
		if cond.Type != poolapi.ConditionReady {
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
