package controller

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/vdccc/forgejo-krunner/internal/kube"
	"github.com/vdccc/forgejo-krunner/internal/poolapi"
	"github.com/vdccc/forgejo-krunner/internal/pools"
	"github.com/vdccc/forgejo-krunner/internal/profile"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestReconcileDispatchAndBuilderSelection(t *testing.T) {
	jobImage := testImage("job")

	f := newControllerFixture(t,
		nil,
		[]runtime.Object{
			testBuildKitPoolCR(t, "default", 2, 1, "16Gi"),
			testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, jobImage, 2, "default"),
		},
		[]fixtureJob{waitingJob(1), waitingJob(2), waitingJob(3)},
		nil,
	)
	f.reconcile()
	requireNoDispatch(t, f)
	f.readyShard("buildkit-default-0")
	f.readyShard("buildkit-default-1")
	f.reconcile()

	requireJobResources(t, f)
	requireRunnerPods(t, f, jobImage)
	requireRegistrations(t, f)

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
	requireReadyCondition(t, runnerPool.Status.Conditions, metav1.ConditionTrue, poolapi.ReasonReconciled)

	buildkitPool := f.buildkitPool("default")
	if buildkitPool.Status.Shards != 2 || buildkitPool.Status.ReadyShards != 2 {
		t.Fatalf("BuildKitPool status shards=%d readyShards=%d, want 2/2", buildkitPool.Status.Shards, buildkitPool.Status.ReadyShards)
	}
	requireReadyCondition(t, buildkitPool.Status.Conditions, metav1.ConditionTrue, poolapi.ReasonReconciled)

	f.reconcile()
	f.api.writes = nil
	f.reconcile()
	if len(f.api.writes) != 0 {
		t.Fatalf("converged installation made writes: %v", f.api.writes)
	}
	if got := f.forgejo.registrationCount(); got != 2 {
		t.Fatalf("after second reconcile: Forgejo registration count = %d, want 2", got)
	}
	if got := len(f.runnerPods()); got != 2 {
		t.Fatalf("after second reconcile: runner Pod count = %d, want 2", got)
	}
}

func requireJobResources(t *testing.T, f *controllerFixture) {
	t.Helper()
	ctx := t.Context()
	ns, err := f.client.CoreV1().Namespaces().Get(ctx, testJobNamespace, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get job namespace: %v", err)
	}
	requireLabels(t, "namespace "+testJobNamespace, ns.Labels, map[string]string{
		kube.OwnerLabel:                      kube.OwnerValue,
		kube.InstallationLabel:               testIdentity.Installation,
		kube.PoolUIDLabel:                    string(f.runnerPool(testRunnerPoolName).UID),
		"pod-security.kubernetes.io/enforce": "restricted",
	})

	jobSA, err := f.client.CoreV1().ServiceAccounts(testJobNamespace).Get(ctx, "krunner-job", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get job ServiceAccount: %v", err)
	}
	if jobSA.AutomountServiceAccountToken == nil || *jobSA.AutomountServiceAccountToken {
		t.Fatalf("job ServiceAccount automountServiceAccountToken = %v, want false", jobSA.AutomountServiceAccountToken)
	}

	accounts := f.client.CoreV1().ServiceAccounts(testNamespace)
	if _, err := accounts.Get(ctx, "krunner-runner-ubuntu", metav1.GetOptions{}); err != nil {
		t.Fatalf("get runner ServiceAccount: %v", err)
	}

	quota, err := f.client.CoreV1().ResourceQuotas(testJobNamespace).Get(ctx, pools.JobQuotaName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get ResourceQuota: %v", err)
	}
	for name, want := range map[v1.ResourceName]string{
		v1.ResourceName("count/pods"): "2",
		v1.ResourceRequestsCPU:        "500m", v1.ResourceLimitsCPU: "2",
		v1.ResourceRequestsMemory: "512Mi", v1.ResourceLimitsMemory: "2Gi",
		v1.ResourceRequestsEphemeralStorage: "2Gi", v1.ResourceLimitsEphemeralStorage: "4Gi",
	} {
		got, ok := quota.Spec.Hard[name]
		if !ok {
			t.Fatalf("ResourceQuota hard %s missing (hard=%v)", name, quota.Spec.Hard)
		}
		if got.Cmp(resource.MustParse(want)) != 0 {
			t.Fatalf("ResourceQuota hard %s = %s, want %s", name, got.String(), want)
		}
	}
	requireJobPermissions(t, f)

	policies := f.client.NetworkingV1().NetworkPolicies(testJobNamespace)
	for _, name := range []string{pools.JobNetworkPolicyName, "builder-default-0", "builder-default-1"} {
		if _, err := policies.Get(ctx, name, metav1.GetOptions{}); err != nil {
			t.Fatalf("get NetworkPolicy %s/%s: %v", testJobNamespace, name, err)
		}
	}

	clientSecret, err := f.client.CoreV1().Secrets(testJobNamespace).Get(ctx, profile.BuildKitClientSecret, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get buildkit-client Secret: %v", err)
	}
	requireSecretKeys(t, clientSecret, profile.KeyCA, profile.KeyCert, profile.KeyKey)
}

func requireJobPermissions(t *testing.T, f *controllerFixture) {
	t.Helper()
	ctx := t.Context()
	name := "krunner-" + testIdentity.ReleaseHash() + "-plugin"
	role, err := f.client.RbacV1().ClusterRoles().Get(ctx, name, metav1.GetOptions{})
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
			if stringSetEqual(rule.Verbs, []string{"create", "get", "delete"}) {
				podsRule = true
			}
		case "pods/exec":
			if stringSetEqual(rule.Verbs, []string{"create"}) {
				execRule = true
			}
		}
	}
	if !podsRule || !execRule {
		t.Fatalf("plugin must have pods create/get/delete and pods/exec create: %+v", role.Rules)
	}

	binding, err := f.client.RbacV1().RoleBindings(testJobNamespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get RoleBinding: %v", err)
	}
	if binding.RoleRef.Kind != "ClusterRole" || binding.RoleRef.Name != name {
		t.Fatalf("plugin is not bound to ClusterRole %s", name)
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
}

func requireRunnerPods(t *testing.T, f *controllerFixture, jobImage string) {
	t.Helper()
	pods := f.runnerPods()
	if len(pods) != 2 {
		t.Fatalf("got %d runner Pods, want 2", len(pods))
	}
	seenShards := make(map[string]bool, 2)
	seenJobs := make(map[string]bool, 2)
	for i := range pods {
		pod := &pods[i]
		requireLabels(t, "runner Pod "+pod.Name, pod.Labels,
			testIdentity.Labels(kube.RoleRunner, testRunnerPoolName, string(f.runnerPool(testRunnerPoolName).UID)))

		jobID := pod.Annotations[kube.JobIDAnnotation]
		attempt := pod.Annotations[kube.JobAttemptAnnotation]
		handle := pod.Annotations[kube.JobHandleAnnotation]
		registrationID := pod.Annotations[kube.RegistrationIDAnnotation]
		repoID := pod.Annotations[kube.RepoIDAnnotation]
		shard := pod.Annotations[kube.BuildKitShardAnnotation]
		if jobID != "1" && jobID != "2" {
			t.Fatalf("runner Pod %s has job-id %q, want 1 or 2", pod.Name, jobID)
		}
		if attempt != "1" {
			t.Fatalf("runner Pod %s has job-attempt %q, want 1", pod.Name, attempt)
		}
		id, _ := strconv.ParseInt(jobID, 10, 64)
		if handle != testHandle(id, 1) {
			t.Fatalf("runner Pod %s has incorrect job handle", pod.Name)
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
		requireRunnerSecurity(t, pod)
		requirePlugin(t, f, pod, jobImage, shardIndex)
		requireRunnerCommand(t, f, pod, registrationID, handle)
		requireRunnerVolumes(t, pod)
		requireTokenSecret(t, f, pod.Name, registrationID, jobID, attempt)
	}
	if !seenShards["default-0"] || !seenShards["default-1"] {
		t.Fatalf("runner Pod builder shards = %v, want default-0 and default-1", seenShards)
	}
	if len(seenJobs) != 2 || !seenJobs["1"] || !seenJobs["2"] {
		t.Fatalf("runner Pod job IDs = %v, want 1 and 2", seenJobs)
	}
}

func requireRunnerSecurity(t *testing.T, pod *v1.Pod) {
	t.Helper()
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
}

func requirePlugin(t *testing.T, f *controllerFixture, pod *v1.Pod, jobImage, shardIndex string) {
	t.Helper()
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
	requireArgPair(t, "plugin "+pod.Name, plugin.Args, "--buildkit-client-secret", profile.BuildKitClientSecret)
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
}

func requireRunnerCommand(t *testing.T, f *controllerFixture, pod *v1.Pod, registrationID, handle string) {
	t.Helper()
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
		t.Fatalf("runner Pod %s runner args length = %d, want 6", pod.Name, len(runner.Args))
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
		t.Fatalf("runner Pod %s runner did not target the assigned job", pod.Name)
	}
	wantScript := `one-job --url "$1" --uuid "$2" --token-url file:///etc/runner/token --label "$3" --wait --handle "$4"`
	if !strings.Contains(runner.Args[0], wantScript) {
		t.Fatalf("runner Pod %s runner script = %q, want substring %q", pod.Name, runner.Args[0], wantScript)
	}
	requireMountPath(t, "runner "+pod.Name, runner.VolumeMounts, "/run/krunner", false)
	requireMountPath(t, "runner "+pod.Name, runner.VolumeMounts, "/etc/runner", true)
}

func requireRunnerVolumes(t *testing.T, pod *v1.Pod) {
	t.Helper()
	socketVol, ok := findPodVolume(pod, "socket")
	if !ok || socketVol.EmptyDir == nil {
		t.Fatalf("runner Pod %s socket volume = %+v, want emptyDir", pod.Name, socketVol)
	}
	configVol, ok := findPodVolume(pod, "config")
	if !ok || configVol.Secret == nil || configVol.Secret.SecretName != pod.Name {
		t.Fatalf("runner Pod %s: config must come from reservation Secret", pod.Name)
	}

	apiVol, ok := findPodVolume(pod, "api")
	if !ok || apiVol.Projected == nil {
		t.Fatalf("runner Pod %s api volume = %+v, want projected", pod.Name, apiVol)
	}
	saTokenSource, caSource := false, false
	for _, source := range apiVol.Projected.Sources {
		if source.ServiceAccountToken != nil && source.ServiceAccountToken.Path == "token" &&
			source.ServiceAccountToken.ExpirationSeconds != nil && *source.ServiceAccountToken.ExpirationSeconds == 3600 {
			saTokenSource = true
		}
		if cm := source.ConfigMap; cm != nil && cm.Name == "kube-root-ca.crt" && len(cm.Items) == 1 &&
			cm.Items[0].Key == "ca.crt" && cm.Items[0].Path == "ca.crt" {
			caSource = true
		}
	}
	if !saTokenSource || !caSource {
		t.Fatalf("runner Pod %s: missing scoped API token or kube-root-ca.crt", pod.Name)
	}
}

func requireTokenSecret(t *testing.T, f *controllerFixture, name, registrationID, jobID, attempt string) {
	t.Helper()
	tokenSecret, err := f.client.CoreV1().Secrets(testNamespace).Get(t.Context(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get token Secret %s: %v", name, err)
	}
	requireSecretKeys(t, tokenSecret, kube.KeyToken, "config.yml")
	requireLabels(t, "token Secret "+name, tokenSecret.Labels,
		testIdentity.Labels(kube.RoleRunner, testRunnerPoolName, string(f.runnerPool(testRunnerPoolName).UID)))
	if tokenSecret.Annotations[kube.RegistrationIDAnnotation] != registrationID ||
		tokenSecret.Annotations[kube.JobIDAnnotation] != jobID ||
		tokenSecret.Annotations[kube.JobAttemptAnnotation] != attempt {
		t.Fatalf("token Secret %s has wrong annotations, want registration=%s job=%s attempt=%s", name, registrationID, jobID, attempt)
	}
}

func requireRegistrations(t *testing.T, f *controllerFixture) {
	t.Helper()
	names := f.forgejo.registrationNames()
	descriptions := f.forgejo.descriptionSnapshot()
	if len(names) != 2 || len(descriptions) != 2 {
		t.Fatal("expected exactly two registrations")
	}
	for _, pod := range f.runnerPods() {
		digest := strings.TrimPrefix(pod.Name, kube.RunnerPodPrefix)
		if len(digest) != 24 || pod.Name != testIdentity.ReservationKey(pod.Annotations[kube.JobHandleAnnotation]) {
			t.Fatal("reservation is not keyed by handle")
		}
		secret, err := f.client.CoreV1().Secrets(testNamespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		name, marker := testIdentity.Registration(string(secret.UID), digest)
		if !slices.Contains(names, name) || !slices.Contains(descriptions, marker) {
			t.Fatal("registration does not match the reservation UID")
		}
	}
	if f.forgejo.rejectedEphemeralCount() != 0 {
		t.Fatalf("fake Forgejo rejected %d non-ephemeral registrations", f.forgejo.rejectedEphemeralCount())
	}
}

func TestDispatchUncertainInventoryOrRegistration(t *testing.T) {
	newFixture := func(t *testing.T) *controllerFixture {
		t.Helper()
		pool := testRunnerPoolCR(t, testRunnerPoolName, testRunnerLabel, testImage("job"), 1, "")
		jobs := []fixtureJob{{
			ID: 7, Attempt: 1, Handle: testHandle(7, 1), RepoID: 1,
			RunsOn: []string{testRunnerLabel}, Status: "waiting",
		}}
		return newControllerFixture(t, nil, []runtime.Object{pool}, jobs, nil)
	}

	t.Run("denied pod inventory", func(t *testing.T) {
		f := newFixture(t)
		f.api.denied["list pods"] = true
		if err := f.ctrl.ReconcileOnce(t.Context()); err == nil {
			t.Fatal("expected inventory failure")
		}
		delete(f.api.denied, "list pods")
		requireNoDispatch(t, f)
	})

	t.Run("lost registration reply", func(t *testing.T) {
		f := newFixture(t)
		f.forgejo.mu.Lock()
		f.forgejo.loseRegistration = true
		f.forgejo.mu.Unlock()
		if err := f.ctrl.ReconcileOnce(t.Context()); err == nil {
			t.Fatal("expected registration failure")
		}
		if got := f.forgejo.registrationCount(); got != 1 {
			t.Fatalf("registrations = %d, want one attempt without retry", got)
		}
		if slices.Contains(f.api.writes, "create pods") {
			t.Fatal("attempted to launch a runner without confirmed credentials")
		}
	})
}
