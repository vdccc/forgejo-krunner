# Your first ForgejoRunner

[Install the operator once](../charts/forgejo-krunner-operator/README.md#install).
Helm does not register a runner. Each `ForgejoRunner` adds one polling daemon,
one job slot and an isolated namespace for short-lived job Pods. The existing
Forgejo daemon and KRunner plugin still run the jobs. No builder is required.

## 1. Administrator: allow a repository

Copy [instance.yaml](operator/instance.yaml) and [runner.yaml](operator/runner.yaml)
to a working directory. Replace the HTTPS URL and **both** occurrences of
`example/project`. These examples use the chart's `krunner-system` credential
namespace and a watched control namespace, `ci-runners`. Choose **one** identity
before applying anything. The runner's instance, repository and registration
are immutable.

**New runner (default examples).** Store the repository owner's API token as
key `token` in Secret `krunner-system/forgejo-project-owner` via your secret
manager. Use `write:repository` scoped to the exact repository (verified with
Forgejo 17.0.3). If denied, check ownership and Actions settings or import a
runner instead of widening permissions. Never put tokens in Helm, Git or CRs.

**Existing runner (no API token).** Store the runner's connection token, **not**
a registration token, in key `token` of Secret `ci-runners/legacy-runner`.
An optional `uuid` key must match the granted UUID. In the instance grant
replace `apiTokenSecretName` with this entry using the actual Forgejo UUID:

```yaml
existingRunners:
  - namespace: ci-runners
    secretName: legacy-runner
    uuid: "00000000-0000-4000-8000-000000000001"
```

In the runner spec replace the entire `registration` section with:

```yaml
registration:
  existingSecret:
    name: legacy-runner
```

If another daemon still polls that UUID, set `spec.suspend: true` **before**
applying the runner and follow [the cutover steps](#migrate-or-roll-back).
The operator owns neither the imported Secret nor the remote registration.

For private Forgejo or registries see [trust and egress](operator-recovery.md#network-and-trust).
Review the example as a new cluster-scoped instance; merge grants deliberately
if an instance already exists. The administrator runs:

```sh
kubectl apply -f instance.yaml
```

## 2. Runner owner: start and verify

Authors need permission on `ForgejoRunner` in the control namespace only.
Use a distinct bare `label` for the canary, not the plugin's `:k8s://ubuntu`
suffix. For an active runner:

```sh
kubectl apply -f runner.yaml
kubectl -n ci-runners wait --for=condition=Ready forgejorunner/project --timeout=5m
kubectl -n ci-runners get forgejorunner project
```

`Ready` means the Deployment is available, **not** that Forgejo received a
heartbeat. [Read the reason and recovery steps](operator-recovery.md) if it
stalls. Check the runner is online in the repository. Copy [smoke.yml](operator/smoke.yml)
to `.forgejo/workflows/krunner-smoke.yml` on the trusted repository's default
branch and dispatch it manually. Its two steps share a file without checkout
or external actions. Expect a successful job and, for an administrator watching
Pods in `status.jobNamespace`, one job Pod that disappears afterwards.

Then test actual checkout and dependencies using [approved egress](operator-recovery.md#network-and-trust).
To add a second runner, use another name and a fresh managed or separately
approved identity. Never share a connection token between polling daemons.

## Add a persistent BuildKit cache

Only for reviewed builds. Every job on this runner receives the builder's
mTLS client key. The rootless builder uses a separate namespace with security
exceptions and stays running between jobs. This cache is for BuildKit layers,
not Actions caches or the job workspace.

1. Install cert-manager and verify namespaced Issuers and Certificates work.
   Upgrade the operator with the complete original values plus
   `--set buildkit.enabled=true`. Set `clusterDomain` if not `cluster.local`.
2. Administrator: set `allowBuildKit: true` on the repository grant and
   authorize builder dependencies separately via `buildKitEgress`.
3. Runner owner: add this to `spec` and reapply the runner:

```yaml
buildKit:
  cacheSize: 10Gi
  retainCache: true
  # storageClassName: fast-rwo  # omit for the cluster default
```

`buildKit: {}` requests 6Gi by default **without** retention. Size the RWO
claim before creation. Cache storage is not a guarantee of unpruned layer
bytes: BuildKit's default garbage collection uses the mounted filesystem size
and policy caps. [Check binding and retention before changing storage](operator-recovery.md#builder-and-cache).

When `BuildKitReady` is true for the current generation, read the endpoint:

```sh
kubectl -n ci-runners get forgejorunner project -o jsonpath='{.status.buildKitEndpoint}{"\n"}'
```

Set the repository variable `BUILDKIT_HOST` to that value. Append this step
to the canary. `debug workers` checks connectivity and mTLS, **not** persistence.
The local build uses the earlier marker and needs no registry or push:

```yaml
- name: Check builder and cache
  env:
    BUILDKIT_HOST: ${{ vars.BUILDKIT_HOST }}
  run: |
    buildctl --addr "$BUILDKIT_HOST" --tlsdir /etc/buildkit debug workers
    mkdir context
    cp marker context/
    printf 'FROM scratch\nCOPY marker /marker\n' > context/Dockerfile
    buildctl --addr "$BUILDKIT_HOST" --tlsdir /etc/buildkit build \
      --progress plain --frontend dockerfile.v0 --local context=context \
      --local dockerfile=context --output type=local,dest=out
    test "$(cat out/marker)" = hello
```

Dispatch once. In `status.builderNamespace` record the `buildkit` PVC's UID.
While idle, have the administrator restart **only the dedicated canary
builder** and wait for its replacement Pod. Verify the same bound PVC UID.
Dispatch the identical workflow again and check for `CACHED` on `COPY marker`.

## Migrate or roll back

1. Keep the old Helm or k0s Chart release and its configuration. Install the
   operator separately. Map legacy `extraJobEgress` into grants. Prefer a new
   canary identity first. Check checkout, job cleanup and, if enabled, a test
   build with the **new** endpoint. Snapshot the old PVC before pruning:
   disabling or uninstalling the old chart removes the claim. New runners
   never adopt it.
2. For an imported UUID, stage the new runner suspended. Wait for old jobs to
   finish, stop the old daemon and prevent GitOps restarting it. Verify the
   old Pod is gone. Set `spec.suspend: false`, reapply and verify the canary.
   Route production workflows to the tested label only after success.
3. To roll back, suspend the new runner, verify its Pod exits and jobs stop,
   restore the old endpoint, workflow label and Helm release, then resume
   polling. Keep old credentials and storage through the rollback window.
   [Remove the new runner safely](operator-recovery.md#deletion-and-blocked-cleanup)
   only when ready.

## Test without your cluster

Run `go test ./...` for the controller, registration client, workload and TLS
fixtures, and the unchanged job package. For API-server admission and manager
integration tests, set `KUBEBUILDER_ASSETS` to an extracted Kubernetes envtest
distribution (tested Kubernetes 1.33 and 1.36) and run:

```sh
KRUNNER_HELM="$(command -v helm)" go test -count=1 ./api/v1alpha1 ./cmd/krunner-operator
charts/forgejo-krunner-operator/tests/render.sh
```

With `KRUNNER_HELM`, the manager uses the rendered ServiceAccount's actual
permissions against the disposable API server. It does not need your
`kubeconfig`. An API-server fixture does not run Pods or enforce real CNI
traffic, so the first canary must still verify job drain behavior, networking
and storage on your target cluster.

For the optional BuildKit manager test, set `KRUNNER_CERT_MANAGER_CRDS` to a
directory containing the official `Certificate` and `Issuer` CRD YAML files
(tested with cert-manager v1.21.3). The test installs those schemas and supplies
synthetic signed leaves. It verifies reconciliation against the API, not actual
cert-manager issuance or BuildKit execution. For the real Forgejo API test, set
`KRUNNER_TEST_FORGEJO` to an absolute path to a verified Forgejo 17.x binary.
The test starts its own loopback TLS/SQLite fixture with temporary identities
and never connects to an existing Forgejo server.
