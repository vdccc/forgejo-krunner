# Operate and migrate runner instances

Start with the [operator chart](../charts/forgejo-krunner-operator/README.md).
The operator manages the runner and its dependencies. The stock Forgejo daemon
and existing KRunner plugin still execute jobs in fresh, restricted Pods. There
is one polling daemon and one job slot per runner. Job Pods exist only while
there is work; BuildKit, if enabled, is a separate always-on builder.

## First runner

In this example, Helm uses `krunner-system` for the controller and credentials,
and watches the pre-created `ci-runners` namespace. Only cluster administrators
should edit instances, bindings, policies, and Secret references. Give runner
authors access to `ForgejoRunner` objects only.

On Forgejo 17.x, use a repository owner’s `write:repository` token scoped to
the exact repository. This combination was verified against Forgejo 17.0.3.
If your server denies that token, use an existing runner Secret instead of
automatically widening the token. Place the API token in the `token` key of a Kubernetes Secret named
`forgejo-project-owner` in the credential namespace. Use a secret manager or
local provisioning to create the Secret; do not paste it into Helm, the CR, or
Git. Do not mount that token into a runner or job.

```yaml
apiVersion: krunner.vdccc.github.io/v1alpha1
kind: ForgejoInstance
metadata:
  name: forge
spec:
  baseURL: https://forgejo.example.org
  grants:
    - repository: example/project
      namespaces: [ci-runners]
      apiTokenSecretName: forgejo-project-owner
---
apiVersion: krunner.vdccc.github.io/v1alpha1
kind: ForgejoRunner
metadata:
  name: project
  namespace: ci-runners
spec:
  instanceRef: forge
  repository: example/project
  label: krunner-canary
  registration:
    managed: true
```

The example denies job traffic except DNS until you add administrator-approved
`jobEgress`. For private Forgejo or a NAT/ingress path, authorize the *actual
destination seen by your CNI*. This is an example of a k0s installation that
translates public HTTPS to a Traefik Pod's 8443 port; merge this into its
repository grant. A local Forgejo Service can use the same structure with the
Forgejo namespace and actual Forgejo Pod labels/port (for example 3000 in k3d).
Add dependencies and registries as needed; use `buildKitEgress` separately to
authorize access initiated by the builder. Do not assume Kubernetes
NetworkPolicy matches DNS names or always observes the pre-NAT port.

```yaml
jobEgress:
  - to:
      - namespaceSelector:
          matchLabels:
            kubernetes.io/metadata.name: traefik
        podSelector:
          matchLabels:
            app.kubernetes.io/name: traefik
    ports:
      - protocol: TCP
        port: 8443
```

If the Forgejo API uses an internal CA, set `spec.caConfigMapName` on the
instance to a trusted ConfigMap with a `ca.crt` key in the credential
namespace. The operator validates HTTPS rather than bypassing trust. This
setting does not rewrite job image trust for Git, Node, or other tools; bake
that trust into the approved job image where required. For image pull auth,
refer to a dedicated **pull-only** Docker config Secret from `jobPullSecret`
on the grant, not a workflow's image-push credential.

## Attach an existing runner

Keep the old runner UUID and connection token (not a registration token).
Put the Secret in the runner control namespace, using the existing `token`
key and optionally the `uuid` key. For a token-only Secret put `uuid` in the
CR's `existingSecret` reference. Restrict the Secret to this one identity.

Replace `registration: {managed: true}` with the following. On the repository
grant, add
`existingRunners: [{namespace: ci-runners, secretName: legacy-runner, uuid: "00000000-0000-4000-8000-000000000001"}]`
with the actual registered UUID. An API credential is not required in this
mode. The operator does not own the original Secret or remote registration.
It will not intentionally start two operator-managed consumers of the same
existing identity; it cannot detect or stop an independently deployed daemon.

```yaml
registration:
  existingSecret:
    name: legacy-runner
    # uuid: "00000000-0000-4000-8000-000000000001" # only if Secret has no uuid key
```

## Side-by-side rollout (Helm or k0s Chart)

1. Leave the old Helm release in place. In k0s install the operator as a
   **separate** Chart/release and give it a new install namespace. Keep cert-manager
   available. Move old `extraJobEgress` settings into the administrator's
   instance grants and canary the correct ingress/DNS path.
2. Start a newly registered runner with a canary label, distinct UUID and fresh
   jobs namespace. Run a small workflow on that label: check out the repo,
   preserve a file across two steps, and observe job Pod cleanup. For BuildKit,
   opt in on chart, grant and runner; set the workflow's `BUILDKIT_HOST` from
   `status.buildKitEndpoint` and test a disposable image build.
3. For an existing UUID, set the new CR to `suspend: true` while the old
   release is still polling. Drain and stop the old daemon first, including its
   GitOps controller's ability to restart it. Then unsuspend the new CR. Do not
   let the old and new daemons poll simultaneously. The old chart does not
   necessarily have the operator's configured drain period; plan its cutover
   for an idle window and verify no job is running.
4. Save the old chart configuration and protect/snapshot the **old** PVC before
   uninstall or pruning. The legacy chart removes its claim when disabled or
   uninstalled. New builders use a separate per-runner PVC and don't adopt the
   old cache. For rollback, suspend the new runner, wait for the Pod to exit,
   restore the old release/endpoint, then resume it. Keep old credentials and
   storage until the rollback window closes.

## Rotation, deletion and recovery

- A valid change to an existing runner's token rolls its Deployment under
  `Recreate`. Change a managed runner's `credentialRevision` to replace its
  registration after drain. An API token rotation is independent of the runner
  token. Revoking a grant stops the affected runner. Don't delete the
  instance/credential while managed finalization still needs it.
- When a create result cannot be recovered, inspect the exact repository and
  recorded attempt marker. The returned runner token is not recoverable through
  GET. Resolve ambiguous state with an administrator, not another blind POST.
  Treat `Ready` as Kubernetes availability, not proof the Forgejo UI has seen
  the runner; verify a real canary workflow before cutover.
- For BuildKit, cert-manager renews leaves; the controller copies validated
  leaf pairs plus public trust data on events. The CA private key never goes
  to build or job Pods. Client-only same-CA changes don't roll the runner.
  Server/CA changes may require a bounded drain and builder restart. For CA
  key rotation, issue both new leaves under the replacement CA before resuming.
- Delete the runner CR **while the controller is still installed**. Managed
  registrations are removed only when ownership can be verified; existing
  registrations are left alone. Clean up the old release separately. If the
  instance is temporarily inaccessible, resolve `CleanupBlocked` before
  tearing down the operator. In a deliberate orphaning emergency, an
  administrator can annotate the original instance with
  `krunner.vdccc.github.io/orphan-registration: <runner-resource-uid>`.
  Remove the annotation afterwards and remove the recorded remote registration
  manually when access returns. This skips remote deletion, not local cleanup.
- Explicit `buildKit.retainCache: true` keeps the builder namespace and claim
  for manual recovery after removing the builder and its credentials/access.
  Fresh runner UIDs do not reuse retained claims automatically. Without
  retention the operator removes its builder namespace; the backing volume
  then follows the storage class's reclaim policy.

For release packages use the separately versioned
`oci://ghcr.io/vdccc/charts/forgejo-krunner-operator` chart once published.
The legacy chart remains available for rollback. See the chart README for
explicit CRD upgrades and how to build a source package.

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
