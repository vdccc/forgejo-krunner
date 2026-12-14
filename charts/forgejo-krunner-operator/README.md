# Forgejo KRunner operator chart

Install **once per cluster**. Helm installs the two CRDs, one Go controller and its RBAC. It never creates a runner, registers an identity, or takes a Forgejo token in values. A cluster administrator creates `ForgejoInstance` grants; authorized users create namespaced `ForgejoRunner` objects. Keep the existing per-runner Helm chart separate during migration.

## Install

Requirements: Kubernetes 1.33+ with Linux amd64 nodes, a CNI enforcing NetworkPolicy, and Helm 3.19+ or compatible. For managed registration, confirm repository owner access and the repository runner API on the target Forgejo 17.x server. Providing an approved existing runner Secret does not require the operator to register another identity.

Use a separate trusted runner control namespace. These examples use `ci-runners` for runners and `krunner-system` for the operator and credentials. If overriding `credentialNamespace`, pre-create it too. Create the control namespace once if necessary:

```sh
kubectl create namespace ci-runners
```

**Choose one install method.** Use a release that explicitly includes `forgejo-krunner-operator.tgz`, not the per-runner `forgejo-krunner.tgz`. Set `VERSION` to the published chart version without the leading `v`:

```sh
helm upgrade --install krunner oci://ghcr.io/vdccc/charts/forgejo-krunner-operator \
  --version "${VERSION:?}" --namespace krunner-system --create-namespace \
  --set-string 'runnerNamespaces[0]=ci-runners' --wait --timeout 5m
```

**From source** (including before an operator release): [build all three images](#build-and-validate-a-source-package) from this checkout. Export their full `registry/path/image@sha256:…` references, then run from the repository root:

```sh
helm upgrade --install krunner charts/forgejo-krunner-operator \
  --namespace krunner-system --create-namespace \
  --set-string 'runnerNamespaces[0]=ci-runners' \
  --set-string operatorImage="${OPERATOR_IMAGE:?}" \
  --set-string pluginImage="${PLUGIN_IMAGE:?}" \
  --set-string jobImage="${JOB_IMAGE:?}" \
  --wait --timeout 5m
```

`kubectl -n krunner-system rollout status deployment/krunner-operator` checks the controller only. **Next: [create and test the first runner](../../docs/operator-migration.md)** or [diagnose a failure](../../docs/operator-recovery.md). An empty runner list is expected until you apply a runner.

To allow more namespaces, add `--set-string 'runnerNamespaces[1]=another-team'` and explicitly grant each approved repository to that namespace in its instance. For a private operator image set `imagePullSecrets[0].name` to an existing pull Secret in the operator namespace. This is separate from the runner's registry access.

### Permissions and isolation

- Restrict control namespaces to the operator and trusted administrators. Give runner authors access to the runner CR **only**, not to Pods, workloads, role bindings, Secrets or the instance. Kubernetes Pod creation can indirectly expose Secrets and service accounts. Do not mix unrelated credentials into the watched namespaces. The operator watches Secret metadata there; Kubernetes RBAC still authorizes full reads.
- The manager never receives the job role itself. It may bind only the fixed `krunner-job-manager` ClusterRole by explicit `bind` permission, using a RoleBinding in the generated job namespace. That role grants the plugin Pod create/get/list/delete and exec create; job Pods get no API credentials. Do not assign the role through a ClusterRoleBinding.
- This is a **trusted cluster-level manager**, not a sandbox boundary. Dynamic provisioning requires privileges including creation and deletion of namespaces, creation of RoleBindings and creation of Secrets. Kubernetes RBAC cannot limit `create` by resource name or namespace label. Direct Secret read/update/delete outside configured namespaces is restricted to fixed destination names. For stricter isolation, enforce namespace, identity and workload restrictions with admission policy before installation.
- Job egress needs explicit administrator grants for private Forgejo, registries, Git dependencies and custom DNS as applicable. Verify CNI, resolver labels and service translation in a canary. Do not use runner labels as an authorization control.

### Optional BuildKit

Install cert-manager and confirm that namespaced Issuers and Certificates work first. Enable `buildkit.enabled=true` on the Helm release, grant the exact repository `allowBuildKit: true`, then opt the runner into `spec.buildKit`. Adjust `clusterDomain` if it is not `cluster.local`. The builder runs in its own namespace with security exceptions; the job namespace stays restricted. Every job on this runner receives the client key. Use only with reviewed workflows. Set the workflow's `BUILDKIT_HOST` from the runner's `status.buildKitEndpoint`; keep the existing TLS mount paths. No Python sync Job or CronJob is installed. See [cache sizing, retention and a connectivity check](../../docs/operator-migration.md#add-a-persistent-buildkit-cache).

## Upgrade and remove

1. If upgrading an earlier operator preview, [check existing Secret keys and UUID grants](../../docs/operator-recovery.md#preview-upgrades) first. Back up CRs and protect the required credentials and cache data. Read the CRD changes before applying them. Helm's `crds/` mechanism does not upgrade existing CRDs automatically. For a reviewed, backwards-compatible update from the checkout, run `kubectl apply --server-side -f charts/forgejo-krunner-operator/crds/` before upgrading the chart. Resolve any field conflicts deliberately.
2. Upgrade the release using the complete desired values and digest pins. Test a canary first. Keep the old credential namespace, instance grants, and operator permissions available through any drain and deregistration. Never run two daemons against the same UUID.
3. Before removing a control namespace from the watch list, delete its runners and wait for their finalizers. Before disabling BuildKit globally or removing cert-manager, remove the builders from all runner specs and verify cleanup. A retained PVC requires its namespace; a retained backing PV alone does not provide automatic reuse.
4. To uninstall, delete all managed runner CRs and wait for finalization **before** removing instances, credentials, the Helm release or its namespace. Resolve blocked remote cleanup rather than force-removing finalizers. Helm leaves CRDs behind. Removing a CRD deletes its remaining CRs.

## Build and validate a source package

From a clean checkout, publish images from the same commit to your own registry. Use the existing plugin and Ubuntu job Dockerfiles as well as the new operator Dockerfile:

```sh
tag=$(git rev-parse HEAD)
for entry in operator:forgejo-krunner-operator plugin:forgejo-krunner ubuntu:ci-ubuntu; do
  image="${REGISTRY_PATH:?}/${entry#*:}:$tag"
  docker buildx build --platform linux/amd64 --push -f "build/${entry%:*}.Dockerfile" -t "$image" .
  docker buildx imagetools inspect "$image"
done
```

Use the resulting `registry/path/image@sha256:…` references in the installation command. To package locally, run:

```sh
charts/forgejo-krunner-operator/tests/render.sh
helm package charts/forgejo-krunner-operator
```

The render check uses synthetic digests and does not contact a cluster. It lints both feature modes, renders the packaged chart including both CRDs, checks operator-only installation and rejects invalid namespace, DNS and image settings. Run a real canary with the target admission policy, storage class and network plugin before switching production traffic.
