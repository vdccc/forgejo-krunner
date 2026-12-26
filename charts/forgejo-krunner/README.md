# Forgejo KRunner Helm chart

Use this chart for trusted Forgejo Actions workloads on Kubernetes 1.33+ (Linux amd64, enforced NetworkPolicy). It runs one `Recreate` controller per dedicated control namespace, one Forgejo scope and one trust domain. Do not send unreviewed fork PRs to it. Runner v13.3.0 interprets each job; its plugin is a native sidecar, never a separate installation. The controller creates no standing runners.

## Install a release

Use Helm 3.20.2, `kubectl` and Forgejo 15+ with Actions enabled. Check the [release](https://github.com/vdccc/forgejo-krunner/releases) for a matching version. Set `VERSION` without `v` and `FORGEJO_URL` to your HTTPS base URL. Replace `owner/project` below. Supply `FORGEJO_TOKEN` securely with shell tracing off. For private endpoints, follow [the preparation steps](#private-endpoints-and-images) first. For an old chart with flat values, use the [one-time migration](https://github.com/vdccc/forgejo-krunner#migrate-the-legacy-controller), not an ordinary upgrade.

```sh
CHART=oci://ghcr.io/vdccc/charts/forgejo-krunner
helm show values "$CHART" --version "${VERSION:?}"
kubectl create namespace krunner
printf %s "${FORGEJO_TOKEN:?}" | kubectl -n krunner create secret generic forgejo-token --from-file=token=/dev/stdin
unset FORGEJO_TOKEN
helm upgrade --install krunner "$CHART" -n krunner --version "$VERSION" \
  --set-string forgejo.url="${FORGEJO_URL:?}" \
  --set-string forgejo.scope=repo:owner/project --wait --timeout 12m
helm test krunner -n krunner --logs
kubectl -n krunner get runnerpools,buildkitpools
```

A packaged release needs only `forgejo.url` and `forgejo.scope` plus the existing Secret. The source chart has empty `images.plugin` and `images.job`; use the [packaging instructions](https://github.com/vdccc/forgejo-krunner#install-from-source). To install a verified local archive, substitute the `.tgz` path for `"$CHART"` and omit `--version`.

The controller needs a Forgejo **API access token** authorized for job and runner lists and ephemeral runner creation and deletion. It is not a runner registration token. Use a dedicated account. Start with `write:repository` for `repo:owner/project`, `write:user` for `user`, `write:organization` for `org:team` or `write:admin` for `admin`. Account permissions and token restrictions still apply. See [scope evidence and caveats](https://github.com/vdccc/forgejo-krunner#forgejo-permissions). Use the base URL, not `/api/v1`; subpaths are supported, credentials, query strings, fragments and redirects are not. HTTP exposes credentials and is limited to private or development endpoints.

The default pool is `ubuntu`, label `ubuntu-latest`, one slot. An idle Ready pool with no Runner Pods is normal. Helm test checks nonpaused managed pools at their current generation, reads the queue, registers one ephemeral runner, verifies it and deletes it. **It does not run a job.** Dispatch the [two-step smoke workflow](https://github.com/vdccc/forgejo-krunner#run-a-first-workflow) and verify both its result and cleanup.

## Values and limits

Use `helm show values` for the chosen version. Keep all nonsecret overrides together in a file (`VALUES` below) and supply `-f "$VALUES"` on every install or upgrade. Unknown keys and old flat values are rejected. The [examples](https://github.com/vdccc/forgejo-krunner/tree/main/examples) use the same schema; select the source tag matching your package.

| Setting | Meaning |
| --- | --- |
| `forgejo.existingSecret.name` / `.key` | Control namespace Secret `forgejo-token`, key `token`. The controller and test hook mount this key; no plaintext value in Helm. |
| `forgejo.caConfigMap` | Optional control namespace ConfigMap with public PEM key `ca.crt`. |
| `images.plugin`, `.job`, `.runner`, `.buildkit` | Full image names ending in `@sha256:` plus 64 lowercase hex characters. Plugin image includes the controller. Use matching plugin and launcher versions. |
| `controller.logLevel` | `debug`, `info` (default), `warn` or `error`. |
| `controller.pollInterval`, `.resyncInterval`, `.sweepInterval` | Queue polling `2s` (minimum `1s`), infrastructure refresh `10m`, registration inventory `5m`. Use positive Go durations. |
| `runner.name`, `.label`, `.maxConcurrent`, `.timeoutSeconds` | Pool name, single workflow label, 1–64 concurrent attempts, 60–86400 seconds (default 2700, capped by Runner's shorter lifetime). |
| `runner.paused` | Stop new dispatch and let running attempts finish; retain the pool. `controller.suspended` stops the entire controller, including cleanup. Reserve suspension for migration or UID handoff. |
| `buildkit.enabled` | `false` by default. `true` creates `buildkit.name` (default `default`) and automatically binds the default runner when enabled. |
| `runnerPools`, `buildkitPools` | Additional name-to-spec maps. Turn **both** default `enabled` switches off for a custom topology. Only an explicit `runnerPools.<name>.buildkitPool` binds a named pool. |

Pool names are lowercase DNS labels of 1–40 characters. Workflow labels must be unique, match `[A-Za-z0-9][A-Za-z0-9._-]{0,62}` and be requested one at a time. Scope segments use letters, digits, `.`, `_` or `-`, excluding `.` and `..` alone. Labels do not separate trust domains.

Named RunnerPools require `label` and `maxConcurrent`; `image` defaults to `images.job`. Named BuildKitPools require `shards`, `slotsPerShard` and `storageSize`; optional `storageClassName` and `cacheRetention` are **flat** fields. Both kinds accept `paused`. Do not repeat a default pool name in its additional map. A reference to a missing external builder blocks dispatch with `BuilderUnavailable`.

### Resources and placement

Use `resources.requests` and `resources.limits` at the paths below. Omitted entries keep these defaults, in CPU / memory / ephemeral storage order. Use positive Kubernetes quantity **strings** (quote whole numbers). Requests cannot exceed limits.

| Values path | Requests | Limits |
| --- | --- | --- |
| `controller` and `runner.runner` | `100m` / `128Mi` / unset | `1` / `512Mi` / unset |
| `runner.plugin` | `50m` / `64Mi` / unset | `500m` / `256Mi` / unset |
| `runner.job` | `250m` / `256Mi` / `1Gi` | `1` / `1Gi` / `2Gi` |
| `buildkit` | `250m` / `512Mi` / unset | `2` / `3Gi` / unset |

`runner.job.workspaceSize` (default `1Gi`) covers `/shared`, including `runner.temp` at `/shared/tmp`. `runner.job.tmpSize` (`256Mi`) covers `/tmp`. Their sum must fit the job ephemeral-storage limit; leave room for logs. The job namespace quota reflects the profile and concurrency. The same settings apply under each named spec. Use `nodeSelector` and `tolerations` on controller, runner, job and builder, not the plugin: it shares Runner placement. Match job and Runner architectures. The distributed target is Linux amd64.

### Custom job images

Extend the matching Ubuntu image by digest or build from `build/ubuntu.Dockerfile` at the same revision as `images.plugin`. Include the exact `/usr/local/bin/krunner-job` launcher; an old launcher cannot report completion using the new protocol. Preserve `/bin/sh`, `mkdir`, `sleep infinity`, Bash and tools your actions use. Run as UID/GID 1000 with a read-only root and writable `/shared` and `/tmp`. Pin the resulting digest in `images.job` or `runnerPools.<name>.image`. Do not set workflow `container`, services, added capabilities, privilege, arbitrary Pod specs or host mounts. Docker actions are unsupported.

### Rootless BuildKit

Enable it with `--set buildkit.enabled=true` in addition to the complete install values. The control namespace must permit rootless workers with user namespaces, unconfined AppArmor/seccomp and no BuildKit process sandbox. Isolate these workers from sensitive workloads. Treat everyone using the same builder, cache and client certificates as trusted. Do not relax job namespace security.

- `buildkit.shards` and `buildkit.slotsPerShard` each accept 1–16 and default to 1. Each shard is one worker, one Service and one ReadWriteOnce PVC. Slots share that worker. The scheduler prefers the repository's shard and can use another ready shard with a free slot.
- `buildkit.storage.size` defaults to `32Gi` per shard. Set `buildkit.storage.storageClassName` or provide a default StorageClass. Expansion requires compatible storage; shrinking or changing class in place is unsupported. GC reserves 10%, targets 10% free and caps usage at 70%.
- `buildkit.storage.retention` defaults to `Retain`. `Delete` requests removal of verified claims **after drain**, including on shard reduction, pool removal and uninstall. Select and verify this policy **before** removing a pool. Back up important data separately.
- The controller issues and renews mTLS credentials, draining consumers before rotation. Bound jobs receive the selected `BUILDKIT_HOST` and `/etc/buildkit/{ca,cert,key}.pem`. Policy permits the assigned shard on TCP 1234. Do not supply static keys, a fixed builder host or a CA signing key. A local readiness probe checks for a worker; run an actual build to verify job-to-worker TLS and registry access.

## Private endpoints and images

Helm's registry login, node trust and pull credentials, Forgejo API access and workflow package publishing are separate. A login on your workstation does not authenticate kubelets. For a private OCI chart, use a read-only credential and the exact registry host:

```sh
printf %s "${CHART_TOKEN:?}" | helm registry login "${REGISTRY_HOST:?}" --username "${CHART_USER:?}" --password-stdin
CHART="oci://$REGISTRY_HOST/${REGISTRY_OWNER:?}/charts/forgejo-krunner"
```

Provide the issuing CA to Helm and the nodes' container runtimes separately where needed. For Forgejo HTTPS, create a ConfigMap in the control namespace before installation:

```sh
kubectl -n krunner create configmap forgejo-ca --from-file=ca.crt="${CA_FILE:?}"
```

Use a PEM certificate chain, **never** a private key. The controller adds it to system trust and provides a public bundle for Runner, jobs and BuildKit. Git, Node and TLS clients receive `GIT_SSL_CAINFO`, `NODE_EXTRA_CA_CERTS` and `SSL_CERT_FILE`. For CA rotation, overlap old and new roots while clients pick up the change, then remove the retired root. Do not disable TLS verification.

The default job policy allows DNS to `kube-system` Pods with `k8s-app: kube-dns` on TCP/UDP 53 and IPv4 HTTPS on TCP 443 excluding RFC1918 and link-local addresses. Add narrow `network.extraJobEgress` rules for internal endpoints or a different resolver. The following fixture uses Service port 443 and Pod port **8443**. Match the destination your CNI enforces; avoid broad rules that also admit other builder shards.

```yaml
forgejo:
  url: https://forgejo.fixture.svc
  scope: repo:krunnerci/smoke
  caConfigMap: forgejo-ca
network:
  extraJobEgress:
    - to:
        - namespaceSelector:
            matchLabels: {kubernetes.io/metadata.name: fixture}
          podSelector:
            matchLabels: {app: forgejo}
      ports: [{protocol: TCP, port: 8443}]
imagePullSecrets: [{name: registry}]
runner: {paused: true}
```

For **private images**, use that paused configuration and a Docker config containing only the required pull credentials, not a credential-helper reference. For multiple pools, pause each one. The chart and controller reference Secret names; neither copies credentials. Seed the control namespace first. After install, read the job namespaces from status and seed each one before resuming:

```sh
create_pull_secret() {
  kubectl -n "${1:?}" create secret generic registry --type=kubernetes.io/dockerconfigjson \
    --from-file=".dockerconfigjson=${DOCKER_AUTH_FILE:?}"
}
create_pull_secret krunner
helm upgrade --install krunner "$CHART" -n krunner --version "${VERSION:?}" -f "${VALUES:?}" --wait --timeout 12m
kubectl -n krunner get runnerpools -o custom-columns=POOL:.metadata.name,NAMESPACE:.status.jobNamespace
JOBS=$(kubectl -n krunner get runnerpool ubuntu -o jsonpath='{.status.jobNamespace}')
create_pull_secret "${JOBS:?wait for namespace assignment}"
helm upgrade krunner "$CHART" -n krunner --version "$VERSION" -f "$VALUES" --set runner.paused=false --wait --timeout 12m
helm test krunner -n krunner --logs
```

Record the resumed setting in your file. For a private Forgejo endpoint with public images, omit `imagePullSecrets` and the pause if no seeding is required. With custom image repositories, supply all changed references by digest.

## Namespace grants and RBAC

By default `rbac.mode=restricted`. The installer, not the controller, creates the job namespaces, Roles and RoleBindings. The controller cannot create or edit namespaces or grant itself access. Job namespaces default to `krunner-jobs-<first 8 hash characters>-<pool>`, where the release hash is the first 12 lowercase hex characters of SHA-256 over `namespace/release`. Read `.status.jobNamespace` rather than guessing it. The UID of the immutable `<release>-identity` ConfigMap identifies this particular installation. Do not replace it.

For an existing, dedicated namespace, enforce `pod-security.kubernetes.io/enforce=restricted` and set `grants.ubuntu: {namespace: ci-ubuntu, createNamespace: false}`. The chart supplies the grant marker and RBAC by default. Never reuse a namespace between pools or use `default`, `kube-*` or the control namespace. Keep grants and role bindings in place through retirement.

### Controller-only and external pools

Set `runner.enabled=false`, `buildkit.enabled=false` and leave both additional pool maps empty. This installs the same controller with no chart-managed pools, **not** a standalone plugin. Without pools, authenticated inventory and the Helm registration test still work, but no jobs can run. In restricted mode declare one grant per external RunnerPool. For example, include this in the install values alongside `forgejo`:

```yaml
runner: {enabled: false}
buildkit: {enabled: false}
grants:
  checks: {namespace: ci-checks, createNamespace: true}
```

After installation, use the release label from Helm notes or the identity ConfigMap. An external CR lives in the **control** namespace, with that label and no Helm ownership annotations. Unlike `runnerPools` entries, an external RunnerPool needs an explicit job digest. For a packaged chart, this example uses `jq` to retrieve it:

```sh
HASH=$(kubectl -n krunner get configmap krunner-identity -o jsonpath='{.metadata.labels.krunner\.forgejo\.org/release}')
JOB_IMAGE=$(helm get values krunner -n krunner --all -o json | jq -er '.images.job')
kubectl create -f - <<EOF
apiVersion: krunner.forgejo.org/v1alpha1
kind: RunnerPool
metadata:
  namespace: krunner
  name: checks
  labels:
    krunner.forgejo.org/release: "${HASH:?}"
spec:
  label: ubuntu-latest
  maxConcurrent: 1
  image: "${JOB_IMAGE:?}"
EOF
kubectl -n krunner wait --for=condition=Ready runnerpool/checks --timeout=5m
```

For external builders use `kind: BuildKitPool` with the same API group, namespace and release label and a spec such as `{shards: 1, slotsPerShard: 1, storageSize: 32Gi, cacheRetention: Retain}`. Set `spec.buildkitPool` on the RunnerPool to the builder's name. Check external conditions yourself: the Helm test only checks chart-managed pools. Coordinate launcher upgrades for external pools with plugin changes. Delete drained external runners before their builders, and wait for deletion before removing grants or uninstalling.

### External RBAC

Set `rbac.create=false` to omit RBAC, job namespaces and job grant markers. Helm still writes `<release>-grants` in the control namespace. Service accounts are a separate switch: with `serviceAccount.create=false`, supply `serviceAccount.name` and pre-create that controller account and `<release>-maintenance`, both with automount off. Use distinct dedicated accounts, not `default` or names starting `krunner-runner-`.

Have the administrator render the **same release, version, namespace, grants and account names** with RBAC enabled to obtain the exact API groups, verbs, name restrictions and subjects:

```sh
helm template krunner "$CHART" --version "${VERSION:?}" -n krunner --kube-version 1.33.0 \
  -f "${VALUES:?}" --set rbac.create=true --set serviceAccount.create=true \
  --show-only templates/controller-rbac.yaml --show-only templates/serviceaccounts.yaml \
  --show-only templates/grants.yaml
```

Use this as a reference, **not** a manifest to apply wholesale. Provision the external objects under administrator ownership before installation. Leave Helm's control ConfigMaps and any Helm-managed accounts to the chart. In each restricted job namespace supply `<release>-grant` with `data.release` equal to the 12-character hash and `data.pool` equal to the pool name. Match the rendered job roles exactly; adding unrelated permissions or subjects can block dispatch.

| Principal | Required access |
| --- | --- |
| Controller in control namespace | Read/watch and patch pools and update status; manage runtime Pods, Services, Deployments, PVCs, Secrets, ConfigMaps, policies, service accounts and Events. No job exec here. |
| `<release>-maintenance` | Read/watch/delete pools, read identity/grants/maintenance, update maintenance state and list control Pods, Deployments and Secrets. Protect this account: Kubernetes Secret listing can expose data. |
| `krunner-<hash>-manager` Role and binding | Controller account: get/list/watch/delete job Pods; manage service accounts, quota, ConfigMaps and policies; create Secrets but get/update/delete only `buildkit-client`; read the two named roles and bindings. |
| `krunner-<hash>-plugin` Role and binding | Control account `krunner-runner-<pool>`: create/get/delete Pods and create `pods/exec` only in this job namespace. Only the plugin mounts its API token. |
| `krunner-job` | No RoleBinding or API token. The controller manages this account and the per-pool Runner account. |

**Dynamic provisioning is privileged.** Select `rbac.mode=dynamic` on a new install and omit `grants`. The two job roles become per-installation ClusterRoles. Bootstrap also permits namespace get/create, RoleBinding creation, get/delete of the two named bindings and get/bind on the two ClusterRoles. This can grant access in other namespaces; use only with trusted cluster administration. External RBAC in this mode must provide these cluster permissions too. Neither mode deletes job namespaces.

## Rotate the API token

Replace the existing key through your Secret manager. For the default Secret created above, with tracing off:

```sh
printf %s "${FORGEJO_TOKEN:?}" | kubectl -n krunner create secret generic forgejo-token \
  --from-file=token=/dev/stdin --dry-run=client -o yaml | kubectl apply --server-side --field-manager=kubectl-create -f -
unset FORGEJO_TOKEN
```

Use the existing field manager; resolve conflicts with the Secret owner instead of forcing an overwrite. Wait for Kubernetes volume projection. The controller rereads credentials without a restart. Confirm `ForgejoReady`, run `helm test` and verify a new job before revoking the old credential. An invalid or missing token blocks starts, not liveness; do not delete live reservations to recover.

## Diagnose a stalled job

```sh
kubectl -n krunner get runnerpools,buildkitpools
kubectl -n krunner describe runnerpool ubuntu
kubectl -n krunner logs deployment/krunner-controller --tail=100
kubectl -n krunner get events --sort-by=.lastTimestamp
kubectl -n krunner get pods,pvc
```

Inspect job Pods and Events in `.status.jobNamespace` as well. Compare `status.observedGeneration` with `metadata.generation`. Avoid sharing raw Secrets, Pod annotations, job handles or workflow logs containing credentials.

| Signal | Next check |
| --- | --- |
| `Ready=True`, `availableSlots=0` | A busy pool can be healthy. Check `activeRunners`, `waitingJobs` and the shared builder's slots. Reservations count until cleanup finishes. |
| `queueKnown=false`, `ForgejoUnavailable` | The last waiting count may be stale. Check endpoint, DNS, CA, connectivity and rate limits. Failed inventory is not an empty queue. |
| `ForgejoAuthenticationFailed`, `RegistrationFailed`, `InsufficientPermissions` | Check `ForgejoReady` for the token and scope versus `InfrastructureReady` for missing grants or RBAC. Use Helm test to check writes. |
| `NamespaceConflict`, `DuplicateLabel`, `InvalidSpec` | Check grant data and ownership, competing labels, digest format and effective limits. Do not relabel an unrelated object to bypass a conflict. |
| `RunnerReady` reports `ImagePullBlocked` | Check the exact digest, local Secret and node registry trust. Also inspect scheduling and quota Events. Job startup tolerates transient pull delays for up to 90 seconds. |
| `BuilderUnavailable` or storage failure | Describe the referenced BuildKitPool, PVCs and worker Pods. Check placement, user namespaces, storage class and capacity. Other ready shards may still work. |
| `Draining` | Check pauses, pending deletion, busy shards and maintenance state. Wait for active attempts and their registrations to retire. |

`GET /livez` and `/readyz` are Pod probes on port 8080, not a public Service. Readiness requires synchronized inventory, recent queue and registration access and active managed pool prerequisites. A partially available builder can satisfy controller readiness while the stricter Helm test still fails. After a controller restart allow time for inventory recovery. Do not re-register a runner manually or assume a disconnected command never ran.

## Upgrade and rollback

[Helm does not upgrade or delete CRDs](https://helm.sh/docs/chart_best_practices/custom_resource_definitions/). Before a schema change, set `VERSION` to the new package version, check compatibility with **all** installations and have a cluster administrator review the diff. `kubectl diff` returns 1 for differences. Existing fields may be owned by Helm or another manager. Resolve any conflicts with that owner before proceeding; never force them.

```sh
helm show crds "$CHART" --version "$VERSION" | kubectl diff --server-side --field-manager=krunner-crds -f -
# After review and approval:
helm show crds "$CHART" --version "$VERSION" | kubectl apply --server-side --field-manager=krunner-crds -f -
helm upgrade krunner "$CHART" -n krunner --version "$VERSION" -f "${VALUES:?}" --wait --timeout 12m
helm test krunner -n krunner --logs
```

Keep hooks enabled. Pass complete values, not `--reuse-values` or a copy of the previous image defaults. New attempts use the new profiles and image pair; running attempts keep their pinned inputs. A reduced limit blocks new starts without evicting running jobs. For changes to a binding, switch to a ready builder before retiring the old one. Pause and drain long jobs before removing a pool. Removal and rename trigger a pre-upgrade drain before grants disappear.

Do not change the control namespace, Forgejo URL, scope, provisioning mode or an existing grant's namespace in place. Plan a drained transition. For an ordinary rollback choose a compatible revision from `helm history krunner -n krunner`, run `helm rollback krunner "${REVISION:?}" -n krunner --wait --timeout 12m`, then Helm test and a real job. Rollback uses the same removal safeguards. Never downgrade shared CRDs or roll back live work into the legacy controller.

## Drain and uninstall

1. Stop submitting work. Set `runner.paused=true` and `runnerPools.<name>.paused=true` for managed runners in the complete values file and upgrade. Set `spec.paused=true` on external RunnerPools. Leave the controller, builder, grants, token and network access intact. Wait for current generations, zero active runners, no remaining runner/job Pods, no attempt Secrets and no owned Forgejo registrations. Pausing does not cancel queued workflows.
2. Record the identity ConfigMap UID, pool UIDs, job namespace names and UIDs, and retained claim UIDs, sizes, classes and shard numbers. Remove external pools in dependency order and wait for finalizers. A pre-delete hook refuses uninstall if external pools still depend on this installation.
3. Run `helm uninstall krunner -n krunner --wait --timeout 12m`. The hook requests cleanup, retires managed runners before builders and waits for controller acknowledgement. Verify removal of runtime workloads, temporary credentials, managed RBAC and registrations. External Secrets, job namespaces, retained PVCs, shared CRDs and administrator-provided resources remain. Keep the control namespace if it holds caches or credentials.

**Blocked hook or finalizer:** inspect the pool conditions, controller logs, `job/krunner-upgrade` or `job/krunner-delete` logs and `kubectl -n krunner get configmap krunner-maintenance -o yaml`. Hooks allow ten minutes for drain. Fix connectivity, ownership, access or pending consumers, then retry the same operation. A timed-out deletion can leave starts suspended. Never bypass hooks, remove finalizers, force-delete Pods or delete a namespace or CRD as cleanup.

To abort an interrupted deletion, first confirm the hook has stopped, the installed release and controller still exist, and no competing operation is running. Freeze submissions. Verify the maintenance request belongs to this release; clear `data.request`, `data.operation` and `data.ack` together in `kubectl -n krunner edit configmap krunner-maintenance`. Reapply the previously approved chart and values to recreate removed pools, then verify readiness, registration and a workflow before resuming. Do not create external pools while deletion is in progress.

## Reuse retained resources

A compatible retained cache can be reused by its original installation for the same builder and shard. A new installation has a **different anchor UID**, even with the same release name. Do not adopt a claim or dynamic namespace by name. For a retained restricted namespace, confirm ownership and restricted Pod Security, then use an explicit grant with `createNamespace: false`.

For a retained PVC after reinstall or a retained **dynamic** namespace after recreating a pool:

1. Stop submissions and verify the prior consumers and attachments are gone. Install the matching package with `controller.suspended=true` and the intended pool specs. The new pool CRs must exist. Keep `Retain` and the original shard index, requested storage class and size. Do not run Helm test while suspended.
2. From the corresponding source revision, prepare a private mode-0700 directory containing `handoff.json` based on [the example](https://github.com/vdccc/forgejo-krunner/blob/main/examples/migration/handoff.json). Supply the exact context, namespace, release, old and new anchor UIDs, old and new pool UIDs, and each retained object's UID. For PVCs record the actual bound class and requested size. For dynamic namespaces keep the derived name and restricted PSA. Use empty arrays for unused kinds. Review the file, check `sha256sum "$INVENTORY/handoff.json"` and set `APPROVAL` to that reviewed digest.
3. Use the local migration helper (Linux, Bash, Go 1.27.5, kubectl, Helm, jq and `flock`) with the suspended release archive:

   ```sh
   bash scripts/migrate-krunner.sh handoff --context "${CONTEXT:?}" --namespace krunner \
     --release krunner --chart "${ARCHIVE:?}" --inventory "${INVENTORY:?}" --approve "${APPROVAL:?}"
   ```

4. Stop on any mismatch. After a successful handoff confirm unchanged object UIDs, provision any missing pull Secrets and upgrade with the same values and `--set controller.suspended=false --wait --timeout 12m`. Verify Helm test, a real job and cache reuse before resuming normal work.
