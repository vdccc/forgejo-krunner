# KRunner guide

[Project overview](../README.md) · [Install](#install) · [First workflow](#run-a-first-workflow) · [Permissions](#forgejo-permissions) · [Examples](#choose-a-topology) · [Architecture](#how-it-works)

[Build from source](#install-from-source) · [Migration](#migrate-the-legacy-controller) · [Actions](#reusable-release-actions) · [Distribution](#distribution) · [Development](#development)

**Experimental. Run trusted workflows only.** A Pod is not a VM, and labels route jobs rather than authorize them. Exclude public fork PRs and unreviewed workflows. Use one installation per dedicated control namespace, Forgejo scope and trust domain. Do not have controllers compete for the same jobs. The single controller is not an HA deployment.

## Install

- Forgejo 15+ with Actions enabled and [job handles](https://code.forgejo.org/forgejo/runner/pulls/1443). Use the HTTPS base URL reachable from the cluster, including any installation path, without credentials, query or fragment.
- Kubernetes 1.33+ with Linux amd64 nodes, working DNS and a CNI that enforces NetworkPolicy. Use `kubectl` and Helm 3 (target: 3.20.2). The installer needs permission to install two shared CRDs, create namespaces and grant namespaced RBAC, or help from a [cluster administrator](../charts/forgejo-krunner/README.md#external-rbac).
- A dedicated Forgejo **API access token**, not a runner or registration token. The controller must read the queue and list, create and delete runners in the chosen scope. Start with a repository you administer and [check the token scope](#forgejo-permissions). Do not put credentials in Helm values.

This path is for a **new release**. If the installed chart has flat `forgejoURL` / `defaultPool` values, [migrate it](#migrate-the-legacy-controller) instead. For private images or an internal HTTPS endpoint, [prepare trust and pull credentials](../charts/forgejo-krunner/README.md#private-endpoints-and-images) before installing.

Choose a [release](https://github.com/vdccc/forgejo-krunner/releases) with the chart interface described here. Set `VERSION` to the exact chart version without `v`, `FORGEJO_URL` to your base URL, and load `FORGEJO_TOKEN` securely with shell tracing off. Check availability first: `helm show values` should show `forgejo.scope` and full digest references in `images.plugin` and `images.job`. If no matching package is available, [build from source](#install-from-source).

```sh
CHART=oci://ghcr.io/vdccc/charts/forgejo-krunner
helm show values "$CHART" --version "${VERSION:?}"
```

Replace `owner/project` with your repository. No checkout, runner UUID, registered long-lived runner or cert-manager is needed.

```sh
kubectl create namespace krunner
printf %s "${FORGEJO_TOKEN:?}" | kubectl -n krunner create secret generic forgejo-token --from-file=token=/dev/stdin
unset FORGEJO_TOKEN
helm upgrade --install krunner "$CHART" -n krunner --version "${VERSION:?}" \
  --set-string forgejo.url="${FORGEJO_URL:?}" \
  --set-string forgejo.scope=repo:owner/project --wait --timeout 12m
helm test krunner -n krunner --logs
kubectl -n krunner get runnerpools,buildkitpools
```

Expect the `ubuntu` RunnerPool to be Ready, with **zero idle runners** and no builder. `--wait` checks controller readiness. `helm test` checks the managed pools and queue, then creates, verifies and removes one ephemeral registration. It does not execute a workflow. If it fails, [inspect the conditions](../charts/forgejo-krunner/README.md#diagnose-a-stalled-job) before submitting work.

## Run a first workflow

Save `.forgejo/workflows/smoke.yml` on the default branch. Request exactly one label; missing, multiple or ambiguous labels cannot start a job.

```yaml
name: Workspace smoke test
on: workflow_dispatch
jobs:
  smoke:
    runs-on: ubuntu-latest
    steps:
      - name: Save state
        id: save
        run: |
          printf 'hello\n' > marker
          printf 'GREETING=hello\n' >> "$GITHUB_ENV"
          printf 'word=hello\n' >> "$GITHUB_OUTPUT"
      - name: Check state in the same workspace
        run: |
          set -eu
          test "$(cat marker)" = hello
          test "$GREETING" = '${{ steps.save.outputs.word }}'
          test "$(id -u)" = 1000
          test ! -e /var/run/secrets/kubernetes.io/serviceaccount/token
          printf 'workspace verified\n'
```

Start a watch, then dispatch the workflow from Forgejo's **Actions** page:

```sh
JOBS=$(kubectl -n krunner get runnerpool ubuntu -o jsonpath='{.status.jobNamespace}')
kubectl -n "${JOBS:?}" get pods -w
```

Look for `workspace verified` and a successful run. After cleanup, stop the watch. With no other work, `Active` should return to zero, the job Pod, Runner Pod and per-attempt Secret should be gone, and the ephemeral runner should disappear from Forgejo's runner list.

```sh
kubectl -n krunner get runnerpools,buildkitpools
kubectl -n krunner get pods,secrets -l krunner.forgejo.org/role=runner -o name
kubectl -n "$JOBS" get pods -l krunner.forgejo.org/role=job -o name
```

Cancel a run in Forgejo, not by deleting its Pod. Wait for Forgejo's cancelled status **and** cleanup. The v17 API supports run cancellation; the v15 public API does not expose that operation. Cleanup can take longer during an outage. A lost connection is not proof of success or cancellation. Check external side effects before rerunning a job.

## Forgejo permissions

We tested the following API permissions on Forgejo **15.0.15 and 17.0.5**. Each account could list jobs, create an ephemeral runner, list runners with `visible=false` and delete the registration. The Kubernetes smoke tests also ran workflows at repository scope. These checks do not establish minimum privileges.

| `forgejo.scope` | Account checked | API token permission | Actions API prefix after `/api/v1` |
| --- | --- | --- | --- |
| `repo:owner/project` | Restricted, non-admin owner of a public repository | `write:repository` (also with `public-only`) | `/repos/owner/project/actions` |
| `user` | The user managing their own runners | `write:user` | `/user/actions` |
| `org:team` | Organization owner | `write:organization` | `/orgs/team/actions` |
| `admin` | Site administrator, only for a trusted instance | `write:admin` | `/admin/actions` |

On that repository, `read:repository` allowed listing but registration returned HTTP 403. The account's restricted status is **not** the token's **Specific repositories** setting. That setting and private repositories were not covered by this check. Forgejo [15](https://forgejo.org/docs/v15.0/user/authentication/token-scope/) and [17](https://forgejo.org/docs/v17.0/user/authentication/token-scope/) restrict administrative operations for some token types.

Start with the narrowest account and repository selection. If `helm test` cannot register or delete a runner, check the account role, token restrictions and server policy rather than granting all scopes. Use separate credentials for package publishing and image pulls. See [rotation](../charts/forgejo-krunner/README.md#rotate-the-api-token).

## Choose a topology

Adapt a values file and pass it with `-f` in place of the two `--set-string` flags above. Keep the complete, nonsecret file for upgrades.

| Example | What changes |
| --- | --- |
| [Minimal](../examples/minimal/values.yaml) | Restricted, one Ubuntu job at a time, no builder |
| [BuildKit](../examples/buildkit/values.yaml) | `buildkit.enabled=true` creates one shard and binds the default runner automatically |
| [Multiple pools](../examples/multiple-pools/values.yaml) | Separate `ubuntu-latest` and `image-build` labels; only the latter uses the two cache shards |
| [Private registry](../examples/private-registry/values.yaml) | HTTPS service, private CA, explicit egress and pull Secret; paused until credentials are in place |
| [Dynamic](../examples/dynamic/values.yaml) | Privileged cluster bootstrap instead of restricted grants; choose on first install only |

**Before enabling BuildKit**, provide a default StorageClass or set `buildkit.storage.storageClassName`. Each shard needs a ReadWriteOnce claim (32 GiB by default), user namespaces, unconfined AppArmor and seccomp and no BuildKit process sandbox. Isolate these workers from sensitive workloads. Jobs keep their restricted security settings. A bound job gets its assigned `BUILDKIT_HOST` and read-only `/etc/buildkit/{ca,cert,key}.pem` for mTLS. Do not set a global builder address or provide static client keys.

For operator-managed CRs, custom resources and images, storage retention or handoff, see the [chart guide](../charts/forgejo-krunner/README.md). For an existing installation, follow [upgrade and rollback](../charts/forgejo-krunner/README.md#upgrade-and-rollback) or [drain and uninstall](../charts/forgejo-krunner/README.md#drain-and-uninstall). Keep hooks enabled.

## How it works

```mermaid
flowchart TD
    D[Controller] -->|Poll queue and register ephemeral runner| F[Forgejo]
    D -->|Start one Pod per attempt| R
    R -->|Claim by handle, report logs and status| F
    subgraph runner[Runner Pod]
        R[forgejo-runner] -->|gRPC over private Unix socket| K[forgejo-krunner sidecar]
    end
    K -->|Create, exec, delete| A[Kubernetes API]
    A --> J[Job Pod · Ubuntu + krunner-job]
    J -.->|Optional image build over mTLS| B[Rootless BuildKit]
    B -->|Push image| G[Container registry]
    B --- C[(Build cache)]
```

Stock Forgejo Runner **v13.3.0** claims one attempt by handle and interprets the workflow. The plugin is always its native sidecar, not a standalone runner. Only the sidecar receives a Kubernetes API token in that Pod. It starts a job Pod in the pool's namespace and uses `pods/exec` to invoke `krunner-job` for transfers, commands, output and exit status. Runner requests cleanup; the controller also recovers terminal, expired and orphaned Pods.

The job runs as UID 1000 with a read-only root filesystem, writable `/shared` and `/tmp`, and no Kubernetes token. The Ubuntu image includes Bash, Git, curl, Node.js 24, `buildctl`, `crane` 0.22.1 and Helm 3.20.2. Bake other tools into a [matching image](../charts/forgejo-krunner/README.md#custom-job-images); there is no runtime `sudo` or `apt install`. Use shell, JavaScript or compatible composite actions. Workflow image overrides, service containers, added capabilities and Docker actions are unsupported.

## Inspect a live attempt

The runner Pod lives in the controller namespace. Its `runner` container reports Forgejo Runner diagnostics; the `plugin` restartable init container reports environment and command activity. Job Pods live in the pool's job namespace. Their `main` container waits for exec requests, so its logs are not a workflow transcript. Open the run in **Forgejo Actions** for workflow output and results.

For a read-only Kubernetes view, allow `list` and `watch` on Pods in both namespaces and on `runnerpools` and `buildkitpools` in the controller namespace. To follow diagnostics, also allow `get` on Pods and `pods/log` in the controller namespace. No Secret access, `pods/exec` permission or Forgejo token is needed. Treat diagnostics as sensitive. This view is live only: once cleanup removes the Pods, their logs are no longer available through the Pod API.

Older images still expose Pod and pool status and existing diagnostics. After you roll out the updated controller, new runner Pods carry `krunner.forgejo.org/job-namespace`, the job namespace pinned for that attempt even if the pool changes. This annotation is for display, not proof of ownership. After you roll out the updated plugin image, command events include a `command_id` local to that plugin process. It is not a workflow step number, and a command exit does not tell you whether the job succeeded.

## Install from source

Use a clean checkout of one reviewed revision with both Dockerfiles and packaging scripts. The source chart deliberately leaves the two first-party digests empty. Use Bash, Docker Buildx, Git, jq, Node 24 and Helm 3.20.2. Log in to a registry you control and set `REGISTRY_PATH` to its host and lowercase owner, without a scheme. **The following build pushes images** to that registry, not a chart. Create the namespace and API Secret as in [Install](#install) first.

```bash
set -euo pipefail
sha=$(git rev-parse HEAD)
version=0.0.0-sha.$sha
out=$(mktemp -d)
for pair in plugin:forgejo-krunner ubuntu:ci-ubuntu; do
  name=${pair#*:}
  docker buildx build --platform linux/amd64 --push -f "build/${pair%:*}.Dockerfile" \
    --metadata-file "$out/$name.json" -t "${REGISTRY_PATH:?}/$name:$sha" .
done
plugin="$REGISTRY_PATH/forgejo-krunner@$(jq -er '.["containerimage.digest"]' "$out/forgejo-krunner.json")"
job="$REGISTRY_PATH/ci-ubuntu@$(jq -er '.["containerimage.digest"]' "$out/ci-ubuntu.json")"
bash scripts/package-chart.sh "$version" "$sha" "$plugin" "$job" "$out"
archive="$out/forgejo-krunner-$version.tgz"
bash scripts/verify-release.sh "$archive" "$plugin" "$job"
helm upgrade --install krunner "$archive" -n krunner -f "${VALUES:?path to your adapted values file}" --wait --timeout 12m
```

Keep the package for recovery. Run `helm test krunner -n krunner --logs` and the [first workflow](#run-a-first-workflow). For private images, follow the [paused install procedure](../charts/forgejo-krunner/README.md#private-endpoints-and-images) before submitting work.

## Migrate the legacy controller

This one-time procedure is only for the old `examples/` controller chart from [c30a63a](https://github.com/vdccc/forgejo-krunner/tree/c30a63a7557a9f5e3708cf91b69feb836b5e1f47/examples) in namespace `krunner`. Do **not** delete legacy pools while its controller is running: it can remove caches. Take a storage backup and save external CR manifests and your previous release archive privately. Have a cluster administrator review the CRD diff and field ownership before cutover. The migration uses server-side apply with manager `krunner-crds`; resolve conflicts with the original manager, never force ownership.

Use a checkout matching the new package, Linux, Bash, Go 1.27.5, Helm, kubectl, jq, curl, `flock`, tar and GNU coreutils. The operator needs rights to change the old cluster binding, inspect PVs and VolumeAttachments, and manage the release and its namespaces. Stage [migration-smoke.yml](../examples/migration/migration-smoke.yml) at `.forgejo/workflows/migration-smoke.yml` in a trusted repository. Dispatch it before migration with `expect_cache=false` to warm the cache. Use a bound label if any pool is bound. Wait for cleanup.

1. Set `CONTEXT`, `RELEASE`, `OLD_CHART` (the exact installed `.tgz`), `NEW_CHART` (a matching digest-pinned `.tgz`) and `INVENTORY` (a **new** private path outside the checkout). Inspect is read-only against the cluster. If external pools exist, add `--mapping` with an adapted [external.json](../examples/migration/external.json), naming each external builder and supplying each external runner's new compatible job image digest.

   ```bash
   set -euo pipefail
   common=(--context "${CONTEXT:?}" --namespace krunner --release "${RELEASE:?}"
           --chart "${NEW_CHART:?}" --inventory "${INVENTORY:?}")
   bash scripts/migrate-krunner.sh inspect "${common[@]}" --previous-chart "${OLD_CHART:?}"
   ```

2. Check `inventory.json`, `previous.json` and `values.json` against the cluster: revision, UIDs, pool bindings, sizes, classes, images and Secret references. The new restricted configuration uses named pools, retained caches and a suspended controller. Stop on unknown objects, drift or an unsupported chart. Freeze submissions across the scope. Set `APPROVAL` to the **reviewed** digest printed by inspect and `TOKEN_FILE` to a private file containing a scoped API token. Add `--ca-file PATH` for the helper's private CA if needed.

   ```bash
   approved=("${common[@]}" --approve "${APPROVAL:?}" --token-file "${TOKEN_FILE:?}")
   bash scripts/migrate-krunner.sh drain "${approved[@]}"
   bash scripts/migrate-krunner.sh cutover "${approved[@]}"
   ```

3. Drain checks the queue, Pods and registrations, stops the legacy controller, checks again and stops idle workers. Cutover applies the CRDs, performs the one suspended upgrade without hooks and transfers verified, detached claims by UID. Keep the old namespaces and external Secrets. Seed the referenced pull Secrets in **each new namespace printed by cutover**. Verify the claim UIDs and that the legacy broad binding is gone. Allow only the activation smoke run.

   ```bash
   export SMOKE_REPOSITORY=owner/project SMOKE_REF=main SMOKE_LABEL=ubuntu-latest
   export SMOKE_TOKEN_FILE="${DISPATCH_TOKEN_FILE:?private repository dispatch token file}"
   bash scripts/migrate-krunner.sh activate "${approved[@]}" --smoke "$PWD/examples/migration/smoke.sh"
   ```

   Set `SMOKE_CA_FILE` if the smoke client needs it. Activation runs Helm test and verifies a real workflow, including a cache hit when a runner is bound. Confirm the original PVC UIDs and successful job before resuming submissions. Keep the private inventory for recovery. For subsequent ordinary upgrades use its `values.json` with `controller.suspended=false`, not the legacy values.

Before activation, `bash scripts/migrate-krunner.sh rollback "${approved[@]}"` restores the approved previous release or resumes the drained workers and controller. **After activation, freeze submissions and run `drain` again before `rollback`**. Drain and remove external CRs first for reverse retirement; restore their original unlabeled definitions before the legacy controller returns. Do not force a Helm rollback across this boundary or downgrade shared CRDs. For reinstalling a current release, use [UID handoff](../charts/forgejo-krunner/README.md#reuse-retained-resources) instead.

## Reusable release actions

Use these actions independently of the chart. Pin a reviewed commit of the **whole repository**, including `actions/shared.cjs`. Replace the host, owner and `COMMIT` in the example. After checking out your sources, run these steps on a BuildKit-bound pool with separate `REGISTRY_USER` and `REGISTRY_TOKEN` Actions secrets that can write packages:

```yaml
- uses: https://forgejo.example.org/owner/forgejo-krunner/actions/configure@COMMIT
  with:
    username: ${{ secrets.REGISTRY_USER }}
    token: ${{ secrets.REGISTRY_TOKEN }}
- id: images
  uses: https://forgejo.example.org/owner/forgejo-krunner/actions/build-and-push@COMMIT
  with:
    image: app
    dockerfile: build/app.Dockerfile
```

[`configure`](../actions/configure/action.yml) verifies the injected worker and exports `BUILDKIT_HOST`, `BUILDKIT_TLS_DIR`, `DOCKER_CONFIG`, `REGISTRY_HOST`, `REGISTRY_OWNER` and `REGISTRY`. [`build-and-push`](../actions/build-and-push/action.yml) tags with the commit SHA by default. Pass its `refs` JSON output to deployment tooling for immutable references. For local output instead, use [`buildkit-output`](../actions/buildkit-output/action.yml) with `output: dist`.

For a registry-only job, set `registry_only: 'true'` on `configure`; it neither requires nor probes a builder. On an HTTPS branch run, [`promote`](../actions/promote/action.yml) accepts `images: '["app"]'`, `source_tag: ${{ github.sha }}` and a repository read `token`. It skips stale branches; tag changes are not atomic. [`helm-upload`](../actions/helm-upload/action.yml) takes `chart: path/to/chart.tgz` and uses the configured credentials for the matching Forgejo HTTPS host. This uploads to the conventional Helm package API, **not** an OCI chart registry.

## Distribution

These are publication targets, not a claim that a particular version is available. Stable `vX.Y.Z` releases use chart version `X.Y.Z`. Both workflows package the two first-party images by digest and compare the chart pulled back from OCI. Neither upgrades an installation.

- [GitHub](../.github/workflows/release.yml) requires release qualification for the tagged revision. The targets are `ghcr.io/<owner>/forgejo-krunner`, `ghcr.io/<owner>/ci-ubuntu`, `oci://ghcr.io/<owner>/charts/forgejo-krunner` and the identical `forgejo-krunner.tgz` release asset. All three packages must allow anonymous reads; public source alone does not grant them.
- [Forgejo](../.forgejo/workflows/images.yml) requires successful GitHub `test.yml` dispatch qualification on `main` for the exact mirrored commit. It uses SHA-tagged images and `oci://<host>/<registry-owner>/charts/forgejo-krunner`, where `REGISTRY_OWNER` is the lowercased registry username. Nonrelease dispatches use `0.0.0-sha.<full-commit-sha>`. Authenticate to private registries before pulling.

## Development

Use Linux, Go 1.27.5 with `GOTOOLCHAIN=local`, Node 24, OpenSSL and Helm 3.20.2. The Runner integration fixture requires Bubblewrap and unprivileged user namespaces; it is not a real cluster.

```sh
go build -mod=readonly ./cmd/...
go test -mod=readonly ./internal/...
(cd integration && go test -mod=readonly -count=1 .)
node --test actions/release.test.cjs
bash scripts/test-chart.sh
```

For disposable end-to-end runs use an isolated Linux amd64 host with local Docker at `/var/run/docker.sock`, system-wide Buildx (the harness isolates `HOME` and `DOCKER_CONFIG`), k3d v5.9.0, kubectl 1.32–1.34, Bash 5+, jq, curl, git, GNU coreutils and the versions above. Workers need rootless user namespaces, storage provisioning and policy enforcement. The migration suite needs the pinned [legacy revision](../e2e/versions.env) in local history. Runs build images and create a disposable cluster, registry and Forgejo, not a deployment to an existing context.

```sh
bash e2e/run.sh --suite smoke --forgejo 15.0.15
bash e2e/run.sh --suite smoke --forgejo 17.0.5
bash e2e/run.sh --suite runtime --forgejo 17.0.5
bash e2e/run.sh --suite lifecycle --forgejo 17.0.5
bash e2e/run.sh --suite migration --forgejo 15.0.15
```

See the [historical design notes](../RESEARCH.md) for the plugin contract and tradeoffs.

## License

[GNU GPL version 3](../LICENSE). See [third-party notices](../THIRD_PARTY.md) before distributing binaries or images.
