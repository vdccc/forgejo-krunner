# forgejo-krunner

![Forgejo Actions → Kubernetes](assets/banner.svg)

Run each Forgejo Actions job in a fresh Ubuntu Pod with the stock Forgejo Runner. Steps share a workspace until the job ends. No Docker daemon, privileged job container or host runtime socket required.

**Experimental. Use only with trusted repositories and reviewed workflows.** A Pod is not a VM. Do not send public fork PRs or arbitrary third-party workflows to this runner. The `ubuntu-latest` label routes work; it does not authorize it.

## How it works

```mermaid
flowchart TD
    F[Forgejo] -->|Job assignment| R
    R -->|Logs and status| F
    subgraph controller[Runner Pod]
        R[forgejo-runner] -->|gRPC over Unix socket| K[forgejo-krunner]
    end
    K -->|Create, exec, delete| A[Kubernetes API]
    A --> J["Job Pod · Ubuntu + krunner-job"]
    J -.->|Optional image build over mTLS| B[Rootless BuildKit]
    B -->|Push image| G[Forgejo Container Registry]
    B --- C[(Build cache)]
```

Forgejo Runner **v13.3.0** polls Forgejo for work and evaluates the workflow. The label `ubuntu-latest:k8s://ubuntu` routes jobs to the plugin through Runner's experimental `v1alpha` API.

Only the plugin receives Kubernetes API credentials. It starts a non-root Pod from a digest-pinned image and invokes `krunner-job` through `pods/exec` to transfer files, run commands and stream output and exit status back to Runner.

Runner requests deletion when the job ends. The plugin also sweeps expired or terminal Pods after a restart. The Pod deadline is the shorter of the supplied timeout and 45 minutes.

The job image includes Bash, Git, curl, Node.js 24, `buildctl`, `crane` 0.22.1 and Helm 3.20.2. It has a read-only root filesystem, a writable `/shared` workspace and `/tmp`. Bake extra packages into [the image](build/ubuntu.Dockerfile); there is no `sudo` or runtime `apt install`. Workflow image overrides, service containers, added capabilities and Docker actions are unsupported. A separate BuildKit daemon is optional.

## Release actions

Pin a commit of this repository in Forgejo workflows to use
[`actions/configure`](actions/configure/action.yml),
[`actions/build-and-push`](actions/build-and-push/action.yml),
[`actions/promote`](actions/promote/action.yml),
[`actions/buildkit-output`](actions/buildkit-output/action.yml), and
[`actions/helm-upload`](actions/helm-upload/action.yml).

`configure` verifies the injected BuildKit worker and exports `BUILDKIT_HOST`,
`BUILDKIT_TLS_DIR`, `DOCKER_CONFIG`, `REGISTRY_HOST`, `REGISTRY_OWNER`, and
`REGISTRY` for later steps. The build, promote, local-output, and chart-upload
actions pick those variables up automatically; image inputs may be short names
resolved against `REGISTRY`. Later steps need no environment variables:

```yaml
- uses: https://forgejo.example.com/owner/forgejo-krunner/actions/configure@<tag>
  with:
    username: ${{ secrets.REGISTRY_USER }}
    token: ${{ secrets.REGISTRY_TOKEN }}
- uses: https://forgejo.example.com/owner/forgejo-krunner/actions/build-and-push@<tag>
  with:
    builds: '[{"image":"app","dockerfile":"build/app.Dockerfile"}]'
- uses: https://forgejo.example.com/owner/forgejo-krunner/actions/promote@<tag>
  with:
    images: '["app"]'
    source_tag: ${{ github.sha }}
    token: ${{ github.token }}
```

Run `node --test actions/release.test.cjs` locally.

## Install

Use Helm on Linux Kubernetes 1.33+ with NetworkPolicy enforcement. The chart runs one job at a time. No BuildKit server is required.

Create a repository runner in Forgejo. Export `FORGEJO_URL`, `RUNNER_UUID` and `RUNNER_TOKEN` (the runner's own token, not a registration token). Keep the token outside Helm:

```sh
kubectl create namespace krunner
printf %s "${RUNNER_TOKEN:?}" | kubectl -n krunner create secret generic runner --from-file=token=/dev/stdin
```

On **Linux amd64**, install the [latest release](https://github.com/vdccc/forgejo-krunner/releases/latest) directly. Each release chart pins both GHCR images by digest. No clone or `helm repo add` needed.

```sh
helm upgrade --install krunner -n krunner \
  https://github.com/vdccc/forgejo-krunner/releases/latest/download/forgejo-krunner.tgz \
  --set-string forgejoURL="${FORGEJO_URL:?}",runnerUUID="${RUNNER_UUID:?}"
```

Once the runner is online in Forgejo, use `runs-on: ubuntu-latest`. Repeat the Helm command to upgrade. To pin a release, replace `latest/download` with `download/vX.Y.Z`. After rotating the token, run `kubectl -n krunner rollout restart deployment/runner`.

<details>
<summary>Install from source (before the first release or for other architectures)</summary>

Log in to your registry with Docker. Set `REGISTRY_PATH` to the registry and lowercase package owner, without `https://`. Build from a clean checkout for your cluster's architecture.

```sh
export REGISTRY_PATH=registry.example.org/owner
tag=$(git rev-parse HEAD)
docker buildx build --push -f build/plugin.Dockerfile -t "$REGISTRY_PATH/forgejo-krunner:$tag" .
docker buildx build --push -f build/ubuntu.Dockerfile -t "$REGISTRY_PATH/ci-ubuntu:$tag" .
docker buildx imagetools inspect "$REGISTRY_PATH/forgejo-krunner:$tag"
docker buildx imagetools inspect "$REGISTRY_PATH/ci-ubuntu:$tag"
```

Use the digest from each `inspect` command:

```sh
export PLUGIN_IMAGE="$REGISTRY_PATH/forgejo-krunner@sha256:…"
export JOB_IMAGE="$REGISTRY_PATH/ci-ubuntu@sha256:…"

helm upgrade --install krunner ./examples -n krunner \
  --set-string forgejoURL="$FORGEJO_URL",runnerUUID="$RUNNER_UUID" \
  --set-string pluginImage="$PLUGIN_IMAGE",jobImage="$JOB_IMAGE"
```

</details>

<details>
<summary>Private registry? Add pull credentials</summary>

Add `--set-string 'imagePullSecrets[0].name=registry'` to the Helm command. After Helm creates `krunner-jobs`, run this with `DOCKER_AUTH_FILE` pointing to a read-only Docker config. The Pods will retry image pulls once credentials exist.

```sh
for ns in krunner krunner-jobs; do
  kubectl -n "$ns" create secret generic registry --type=kubernetes.io/dockerconfigjson \
    --from-file=".dockerconfigjson=${DOCKER_AUTH_FILE:?}"
done
```

</details>

<details>
<summary>Private Forgejo endpoint or custom DNS?</summary>

The [network policy](examples/kubernetes/network.yaml) assumes CoreDNS and public HTTPS. To reach a private endpoint or custom resolver, pass additional Kubernetes NetworkPolicy egress rules in `extraJobEgress`. They apply to all job Pods.

</details>

<details>
<summary>Verify with a two-step workflow</summary>

Save this as `.forgejo/workflows/smoke.yml` on the default branch and dispatch it manually. Watch the Pod start and disappear with `kubectl -n krunner-jobs get pods -w`.

```yaml
name: Workspace smoke test
on: workflow_dispatch
jobs:
  smoke:
    runs-on: ubuntu-latest
    steps:
      - name: Write workspace file
        run: printf 'hello\n' > marker
      - name: Read it from the next step
        run: |
          test "$(cat marker)" = hello
          test "$(id -u)" = 1000
          git --version
          node --version
```

</details>

<details>
<summary>Use Kustomize instead of Helm</summary>

From a checkout, create the namespace and token Secret as above. Export `PLUGIN_IMAGE` and `JOB_IMAGE` as full digest references (see the source installation instructions), then run:

```sh
envsubst < examples/runner.yml.in | kubectl -n krunner create configmap runner \
  --from-file=config.yml=/dev/stdin --from-literal=job-image="$JOB_IMAGE"
kubectl kustomize examples/kubernetes | envsubst '${PLUGIN_IMAGE}' | kubectl apply -f -
```

For private images add `imagePullSecrets: [{name: registry}]` to both service accounts in [rbac.yaml](examples/kubernetes/rbac.yaml) and supply the pull credentials described above.

</details>

<details>
<summary>Optional: build and push images from workflows with BuildKit</summary>

The chart's `defaultBuildkitPool` runs one rootless BuildKit shard per slot with a 32 GiB cache claim using the default storage class. It needs user namespaces, unconfined AppArmor and seccomp, and disables the BuildKit process sandbox. **Use one builder per trust domain** and isolate it from sensitive workloads. These exceptions are not applied to job Pods.

Enable it with `--set defaultBuildkitPool.enabled=true` and override the claim with `--set defaultBuildkitPool.storageSize=40Gi`. For an existing installation, specify the current size to keep it. Increasing it requires a storage class that supports expansion or recreating the cache claim. The controller derives BuildKit GC limits from `storageSize`: 10% reserved cache, 10% minimum free space and 70% maximum used space (`Reserved,Free,Maximum` in MB), leaving headroom for active build layers.

**Helm with cert-manager:** repeat the install command with `--set buildkit.enabled=true,buildkit.certManager.enabled=true`. The chart creates a dedicated namespaced CA, server and client certificates, and mounts the client credentials in every job. To use an existing dedicated CA Issuer named `buildkit` in `krunner`, also set `buildkit.certManager.createCA=false`. Do not set `buildkit.clientSecret` in managed mode.

The initial sync Job waits for issuance. An hourly CronJob copies renewed credentials. The sync account can get and patch only `krunner-jobs/buildkit-client`; it cannot read the CA signing key. Check `kubectl -n krunner get certificates,jobs` and back up the `buildkit-ca` Secret securely. Do not enable managed issuance over existing manually managed resources with the same names.

**Manual TLS:** issue a server certificate for `buildkit.krunner.svc` and a separate client certificate from a dedicated CA. Set `TLS_DIR` to the directory containing the CA certificate, server certificate and server key. Never give the server key to a workflow.

```sh
kubectl -n krunner create secret generic buildkit-server \
  --from-file="${TLS_DIR:?}/ca.crt" --from-file="$TLS_DIR/tls.crt" --from-file="$TLS_DIR/tls.key"
kubectl -n krunner-jobs create secret generic buildkit-client \
  --from-file="$TLS_DIR/ca.crt" --from-file=tls.crt="$TLS_DIR/client.crt" --from-file=tls.key="$TLS_DIR/client.key"
```

Repeat the Helm command with `--set buildkit.enabled=true --set buildkit.clientSecret=buildkit-client`. For Kustomize, apply `kubectl apply -k examples/buildkit` and append `--buildkit-client-secret=buildkit-client` to the plugin arguments in `examples/kubernetes/runner.yaml` before rendering the runner. Check readiness with `kubectl -n krunner rollout status deployment/buildkit`. Disabling the builder or uninstalling the chart removes its cache claim.

The builder checks the mounted TLS files every minute and restarts after two consecutive mismatches with the startup checksums. A rotation can interrupt running builds.

The client mount is off by default. Enabling it gives **every job on this runner** the client key. Use a dedicated runner and job namespace for trusted builds. Only `ca.crt`, `tls.crt` and `tls.key` are projected read-only as `/etc/buildkit/{ca,cert,key}.pem`. Keep the signing key out of both the job namespace and Forgejo. With manual TLS, renew both Secrets before expiry.

To publish from Forgejo, set the variable `BUILDKIT_HOST=tcp://buildkit.krunner.svc:1234` and secrets `REGISTRY_USER` and `REGISTRY_TOKEN` (package write access). Dispatch [Publish runner images and Helm chart](.forgejo/workflows/images.yml) from a reviewed ref. The workflow uses `buildctl --tlsdir /etc/buildkit` and does not upgrade the running installation.

</details>

## Publishing a release

Push a stable `vX.Y.Z` tag on Forgejo to publish chart version `X.Y.Z` automatically. The [Forgejo workflow](.forgejo/workflows/images.yml) publishes both images and the OCI chart under the lowercase `REGISTRY_USER`, not the repository owner. It tags images with the commit SHA and pins their digests in `oci://<forgejo-host>/<registry-user>/charts/forgejo-krunner`. Manual dispatch remains available. For refs other than release tags, install with `--version 0.0.0-sha.<full-commit-sha>`.

Push a stable `vX.Y.Z` tag on GitHub. The [release workflow](.github/workflows/release.yml) uses `GITHUB_TOKEN` to publish `ghcr.io/<owner>/forgejo-krunner` and `ghcr.io/<owner>/ci-ubuntu`, then attaches `forgejo-krunner.tgz` to the release. The chart version is the tag without `v`.

The same chart is published to `oci://ghcr.io/<owner>/charts/forgejo-krunner`. On first publication, make the chart and both image packages public in GitHub Packages for anonymous installation. A public GitHub repository does not automatically make new packages public.

## Development

Use Linux and Go 1.26 or newer. The integration tests require Bubblewrap and unprivileged user namespaces. They exercise the released Runner engine against a local Kubernetes API fixture, not a live cluster.

```sh
go build ./cmd/...
go test ./internal/...
(cd integration && go test -v .)
```

See [design notes](RESEARCH.md) for the plugin contract, RBAC, cancellation and recovery tradeoffs.

## License

[GNU GPL version 3](LICENSE). See [third-party notices](THIRD_PARTY.md) before distributing binaries or images.
