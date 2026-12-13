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

The job image includes Bash, Git, Node.js 24 and `buildctl`. It has a read-only root filesystem, a writable `/shared` workspace and `/tmp`. Bake extra packages into [the image](build/ubuntu.Dockerfile); there is no `sudo` or runtime `apt install`. Workflow image overrides, service containers, added capabilities and Docker actions are unsupported. A separate BuildKit daemon is optional.

## Install

You need an existing Forgejo instance, a registry reachable by your nodes, Linux Kubernetes 1.33+ with native sidecars and enforced NetworkPolicy, `kubectl` and `envsubst`. Use dedicated `krunner` and `krunner-jobs` namespaces. The [example](examples/kubernetes) runs one job at a time. Review its network rules first: it assumes CoreDNS and public HTTPS for checkout. Adjust the allowlist for a private Forgejo endpoint or a different DNS setup.

### 1. Publish the images

From a trusted workstation logged into your registry, set `REGISTRY_PATH` to the registry and lowercase package owner, without `https://`. Use a clean checkout and build for your cluster's architecture. Docker is only used here for bootstrapping.

```sh
set -eu
: "${REGISTRY_PATH:?}"
tag=$(git rev-parse HEAD)
docker buildx build --push -f build/plugin.Dockerfile -t "$REGISTRY_PATH/forgejo-krunner:$tag" .
docker buildx build --push -f build/ubuntu.Dockerfile -t "$REGISTRY_PATH/ci-ubuntu:$tag" .
docker buildx imagetools inspect "$REGISTRY_PATH/forgejo-krunner:$tag"
docker buildx imagetools inspect "$REGISTRY_PATH/ci-ubuntu:$tag"
```

Set `PLUGIN_IMAGE` and `JOB_IMAGE` to the two full references, respectively, in `registry/owner/name@sha256:…` form using the reported digests. The plugin rejects a tag-only job image.

### 2. Configure the runner

Create a repository-scoped runner in Forgejo. Export `FORGEJO_URL` (the HTTPS instance URL), `RUNNER_UUID` and `RUNNER_TOKEN` (the runner's own token, not a registration token). Keep these values outside the checkout. The [configuration template](examples/runner.yml.in) maps `ubuntu-latest` to `k8s://ubuntu` and puts the work directory under `/shared`.

```sh
set -eu
: "${FORGEJO_URL:?}" "${RUNNER_UUID:?}" "${RUNNER_TOKEN:?}" "${JOB_IMAGE:?}"
kubectl apply -f examples/kubernetes/namespaces.yaml
envsubst < examples/runner.yml.in | kubectl -n krunner create secret generic runner \
  --from-file=config.yml=/dev/stdin --from-literal=job-image="$JOB_IMAGE"
```

For private images, provision a `registry` pull Secret in **both** namespaces. Use a Docker config file with read-only registry credentials, not a workstation credential helper. For public images remove `imagePullSecrets` from both accounts in [rbac.yaml](examples/kubernetes/rbac.yaml).

```sh
for ns in krunner krunner-jobs; do
  kubectl -n "$ns" create secret generic registry --type=kubernetes.io/dockerconfigjson \
    --from-file=".dockerconfigjson=${DOCKER_AUTH_FILE:?}"
done
```

### 3. Deploy and run a job

Render the manifests, substituting **only** the plugin image. Kubernetes expands `$(JOB_IMAGE)` from the Secret at Pod startup.

```sh
set -eu
export PLUGIN_IMAGE="${PLUGIN_IMAGE:?}"
kubectl kustomize examples/kubernetes | envsubst '${PLUGIN_IMAGE}' | kubectl apply -f -
kubectl -n krunner rollout status deployment/runner
kubectl -n krunner logs deployment/runner -c runner
```

Confirm the runner is online in Forgejo. Save this as `.forgejo/workflows/smoke.yml` on the default branch and dispatch it manually. Watch `kubectl -n krunner-jobs get pods -w` to see the Pod start and disappear.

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

For upgrades, update the `runner` Secret and plugin image together. Restart `deployment/runner` if only the Secret changed. Keep Runner pinned until you have tested its plugin API against this backend.

## Optional: build and push images

The [BuildKit example](examples/buildkit) runs one rootless builder with a 6 GiB cache claim using the default storage class. It needs user namespaces, unconfined AppArmor and seccomp, and disables the BuildKit process sandbox. **Use one builder per trust domain** and isolate it from sensitive workloads. These exceptions are not applied to job Pods.

Issue a server certificate for `buildkit.krunner.svc` and a separate client certificate from a dedicated CA. Set `TLS_DIR` to the directory containing the CA certificate, server certificate and server key. Never give the server key to a workflow.

```sh
kubectl -n krunner create secret generic buildkit-server \
  --from-file="${TLS_DIR:?}/ca.crt" --from-file="$TLS_DIR/tls.crt" --from-file="$TLS_DIR/tls.key"
kubectl apply -k examples/buildkit
kubectl -n krunner rollout status deployment/buildkit
```

To rebuild this project's images, set the Forgejo variable `BUILDKIT_HOST=tcp://buildkit.krunner.svc:1234`, secrets `BUILDKIT_CA`, `BUILDKIT_CERT`, `BUILDKIT_KEY` (PEM client credentials), and `REGISTRY_USER` and `REGISTRY_TOKEN` (package write access). Dispatch [Publish runner images](.forgejo/workflows/images.yml) from a reviewed ref. It prints digest references and does not upgrade the running installation.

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
