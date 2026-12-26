![KRunner — Forgejo Actions on Kubernetes](assets/banner.svg)

# Keep the build cache. Skip the idle runners.

KRunner starts a fresh Forgejo Runner and a non-root Ubuntu Pod for each job on your Kubernetes cluster. Steps share a workspace. When the job ends, KRunner removes both Pods and unregisters the runner.

**[Install with Helm](docs/guide.md#install)** · [Run your first workflow](docs/guide.md#run-a-first-workflow) · [See how it works](docs/guide.md#how-it-works)

## Your workflow still says `ubuntu-latest`

```yaml
on: workflow_dispatch
jobs:
  hello:
    runs-on: ubuntu-latest
    steps:
      - run: echo 'Hello from KRunner' > message
      - run: cat message
```

Start with [one job at a time](examples/minimal/values.yaml). When you need more capacity, [set a concurrency limit per label](examples/multiple-pools/values.yaml). Jobs wait in Forgejo until a slot opens.

**Building container images?** [Enable rootless BuildKit](examples/buildkit/values.yaml) to reuse cached layers across jobs without mounting the host Docker socket. The workspace disappears after each run. The build cache stays on disk.

## Before you install

Forgejo 15+ · Kubernetes 1.33+ · Linux amd64 · Helm 3 · NetworkPolicy enforcement

**Experimental. Run trusted workflows only.** A Pod is not a VM. Keep unreviewed fork pull requests off these runners.

[Operator guide](docs/guide.md) · [Chart settings](charts/forgejo-krunner/README.md) · [Migrate an existing install](docs/guide.md#migrate-the-legacy-controller) · [Reusable actions](docs/guide.md#reusable-release-actions) · [GPLv3](LICENSE)
