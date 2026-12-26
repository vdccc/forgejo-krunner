![KRunner on Kubernetes: one Forgejo Actions workflow fans out to three runner Pods, each with a separate job Pod. The API and web jobs use different BuildKit shards. Tests run without a builder.](assets/banner.svg)

# Keep the build cache. Skip the idle runners.

KRunner starts a fresh Forgejo Runner for each job, not each step. Its plugin runs the steps in a separate, non-root Ubuntu Pod with a shared workspace. When the job ends, KRunner removes both Pods and unregisters the runner.

In the [multi-pool example](examples/multiple-pools/values.yaml) above, tests run on `ubuntu-latest` while two `image-build` jobs run in parallel. Each build gets a different BuildKit shard with its own persistent cache.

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

Start with [one job at a time](examples/minimal/values.yaml). Set a concurrency limit per label and extra jobs wait in Forgejo until a slot opens.

**Building container images?** [Enable rootless BuildKit](examples/buildkit/values.yaml) to reuse cached layers without mounting the host Docker socket.

## Before you install

Forgejo 15+ · Kubernetes 1.33+ · Linux amd64 · Helm 3 · NetworkPolicy enforcement

**Experimental. Run trusted workflows only.** A Pod is not a VM. Keep unreviewed fork pull requests off these runners.

[Operator guide](docs/guide.md) · [Chart settings](charts/forgejo-krunner/README.md) · [Migrate an existing install](docs/guide.md#migrate-the-legacy-controller) · [Reusable actions](docs/guide.md#reusable-release-actions) · [GPLv3](LICENSE)
