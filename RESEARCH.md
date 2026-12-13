# Forgejo Actions on k0s: execution plugin decision

**Go for a trusted, shell-only pilot on stock Forgejo Runner v13.3.0. No-go for general-purpose or untrusted CI on the control-plane node.** The released plugin can keep one environment alive across steps, move files, stream output, report a process exit and tear down the environment. No Runner fork, second Actions client, Docker daemon, privileged build container or runtime socket is required. The plugin cannot implement Docker actions or guarantee cleanup after a crash through RPCs alone.

**Prototype:** [Kubernetes backend](internal/plugin), [job launcher](cmd/krunner-job) and [image workflow](.forgejo/workflows/images.yml). The implementation uses Runner's published Go bindings directly, not a fork of Runner or a vendored backend. One trusted Ubuntu profile includes the client for a separate, long-lived BuildKit service.

This is a source review as of 2026-12-12. Upstream behavior below is confirmed in the linked revisions; the proposed design, resource budgets and acceptance criteria have **not** been tested on this cluster. No cluster inspection or changes were made.

## What shipped

[PR #1500](https://code.forgejo.org/forgejo/runner/pulls/1500) merged as [55b67244][merge]. The first release containing it was [v13.1.0](https://code.forgejo.org/forgejo/runner/releases/tag/v13.1.0). Pin [v13.3.0](https://code.forgejo.org/forgejo/runner/releases/tag/v13.3.0) (2026-12-01, [141cae9d][pin]) and its [BackendPlugin definition][proto], **not** the merge snapshot. [Experimental feedback #1773](https://code.forgejo.org/forgejo/runner/issues/1773) explicitly leaves long-term support open.

- Between merge and the first release, [Create lost env and working directory][fields], [directory creation shifted to the plugin][mkdir], [Exec gained exclusive result variants][oneof], [Start became a stream][start] and [platform/path descriptors moved from Capabilities to Create][paths]. Old clients and servers can disagree even though both say `v1alpha`.
- Since then Runner [clamps environment lifetime to the job deadline][clamp] and [fixed Unix-socket dialing][uds]. The `.proto` at v13.2.0, v13.2.2 and v13.3.0 has the same Git blob `65db65a9479e9bc59d6127b22d23c324a971d947`. [Main at e5c5a196][main] had no further changes under `act/plugin` relative to the pin. Diff the schema **and adapter** on upgrades; run the two acceptance cases below before rollout.

### One job through Runner

1. **Route.** A workflow requests `runs-on: ubuntu-latest`. Runner [declares only label names and checks Docker only for Docker labels][daemon], [fetches tasks and enforces capacity][poll], and [passes the platform picker and plugin configs to act][run]. [Labels.Parse][parse] requires a plugin argument; [PickPlatform][pick] takes the first matching `runs-on` entry. Use one profile label per job, not a combination of labels.
2. **Connect, don't spawn.** For `ubuntu-latest:k8s://ubuntu`, [RunContext.startContainer, pluginName and pluginLabelArg][route] select `plugins.k8s` and strip `//` to give `ubuntu`. [containerImage][image] supplies a separate interpolated job image or the empty string. [startPluginEnvironment][route] opens a client per job to an **already running** service. [NewClient][dial] requires standard `grpc.health.v1.Check` for the empty service to return `SERVING`, then `Capabilities` with a nonempty name. No executable discovery or version negotiation. Match the [30-second client keepalive][alive] so quiet commands survive. This path opts into plaintext TCP; use the socket, not a network Service.
3. **Run.** Runner evaluates expressions, conditions, services and timeouts. Its [plugin adapter][create] implements the existing execution interface. `Pull` is a no-op; `Create → Start → CopyIn` seeds `workflow/event.json` and `workflow/envs.txt`. Runner then drives pre/main/post steps, often with several transfers per command. The plugin never receives a workflow or a complete step list.
4. **Report and stop.** [runStepExecutor][steps] interprets success, failure and `continue-on-error`. [useStepLogger][logger] feeds both streams to Runner's line/command handler. [Reporter.Fire][fire] records results; [ReportLog and ReportState][report] send logs and task state to Forgejo. A terminal remote task state can cancel the local context. [newJobExecutor][final] runs post work where applicable and puts cleanup outside startup and the step pipeline, on a fresh timeout. The [cleanup callback][setup] calls `Remove` then closes the client; [adapter.Remove][remove] needs a successful `Create` reply. A lost reply, dead process or partition bypasses that guarantee.

## Running the prototype

On Linux with Go 1.26+ run `go build ./cmd/...` and `go test ./internal/...`. Run `cd integration && go test -v .` with Bubblewrap and unprivileged user namespaces available. The integration suite runs the released Runner execution engine, gRPC and SPDY against a local Kubernetes API fixture. It does not require cluster credentials and cannot validate scheduling, image pulls, real admission or Forgejo connectivity.

**Bootstrap.** From a trusted workstation configured with registry credentials in `DOCKER_CONFIG` and BuildKit mTLS files `ca.pem`, `cert.pem`, `key.pem` in `TLS_DIR`, run from this repository. Set `BUILDKIT_HOST` to the reachable `tcp://host:port` endpoint, `REGISTRY` to Forgejo's registry host and `OWNER` to the lowercase package owner. Keep both credential directories outside the checkout.

```sh
publish() {
  buildctl --addr "$BUILDKIT_HOST" --tlsdir "$TLS_DIR" build \
    --frontend dockerfile.v0 --local context=. --local dockerfile=build \
    --opt "filename=$1.Dockerfile" \
    --output "type=image,name=$REGISTRY/$OWNER/$2:$(git rev-parse HEAD),push=true" \
    --metadata-file "$DOCKER_CONFIG/$2.json"
}
publish plugin forgejo-krunner
publish ubuntu ci-ubuntu
```

Use the `containerimage.digest` fields to pin both images in `miyu-kube`. Run the plugin beside stock Runner v13.3.0 with `-namespace ci-jobs -image "$REGISTRY/$OWNER/ci-ubuntu@sha256:…"` (substitute the actual digest). Share a private writable `/run/krunner` volume and GID 1000 with Runner. Only the plugin needs projected in-cluster credentials. Create the no-permissions `krunner-job` service account in the dedicated job namespace. Configure image pull credentials on the appropriate service accounts if packages are private; verify the node can resolve and authenticate Forgejo.

**Runner configuration.** Set `runner.capacity: 1`, `container.workdir_parent: shared/workdir`, and top-level `plugins.k8s.address: unix:///run/krunner/backend.sock`. Use only `ubuntu-latest:k8s://ubuntu` in the [connection's `labels` list][connections]. Workflows request `runs-on: ubuntu-latest`. [Create][wirecreate] rejects other profiles, service containers, added capabilities and workflow image overrides. The Ubuntu image includes Git, Node 24, `buildctl` and the launcher. Files persist under `/shared` and `/tmp` for this job only. No `sudo`, runtime package installation or Docker actions.

**Subsequent builds.** Set Forgejo variable `BUILDKIT_HOST` to the internal TLS endpoint and secrets `BUILDKIT_CA`, `BUILDKIT_CERT`, `BUILDKIT_KEY` (PEM), `REGISTRY_USER` and `REGISTRY_TOKEN` (package write access). Manually dispatch **Publish runner images** from a reviewed ref. It pushes SHA-tagged images and prints digest references; promotion is a separate `miyu-kube` change. Retain the last working pair for rollback.

**Authorization.** Labels route work; they do not grant permission. The RPC has no trustworthy repository or event identity. Advertise sensitive profiles only on registrations scoped to trusted repositories and reviewed workflows. Where trust differs, use separate Runner/plugin instances with separate sockets, profile allowlists, service accounts and job namespaces. Do not expose a builder or root registration to untrusted PRs.

**Ubuntu package installation.** `ubuntu-latest` is a local alias, not a promise of GitHub-hosted VM features. For jobs that need `apt-get`, configure the `ubuntu` profile on a dedicated trusted registration with a separate admission policy and namespace. Its main container runs as UID 0 with a writable ephemeral root filesystem, only the capabilities needed for the approved packages and egress to approved mirrors. Keep `privileged: false`, `allowPrivilegeEscalation: false`, `RuntimeDefault` seccomp and the bans on host access and cluster credentials. Do not advertise competing variants under the same label to the same repositories. Verify a package installed in one step is available in the next and absent from a fresh job. Until that policy is approved, bake packages into the pinned image.

## Reuse decision

[PR #1472](https://code.forgejo.org/forgejo/runner/pulls/1472) was **closed unmerged**, not rejected as technically impossible. Reviewers [asked for design and community feedback][review] and [wanted backend support, docs and Kubernetes expertise outside Runner][burden]. [Design #107][discussion] contrasted a backend driven by Runner with an external orchestrator starting ephemeral runners. The [standalone-server discussion][standalone] addressed sharing clients and state between jobs. The [closing comment][closed] points to #1500 as the alternative. The shipped code, not the early `go-plugin` subprocess proposal, determines startup.

At [#1472 head 26a4ce1e][old], [label parsing][oldlabel] special-cases `k8spod://<podspec>`, [Runner configuration][oldconfig] changes workspace defaults, and [startK8sEnvironment][oldstart] directly constructs [NewK8sPod][oldjob], adapters and `common.Executor` pipelines inside Runner v12. Drop all of that, including the `GetK8s` branch and custom Runner configuration. Reuse the execution patterns below, not unrestricted PodSpec loading, implicit credential discovery or assumptions from the [fake-client tests][oldtests].

| Candidate | Evidence and decision |
|---|---|
| [sjones512/forgejo-runner-kubernetes, 98c0c22b][sj] | Closest fit. [MIT][sjlic], v13.2.0 protocol, author reports ARM64 k3s shell and JS experience, **not** k0s validation. [Create/podSpec][sjpod] use a bare Pod, `emptyDir`, disabled token mounting and reject services. Keep the stream handlers and tests. Replace image selection from `label_arg`, name-derived Pod reuse, [TCP listener][sjtcp], [env in exec argv][sjexec] and [zero-grace, name-only deletion][sjdel]. Add admission controls and orphan collection. Prefer contributing these changes upstream. |
| [eleboucher/runner-k8s-plugin v13.3.1, 3dde7e7c][ele] | The earlier author's standalone implementation. [Pins Runner v13.2.2][elemod]; [Create/Start][elesrv] split allocation from startup. [Creates Jobs][elejob] with deadline, no backoff, 600-second finished TTL and optional service containers. Useful if Job GC is preferred. [Exec][eleexec] passes env via argv and [newExecCommand logs the URL at debug level][eleurl]; [Remove][eledel] can report success after deletion errors. Do not deploy unchanged. |
| [bjw-s snapshot 8f0d73b5][bjw] | Depends on a replaced v12 Runner module and [reads removed Create fields][bjwcreate]. Not a drop-in for this release. |

**License boundary.** The [protocol and generated derivatives][proto] are explicitly MIT; retain notices and permission text for MIT code, including the selected plugin. [client-go][clientlic] is Apache-2.0; preserve applicable license/NOTICE and change notices. The [old Runner backend][oldlic] and [eleboucher plugin][elelic] are GPL-3.0-or-later, not covered by the protocol exception. For an MIT implementation, independently implement their ideas rather than copying code or tests. If distributing a GPL adaptation instead, preserve notices, mark changes, license the covered derivative accordingly and provide corresponding source for binaries under [GPL §§4–6][gpl].

## Operation map

The second column describes the **released** contract. The third is historical code, not a claim that #1472 ran on this node. The last column is the proposed `client-go` implementation.

| Operation | Runner / RPC | #1472 head | Kubernetes operation and gap |
|---|---|---|---|
| Connect and allocate | Health, `Capabilities`, then [CreateRequest/Response][wirecreate]: name, image, advisory caps, services, options, label argument, lifetime → opaque ID, paths, OS/arch and PATH rules | [In-process factory][oldjob] and [cached client][oldclient] | Validate the profile and create a bare Pod. Return its random name as the ID and Linux metadata. No repo/run/attempt identity, raw workflow, resource spec, registry credentials or arbitrary `container.options` in this RPC. Never infer authorization from `name`. |
| Start and workspace | [Start][wirestart] streams optional progress and exactly one `StartComplete.image_env` | [createPod/ensureSharedVolume][oldpod] load YAML, keep `main` sleeping and default `/shared` to a 10 GiB `emptyDir` | Poll `Pods.Get` with a 90-second deadline for readiness. Use `restartPolicy: Never`, a bounded idle main process and disk `emptyDir`. Initialize writable paths and return only known image defaults, not a dump of runtime env. |
| Paths and files in | [Copy, CopyDir, streamCopyIn][copyin] → client-streamed plain tar. First chunk has ID and destination; [reject repeated metadata][wirecopy] | [Copy/CopyDir/CopyTarStream][oldcopy] gzip into exec stdin | Create destination inside the Pod, then stream tar over `pods/exec` stdin, preserving executable bits; no gzip on the RPC. Reject traversal, escaping links and special files; bound bytes, entries and durations. No extraction on the plugin host. |
| Files out and step state | [CopyOut/GetContainerArchive][copyout] → server-streamed plain tar. [Runner][steps] resets and reads `FORGEJO_*` / `GITHUB_*` ENV, OUTPUT, STATE, PATH and STEP_SUMMARY files | [GetContainerArchive/UpdateFromEnv][oldcopy] archive by basename and delegate parsing | Exec tar in the containing directory; send the requested regular file **first**, not a parent directory ([ParseEnvFile][parser], [#1680][tarissue]). Keep stderr separate. Runner, not the plugin, updates later env, action state, paths and output expressions. A shell `export` alone does not persist. Test actual values: Runner ignores some file-command copy errors. |
| Shell and working directory | [stepRun][shell] copies a script, then [ExecRequest][wireexec] carries argv, env, optional user and cwd. [Adapter][exec] fills an empty cwd from Runner's workdir | [K8sPod.Exec][oldexec] uses `mkdir`, `sh` + `cd` + `env`; ignores user | Non-TTY POST `pods/exec` into `main`. [PodExecOptions][execopts] has no env, cwd or user fields. Use the private launcher described below. Resolve relative paths against the workspace, reject escapes and unsupported user changes. |
| Logs and result | [Exec][exec] consumes tagged stdout/stderr `DataChunk`s, then `ExecComplete(exit_code)` or `ExecFailed(error_message)`; a missing terminal record is an error | [StreamWithContext][oldexec] forwards writers and wraps errors | Serialize concurrent stream sends with backpressure. Map normal exit to 0 and [remote nonzero status][v4] via `errors.As` / `ExitStatus()` to the exact code. Use nonempty `ExecFailed` for launch failure, gRPC status for invalid requests, cancellation or transport loss. Never retry a possibly started command. No `pods/log` needed. |
| JavaScript and composite actions | [Action staging and node invocation][node], [action paths][nodepath]: same copy and exec RPCs; composite children use their own step types | [Same Node approach][oldnode] | Later profile: include compatible `node`, Git, CAs and required tools; verify remote staging, checkout, pre/post and network access. No automatic Node install or guaranteed version match. A composite only works if its children do. |
| Container actions | [SupportsDockerContainerActions is false][docker]; both [docker://][dockerstep] and [runs.using: docker][dockeraction] fail before plugin execution | [Also explicitly rejected][olddocker] | No action-image build/run RPC. A **job** image is not a container **action**. Use shell/JS equivalents or a separate suitable runner; a sidecar cannot change this dispatch. |
| Services and health | [Create.services][wirecreate] supplies only ID, image, env and port strings; [IsHealthy][remove] is a no-op | [Sibling containers and loopback aliases][oldsvc], shared writable workspace, [two watches][oldwait] | Reject services in the pilot. Later allow known sibling containers with distinct ports, aliases to `127.0.0.1`, individual limits and profile-defined readiness probes. No workspace mount by default. Check all expected statuses, not just `Running`; recheck around exec. No Docker port remapping, health options, private networks or per-service lifecycle RPC. Reject unsupported mappings and secret-bearing service env. |
| Cancel, remove, recover | [Stream context cancellation][proto], then `Remove`; no `Cancel`, inventory, reconnect or lease RPC ([#1683][orphans]) | [Start][oldexec] cleans up the first watch failure but not a subsequent readiness error; [deletePod][olddel] tolerates absence | Stop the command, serialize teardown per ID, delete by UID and verify absence. Clean up failed startup locally. Reconcile stale objects independently of Runner; details below. |

### Implementation choices that affect correctness

**Paths.** Configure `container.workdir_parent: shared/workdir`. [Runner builds `/<parent>/<owner>/<repo>`][run] and [ToContainerPath is identity][create]; returning `root_path` does not relocate it. Mount one volume at `/shared`, with separate `workdir`, `act`, `toolcache`, `tmp` and writable home directories. Return matching paths from `Create`. Create the repository directory on first exec if needed. No PVC, host checkout, cross-job cache or workspace per step. [Pod removal destroys `emptyDir`][volume].

**Exec transport.** Include `sh`, `tar`, core utilities and a small launcher in every pinned profile image. Invoke only a fixed launcher path and non-secret operation ID through Kubernetes. Send length-bounded argv, environment and cwd as framed **stdin** to that launcher, which validates paths, changes directory and starts the exact argv without shell interpolation. Preserve multiline values and dashed action input keys. Do not store step values in Pod specs or log request bodies, URLs or raw errors. [VersionedParams][params] and [Request.URL][url] encode even POST command arguments in the query. A shell-quoting fix would not prevent disclosure. The plugin RPC itself has no interactive stdin or TTY.

**Cancellation.** Watch `stream.Context().Done()` even for silent commands. [StreamWithContext][spdy] closes transport; it is not proof the process died. A step timeout and a canceled job can look identical, and Runner may still run post steps. For the two-run pilot, invalidate and delete the entire environment on interrupted exec, explicitly excluding step-timeout recovery and post-cancel actions. Before supporting those, have the launcher supervise a per-exec process group and accept a second bounded stop command by ID; confirm termination before reuse or fail closed and delete. Never wait for `Remove` while holding a lock that prevents cancellation. A normal completed stream closing is not a cancellation request.

**Pod versus Job.** Choose a bare Pod. Forgejo/Runner own task assignment, outcomes, cancellation and any user-requested rerun; this is **not** a promise of automatic retry after infrastructure failure. The Pod's idle PID 1 does not reflect step exit codes. A replacement cannot resume the exec stream or recover the workspace. A `batch/v1` Job adds child discovery, controller and RBAC overhead and can [start the program twice][twice] even with one completion and parallelism one. Its real advantage is controller-enforced deadline and [TTL after termination][ttl]. If reliable independent sweeping is unavailable, use a Job with `backoffLimit: 0`, `restartPolicy: Never`, one completion, deadline and TTL; bind to the first child UID, fail on replacement and delete the parent with cascading cleanup. TTL alone never ends an active sleeper.

**Crash recovery.** Label Pods with a fixed installation ID, managed-by value and random environment ID. Set `activeDeadlineSeconds` from the smaller of remaining Runner lifetime and operator cap; bound startup separately. On ambiguous create, look up the same name and verify ownership instead of creating another. On failure or `Remove`, use a fresh bounded context, [UID precondition][uid], short graceful deletion and GET until `NotFound`. Treat already-gone owned resources as success; surface other failures. Don't [force-delete as proof of termination][force]. At startup and periodically, list only this installation's Pods; remove terminal and expired attempts using creation time plus policy, including unscheduled Pods. Never reap merely because local memory is empty. The [kubelet deadline][deadline] depends on start time and does not delete the object. If the plugin stays down, a supervisor must restart the sweeper or an independently scheduled janitor must run it. Alert on stale Pods and failed cleanup.

## Deployment boundary and limits

Keep Go plugin, launcher and contract checks here. Put Runner configuration, service accounts, policies, quotas and deployment manifests in `miyu-kube`. Use a trusted controller namespace and a separate, otherwise empty build namespace. Co-locate Runner and plugin as separate processes/containers sharing only a restricted Unix-socket directory. Mount Runner credentials only into Runner; disable automatic token mounts and explicitly project a short-lived API token and CA only into the plugin. Never mount that directory, tokens, kubeconfig or containerd/Docker sockets into builds.

**Minimum build-namespace Role** for the selected design, bound to the controller's plugin service account. Core API group only; typed client, GET polling and POST-only SPDY exec. [Request verbs][verbs] and [ExecREST.Connect][connect] determine authorization.

| Resource | Verbs | Purpose |
|---|---|---|
| `pods` | `create`, `get`, `delete` | Provision, poll readiness and confirm removal. |
| `pods` | `list` | Startup/periodic sweep only. Move this to the janitor if separate; it also needs `delete` and `get` for confirmation. |
| `pods/exec` | `create` | POST command and tar streams. If switching to WebSocket GET, add `get` here and retain `create` for upgrade authorization/fallback. |

No watch for polling, no `deletecollection`, logs, Secrets, nodes, namespaces, RBAC writes, Jobs or cluster-wide grants. The Job alternative needs `batch/jobs` create/get/delete plus child Pod discovery instead of direct Pod creation. [Workload creation can indirectly access other identities and data][rbac]; labels are not authorization and [resourceNames cannot restrict top-level create][names]. Never place a controller or unrelated privileged service account in the build namespace.

- **Admission, not just plugin validation.** Fix the namespace, no-permissions build account, [automountServiceAccountToken: false][sa], allowed digest(s), volume types, resources and command profile. Deny Kubernetes token projections, workflow-supplied Secret references, host paths/namespaces/ports, devices, privileged containers, unapproved scheduling overrides and arbitrary PodSpec patches. Enforce [Restricted Pod Security][pss] for the non-root pilot and BuildKit client: numeric non-root UID/GID, writable volume ownership, `allowPrivilegeEscalation: false`, drop `ALL`, `RuntimeDefault` seccomp and a read-only root with bounded writable scratch. Apply to every container. The apt-capable Ubuntu variant cannot run under this policy; isolate its exception rather than relaxing these namespaces.
- **Network.** Default-deny ingress and egress; the shell proof needs no build egress. For publishing allow DNS, Forgejo and the internal builder for the trusted jobs; Runner must also reach the pinned checkout action source. Verify CNI enforcement and block node, API, metadata and management endpoints separately: [NetworkPolicy has node exceptions][net]. Container image pulls are node operations, so constrain registries/images at admission too.
- **80 GB is disk capacity, not CI allowance.** First measure free bytes/inodes, filesystem layout, control-plane peaks and containerd image/cache growth. Reserve system and eviction headroom before enabling CI. Proposed initial ceiling, **not measured capacity**: Runner capacity 1, namespace `count/pods: 1`, main requests 250m CPU / 256 MiB RAM / 1 GiB ephemeral, limits 1 CPU / 1 GiB RAM / 2 GiB ephemeral, disk `emptyDir.sizeLimit: 1 GiB`, 45-minute maximum to accommodate cold builds. Enforce aggregate [ResourceQuota][quota] and required per-container limits; count extra scratch, logs, writable layers and any future siblings within the budget. Cap log volume and PID use; monitor image GC, inode pressure and stale workloads. Stop admission if headroom is inadequate.
- **Limits are not a sandbox.** [Kubelet accounting and eviction][storage] depend on filesystem support and scans; deleted-open files can escape scans. [Image layers and disk pressure][pressure] affect the whole node. Only reviewed, bounded jobs from trusted repositories and trusted changes belong here. No public fork PRs, arbitrary third-party actions, privileged builds or heavy image builds. Use a separate worker/VM and trust boundary for hostile or resource-intensive work.

## Dockerfile builds: one long-lived BuildKit Pod with disposable cache

In `miyu-kube`, run a single-replica Deployment with rootless `buildkitd` in a separate builder namespace. Expose it only through an internal [Service with mutual TLS][bkservice]. The ephemeral Ubuntu job sends context and Dockerfile through `buildctl`; BuildKit pushes images to the in-cluster Forgejo registry. No shared mount or new plugin RPC is needed.

- **Cache only on the builder.** Start with a disk-backed `emptyDir` at `/home/user/.local/share/buildkit` and provisional 10 GiB limit. It survives job deletion and builder container restarts, not builder Pod replacement. Set [worker GC][bkgc] below that capacity, leave room for active builds and monitor free bytes and inodes. GC is not a hard limit. Budget persistent registry storage separately.
- **Limit access to one trust domain.** Only reviewed publishing workflows should receive the client credentials and package-scoped registry credentials. Withhold both from untrusted PRs. Restrict builder ingress to trusted jobs and constrain builder egress separately. Keep credentials outside the build context and out of image layers and cache.
- **Gate deployment on isolation.** The [upstream rootless example][bkrootless] relaxes seccomp and AppArmor and disables the [process sandbox][bksandbox]. Do not copy these settings into CI job Pods. If the builder cannot run within the accepted node security policy, move it to an isolated worker or VM rather than weakening the control plane.
- **Prove cache reuse.** Build and push a small Dockerfile, then rebuild from a fresh job against the same builder Pod. Require a cache hit on an unchanged, nontrivial `RUN` layer. Change an input and confirm dependent layers rebuild. Verify a cold build after cache loss, and that canceling a job stops remote work.

## Delivery sequence and open risks

1. **Contract and policy.** Keep one profile. Gate upgrades on the same contract tests and rejection of unknown profiles and workflow overrides before allocation.
2. **Execution and recovery.** Implement the Pod lifecycle, private launcher, tar boundaries and independent sweeper together. Exercise malformed archives, quiet cancellation, process/transport failures, lost create replies, restart and stale UID protection before broadening access. Never replay a command after an ambiguous disconnect.
3. **Deployment gate.** In `miyu-kube`, verify actual k0s/Kubernetes version, matching `client-go`, API upgrade support, admission, CNI, token isolation, disk accounting and node headroom. Kubernetes references below use [v1.36.1][krev] and [release-1.36 docs snapshot][drev] as API evidence, not the detected cluster version. Run the proof before adding JS, then services. Require positive readiness and timeout tests for each service profile.

[connections]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/internal/pkg/config/config.example.yaml#L234-L264
[bkservice]: https://github.com/moby/buildkit/blob/686edfa5ea7ec2b5d6b16d48f42b657972f0c290/examples/kubernetes/README.md#deployment--service
[bkgc]: https://github.com/moby/buildkit/blob/686edfa5ea7ec2b5d6b16d48f42b657972f0c290/docs/buildkitd.toml.md#L96-L120
[bkrootless]: https://github.com/moby/buildkit/blob/686edfa5ea7ec2b5d6b16d48f42b657972f0c290/examples/kubernetes/deployment+service.rootless.yaml
[bksandbox]: https://github.com/moby/buildkit/blob/686edfa5ea7ec2b5d6b16d48f42b657972f0c290/docs/rootless.md#containerized-deployment
[merge]: https://code.forgejo.org/forgejo/runner/src/commit/55b67244793c577c8ecd7f2e6343b0101e3ae1e5/act/plugin/proto/v1alpha/plugin.proto
[pin]: https://code.forgejo.org/forgejo/runner/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431
[main]: https://code.forgejo.org/forgejo/runner/commit/e5c5a19665648550c01eec099e030e2dba4c3a69
[fields]: https://code.forgejo.org/forgejo/runner/commit/cc052b63e34b427d62684cef31f152cf373af701
[mkdir]: https://code.forgejo.org/forgejo/runner/commit/8f6679eb6be38887a448b811910eb73d081831f4
[oneof]: https://code.forgejo.org/forgejo/runner/commit/fef7d81f385d841d8d5cbca4a8e1a81a4321546a
[start]: https://code.forgejo.org/forgejo/runner/commit/86dbc5c24bb884f7ab7be46b1ea5d69f0bffad53
[paths]: https://code.forgejo.org/forgejo/runner/commit/6095cb17bfdbded5aa4ea84c18a4b69fd9574cca
[clamp]: https://code.forgejo.org/forgejo/runner/commit/dee06d63ab3ec1a42004a20bc9431ed210fcb6dd
[uds]: https://code.forgejo.org/forgejo/runner/commit/af0da68372c49ffd0e04d6611f80c2c417d838f5
[proto]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/plugin/proto/v1alpha/plugin.proto#L1-L81
[wirecreate]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/plugin/proto/v1alpha/plugin.proto#L85-L154
[wirestart]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/plugin/proto/v1alpha/plugin.proto#L156-L171
[wireexec]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/plugin/proto/v1alpha/plugin.proto#L173-L214
[wirecopy]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/plugin/proto/v1alpha/plugin.proto#L216-L246
[daemon]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/internal/app/cmd/daemon.go#L161-L211
[poll]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/internal/app/poll/poller.go#L104-L203
[run]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/internal/app/run/runner.go#L337-L383
[parse]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/internal/pkg/labels/labels.go#L34-L80
[pick]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/internal/pkg/labels/labels.go#L160-L191
[route]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/runner/run_context.go#L1021-L1113
[image]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/runner/run_context.go#L1320-L1349
[setup]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/runner/run_context.go#L1115-L1171
[dial]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/plugin/client.go#L104-L193
[alive]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/plugin/client.go#L22-L33
[create]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/plugin/adapter.go#L172-L308
[exec]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/plugin/adapter.go#L310-L393
[copyin]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/plugin/adapter.go#L395-L503
[copyout]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/plugin/adapter.go#L505-L575
[remove]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/plugin/adapter.go#L577-L603
[steps]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/runner/step.go#L178-L260
[logger]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/runner/job_executor.go#L274-L298
[final]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/runner/job_executor.go#L142-L201
[fire]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/internal/pkg/report/reporter.go#L125-L214
[report]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/internal/pkg/report/reporter.go#L448-L526
[parser]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/container/parse_env_file.go#L14-L47
[tarissue]: https://code.forgejo.org/forgejo/runner/issues/1680
[orphans]: https://code.forgejo.org/forgejo/runner/issues/1683
[shell]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/runner/step_run.go#L34-L87
[node]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/runner/action.go#L133-L205
[nodepath]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/runner/action.go#L572-L590
[docker]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/plugin/adapter.go#L92-L102
[dockerstep]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/runner/step_docker.go#L59-L66
[dockeraction]: https://code.forgejo.org/forgejo/runner/src/commit/141cae9de4e13c32c489d99b94bdffa38ca0a431/act/runner/action.go#L281-L289
[review]: https://code.forgejo.org/forgejo/runner/pulls/1472#issuecomment-83258
[burden]: https://code.forgejo.org/forgejo/runner/pulls/1472#issuecomment-83269
[closed]: https://code.forgejo.org/forgejo/runner/pulls/1472#issuecomment-97595
[discussion]: https://code.forgejo.org/forgejo/forgejo-actions-feature-requests/issues/107
[standalone]: https://code.forgejo.org/forgejo/forgejo-actions-feature-requests/issues/107#issuecomment-85283
[old]: https://code.forgejo.org/forgejo/runner/commit/26a4ce1e340ad686ca8b02bc31614c99913ddc75
[oldlabel]: https://code.forgejo.org/forgejo/runner/src/commit/26a4ce1e340ad686ca8b02bc31614c99913ddc75/internal/pkg/labels/labels.go#L29-L65
[oldconfig]: https://code.forgejo.org/forgejo/runner/src/commit/26a4ce1e340ad686ca8b02bc31614c99913ddc75/internal/app/run/runner.go#L347-L386
[oldstart]: https://code.forgejo.org/forgejo/runner/src/commit/26a4ce1e340ad686ca8b02bc31614c99913ddc75/act/runner/run_context.go#L888-L990
[oldjob]: https://code.forgejo.org/forgejo/runner/src/commit/26a4ce1e340ad686ca8b02bc31614c99913ddc75/act/container/kubernetes_job.go#L12-L46
[oldclient]: https://code.forgejo.org/forgejo/runner/src/commit/26a4ce1e340ad686ca8b02bc31614c99913ddc75/act/container/kubernetes_client.go#L28-L80
[oldpod]: https://code.forgejo.org/forgejo/runner/src/commit/26a4ce1e340ad686ca8b02bc31614c99913ddc75/act/container/kubernetes_run.go#L376-L525
[oldexec]: https://code.forgejo.org/forgejo/runner/src/commit/26a4ce1e340ad686ca8b02bc31614c99913ddc75/act/container/kubernetes_run.go#L97-L184
[oldcopy]: https://code.forgejo.org/forgejo/runner/src/commit/26a4ce1e340ad686ca8b02bc31614c99913ddc75/act/container/kubernetes_run.go#L186-L315
[oldsvc]: https://code.forgejo.org/forgejo/runner/src/commit/26a4ce1e340ad686ca8b02bc31614c99913ddc75/act/container/kubernetes_run.go#L449-L472
[oldwait]: https://code.forgejo.org/forgejo/runner/src/commit/26a4ce1e340ad686ca8b02bc31614c99913ddc75/act/container/kubernetes_run.go#L527-L615
[olddel]: https://code.forgejo.org/forgejo/runner/src/commit/26a4ce1e340ad686ca8b02bc31614c99913ddc75/act/container/kubernetes_run.go#L617-L631
[oldnode]: https://code.forgejo.org/forgejo/runner/src/commit/26a4ce1e340ad686ca8b02bc31614c99913ddc75/act/runner/action.go#L183-L218
[olddocker]: https://code.forgejo.org/forgejo/runner/src/commit/26a4ce1e340ad686ca8b02bc31614c99913ddc75/act/runner/action.go#L280-L286
[oldtests]: https://code.forgejo.org/forgejo/runner/src/commit/26a4ce1e340ad686ca8b02bc31614c99913ddc75/act/container/kubernetes_run_test.go#L454-L484
[oldlic]: https://code.forgejo.org/forgejo/runner/src/commit/26a4ce1e340ad686ca8b02bc31614c99913ddc75/README.md#L9-L11
[gpl]: https://code.forgejo.org/forgejo/runner/src/commit/26a4ce1e340ad686ca8b02bc31614c99913ddc75/LICENSE#L195-L252
[sj]: https://github.com/sjones512/forgejo-runner-kubernetes/blob/98c0c22b2509bbe9df5e72a28f93bf6cfadd3136/README.md#L1-L5
[sjlic]: https://github.com/sjones512/forgejo-runner-kubernetes/blob/98c0c22b2509bbe9df5e72a28f93bf6cfadd3136/LICENSE
[sjpod]: https://github.com/sjones512/forgejo-runner-kubernetes/blob/98c0c22b2509bbe9df5e72a28f93bf6cfadd3136/internal/plugin/server.go#L141-L226
[sjtcp]: https://github.com/sjones512/forgejo-runner-kubernetes/blob/98c0c22b2509bbe9df5e72a28f93bf6cfadd3136/cmd/forgejo-runner-kubernetes/main.go#L59
[sjexec]: https://github.com/sjones512/forgejo-runner-kubernetes/blob/98c0c22b2509bbe9df5e72a28f93bf6cfadd3136/internal/plugin/transport.go#L30-L84
[sjdel]: https://github.com/sjones512/forgejo-runner-kubernetes/blob/98c0c22b2509bbe9df5e72a28f93bf6cfadd3136/internal/plugin/server.go#L292-L317
[ele]: https://git.erwanleboucher.dev/eleboucher/runner-k8s-plugin/releases/tag/v13.3.1
[elemod]: https://git.erwanleboucher.dev/eleboucher/runner-k8s-plugin/src/commit/3dde7e7c31b40c31dda65f01eaecf964e9fcdc16/go.mod#L7-L18
[elesrv]: https://git.erwanleboucher.dev/eleboucher/runner-k8s-plugin/src/commit/3dde7e7c31b40c31dda65f01eaecf964e9fcdc16/server.go#L216-L276
[elejob]: https://git.erwanleboucher.dev/eleboucher/runner-k8s-plugin/src/commit/3dde7e7c31b40c31dda65f01eaecf964e9fcdc16/k8s_pod.go#L689-L795
[eleexec]: https://git.erwanleboucher.dev/eleboucher/runner-k8s-plugin/src/commit/3dde7e7c31b40c31dda65f01eaecf964e9fcdc16/k8s_pod.go#L190-L260
[eleurl]: https://git.erwanleboucher.dev/eleboucher/runner-k8s-plugin/src/commit/3dde7e7c31b40c31dda65f01eaecf964e9fcdc16/k8s_pod.go#L1236-L1267
[eledel]: https://git.erwanleboucher.dev/eleboucher/runner-k8s-plugin/src/commit/3dde7e7c31b40c31dda65f01eaecf964e9fcdc16/server.go#L463-L483
[elelic]: https://git.erwanleboucher.dev/eleboucher/runner-k8s-plugin/src/commit/3dde7e7c31b40c31dda65f01eaecf964e9fcdc16/README.md#L137-L139
[bjw]: https://github.com/bjw-s/forgejo-runner-k8s-plugin/blob/8f0d73b57c632f5acd865a496a795254a574ca82/go.mod#L1-L10
[bjwcreate]: https://github.com/bjw-s/forgejo-runner-k8s-plugin/blob/8f0d73b57c632f5acd865a496a795254a574ca82/server.go#L158-L166
[krev]: https://github.com/kubernetes/kubernetes/commit/756939600b9a7180fc2df6550a4585b638875e67
[drev]: https://github.com/kubernetes/website/commit/1de955ebabe7e17da1ebb4f582635491227f4157
[clientlic]: https://github.com/kubernetes/kubernetes/blob/756939600b9a7180fc2df6550a4585b638875e67/staging/src/k8s.io/client-go/LICENSE
[execopts]: https://github.com/kubernetes/kubernetes/blob/756939600b9a7180fc2df6550a4585b638875e67/staging/src/k8s.io/api/core/v1/types.go#L7335-L7368
[params]: https://github.com/kubernetes/kubernetes/blob/756939600b9a7180fc2df6550a4585b638875e67/staging/src/k8s.io/client-go/rest/request.go#L431-L459
[url]: https://github.com/kubernetes/kubernetes/blob/756939600b9a7180fc2df6550a4585b638875e67/staging/src/k8s.io/client-go/rest/request.go#L551-L584
[v4]: https://github.com/kubernetes/kubernetes/blob/756939600b9a7180fc2df6550a4585b638875e67/staging/src/k8s.io/client-go/tools/remotecommand/v4.go#L88-L118
[spdy]: https://github.com/kubernetes/kubernetes/blob/756939600b9a7180fc2df6550a4585b638875e67/staging/src/k8s.io/client-go/tools/remotecommand/spdy.go#L146-L175
[verbs]: https://github.com/kubernetes/kubernetes/blob/756939600b9a7180fc2df6550a4585b638875e67/staging/src/k8s.io/apiserver/pkg/endpoints/request/requestinfo.go#L172-L185
[connect]: https://github.com/kubernetes/kubernetes/blob/756939600b9a7180fc2df6550a4585b638875e67/pkg/registry/core/pod/rest/subresources.go#L190-L208
[deadline]: https://github.com/kubernetes/kubernetes/blob/756939600b9a7180fc2df6550a4585b638875e67/pkg/kubelet/active_deadline.go#L79-L98
[uid]: https://github.com/kubernetes/kubernetes/blob/756939600b9a7180fc2df6550a4585b638875e67/staging/src/k8s.io/apimachinery/pkg/apis/meta/v1/types.go#L801-L807
[volume]: https://github.com/kubernetes/website/blob/1de955ebabe7e17da1ebb4f582635491227f4157/content/en/docs/concepts/storage/volumes.md#L161-L192
[twice]: https://github.com/kubernetes/website/blob/1de955ebabe7e17da1ebb4f582635491227f4157/content/en/docs/concepts/workloads/controllers/job.md#L423-L446
[ttl]: https://github.com/kubernetes/website/blob/1de955ebabe7e17da1ebb4f582635491227f4157/content/en/docs/concepts/workloads/controllers/job.md#L824-L866
[force]: https://github.com/kubernetes/website/blob/1de955ebabe7e17da1ebb4f582635491227f4157/content/en/docs/concepts/workloads/pods/pod-lifecycle.md#L990-L1002
[rbac]: https://github.com/kubernetes/website/blob/1de955ebabe7e17da1ebb4f582635491227f4157/content/en/docs/concepts/security/rbac-good-practices.md#L100-L116
[names]: https://github.com/kubernetes/website/blob/1de955ebabe7e17da1ebb4f582635491227f4157/content/en/docs/reference/access-authn-authz/rbac.md#L197-L226
[sa]: https://github.com/kubernetes/website/blob/1de955ebabe7e17da1ebb4f582635491227f4157/content/en/docs/concepts/security/service-accounts.md#L146-L161
[pss]: https://github.com/kubernetes/website/blob/1de955ebabe7e17da1ebb4f582635491227f4157/content/en/docs/concepts/security/pod-security-standards.md#L375-L472
[net]: https://github.com/kubernetes/website/blob/1de955ebabe7e17da1ebb4f582635491227f4157/content/en/docs/concepts/services-networking/network-policies.md#L30-L68
[quota]: https://github.com/kubernetes/website/blob/1de955ebabe7e17da1ebb4f582635491227f4157/content/en/docs/concepts/policy/resource-quotas.md#L195-L242
[storage]: https://github.com/kubernetes/website/blob/1de955ebabe7e17da1ebb4f582635491227f4157/content/en/docs/concepts/storage/ephemeral-storage.md#L184-L238
[pressure]: https://github.com/kubernetes/website/blob/1de955ebabe7e17da1ebb4f582635491227f4157/content/en/docs/concepts/scheduling-eviction/node-pressure-eviction.md#L72-L149

## Smallest proof of concept — two runs, one dedicated label

Use one stock v13.3.0 daemon advertising only `ubuntu-latest:k8s://ubuntu`, the adapted plugin and a disposable namespace enforcing the non-root pilot policy. No checkout, JS, services, builder access or repository secrets. Record the selected profile, Pod name and UID, timestamped RPC types and terminal code, never payloads. An independent observer checks Pod deletion. The contract has all required operations; no Runner patch is a prerequisite.

1. **Shared file, live logs and failure.** Dispatch one `runs-on: ubuntu-latest` job with exactly two `shell: sh` steps. Step `seed` writes `proof` to `marker` in the workspace, appends `SEEN=yes` to `$GITHUB_ENV` and `answer=42` to `$GITHUB_OUTPUT`, prints `seed-ready`, then sleeps 10 seconds. Require the log while it is still sleeping. Step two checks the file contents, `$SEEN` and `${{ steps.seed.outputs.answer }}`; on mismatch exit **2**. Otherwise print `shared-ok` on stdout and `expected-failure` on stderr, then exit **17**. Pass only if both steps used the same UID, both messages reach Forgejo, `ExecComplete(17)` becomes a failed step/job rather than a transport error, and the Pod disappears.
2. **Cancellation.** Dispatch a separate job on that label, print `cancel-ready`, then run a silent `sleep 300`. After the marker, cancel in Forgejo, not with Kubernetes. Require canceled task state, interrupted exec, idempotent cleanup and a GET returning `NotFound` for the new Pod within a proposed 60 seconds of cancellation, well before its deadline. Check no managed replacement remains. A stopped log stream, a terminating Pod or eventual deadline expiry alone fails the proof.
