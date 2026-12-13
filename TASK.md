# 001 — Can Forgejo Runner execute Actions jobs in Kubernetes pods?

**Status:** Open · Research only

## Decision to make

Can we implement `forgejo-krunner` as an out-of-process execution plugin for the official Forgejo Runner, without forking it or reimplementing the Forgejo Actions protocol? Identify what we can reuse from the earlier Kubernetes backend and what the plugin interface cannot express.

## Context

The first target is a single-node k0s cluster running containerd on an 80 GB disk. We want ephemeral CI workloads without Docker-in-Docker, privileged build pods or access to the host runtime socket. Plugin source belongs here; cluster deployment manifests belong in `miyu-kube`.

The working hypothesis is a Go plugin using `client-go`: one Pod per Actions **job**, an `emptyDir` workspace shared across steps, `pods/exec` for commands, and sidecars for services. Prefer a bare Pod if Runner already owns retries and cancellation. Compare it with a `batch/v1` Job rather than treating that choice as settled.

## Research

1. **Trace the plugin contract.** Start with [Forgejo Runner PR #1500](https://code.forgejo.org/forgejo/runner/pulls/1500), which introduced the experimental gRPC `v1alpha` backend. Find a released Runner version that includes it, or identify the required commit. Follow a job from `runs-on` selection through plugin startup, RPCs, step results and teardown. Identify which responsibilities stay in Runner. Check for changes since the merge and any existing Kubernetes plugin worth using instead.
2. **Review the earlier Kubernetes implementation.** Read [PR #1472](https://code.forgejo.org/forgejo/runner/pulls/1472), its review discussion and [the backend design discussion](https://code.forgejo.org/forgejo/forgejo-actions-feature-requests/issues/107). Inspect the actual code at the PR head, not just the description. Explain why it closed, which parts depend on Runner internals, and what can be reused or adapted under the relevant licenses.
3. **Map the two designs.** For each required operation, record the plugin RPC, the earlier backend's approach, the proposed Kubernetes API operation and any gap. Cover workspace and file transfer, environment and outputs across steps, log streaming and exit codes, service readiness, cancellation and cleanup after runner failure. Distinguish shell steps, JavaScript actions and container actions; don't assume all three work without Docker.
4. **Check isolation and resource limits.** Identify the minimum namespace-scoped RBAC for the plugin. Explain how to keep cluster credentials out of build pods, constrain workflow-controlled pod settings, bound ephemeral storage and reclaim orphaned workloads. State what is safe to run on a node shared with the control plane.

## Deliverable

Write `RESEARCH.md` with a go/no-go recommendation, the operation mapping, and links to the exact upstream revisions, files and symbols supporting the conclusions. Separate confirmed behavior from assumptions and untested risks.

End with the smallest proof-of-concept plan: run a two-step workflow that shares a file, stream logs, propagate a nonzero exit code, then cancel a separate run and verify the pod disappears. If the plugin contract blocks this, name the missing capability and the smallest viable alternative. Do not implement the runner or modify the cluster in this task.
