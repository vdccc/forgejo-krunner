# ForgejoRunner recovery

Start with the [first-run examples](operator-migration.md). Diagnose the runner,
not the administrator's `ForgejoInstance` (it has no status). These commands
use the example names and do not read Secret contents:

```sh
kubectl -n ci-runners get forgejorunner project -o jsonpath='{.metadata.generation}{" desired / "}{.status.observedGeneration}{" observed\n"}{range .status.conditions[*]}{.type}{"="}{.status}{" "}{.reason}{": "}{.message}{"\n"}{end}'
kubectl -n ci-runners get forgejorunner project -o jsonpath='{.status.jobNamespace}{" jobs\n"}{.status.builderNamespace}{" builder\n"}'
```

Use the current generation's `Ready` reason first. Ask the administrator to
inspect Pod events and permissions; don't grant runner authors Secret access.

| Status or symptom | What to check or change |
| --- | --- |
| No status or stale generation | Check `kubectl -n krunner-system rollout status deployment/krunner-operator`, CRD versions, watched `runnerNamespaces` and Helm RBAC. |
| `ScopeDenied` | Verify exact instance identity, repository and namespace, then the API Secret reference or existing identity grant. For a requested builder, check both opt-ins. A recreated instance is not the original. |
| `InvalidCredentials` / `IdentityInUse` | Check the control namespace, nonempty `token`, approved Secret name and UUID. Stop a legacy daemon; if another CR owns this identity, retire that CR and wait for deletion or choose a separate identity. Do not copy its Secret. |
| `InvalidAPICredential` / `RegistrationRejected` | Restore the Secret's `token` key in the credential namespace, verify owner access, repository scope and Actions settings. Correct the grant or token, not the generated runner credentials. |
| `ForgejoUnavailable` / `InvalidCA` | Check HTTPS, the trusted base URL, API reachability from the operator, repository access and [CA trust](#network-and-trust). |
| `RunnerUnschedulable` | Inspect scheduling events for the named Pod. Check available Linux amd64 nodes, taints and resource requests. |
| `ImagePullBlocked` / `InvalidPullSecret` | Check the named runner or plugin container, the published digest, registry access and [pull Secrets](#network-and-trust). |
| `ContainerStartupFailed` / `ContainerRestarting` | Check events for missing Secret or ConfigMap projections; for repeated restarts use `kubectl -n <namespace> logs <pod> -c <container> --previous`. |
| `ReplicaCreationFailed` / `RolloutStalled` / `RollingOut` | Describe the named Deployment and inspect events in its namespace. Check quota and admission rules for replica creation; for a stalled builder also check Pod events, image pulls and rootless worker support. |
| `ReconcileFailed` | Check the condition message, namespace quotas, admission policy, operator permissions, referenced resources and immutable PVC fields. |
| `OwnershipConflict` / `NamespaceReplaced` | Compare recorded UIDs with live objects. Do not relabel or delete a foreign object. Resolve the name collision with its owner before retrying. |
| `Ready=True` but queued job | Kubernetes readiness is not a Forgejo heartbeat. Confirm the daemon is online in Forgejo, the bare `runs-on` label matches and the single slot is free. Check job events, quota and pull errors. If smoke passes but checkout fails, check job egress and trust. |

## Registration and rotation

- **`RegistrationUncertain`:** a create request may have succeeded but its
  one-time token may be lost. Wait for the recorded lookup. If still blocked,
  compare `status.registration.attempt` and `repoID` against the exact
  repository's runners. Do not retry the POST, delete the CR or match by name
  alone. If an administrator verifies no registration or one matching lost
  identity, increment `spec.credentialRevision` once and reapply. The operator
  verifies ownership before retiring any match and registering afresh. Resolve
  multiple matches or changed repository IDs manually first.
- Rotate an API token in the referenced Secret independently. To replace a
  **managed** identity, increment the revision; expect drain and replacement.
  For an **imported** runner update its token in place for the same UUID.
  A valid change rolls the daemon. Recheck the Forgejo heartbeat and canary.

## Network and trust

Jobs allow DNS by default (CoreDNS `k8s-app=kube-dns` in `kube-system`,
UDP/TCP 53), plus their builder on TCP 1234 if enabled. Check NodeLocal DNS,
Pod labels, and the actual destination **seen by the CNI** after service or
ingress translation. Example grant for HTTPS terminating at Traefik on 8443:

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

Use the actual Forgejo Pods and port for a direct Service. Allow only needed
peers for checkout, external actions and dependencies; use `buildKitEgress`
for traffic **from** the builder, such as registry pulls. NetworkPolicy does
not match DNS names.

For a private Forgejo CA, set instance `spec.caConfigMapName` to a ConfigMap
in the credential namespace with PEM `ca.crt`. Bake trust into approved job
images separately for Git and Node. Never disable verification. For private
images use Helm `imagePullSecrets` in the release namespace for the manager;
the grant's `jobPullSecret` references a pull-only `kubernetes.io/dockerconfigjson`
Secret in the credential namespace for runner and job pulls, not a workflow
push credential.

## Builder and cache

- **`IssuingCertificates` / `InvalidCertificates`:** check
  `kubectl -n krunner-system get issuers,certificates` (use the actual
  credential namespace), issuance events, expiry and service DNS. cert-manager
  issues leaves; the operator copies validated pairs on events. During CA
  rotation reissue both leaves under the same dedicated CA. Client-only
  renewal needs no rollout; server or CA changes may drain and restart the
  builder. Never copy the CA private key to jobs.
- **`CachePending` / `CacheVolumeLost`:** inspect PVC `buildkit` and Pod
  events in `status.builderNamespace`. Check the StorageClass, quota and RWO
  provisioner. With `WaitForFirstConsumer` the builder is created before
  binding, so check its scheduling too. If the PVC reports a lost volume,
  preserve the claim; have the storage administrator check the PV and
  recover from the original backing volume or a backup. The operator does
  not replace a lost claim.
- **`InvalidStorage` / `CacheConfigurationRejected`:** use a positive
  quantity. A larger `spec.resources.requests.storage` is only a request.
  Check `status.capacity.storage` and the mounted filesystem before relying
  on the space. Verify expansion support first. If an edit is
  rejected, preserve the existing builder and claim. Restore the claim's
  class and accepted request, then resolve the storage error. For a stalled
  expansion check the CSI driver and cluster's recovery rules. Changing class
  or physically shrinking the volume requires a separate migration.
  `BuildKitReady` and the advertised endpoint reflect the desired builder
  configuration; a rejected edit does not stop the last working builder.
- **Keep the cache:** set `spec.buildKit.retainCache: true` and confirm
  `status.buildKit.retainCache` **before removing** `spec.buildKit`. Deleting
  with the builder still configured uses the current retention setting.
  Record the builder namespace. Retention keeps that namespace and PVC for
  manual recovery, not automatic reuse by a fresh runner UID. Otherwise the
  namespace and claim are removed and the volume follows its reclaim policy.

## Deletion and blocked cleanup

Set `spec.suspend: true` for planned downtime. Expect `Draining`, then
`Suspended`; check for active jobs and terminating Pods before switching
daemons. Suspension and grant revocation stop polling, unbind job access,
withdraw job egress from the managed policy, remove copied pull and client
Secrets and stop the builder. The login and any existing identity claim
remain. To resume, restore the grant and set `suspend` false.

Delete the runner **before** removing its instance, credentials, controller,
watched namespace, BuildKit permissions or cert-manager. Wait for finalization.
Local cleanup precedes managed deregistration; imports keep their original
Secret and remote registration. For `CleanupBlocked`, restore the recorded
API credential and CA references, connectivity or permissions; let the
controller retry. Do not strip finalizers.

If the original instance is gone, a same-name replacement cannot use new
credentials to retire the old identity. An administrator must first verify
and, if needed, manually remove the correct remote registration. Only then,
on the original instance or one recreated under the **same name and exact
HTTPS URL**, annotate `krunner.vdccc.github.io/orphan-registration` with the
deleting runner's **metadata.uid**, not its Forgejo UUID. This acknowledges
remote cleanup for that one deletion, not rotation or local cleanup. Remove
the annotation once the CR disappears.

## Preview upgrades

Before [upgrading the CRDs and release](../charts/forgejo-krunner-operator/README.md#upgrade-and-remove),
ensure imported Secrets expose `token` (add it alongside any old custom key),
and each `existingRunners` grant contains the approved UUID. Remove deprecated
`existingSecret.tokenKey` and `existingSecret.uuid` from desired manifests
for the new schema. Don't edit an immutable registration in place under the
old schema. Keep the old Secret keys through the rollback window.
