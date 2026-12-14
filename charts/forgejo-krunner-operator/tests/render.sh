#!/usr/bin/env bash
# No kubeconfig or live API needed. Use synthetic image digests only for rendering.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
img="example.invalid/ci@sha256:$(printf '%064d' 0)"
flags=(--namespace operators --kube-version 1.33.0
       --set-string "operatorImage=$img,pluginImage=$img,jobImage=$img"
       --set-string 'runnerNamespaces[0]=ci,runnerNamespaces[1]=ci-2')
helm lint . --strict "${flags[@]}"
helm lint . --strict "${flags[@]}" --set buildkit.enabled=true,credentialNamespace=keys
helm package . -d "$work"
helm template smoke "$work"/*.tgz "${flags[@]}" --include-crds >"$work/base"
helm template smoke "$work"/*.tgz "${flags[@]}" --include-crds \
   --set buildkit.enabled=true,leaderElect=false,credentialNamespace=keys,clusterDomain=example.test >"$work/builder"
for f in "$work/base" "$work/builder"; do
  test "$(grep -c '^kind: Deployment$' "$f")" -eq 1
  test "$(grep -c '^kind: CustomResourceDefinition$' "$f")" -eq 2
  grep -Fq -- '--runner-namespaces=ci,ci-2' "$f"
  grep -Fq 'resourceNames: [krunner-job-manager]' "$f"
  grep -Fq 'verbs: [bind]' "$f"
  if grep -Eq '^kind: (Secret|Job|CronJob|Namespace|ForgejoRunner|ForgejoInstance)$' "$f"; then
    echo "Unexpected tenant resource rendered" >&2
    exit 1
  fi
done
grep -Fq -- '--credential-namespace=operators' "$work/base"
grep -Fq -- '--enable-buildkit=false' "$work/base"
grep -Fq -- '--enable-buildkit=true' "$work/builder"
grep -Fq -- '--cluster-domain=example.test' "$work/builder"
grep -Fq -- '--credential-namespace=keys' "$work/builder"
grep -Fq 'resources: [issuers, certificates]' "$work/builder"
if grep -Fq 'resources: [issuers, certificates]' "$work/base" || grep -Fq 'resources: [leases]' "$work/builder"; then
  echo "Optional permissions granted when disabled" >&2
  exit 1
fi
for bad in 'operatorImage=untagged' 'pluginImage=latest' 'jobImage=latest' 'buildkit.image=latest' \
   'runnerNamespaces[0]=operators' 'runnerNamespaces[0]=ci-2,runnerNamespaces[1]=ci-2' \
   'runnerNamespaces[0]=bad/ns' 'credentialNamespace=ci' 'clusterDomain=not/a/dns/name'; do
  if helm template smoke . "${flags[@]}" --set-string "$bad" >"$work/out" 2>&1; then
    echo "Invalid chart value accepted: $bad" >&2
    exit 1
  fi
done
echo 'Operator chart render checks passed'
