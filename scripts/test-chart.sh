#!/usr/bin/env bash
set -euo pipefail

case $# in
  0|3) work=$(mktemp -d); trap 'rm -rf "$work"' EXIT ;;
  2) [[ $1 == --render-source ]] || exit 2; work=$(realpath "$2") ;;
  *) echo 'Usage: test-chart.sh [ARCHIVE PLUGIN_REF JOB_REF]' >&2; exit 2 ;;
esac
if [[ $# == 3 ]]; then
  chart=$(realpath "$1")
  plugin=$2
  job=$3
fi
cd "$(dirname "$0")/.."
if [[ $# != 3 ]]; then
  plugin="example.invalid/team/forgejo-krunner@sha256:$(printf '%064d' 1)"
  job="example.invalid/team/ci-ubuntu@sha256:$(printf '%064d' 2)"
  bash scripts/package-chart.sh 0.0.0-test.1 test "$plugin" "$job" "$work"
  chart="$work/forgejo-krunner-0.0.0-test.1.tgz"
  for bad in missing duplicate; do
    awk -v mode="$bad" '
      /^  plugin: ""$/ {
        if (mode == "missing") next
        print
      }
      {print}
    ' charts/forgejo-krunner/values.yaml >"$work/broken.yaml"
    if node scripts/package-chart.cjs "$work/broken.yaml" 0.0.0-test.1 test "$plugin" "$job" \
        >"$work/error" 2>&1; then
      echo "Staging accepted $bad plugin key" >&2
      exit 1
    fi
  done
fi
bash scripts/verify-release.sh "$chart" "$plugin" "$job"
if bash scripts/verify-release.sh "$chart" "$job" "$plugin" >"$work/swapped" 2>&1; then
  echo 'Verifier accepted swapped image references' >&2
  exit 1
fi
printf '%s\n%s\n' "$plugin" "$job" >"$work/refs"
helm show values "$chart" >"$work/values.yaml"

for values in examples/{minimal,buildkit,multiple-pools,private-registry,dynamic}/values.yaml; do
  helm template krunner "$chart" --namespace krunner --kube-version 1.33.0 -f "$values" >/dev/null
done

# Helm show crds is the operator upgrade path, distinct from --include-crds.
helm show crds "$chart" | awk '
  /^---$/ {kind = ""}
  /^kind: CustomResourceDefinition$/ {if (kind) exit 1; kind = $2; count++}
  END {if (count != 2) exit 1}
'

common=(--namespace ci-system --kube-version 1.33.0
  --set-string forgejo.url=https://forgejo.example.org/git
  --set-string forgejo.scope=repo:example/project)
render() {
  local name=$1
  shift
  helm template fleet "$chart" "${common[@]}" "$@" >"$work/$name.yaml"
}

# All successful cases consume packaged image defaults, including lint.
helm lint "$chart" --strict "${common[@]}"
helm lint "$chart" --strict "${common[@]}" --set buildkit.enabled=true
render base
render base-crds --include-crds
render builder --set buildkit.enabled=true
render dynamic --set rbac.mode=dynamic,buildkit.enabled=true
render suspended --set controller.suspended=true
render empty --set runner.enabled=false
render external --set runner.enabled=false,grants.other.namespace=external-jobs
render external-rbac --set rbac.create=false,serviceAccount.create=false,serviceAccount.name=provided
render private --set serviceAccount.name=custom-controller,forgejo.caConfigMap=trust \
  --set forgejo.existingSecret.name=private-api,forgejo.existingSecret.key=access \
  --set-json 'imagePullSecrets=[{"name":"pull-one"},{"name":"pull-two"}]' --set grants.ubuntu.namespace=private-jobs \
  --set-json 'network.extraJobEgress=[{"ports":[{"port":8443,"protocol":"TCP"}]}]'
render multiple --set runner.enabled=false \
  --set-json 'runnerPools={"one":{"label":"first","maxConcurrent":3,"buildkitPool":"fast","timeoutSeconds":600},"two":{"label":"second","maxConcurrent":2,"paused":true},"three":{"label":"third","maxConcurrent":1,"buildkitPool":"external"}}' \
  --set-json 'buildkitPools={"fast":{"shards":2,"slotsPerShard":3,"storageSize":"24Gi","storageClassName":"ssd","cacheRetention":"Delete"}}'
render unbound --set buildkit.enabled=true,runner.enabled=false \
  --set-json 'runnerPools={"solo":{"label":"single","maxConcurrent":1}}'
render excess-cpu --set-string runner.job.resources.requests.cpu=2
render excess-disk --set-string runner.job.workspaceSize=2Gi

reject_chart() {
  if helm template fleet "$chart" "${common[@]}" "$@" >"$work/rejected" 2>&1; then
    echo "Invalid chart values accepted: $*" >&2
    exit 1
  fi
}
reject_chart --kube-version 1.32.9
for bad in forgejo.url= forgejo.scope= forgejo.scope=other forgejo.scope=repo:org \
  forgejo.scope=org:.. forgejo.scope=repo:./name forgejo.scope=repo:a/b/c \
  forgejo.url=https://user:pass@example.org forgejo.url=https://example.org/x?query=1 \
  forgejo.existingSecret.name= forgejo.existingSecret.key= forgejo.token=plaintext \
  controller.logLevel=verbose controller.unknown=field rbac.mode=cluster \
  runner.job.workspaceSize=invalid runner.job.resources.limits.cpu=-1 \
  runner.job.resources.limits.memory=0 buildkit.storage.size=bad \
  buildkit.storage.retention=Forever runner.name=Invalid runner.label=bad/label \
  runner.runner.hostPath=/tmp runner.plugin.privileged=true \
  images.plugin=latest images.job=latest images.runner=latest images.buildkit=latest \
  images.plugin=example.org/team/image@sha256:abc \
  grants.ubuntu.namespace=ci-system grants.ubuntu.namespace=default grants.ubuntu.namespace=kube-other \
  forgejoURL=https://example.org pluginImage=old defaultPool.label=test; do
  reject_chart --set-string "$bad"
done
for bad in runner.maxConcurrent=0 runner.maxConcurrent=65 runner.maxConcurrent=1.5 \
  runner.timeoutSeconds=59 runner.timeoutSeconds=86401 buildkit.shards=0 \
  buildkit.shards=17 buildkit.slotsPerShard=17 serviceAccount.create=false \
  rbac.mode=dynamic,grants.other.namespace=extra-jobs \
  grants.one.namespace=shared,grants.two.namespace=shared; do
  reject_chart --set "$bad"
done
reject_chart --set-json 'runnerPools={"ubuntu":{"label":"other","maxConcurrent":1}}'
reject_chart --set-json 'runnerPools={"extra":{"label":"ubuntu-latest","maxConcurrent":1}}'
reject_chart --set buildkit.enabled=true \
  --set-json 'buildkitPools={"default":{"shards":1,"slotsPerShard":1,"storageSize":"2Gi"}}'
reject_chart --set-json 'network.extraJobEgress=[{"ports":[{"port":65536}]}]'

if [[ ${1-} != --render-source ]]; then
  CHART_TEST_DIR="$work" go test -mod=readonly -count=1 ./internal/charttest
fi
