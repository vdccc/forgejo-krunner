#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
img="example.invalid/ci@sha256:$(printf '%064d' 0)"
common=(
  --kube-version 1.33.0
  --set-string forgejoURL=https://forgejo.example.org
  --set-string forgejoScope=repo:example/example
  --set-string pluginImage="$img"
  --set-string jobImage="$img"
)
helm lint . --strict --namespace krunner "${common[@]}"
helm lint . --strict --namespace krunner "${common[@]}" --set defaultBuildkitPool.enabled=true
helm lint . --strict --namespace krunner "${common[@]}" \
  --set defaultPool.buildkitPool=default,defaultBuildkitPool.enabled=true
helm package . -d "$work"
artifact=$(find "$work" -maxdepth 1 -name 'forgejo-krunner-*.tgz' -print -quit)
test -n "$artifact"
helm template krunner "$artifact" --namespace krunner "${common[@]}" --include-crds >"$work/base"
helm template krunner "$artifact" --namespace krunner "${common[@]}" --include-crds \
  --set defaultBuildkitPool.enabled=true >"$work/builder"
helm template krunner "$artifact" --namespace krunner "${common[@]}" --include-crds \
  --set defaultPool.buildkitPool=default,defaultBuildkitPool.enabled=true >"$work/combined"
for f in "$work/base" "$work/builder" "$work/combined"; do
  test "$(grep -c '^kind: Deployment$' "$f")" -eq 1
  test "$(grep -c '^kind: CustomResourceDefinition$' "$f")" -eq 2
  grep -Fq 'kind: RunnerPool' "$f"
  grep -Fq -- '- --log-level' "$f"
done
! grep -Fq 'kind: BuildKitPool' "$work/base"
grep -Fq 'kind: BuildKitPool' "$work/builder"
grep -Fq 'storageSize: "32Gi"' "$work/builder"
grep -Fq 'kind: BuildKitPool' "$work/combined"
grep -Fq 'buildkitPool: "default"' "$work/combined"
for bad in '' 'forgejoScope=bad' 'logLevel=verbose' 'pluginImage=latest' 'jobImage=latest' \
  'runnerImage=latest' 'buildkitImage=latest'; do
  if [ -z "$bad" ]; then
    if helm template smoke . --namespace krunner "${common[@]}" \
      --set-string forgejoURL= >"$work/out" 2>&1; then
      echo "Invalid chart value accepted: empty forgejoURL" >&2; exit 1
    fi
  elif helm template smoke . --namespace krunner "${common[@]}" \
    --set-string "$bad" >"$work/out" 2>&1; then
    echo "Invalid chart value accepted: $bad" >&2; exit 1
  fi
done
if helm template smoke . --namespace default "${common[@]}" >"$work/out" 2>&1; then
  echo "Chart accepted namespace other than krunner" >&2; exit 1
fi
echo 'Chart render checks passed'
