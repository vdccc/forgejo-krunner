#!/usr/bin/env bash
set -euo pipefail
umask 077
if (( $# != 6 )); then
  echo 'Usage: verify-published.sh public|private OCI_REPO VERSION ARCHIVE PLUGIN_REF JOB_REF' >&2
  exit 2
fi
mode=$1 repo=$2 version=$3 archive=$4 plugin=$5 job=$6
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
mkdir "$work/pull"
case $mode in
  public)
    # No fallback to the publishing runner's Docker config or credential store.
    export HOME="$work/home" DOCKER_CONFIG="$work/docker" HELM_REGISTRY_CONFIG="$work/helm.json"
    mkdir "$HOME" "$DOCKER_CONFIG"
    printf '{"auths":{}}\n' >"$DOCKER_CONFIG/config.json"
    cp "$DOCKER_CONFIG/config.json" "$HELM_REGISTRY_CONFIG"
    ;;
  private)
    export HELM_REGISTRY_CONFIG="${DOCKER_CONFIG:?}/config.json"
    test -s "$HELM_REGISTRY_CONFIG"
    ;;
  *) echo 'Expected public or private registry access' >&2; exit 2 ;;
esac

helm pull "$repo/forgejo-krunner" --version "$version" --destination "$work/pull"
pulled=$work/pull/forgejo-krunner-$version.tgz
expected=$(sha256sum <"$archive")
printf '%s  %s\n' "${expected%% *}" "$pulled" | sha256sum -c -
bash scripts/verify-release.sh "$pulled" "$plugin" "$job"

# The Forgejo job has neither Docker nor a Go toolchain. Inspect the files in
# the merged filesystem by digest, not a local build or the mutable SHA tag.
verify_private_image() {
  local image=$1 dir=$2 binary file
  shift 2
  mkdir "$dir"
  crane config --platform linux/amd64 "$image" | node -e '
    const assert = require("node:assert/strict");
    const { os, architecture, config } = JSON.parse(require("node:fs").readFileSync(0));
    assert.equal(`${os}/${architecture}`, "linux/amd64");
    const { GITHUB_SERVER_URL, GITHUB_REPOSITORY, GITHUB_SHA } = process.env;
    assert.equal(config.Labels["org.opencontainers.image.source"], `${GITHUB_SERVER_URL}/${GITHUB_REPOSITORY}`);
    assert.equal(config.Labels["org.opencontainers.image.revision"], GITHUB_SHA);
  '
  crane export --platform linux/amd64 "$image" - | tar -xf - -C "$dir" \
    usr/share/licenses/forgejo-krunner/LICENSE "${@/#/usr/local/bin/}"
  test -s "$dir/usr/share/licenses/forgejo-krunner/LICENSE"
  for binary in "$@"; do
    file=$dir/usr/local/bin/$binary
    [[ -f $file && -x $file && ! -L $file ]]
    grep -aEq $'path\tgithub[.]com/vdccc/forgejo-krunner/cmd/'"$binary"'$' "$file"
  done
}

if [[ $mode == public ]]; then
  docker pull --platform linux/amd64 "$plugin"
  docker pull --platform linux/amd64 "$job"
  bash scripts/verify-images.sh "$plugin" "$job"
else
  verify_private_image "$plugin" "$work/plugin" forgejo-krunner forgejo-krunner-controller
  verify_private_image "$job" "$work/job" krunner-job
fi
