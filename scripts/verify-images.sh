#!/usr/bin/env bash
set -euo pipefail
umask 077
plugin=${1:?plugin image required}
job=${2:?job image required}
version=go$(go list -m -f '{{.GoVersion}}')
work=$(mktemp -d)
container=''
cleanup() {
  if [[ -n $container ]]; then docker rm -v "$container" >/dev/null; fi
  rm -rf -- "$work"
}
trap cleanup EXIT

verify() {
  local image=$1 binary info
  shift
  container=$(docker create --pull=never --network none "$image")
  for binary in "$@"; do
    docker cp "$container:/usr/local/bin/$binary" "$work/$binary"
    info=$(go version -m "$work/$binary")
    [[ ${info%%$'\n'*} == "$work/$binary: $version" ]]
    grep -Fxq $'\tpath\t'"github.com/vdccc/forgejo-krunner/cmd/$binary" <<<"$info"
    printf '%s: %s\n' "$binary" "$version"
  done
  docker rm -v "$container" >/dev/null
  container=''
}
verify "$plugin" forgejo-krunner forgejo-krunner-controller
verify "$job" krunner-job

docker run --pull=never --rm --network none "$job" bash -euc '
  test "$(id -u)" = 1000
  test "$(node -v)" = v24.24.0
  test "$(helm version --template "{{.Version}}")" = v3.20.2
  command -v git curl buildctl crane
  buildctl --version
  crane version
'
