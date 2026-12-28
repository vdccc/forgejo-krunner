#!/usr/bin/env bash
set +x
set -euo pipefail
shopt -s inherit_errexit
umask 077

ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
source "$ROOT/e2e/cluster.sh"

usage() {
    die 'usage: bash e2e/run.sh --suite smoke|runtime|lifecycle|migration --forgejo 15.0.15|17.0.5 [--legacy-chart PATH]'
}

parse_flags() {
    SUITE='' FORGEJO_VERSION='' LEGACY_CHART=''
    while (($#)); do
        [[ $# -ge 2 && -n $2 ]] || usage
        case $1 in
            --suite) [[ -z $SUITE ]] || usage; SUITE=$2 ;;
            --forgejo) [[ -z $FORGEJO_VERSION ]] || usage; FORGEJO_VERSION=$2 ;;
            --legacy-chart)
                [[ -z $LEGACY_CHART && -f $2 ]] || usage
                LEGACY_CHART=$(realpath -e -- "$2")
                ;;
            *) usage ;;
        esac
        shift 2
    done
    case $SUITE in
        smoke|runtime|lifecycle|migration) ;;
        *) usage ;;
    esac
    [[ $FORGEJO_VERSION == 15.0.15 || $FORGEJO_VERSION == 17.0.5 ]] || usage
    [[ -z $LEGACY_CHART || $SUITE == migration ]] || usage
    export ROOT SUITE FORGEJO_VERSION LEGACY_CHART
}

isolate_clients() {
    unset "${!HELM_@}" "${!K3D_@}" "${!BUILDX_@}" "${!DOCKER_@}"
    unset KUBERNETES_SERVICE_HOST KUBERNETES_SERVICE_PORT KUBERNETES_MASTER
    unset GIT_ASKPASS SSH_AUTH_SOCK GIT_CONFIG_COUNT GIT_CONFIG_PARAMETERS
    unset GITHUB_TOKEN GH_TOKEN FORGEJO_TOKEN REGISTRY_AUTH_FILE NETRC
    export HOME="$WORK/home" TMPDIR="$WORK/tmp" KUBECONFIG="$WORK/kubeconfig"
    export XDG_CONFIG_HOME="$HOME/.config" XDG_DATA_HOME="$HOME/.local/share" XDG_CACHE_HOME="$HOME/.cache"
    export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 GIT_TERMINAL_PROMPT=0
    export GOTOOLCHAIN=local GOENV=off DOCKER_CONFIG="$WORK/docker" DOCKER_HOST=unix:///var/run/docker.sock
    # Keep downloaded modules removable with the disposable workspace.
    export GOMODCACHE="$WORK/modcache" GOFLAGS=-modcacherw
    export HELM_CONFIG_HOME="$WORK/helm/config" HELM_DATA_HOME="$WORK/helm/data" HELM_CACHE_HOME="$WORK/helm/cache"
    export HELM_REGISTRY_CONFIG="$HELM_CONFIG_HOME/registry/config.json"
    export NO_PROXY="127.0.0.1,localhost,forgejo.fixture.svc${NO_PROXY:+,$NO_PROXY}"
    export no_proxy="$NO_PROXY"
    mkdir -p "$HOME" "$TMPDIR" "$DOCKER_CONFIG" "$HELM_CONFIG_HOME/registry" "$HELM_DATA_HOME" "$HELM_CACHE_HOME"
    # The nonempty auth map disables automatic discovery of host credential helpers.
    printf '%s\n' '{"auths":{"https://index.docker.io/v1/":{}}}' >"$DOCKER_CONFIG/config.json"
    cp "$DOCKER_CONFIG/config.json" "$HELM_REGISTRY_CONFIG"
}

prerequisites() {
    local tool
    [[ $(uname -sm) == 'Linux x86_64' && ${BASH_VERSINFO[0]} -ge 5 ]] || die 'Linux amd64 and Bash 5+ required'
    for tool in docker k3d kubectl helm go node jq curl git openssl timeout sha256sum tar; do
        command -v "$tool" >/dev/null || die "missing prerequisite: $tool"
    done
    [[ $(go env GOVERSION) == "go$GO_VERSION" ]] || die "Go $GO_VERSION required on PATH"
    [[ $(node --version) == v24.* ]] || die 'Node 24 required'
    [[ $(helm version --template '{{.Version}}') == v3.20.2 ]] || die 'Helm v3.20.2 required'
    [[ $(k3d version | awk '$1 == "k3d" {print $3}') == "$K3D_VERSION" ]] || die "k3d $K3D_VERSION required"
    [[ -S /var/run/docker.sock ]] || die 'local Docker socket /var/run/docker.sock required'
    [[ $(timeout 15 docker info --format '{{.OSType}}') == linux ]] || die 'local Linux Docker daemon unavailable'
    docker buildx version >/dev/null || die 'system-wide Docker buildx CLI plugin required'
}

cleanup() {
    local rc=$? ref
    trap - EXIT INT TERM HUP
    set +e
    if (( rc != 0 )) && [[ -n ${CLUSTER_UID:-} ]]; then
        (assert_cluster && diagnostics) >&2
    fi
    if (( fixture_started )); then stop_forgejo || rc=1; fi
    for ref in "${local_images[@]}"; do
        timeout 30 docker image rm "$ref" >/dev/null || rc=1
    done
    if (( builder_started )); then timeout 60 docker buildx rm --force "$CLUSTER" || rc=1; fi
    if (( cluster_started )); then timeout 120 k3d cluster delete "$CLUSTER" || rc=1; fi
    if (( registry_started )); then timeout 60 k3d registry delete "$CONTEXT-registry" || rc=1; fi
    # A failed k3d rollback can leave its registry attached until the previous
    # step, preventing deletion of the freshly created network.
    if (( cluster_started )) && timeout 10 docker network inspect "$CONTEXT" >/dev/null 2>&1; then
        timeout 15 docker network rm "$CONTEXT" >/dev/null || rc=1
    fi
    rm -rf -- "$WORK" || rc=1
    exit "$rc"
}

parse_flags "$@"
cd "$ROOT"

WORK=$(mktemp -d /tmp/krunner-e2e.XXXXXXXXXXXX)
readonly WORK
export WORK
registry_started=0 cluster_started=0 builder_started=0 fixture_started=0 CLUSTER_UID=
local_images=()
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP
isolate_clients
source e2e/versions.env
prerequisites

CLUSTER="krunner-$(openssl rand -hex 10)"
CONTEXT="k3d-$CLUSTER"
readonly CLUSTER CONTEXT KUBECONFIG
export CLUSTER CONTEXT NAMESPACE=krunner RELEASE=krunner
source e2e/forgejo.sh
case $SUITE in
    smoke) source e2e/smoke.sh ;;
    runtime) source e2e/runtime.sh ;;
    lifecycle) source e2e/lifecycle.sh ;;
    migration) source e2e/migration.sh ;;
esac
printf 'Suite %s / Forgejo %s / %s\n' "$SUITE" "$FORGEJO_VERSION" "$CONTEXT"
create_registry
create_cluster
publish_images
publish_chart
assert_cluster
kubectl create namespace "$NAMESPACE"
preload_public_images
check_workers
check_network_policy
assert_cluster
fixture_started=1
setup_forgejo
assert_cluster
"suite_$SUITE"
