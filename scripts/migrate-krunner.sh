#!/usr/bin/env bash
set -euo pipefail
umask 077

usage() {
    cat <<'USAGE'
Usage: bash scripts/migrate-krunner.sh [inspect|drain|cutover|activate|rollback|handoff]
  --context CONTEXT --namespace NAMESPACE --release RELEASE --chart NEW.tgz --inventory DIR
  inspect (default): --previous-chart OLD.tgz [--mapping external.json]
  drain/cutover/activate/rollback: --approve SHA256 --token-file PATH [--ca-file PATH]
                                 [--local-url http://127.0.0.1:PORT]
  activate: also --smoke EXECUTABLE
  handoff: --approve SHA256 of DIR/handoff.json (suspended release only)

Freeze submissions before drain. Keep them frozen until activation or rollback.
Review inventory.json and values.json before approving the printed digest. Seed
referenced pull Secrets in the new namespaces before activation. The executable
receives DIR, must dispatch and verify a real workflow, and print one JSON result:
{"runID":123,"success":true,"cacheHit":true}. A cache hit is required for warm caches.
After activation, drain again before rollback. Never force a Helm rollback into
live work. CRDs, external Secrets, cache PVCs and job namespaces are retained.
USAGE
}

die() { printf 'migration: %s\n' "$*" >&2; exit 1; }
step=inspect
if [[ $# -gt 0 && $1 != --* ]]; then step=$1; shift; fi
context='' namespace='' release='' chart='' inventory='' previous='' mapping=''
approve='' token='' ca='' local_url='' smoke=''
while (($#)); do
    if [[ $1 == --help ]]; then usage; exit 0; fi
    (($# >= 2)) && [[ -n $2 ]] || die "missing argument for $1"
    case $1 in
        --context) context=$2 ;;
        --namespace) namespace=$2 ;;
        --release) release=$2 ;;
        --chart) chart=$2 ;;
        --inventory) inventory=$2 ;;
        --previous-chart) previous=$2 ;;
        --mapping) mapping=$2 ;;
        --approve) approve=$2 ;;
        --token-file) token=$2 ;;
        --ca-file) ca=$2 ;;
        --local-url) local_url=$2 ;;
        --smoke) smoke=$2 ;;
        *) die "unknown argument $1" ;;
    esac
    shift 2
done
if [[ -z $context || -z $namespace || -z $release || -z $inventory || ! -f $chart ]]; then
    usage >&2
    exit 1
fi
[[ $release =~ ^[a-z0-9][-a-z0-9]*$ && $namespace =~ ^[a-z0-9][-a-z0-9]*$ ]] || die 'invalid release or namespace'
case $step in
    inspect) [[ -f $previous && $namespace == krunner ]] || die 'inspect needs --previous-chart and legacy namespace krunner' ;;
    handoff) ;;
    activate|cutover|rollback|drain) [[ -s $token ]] || die 'supply a scoped API token via --token-file' ;;
    *) die 'unknown migration step' ;;
esac
if [[ $step == activate && (! -f $smoke || ! -x $smoke) ]]; then die 'activation requires --smoke EXECUTABLE'; fi

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
export GOTOOLCHAIN=local
(cd "$root" && go build -mod=readonly -o "$work/migrate" ./cmd/krunner-migrate)
common=(--context "$context" --namespace "$namespace" --release "$release" --inventory "$inventory")
helper() {
    "$work/migrate" "${common[@]}" --operation "$1" --approve "$approve" \
        --token-file "$token" --ca-file "$ca" --local-url "$local_url" "${@:2}"
}
helm_ns() { helm --kube-context "$context" --namespace "$namespace" "$@"; }
kube() { kubectl --context "$context" --namespace "$namespace" --request-timeout=60s "$@"; }
digest() { sha256sum | cut -d' ' -f1; }
manifest_digest() { sed -e '/^#/d' -e '/^$/d' | digest; }
state() { printf '%s\n' "$1" >"$inventory/state.tmp"; mv -- "$inventory/state.tmp" "$inventory/state"; }

# Pin the four controller templates of c30a63a, not a chart version string.
# Published legacy packages vary in version, appVersion and image defaults.
legacy_shape() {
    local archive=$1 path hash
    local -A expected=(
        [controller-rbac.yaml]=aa47a8533024e9c03fdd3294a030f36ed832eaf56ccb40be2c17506aeb05c96f
        [controller.yaml]=23689f06123312f85f9cae7fea18e94f21963f7fdbe8f6d9ea306b4111995b5d
        [pools.yaml]=2f7cbf9f84b90484d88191ff7bd31b6ed6fd61a1f77a1b85fcb81b97626eee99
        [runner-config.yaml]=2270a681a24ca3f76ec61bdb61b584036bce25b798b1313dccf9ca6fe7b618bf
    )
    [[ $(tar -tzf "$archive" | awk '/\/(templates|charts)\//{n++} END{print n}') == 4 ]] || die 'unexpected legacy chart layout'
    for path in "${!expected[@]}"; do
        hash=$(tar -xOzf "$archive" "forgejo-krunner/templates/$path" | digest)
        [[ $hash == "${expected[$path]}" ]] || die "legacy $path is not the supported controller revision"
    done
}

revision() {
    helm_ns list --all --filter "^$release\$" -o json |
        jq -er 'if length == 1 and .[0].status == "deployed" then .[0].revision | tonumber else error("expected one deployed release") end'
}

inspect() {
    local rev rendered installed version
    mkdir -m 700 -- "$inventory" || die 'inspect requires a new private inventory directory'
    cp -- "$previous" "$inventory/previous.tgz"
    cp -- "$chart" "$inventory/chart.tgz"
    legacy_shape "$inventory/previous.tgz"
    rev=$(revision)
    version=$(helm show chart "$inventory/previous.tgz" | awk '$1 == "version:" {print $2}')
    helm_ns list --filter "^$release\$" -o json | jq -e --arg v "forgejo-krunner-$version" '.[0].chart == $v' >/dev/null ||
        die 'previous chart version differs from installed release'
    helm_ns get values "$release" --all -o json | helper values >"$inventory/previous.json"
    rendered=$(helm_ns template "$release" "$inventory/previous.tgz" -f "$inventory/previous.json" --kube-version 1.33.0 | manifest_digest)
    installed=$(helm_ns get manifest "$release" | manifest_digest)
    [[ $rendered == "$installed" ]] || die 'legacy chart and installed Helm manifest differ'
    helm show values "$inventory/chart.tgz" >"$work/defaults"
    helper inspect --defaults "$work/defaults" --revision "$rev" --mapping "$mapping"
    helm_ns template "$release" "$inventory/chart.tgz" -f "$inventory/values.json" --kube-version 1.33.0 >/dev/null
    [[ $(revision) == "$rev" ]] || die 'release changed during inspection'
    helper approval >"$inventory/approval"
    state inspected
    printf 'Review %s/{inventory,values}.json and freeze submissions. Approval SHA256: %s\n' "$inventory" "$(<"$inventory/approval")"
}

if [[ $step == inspect ]]; then
    inspect
    exit 0
fi
[[ -d $inventory && ! -L $inventory && -O $inventory && $(stat -c %a -- "$inventory") == 700 ]] || die 'inventory must be private (mode 0700)'
exec 9>"$inventory/lock"
flock -n 9 || die 'another migration operation is running'
if [[ $step == handoff ]]; then
    [[ -s $inventory/handoff.json && $(digest <"$inventory/handoff.json") == "$approve" ]] || die 'approve the handoff.json SHA256'
    helper handoff
    exit 0
fi
[[ -s $inventory/approval && $approve == "$(<"$inventory/approval")" ]] || die 'reviewed inventory digest required'
cmp -s -- "$chart" "$inventory/chart.tgz" || die 'chart differs from approved archive'
chart=$inventory/chart.tgz
values=$inventory/values.json
phase=$(<"$inventory/state")
old=$(jq -er '.revision' "$inventory/inventory.json")
current=$(revision)
require_revision() { [[ $current == "$1" ]] || die 'unexpected Helm revision; refuse stale inventory'; }
require_values() {
    local expected installed
    expected=$(jq -Sc --argjson suspended "$1" '.controller.suspended = $suspended' "$values" | digest)
    installed=$(helm_ns get values "$release" -o json | jq -Sc . | digest)
    [[ $installed == "$expected" ]] || die 'installed release differs from approved migration values'
}

upgrade() {
    helm_ns upgrade "$release" "$1" --reset-values -f "$2" --timeout 12m "${@:3}"
}

cutover() {
    if [[ $phase == drained ]]; then
        require_revision "$old"
        helper preflight
        helm show crds "$chart" | kube apply --server-side --field-manager=krunner-crds -f -
        state upgrading
    elif [[ $phase != upgrading ]]; then
        die 'drain before cutover'
    fi
    if [[ $current == "$old" ]]; then
        helper preflight
        upgrade "$chart" "$values" --no-hooks
        current=$(revision)
    fi
    require_revision "$((old + 1))"
    require_values true
    helper cutover
    state suspended
    printf 'Controller suspended. Seed pull Secrets in these namespaces before activation:\n'
    kube get configmap "$release-grants" -o json | jq -r '.data["grants.json"] | fromjson | .[]'
}

activate() {
    case $phase in
        suspended|activating|active) ;;
        *) die 'cutover before activation' ;;
    esac
    if [[ $current == "$((old + 1))" ]]; then
        helper activate
        # Any attempt to start the new controller invalidates direct rollback.
        state activating
        upgrade "$chart" "$values" --set controller.suspended=false --wait
        current=$(revision)
    fi
    require_revision "$((old + 2))"
    require_values false
    state active
    helper verify
    helm_ns test "$release" --logs --timeout 12m
    timeout 12m "$smoke" "$inventory" | jq -es --slurpfile p "$inventory/inventory.json" '
        length == 1 and (.[0] | .success == true and (.runID | type == "number" and . > 0 and . == floor)
        and (($p[0].runners | all((.buildkitPool // "") == "")) or .cacheHit == true))' >/dev/null || die 'real workflow or cache-hit proof failed'
    helper verify
    printf 'Activation and workflow verified. Keep the approved inventory for recovery.\n'
}

rollback() {
    case $phase in
        draining|drained)
            require_revision "$old"
            helper resume
            state restored
            return ;;
        upgrading)
            if [[ $current == "$old" ]]; then
                helper resume
                state restored
                return
            fi
            require_revision "$((old + 1))"
            require_values true
            helper cutover
            helper rollback ;;
        suspended|restoring-suspended)
            require_revision "$((old + 1))"
            require_values true
            helper rollback ;;
        retired|restoring-retired)
            require_revision "$((old + 2))"
            require_values false
            helper reverse ;;
        *) die 'rollback refused: finish interrupted cutover or drain the active installation again' ;;
    esac
    if [[ $current == "$((old + 1))" ]]; then
        state restoring-suspended
    else
        state restoring-retired
    fi
    # The verified previous controller recreates workers, policies and fresh
    # credentials from the backed-up pool specs. Never downgrade shared CRDs.
    upgrade "$inventory/previous.tgz" "$inventory/previous.json" --no-hooks --wait
    state restored
}

case $step in
    drain)
        case $phase in
            inspected|draining)
                require_revision "$old"
                state draining
                helper drain
                state drained ;;
            active|activating|redraining)
                require_revision "$((old + 2))"
                require_values false
                state redraining
                helper redrain
                state retired ;;
            *) die 'unexpected phase for drain' ;;
        esac ;;
    cutover) cutover ;;
    activate) activate ;;
    rollback) rollback ;;
esac
