#!/usr/bin/env bash
# Sourced for the legacy workload and installed privately as the CLI's --smoke callback.
set -euo pipefail
shopt -s inherit_errexit

migration_dispatch() {
    local inputs
    inputs=$(jq -cn --arg key "$CLUSTER_UID" --arg expected "$1" '{key:$key, expected:$expected}')
    dispatch migration.yml "$inputs"
}

migration_marker() {
    local ns=$1 image=$2 expected=$3 run=$4 pod result status
    status=$(api GET "/api/v1/repos/krunnerci/smoke/actions/runs/$run" |
        jq -er --argjson id "$run" 'select(.id == $id) | .status') || return 2
    case $status in
        waiting|blocked|unknown) return 1 ;;
        running) ;;
        *) die "migration run $run ended before cache proof" ;;
    esac

    pod=$(kubectl --context "$CONTEXT" --request-timeout=10s -n "$ns" get pods -l krunner.forgejo.org/role=job -o json |
        jq -er --arg image "$image" '
            .items | select(length == 1) | .[0] | select(.metadata.deletionTimestamp == null and
              .status.phase == "Running" and .spec.containers[0].image == $image) |
            [.metadata.name, .metadata.uid] | @tsv') || return 1
    result=$(timeout 15s kubectl --context "$CONTEXT" -n "$ns" exec "${pod%%$'\t'*}" -c main -- \
        cat /tmp/migration-result 2>/dev/null) || return 1
    [[ $result == "$run:$CLUSTER_UID:$expected" ]] || die 'unexpected cache result from migration job'
    printf '%s\n' "$pod"
}

migration_build() {
    local ns=$1 image=$2 expected=$3 run=${4:-} pod name uid
    assert_cluster
    if [[ -z $run ]]; then run=$(migration_dispatch "$expected"); fi
    pod=$(until_ok 360 migration_marker "$ns" "$image" "$expected" "$run")
    IFS=$'\t' read -r name uid <<<"$pod"
    [[ -n $uid ]] || die 'missing migration job identity'
    if [[ $ns == "$MIGRATION_NAMESPACE" ]]; then assert_owned_inventory; fi
    kubectl --context "$CONTEXT" --request-timeout=10s -n "$ns" get pod "$name" -o json |
        jq -e --arg uid "$uid" '.metadata.uid == $uid and .metadata.deletionTimestamp == null' >/dev/null
    timeout 15s kubectl --context "$CONTEXT" -n "$ns" exec "$name" -c main -- touch /tmp/migration-read >/dev/null
    wait_run "$run" success 120 >&2
    if [[ $ns == "$MIGRATION_NAMESPACE" ]]; then
        wait_cleanup 120 >&2
    else
        wait_cleanup 120 legacy >&2
    fi
    printf 'migration run=%s job=%s namespace=%s cache=%s\n' "$run" "$uid" "$ns" "$expected" >&2
    jq -cn --argjson run "$run" --arg state "$expected" '{runID:$run,success:true,cacheHit:($state == "cached")}'
}

if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
    source "$ROOT/e2e/cluster.sh"
    source "$ROOT/e2e/forgejo.sh"
    assert_cluster
    jq -e --arg ctx "$CONTEXT" --arg ns "$NAMESPACE" --arg release "$RELEASE" --arg job "$JOB_REF" '
        .context == $ctx and .namespace == $ns and .release == $release and .job == $job and
        .runners.ubuntu.buildkitPool == "default"' "$1/inventory.json" >/dev/null
    ns=$(wait_pool ubuntu)
    [[ $ns == "$MIGRATION_NAMESPACE" ]] || die 'activation used the wrong job namespace'
    migration_build "$ns" "$JOB_REF" cached
fi
