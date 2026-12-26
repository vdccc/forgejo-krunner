#!/usr/bin/env bash
source "$ROOT/e2e/gates.sh"

suite_smoke() {
    local id job_namespace marker
    assert_cluster
    install_chart
    job_namespace=$(wait_pool)
    helm test "$RELEASE" -n "$NAMESPACE" --logs --timeout 12m
    check_scopes
    wait_cleanup

    id=$(dispatch smoke.yml)
    wait_run "$id"
    marker="$WORK/smoke-$id"
    get_evidence "/api/packages/krunnerci/generic/krunner-smoke/1/$id" "$marker"
    cmp -s <(printf '%s' "$id") "$marker" || die "Smoke run $id returned the wrong workspace marker"
    check_job_log "$id"
    wait_cleanup

    id=$(dispatch gate.yml '{"key":"unbound"}')
    wait_gate "$id" unbound
    assert_owned_inventory
    local pod
    pod=$(jq -er 'select(has("builder") | not) | .pod' "$WORK/gate-unbound.json")
    kubectl -n "$job_namespace" get pod "$pod" -o json | jq -e '
        .spec.automountServiceAccountToken == false and .spec.serviceAccountName == "krunner-job" and
        all(.spec.volumes[]; .secret == null and .projected == null) and
        all(.spec.containers[].env[]; .name != "BUILDKIT_HOST")
    ' >/dev/null || die 'Unbound job has unexpected credentials or builder configuration'
    release_gate unbound
    wait_run "$id"
    check_job_log "$id"
    wait_cleanup
}
