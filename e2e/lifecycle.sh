#!/usr/bin/env bash
# Sourced only by run.sh. Each installation has its own dynamically scoped
# namespace, release hash, anchor UID, repository and job namespace.
source "$ROOT/e2e/gates.sh"
source "$ROOT/e2e/scenarios/lifecycle-access.sh"
source "$ROOT/e2e/scenarios/lifecycle-recovery.sh"
source "$ROOT/e2e/scenarios/lifecycle-upgrade.sh"
source "$ROOT/e2e/scenarios/lifecycle-retention.sh"

lc_k() {
    local ns=$1
    shift
    case $1 in
        get|logs|auth|wait) ;;
        *) assert_cluster || exit 1 ;;
    esac
    kubectl --context "$CONTEXT" --namespace "$ns" --request-timeout=30s "$@"
}

lc_helm() {
    assert_cluster || exit 1
    helm --kube-context "$CONTEXT" --namespace "$NAMESPACE" "$@"
}

lc_install() {
    assert_cluster || exit 1
    install_chart --set controller.resyncInterval=10s,controller.sweepInterval=8s "$@"
}

lc_restricted() {
    lc_install --set grants.tenant.namespace=tenant-jobs,grants.tenant.createNamespace=false "$@"
}

lc_uid() {
    lc_k "$1" get "$2" -o json | jq -er 'select(.metadata.deletionTimestamp == null) | .metadata.uid | select(length>0)'
}

lc_absent() {
    local found
    found=$(lc_k "$1" get "$2" --ignore-not-found -o name) || return 2
    [[ -z $found ]]
}

lc_equal() {
    [[ -n $1 && $1 == "$2" ]] || die "lifecycle: unexpected $3 ($NAMESPACE)"
}

lc_identity() {
    anchor=$(lc_uid "$NAMESPACE" "configmap/$RELEASE-identity")
    release_hash=$(lc_k "$NAMESPACE" get "configmap/$RELEASE-identity" -o json |
        jq -er '.metadata.labels["krunner.forgejo.org/release"] | select(test("^[a-f0-9]{12}$"))')
    jobs=$(wait_pool ubuntu)
    lc_equal "krunner-jobs-${release_hash:0:8}-ubuntu" "$jobs" 'derived namespace'
    printf 'lifecycle: %s anchor=%s jobs=%s\n' "$NAMESPACE" "$anchor" "$jobs"
}

lc_condition() {
    lc_k "$NAMESPACE" get "$1" -o json | jq -e --arg reason "$2" --arg status "$3" --arg type "$4" '
        .metadata.generation as $g | .status |
        .observedGeneration == $g and any(.conditions[]?;
            .observedGeneration == $g and .type == $type and .reason == $reason and .status == $status)
    ' >/dev/null
}

lc_event() {
    lc_k "$NAMESPACE" get events --field-selector "involvedObject.uid=$1,reason=$2" -o json |
        jq -e --arg type "$3" 'any(.items[]; .type == $type and .source.component == "forgejo-krunner")' >/dev/null
}

lc_expect() {
    local status=${3:-False} type=${4:-Ready}
    until_ok 180 lc_condition "$1" "$2" "$status" "$type"
    printf 'lifecycle: %s %s=%s (%s)\n' "$1" "$type" "$status" "$2"
    case $2 in
        Reconciled|Draining|Provisioning) return ;;
    esac
    local uid
    uid=$(lc_uid "$NAMESPACE" "$1")
    until_ok 30 lc_event "$uid" "$2" Warning
}

lc_counts() {
    lc_k "$NAMESPACE" get runnerpool/ubuntu -o json |
        jq -e --argjson active "$1" --argjson waiting "$2" --argjson known "$3" '
            .status.observedGeneration == .metadata.generation and
            (.status | .activeRunners == $active and .waitingJobs == $waiting and .queueKnown == $known)
        ' >/dev/null
}

lc_patch() {
    lc_k "$NAMESPACE" patch "$1" --type=merge -p "{\"spec\":$2}" >/dev/null
}

lc_gate() {
    local id
    id=$(dispatch gate.yml "{\"key\":\"$1\"}") || return 1
    wait_gate "$id" "$1" "krunnerci/$SMOKE_REPO" >&2 || return 1
    printf '%s\n' "$id"
}

lc_finish() {
    release_gate "$2"
    wait_run "$1"
}

lc_remote() {
    _fixture_runners "/api/v1/repos/krunnerci/$SMOKE_REPO/actions/runners" |
        jq -ce 'map({id,name,description,ephemeral})'
}

# Compare the live job/runner/reservation chain, not mutable Pod status or
# resourceVersions. Never persist or print a token, handle or Pod command.
lc_attempts() {
    assert_owned_inventory "$1" || return 2
    local selector="krunner.forgejo.org/installation=$anchor,krunner.forgejo.org/role=job"
    lc_k "$jobs" get pods -l "$selector" -o json | jq -ce --argjson count "$1" '
        [.items[] | select(.metadata.deletionTimestamp == null and .status.phase == "Running") |
            .metadata.labels as $l | {job:.metadata.uid, image:.spec.containers[0].image,
                runner:$l["krunner.forgejo.org/runner-uid"],
                reservation:$l["krunner.forgejo.org/reservation-uid"],
                builder:$l["krunner.forgejo.org/builder"]}] |
        select(length==$count) | sort_by(.builder)'
}

lc_unchanged() {
    local current
    current=$(lc_attempts "$1") || die "lifecycle: lost or duplicate active attempt ($NAMESPACE)"
    lc_equal "$2" "$current" 'active attempt identities or pinned image'
    printf 'lifecycle: %s active=%s\n' "$NAMESPACE" "$current"
}

suite_lifecycle() {
    local SMOKE_REPO=smoke anchor release_hash jobs foreign_signature foreign_id
    local second_image retained crds
    assert_cluster
    [[ $CONTEXT == "k3d-$CLUSTER" && -n $CLUSTER_UID ]] || die 'lifecycle requires an isolated k3d cluster'
    second_image=$(build_image "$ROOT" build/ubuntu.Dockerfile ci-ubuntu-v2 lifecycle-v2)
    [[ ${second_image##*@} != "${JOB_REF##*@}" ]] || die 'second launcher build did not change digest'

    lc_k "$NAMESPACE" create namespace tenant-jobs
    lc_k "$NAMESPACE" label namespace tenant-jobs pod-security.kubernetes.io/enforce=restricted
    lc_restricted
    lc_identity
    crds=$(lc_crds)
    lc_authorization restricted
    lc_external_grants
    lc_provider_recovery
    lc_pull_recovery
    lc_builder_failures
    lc_upgrade_and_drain
    lc_isolation
}
