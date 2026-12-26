# Use both the exit code and answer: an API error is not proof of denial.
lc_can() {
    local expected=$1 account=$2 ns=$3 reply rc=0
    shift 3
    reply=$(lc_k "$ns" auth can-i "$@" --as="system:serviceaccount:$account") || rc=$?
    case $expected:$rc:$reply in
        yes:0:yes|no:1:no|no:1:'no - '*) return 0 ;;
    esac
    die "lifecycle: expected $expected for $account: $* ($ns)"
}

lc_authorization() {
    local controller="$NAMESPACE:$RELEASE-controller" plugin="$NAMESPACE:krunner-runner-ubuntu"
    local hook="$NAMESPACE:$RELEASE-maintenance" prefix="krunner-$release_hash" bootstrap=no
    if [[ $1 == dynamic ]]; then bootstrap=yes; fi

    lc_can yes "$controller" "$NAMESPACE" patch runnerpools
    lc_can yes "$controller" "$jobs" watch pods
    lc_can yes "$controller" "$jobs" update networkpolicies
    lc_can yes "$controller" "$jobs" get secret/buildkit-client
    lc_can no "$controller" "$jobs" get secret/unrelated
    lc_can no "$controller" "$jobs" list secrets
    lc_can no "$controller" fixture get secret/buildkit-client
    lc_can no "$controller" "$jobs" create pods --subresource=exec
    lc_can no "$controller" "$NAMESPACE" create pods --subresource=exec
    lc_can no "$controller" "$jobs" create roles
    lc_can no "$controller" "$jobs" escalate roles

    lc_can "$bootstrap" "$controller" "$jobs" create namespaces
    lc_can no "$controller" "$jobs" delete namespaces
    lc_can no "$controller" "$jobs" list namespaces
    lc_can "$bootstrap" "$controller" "$jobs" create rolebindings
    lc_can "$bootstrap" "$controller" "$jobs" delete "rolebinding/$prefix-manager"
    lc_can no "$controller" "$jobs" delete rolebinding/unrelated
    lc_can "$bootstrap" "$controller" "$jobs" bind "clusterrole/$prefix-manager"
    lc_can "$bootstrap" "$controller" "$jobs" bind "clusterrole/$prefix-plugin"
    lc_can no "$controller" "$jobs" bind clusterrole/cluster-admin
    lc_can no "$controller" "$jobs" escalate clusterroles

    lc_can yes "$plugin" "$jobs" create pods
    lc_can yes "$plugin" "$jobs" get pods
    lc_can yes "$plugin" "$jobs" delete pods
    lc_can yes "$plugin" "$jobs" create pods --subresource=exec
    lc_can no "$plugin" "$jobs" list pods
    lc_can no "$plugin" "$jobs" get secret/buildkit-client
    lc_can no "$plugin" tenant-jobs create pods --subresource=exec
    lc_can no "$plugin" "$NAMESPACE" create pods --subresource=exec
    lc_can no "$jobs:krunner-job" "$jobs" get pods
    lc_can no "$jobs:krunner-job" "$jobs" get secrets
    lc_can yes "$hook" "$NAMESPACE" delete runnerpools
    lc_can yes "$hook" "$NAMESPACE" update "configmap/$RELEASE-maintenance"
    lc_can no "$hook" "$NAMESPACE" update "configmap/$RELEASE-grants"
    lc_can no "$hook" "$NAMESPACE" create pods
    lc_can no "$hook" "$jobs" get secrets
}

lc_external() {
    jq -n --arg hash "$release_hash" --arg pool "$1" --arg requested "$2" --arg image "$JOB_REF" '{
        apiVersion:"krunner.forgejo.org/v1alpha1", kind:"RunnerPool",
        metadata:{name:$pool, labels:{"krunner.forgejo.org/release":$hash}},
        spec:{label:$requested, image:$image, maxConcurrent:1}
    }' | lc_k "$NAMESPACE" create -f -
}

lc_external_waiting() {
    lc_k "$NAMESPACE" get "runnerpool/$1" -o json |
        jq -e '.status | .queueKnown and .waitingJobs==1 and .activeRunners==0' >/dev/null
}

lc_unassigned() {
    lc_k "$NAMESPACE" get pods,secrets -l "krunner.forgejo.org/role=runner" -o json |
        jq -e '.items == []' >/dev/null
    _owned_registrations "$anchor" | jq -e '.==[]' >/dev/null
}

lc_revoke_policy() {
    local role="role/krunner-$release_hash-manager" rules limited run
    rules=$(lc_k "$jobs" get "$role" -o json | jq -c '{rules}')
    limited=$(jq -ce '(.rules[] | select(.resources|index("networkpolicies")) | .verbs) -= ["update"]' <<<"$rules")
    lc_k "$jobs" patch "$role" --type=merge -p "$limited"
    lc_expect runnerpool/ubuntu InsufficientPermissions
    lc_can no "$NAMESPACE:$RELEASE-controller" "$jobs" update networkpolicies
    run=$(dispatch smoke.yml)
    until_ok 60 lc_counts 0 1 true
    lc_unassigned
    lc_k "$jobs" patch "$role" --type=merge -p "$rules"
    lc_expect runnerpool/ubuntu Reconciled True
    until_ok 30 lc_event "$(lc_uid "$NAMESPACE" runnerpool/ubuntu)" Reconciled Normal
    wait_run "$run"
    wait_cleanup
}

lc_refuse_grant_removal() {
    local marker
    marker=$(lc_uid tenant-jobs "configmap/$RELEASE-grant")
    if lc_helm upgrade "$RELEASE" "$ARCHIVE" -f "$WORK/base.json" --timeout 2m >"$WORK/blocked-upgrade" 2>&1; then
        die 'upgrade revoked an external grant before finalization'
    fi
    lc_k "$NAMESPACE" logs "job/$RELEASE-upgrade" |
        grep -F 'cannot revoke the grant of external RunnerPool tenant' >/dev/null || die 'unexpected upgrade failure'
    lc_restricted
    lc_equal "$marker" "$(lc_uid tenant-jobs "configmap/$RELEASE-grant")" 'grant after upgrade retry'
    lc_expect runnerpool/tenant Reconciled True
}

lc_external_grants() {
    local run binding="rolebinding/krunner-$release_hash-plugin" ns="krunner-jobs-${release_hash:0:8}-rogue"
    lc_patch runnerpool/ubuntu '{"label":"alternate"}'
    lc_expect runnerpool/ubuntu Reconciled True
    lc_external rogue ubuntu-latest
    lc_expect runnerpool/rogue InsufficientPermissions
    run=$(dispatch gate.yml '{"key":"external"}')
    until_ok 60 lc_external_waiting rogue
    lc_unassigned
    lc_absent "$NAMESPACE" "namespace/$ns"
    lc_absent "$NAMESPACE" serviceaccount/krunner-runner-rogue
    lc_k "$NAMESPACE" delete runnerpool/rogue --timeout=60s

    lc_external tenant tenant
    lc_equal tenant-jobs "$(wait_pool tenant)" 'external job namespace'
    lc_k tenant-jobs patch "configmap/$RELEASE-grant" --type=merge -p '{"data":{"pool":"other"}}'
    lc_expect runnerpool/tenant NamespaceConflict
    lc_k tenant-jobs patch "configmap/$RELEASE-grant" --type=merge -p '{"data":{"pool":"tenant"}}'
    lc_expect runnerpool/tenant Reconciled True

    lc_k tenant-jobs get "$binding" -o json | jq 'del(.metadata.resourceVersion,.metadata.uid,
        .metadata.creationTimestamp,.metadata.managedFields)' >"$WORK/tenant-binding.json"
    lc_k tenant-jobs delete "$binding" --timeout=60s
    lc_expect runnerpool/tenant InsufficientPermissions
    lc_patch runnerpool/tenant '{"label":"ubuntu-latest"}'
    until_ok 60 lc_external_waiting tenant
    lc_unassigned
    lc_k tenant-jobs create -f "$WORK/tenant-binding.json"
    wait_gate "$run" external
    assert_owned_inventory 1
    lc_k tenant-jobs get pods -l krunner.forgejo.org/role=job -o json |
        jq -e '.items | length==1 and .[0].metadata.labels["krunner.forgejo.org/pool"]=="tenant"' >/dev/null
    lc_finish "$run" external
    wait_cleanup
    lc_patch runnerpool/tenant '{"label":"tenant"}'
    lc_patch runnerpool/ubuntu '{"label":"ubuntu-latest"}'
    lc_expect runnerpool/ubuntu Reconciled True
    lc_revoke_policy
    lc_refuse_grant_removal
}
