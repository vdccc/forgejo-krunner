#!/usr/bin/env bash
source "$ROOT/e2e/scenarios/migration-legacy.sh"
source "$ROOT/e2e/scenarios/migration-smoke.sh"

migration_kube() {
    local ns=$NAMESPACE
    if [[ $1 == -n ]]; then
        ns=$2
        shift 2
    fi
    kubectl --context "$CONTEXT" --request-timeout=30s -n "$ns" "$@"
}

migration_cli() {
    local op=$1 args=()
    assert_cluster || return 1
    if [[ $op == inspect ]]; then
        args=(--previous-chart "$PREVIOUS_CHART")
    else
        args=(--approve "$(<"$INVENTORY/approval")" --token-file "$CTRL_TOKEN_FILE" --local-url "$LOCAL_FORGEJO")
        if [[ $op == activate ]]; then args+=(--smoke "$WORK/migration-smoke"); fi
    fi
    timeout 40m bash scripts/migrate-krunner.sh "$op" --context "$CONTEXT" --release "$RELEASE" \
        --namespace "$NAMESPACE" --chart "$ARCHIVE" --inventory "$INVENTORY" "${args[@]}"
}

refuse_migration() {
    local op=$1 reason=$2
    if migration_cli "$op" >"$WORK/denial" 2>&1; then die "migration $op accepted unsafe state"; fi
    grep -Fq "$reason" "$WORK/denial" || die "migration $op failed without expected refusal: $reason"
}

inspect_legacy() {
    INVENTORY=$WORK/inventory-$1
    assert_cluster
    until_ok 60 legacy_idle
    legacy_snapshot | LC_ALL=C sort >"$WORK/before"
    migration_cli inspect
    legacy_snapshot | LC_ALL=C sort >"$WORK/after"
    cmp -s "$WORK/before" "$WORK/after" || die 'legacy installation changed during read-only inspection'

    jq -e --arg old "$LEGACY_JOB" --arg job "$JOB_REF" --arg plugin "$PLUGIN_REF" '
        .previous.jobImage == $old and .job == $job and .plugin == $plugin and
        .externalSecretNames == ["forgejo-token", "migration-pull"] and
        ([.objects[] | select(.use == "claim")] | length == 1)' "$INVENTORY/inventory.json" >/dev/null
    jq -e '.controller.suspended and .rbac.mode == "restricted" and
        .runnerPools.ubuntu.buildkitPool == "default" and .buildkitPools.default.cacheRetention == "Retain" and
        .buildkitPools.default.storageSize == "4Gi" and .buildkitPools.default.storageClassName == "local-path" and
        .imagePullSecrets == [{name:"migration-pull"}]' "$INVENTORY/values.json" >/dev/null
    check_assets
}

assert_drained() {
    migration_kube get deployments controller buildkit-default-0 -o json |
        jq -e '(.items | length == 2) and all(.items[]; .spec.replicas == 0 and (.status.replicas // 0) == 0)' >/dev/null
    migration_kube get pods -o json | jq -e 'all(.items[];
        all(.spec.volumes[]?; .persistentVolumeClaim.claimName != "buildkit-default-0"))' >/dev/null
    check_assets
}

legacy_queue_busy() {
    api GET /api/v1/repos/krunnerci/smoke/actions/runners/jobs |
        jq -e 'length == 1 and .[0].status == "waiting"' >/dev/null
}

prove_refusals() {
    local queued
    inspect_legacy refusals
    mv "$INVENTORY/values.json" "$WORK/approved-values"
    jq '.controller.suspended = false' "$WORK/approved-values" >"$INVENTORY/values.json"
    refuse_migration drain 'approved inventory digest required'
    mv "$WORK/approved-values" "$INVENTORY/values.json"
    legacy_ready

    migration_cli drain
    assert_drained
    migration_kube patch configmap runner-config --type merge -p '{"data":{"drift":"unapproved"}}'
    refuse_migration cutover 'changed or missing configmaps'
    migration_kube patch configmap runner-config --type merge -p '{"data":{"drift":null}}'
    assert_drained

    # A new submission raced the freeze. Refuse even a perfectly intact
    # inventory, then prove the resumed legacy controller drains that very run.
    queued=$(migration_dispatch cached)
    until_ok 60 legacy_queue_busy
    refuse_migration cutover 'queue, registrations, pods or storage still active'
    assert_drained
    migration_cli rollback
    legacy_ready
    migration_build "$LEGACY_NAMESPACE" "$LEGACY_JOB" cached "$queued"
}

assert_transferred() {
    local anchor consumer legacy
    anchor=$(migration_kube get cm "$RELEASE-identity" -o jsonpath='{.metadata.uid}')
    consumer=$(migration_kube get buildkitpool default -o jsonpath='{.metadata.uid}')
    migration_kube get pvc buildkit-default-0 -o json | jq -e --arg owner "$anchor" --arg consumer "$consumer" '
        .metadata.labels["krunner.forgejo.org/installation"] == $owner and
        .metadata.annotations["krunner.forgejo.org/cache-consumer"] == $consumer and
        (.metadata.ownerReferences | length == 0)' >/dev/null
    legacy=$(migration_kube get clusterrolebinding/krunner-controller deployment/controller --ignore-not-found -o name)
    [[ -z $legacy ]] || die 'legacy controller or broad binding survived cutover'
    migration_kube -n "$LEGACY_NAMESPACE" get sa,roles,rolebindings,networkpolicies,resourcequotas,secrets,pods \
        -l app.kubernetes.io/managed-by=forgejo-krunner -o json | jq -e '.items == []' >/dev/null
}

suspended_cutover() {
    local ns
    inspect_legacy "$1"
    migration_cli drain
    assert_drained
    migration_cli cutover
    migration_kube get deployment "$RELEASE-controller" -o json | jq -e --arg plugin "$PLUGIN_REF" '
        .spec.replicas == 0 and (.status.replicas // 0) == 0 and
        .spec.template.spec.containers[0].image == $plugin' >/dev/null
    ns=$(migration_kube get cm "$RELEASE-grants" -o json | jq -er '.data["grants.json"] | fromjson | .ubuntu')
    [[ $ns == "$MIGRATION_NAMESPACE" ]] || die 'unexpected migration grant'
    assert_transferred
    check_assets
}

activate_migration() {
    suspended_cutover activate
    refuse_migration activate 'provision external secrets'
    seed_pull_secret "$MIGRATION_NAMESPACE"
    migration_kube -n "$MIGRATION_NAMESPACE" get secret migration-pull -o json |
        jq -Sc '[.metadata.uid,.type,.data]' | sha256sum >>"$WORK/expected-assets"
    migration_cli activate
    refuse_migration rollback 'drain the active installation again'
    assert_transferred
    check_assets "$MIGRATION_NAMESPACE"
}

upgrade_migrated() {
    local helm_cmd=(helm --kube-context "$CONTEXT" -n "$NAMESPACE")
    assert_cluster
    "${helm_cmd[@]}" upgrade "$RELEASE" "$ARCHIVE" --wait --timeout 12m --reset-values \
        -f "$INVENTORY/values.json" --set controller.suspended=false,runnerPools.ubuntu.maxConcurrent=2
    "${helm_cmd[@]}" test "$RELEASE" --logs --timeout 12m
    migration_kube get runnerpool ubuntu -o json | jq -e '.spec.maxConcurrent == 2' >/dev/null
    migration_build "$MIGRATION_NAMESPACE" "$JOB_REF" cached
    assert_transferred
    check_assets "$MIGRATION_NAMESPACE"

    "${helm_cmd[@]}" uninstall "$RELEASE" --wait --timeout 12m
    # A completed hook Job can outlive Helm's delete acknowledgement.
    until_ok 90 migrated_runtime_gone
    check_assets "$MIGRATION_NAMESPACE"
}

migrated_runtime_gone() {
    # Helm 3 retains the connectivity Pod for --logs. No runtime Pod may survive.
    migration_kube get runnerpools,buildkitpools,deployments,services,pods,networkpolicies -o json |
        jq -er --arg test "$RELEASE-test" '
            [.items[] | select((.kind=="Pod" and .metadata.name==$test and .status.phase=="Succeeded" and
                .metadata.annotations["helm.sh/hook"]=="test") | not) | [.kind,.metadata.name]] |
            if length==0 then true else (debug | false) end' >/dev/null || return 1
    local remaining
    remaining=$(migration_kube -n "$MIGRATION_NAMESPACE" get pods,roles,rolebindings,networkpolicies,resourcequotas \
        -o name) || return 2
    [[ -z $remaining ]] || { printf 'Remaining job resources: %s\n' "$remaining" >&2; return 1; }
    remaining=$(migration_kube get secret/buildkit-ca secret/buildkit-default-0-server \
        --ignore-not-found -o name) || return 2
    [[ -z $remaining ]] || { printf 'Remaining TLS resources: %s\n' "$remaining" >&2; return 1; }
}

suite_migration() {
    local hash
    assert_cluster
    [[ $NAMESPACE == krunner && $CONTEXT == "k3d-$CLUSTER" ]] || die 'migration requires the isolated k3d fixture'
    LOCAL_FORGEJO=$(<"$WORK/legacy-local-url")
    [[ $LOCAL_FORGEJO =~ ^http://127\.0\.0\.1:[0-9]+$ ]] || die 'migration requires the local port-forward'
    LEGACY_NAMESPACE=krunner-jobs-ubuntu
    hash=$(printf '%s/%s' "$NAMESPACE" "$RELEASE" | sha256sum)
    export MIGRATION_NAMESPACE="krunner-jobs-${hash:0:8}-ubuntu"
    install -m 700 "$ROOT/e2e/scenarios/migration-smoke.sh" "$WORK/migration-smoke"
    prepare_legacy
    install_legacy
    migration_assets >"$WORK/expected-assets"
    migration_build "$LEGACY_NAMESPACE" "$LEGACY_JOB" cold
    prove_refusals

    suspended_cutover rollback
    migration_cli rollback
    legacy_ready
    check_assets
    migration_build "$LEGACY_NAMESPACE" "$LEGACY_JOB" cached
    activate_migration
    upgrade_migrated
}
