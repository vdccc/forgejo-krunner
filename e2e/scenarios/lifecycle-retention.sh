lc_crds() {
    lc_k "$NAMESPACE" get crd runnerpools.krunner.forgejo.org buildkitpools.krunner.forgejo.org -o json |
        jq -cer '[.items[] | select(.metadata.deletionTimestamp==null) | .metadata.uid] | sort | select(length==2)'
}

# Compare opaque fingerprints, never store decoded Secret data in the report.
lc_fingerprint() {
    lc_k "$1" get "$2" -o json |
        jq -ceS 'select(.metadata.deletionTimestamp==null) |
            {uid:.metadata.uid, labels:.metadata.labels, owner:.metadata.ownerReferences, data, spec}' | sha256sum
}

lc_foreign() {
    lc_fingerprint "$NAMESPACE" namespace/unrelated
    lc_fingerprint unrelated secret/buildkit-client
    lc_fingerprint "$NAMESPACE" pvc/buildkit-intruder-0
    lc_remote | jq -ce --argjson id "$foreign_id" --arg p "forgejo-krunner:$CLUSTER_UID:" '
        .[] | select(.id==$id and .ephemeral and (.description|startswith($p)))'
}

lc_seed_foreign() {
    local generic=app.kubernetes.io/managed-by=forgejo-krunner before
    lc_k "$NAMESPACE" create namespace unrelated
    lc_k "$NAMESPACE" label namespace unrelated "$generic" krunner.forgejo.org/pool=ubuntu
    lc_k unrelated create secret generic buildkit-client --from-literal=sentinel=foreign
    lc_k unrelated label secret/buildkit-client "$generic" krunner.forgejo.org/pool=ubuntu
    lc_k "$NAMESPACE" create -f - <<'YAML'
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: buildkit-intruder-0
  labels:
    app.kubernetes.io/managed-by: forgejo-krunner
    krunner.forgejo.org/buildkit-pool: intruder
    krunner.forgejo.org/shard: "0"
spec:
  storageClassName: ""
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
YAML
    foreign_signature=$(lc_foreign)
    # This separate collision is *inside* a granted namespace. Only the
    # fixture operator, never the controller, may clear it after the refusal.
    lc_k tenant-jobs create secret generic buildkit-client --from-literal=sentinel=collision
    before=$(lc_fingerprint tenant-jobs secret/buildkit-client)
    lc_expect runnerpool/tenant NamespaceConflict
    lc_equal "$before" "$(lc_fingerprint tenant-jobs secret/buildkit-client)" 'conflicting client Secret'
    lc_k tenant-jobs delete secret/buildkit-client --timeout=60s
    lc_expect runnerpool/tenant Reconciled True
}

lc_external_credentials() {
    lc_fingerprint "$NAMESPACE" secret/forgejo-token
    lc_fingerprint "$NAMESPACE" configmap/forgejo-ca
    lc_fingerprint "$jobs" secret/external-pull
}

lc_no_owned() {
    local resources=pods,services,deployments,serviceaccounts,configmaps,secrets,networkpolicies,resourcequotas,roles,rolebindings
    local ns
    for ns in "$NAMESPACE" "$@"; do
        lc_k "$ns" get "$resources" -o json | jq -e --arg install "$anchor" --arg release "$release_hash" '
            all(.items[]; .metadata.labels as $l |
                $l["krunner.forgejo.org/installation"]!=$install and
                ($l["krunner.forgejo.org/release"]!=$release or
                 (.kind=="Pod" and $l["app.kubernetes.io/component"]=="test" and .status.phase=="Succeeded")))
        ' >/dev/null || return 1
    done
}

lc_uninstall() {
    local credentials ns_uid
    credentials=$(lc_external_credentials)
    ns_uid=$(lc_uid "$NAMESPACE" "namespace/$jobs")
    lc_helm uninstall "$RELEASE" --wait --timeout 12m
    until_ok 90 lc_no_owned "$jobs" "$@"
    lc_absent "$NAMESPACE" "deployment/$RELEASE-controller"
    lc_absent "$NAMESPACE" "configmap/$RELEASE-identity"
    lc_absent "$NAMESPACE" secret/buildkit-ca
    lc_absent "$jobs" secret/buildkit-client
    lc_absent "$jobs" "configmap/$RELEASE-grant"
    lc_k "$NAMESPACE" get runnerpools,buildkitpools -o json | jq -e '.items==[]' >/dev/null
    lc_k "$NAMESPACE" get clusterroles,clusterrolebindings -l "krunner.forgejo.org/release=$release_hash" -o json |
        jq -e '.items==[]' >/dev/null
    _owned_registrations "$anchor" | jq -e '.==[]' >/dev/null
    lc_equal "$ns_uid" "$(lc_uid "$NAMESPACE" "namespace/$jobs")" 'retained job namespace'
    lc_equal "$credentials" "$(lc_external_credentials)" 'external credentials'
    lc_equal "$crds" "$(lc_crds)" 'shared CRDs'
    printf 'lifecycle: removed %s; retained %s uid=%s\n' "$anchor" "$jobs" "$ns_uid"
}

lc_blocked_uninstall() {
    local uid
    uid=$(lc_uid "$NAMESPACE" runnerpool/ubuntu)
    if lc_helm uninstall "$RELEASE" --wait --timeout 2m >"$WORK/blocked-uninstall" 2>&1; then
        die 'uninstall ignored a live external pool'
    fi
    lc_k "$NAMESPACE" logs "job/$RELEASE-delete" |
        grep -F 'drain and remove external runnerpools tenant' >/dev/null || die 'unexpected uninstall failure'
    lc_equal "$uid" "$(lc_uid "$NAMESPACE" runnerpool/ubuntu)" 'managed pool after refused uninstall'
    lc_k "$NAMESPACE" get "configmap/$RELEASE-maintenance" -o json | jq -e '.data.request==null' >/dev/null
    lc_expect runnerpool/tenant Reconciled True
    lc_k "$NAMESPACE" delete runnerpool/tenant --timeout=150s
}

lc_dynamic() {
    lc_install --set-string "forgejo.scope=repo:krunnerci/$SMOKE_REPO" --set rbac.mode=dynamic "$@"
}

lc_start_second() {
    local NAMESPACE=krunner-second SMOKE_REPO=actions-source anchor jobs release_hash
    lc_k "$NAMESPACE" create namespace "$NAMESPACE"
    create_pat lifecycle-second write:repository >"$WORK/second-token"
    lc_k "$NAMESPACE" create secret generic forgejo-token --from-file="token=$WORK/second-token"
    lc_k "$NAMESPACE" create configmap forgejo-ca --from-file="ca.crt=$CA_FILE"
    lc_dynamic --set runner.enabled=false
    lc_k "$NAMESPACE" get runnerpools,buildkitpools -o json | jq -e '.items==[]' >/dev/null
    lc_helm test "$RELEASE" --timeout 2m
    lc_dynamic --set buildkit.enabled=true,buildkit.storage.size=2Gi
    lc_identity
    lc_authorization dynamic
    lc_k "$jobs" create secret generic external-pull --from-literal=sentinel=preserve
    second_anchor=$anchor
    second_run=$(lc_gate isolated)
    second_live=$(lc_attempts 1)
    second_cache=$(lc_caches)
    second_tls=$(lc_fingerprint "$jobs" secret/buildkit-client)
}

lc_handoff() {
    local dir=$1 approved
    approved=$(sha256sum <"$dir/handoff.json") || return 1
    assert_cluster
    bash scripts/migrate-krunner.sh handoff --context "$CONTEXT" --namespace "$NAMESPACE" \
        --release "$RELEASE" --chart "$ARCHIVE" --inventory "$dir" --approve "${approved%% *}"
}

lc_controller_stopped() {
    lc_k "$NAMESPACE" get pods -l app.kubernetes.io/component=controller -o json |
        jq -e '.items==[]' >/dev/null
}

lc_refuse_auto_adoption() {
    # Do not --wait: this release must stay unready until the handoff.
    lc_helm install "$RELEASE" "$ARCHIVE" -f "$WORK/base.json" --timeout 2m \
        --set-string "forgejo.scope=repo:krunnerci/$SMOKE_REPO" --set rbac.mode=dynamic "$@"
    lc_expect runnerpool/ubuntu NamespaceConflict
    lc_expect buildkitpool/default StorageProvisioningFailed
    lc_dynamic "$@" --set controller.suspended=true
    until_ok 90 lc_controller_stopped
}

lc_dynamic_reinstall() {
    local pool builder ns_uid current previous claim dir="$WORK/retained" run
    local -a settings=(--set 'buildkit.enabled=true,buildkit.storage.size=2Gi')
    pool=$(lc_uid "$NAMESPACE" runnerpool/ubuntu)
    builder=$(lc_uid "$NAMESPACE" buildkitpool/default)
    ns_uid=$(lc_uid "$NAMESPACE" "namespace/$jobs")
    claim=$(lc_k "$NAMESPACE" get pvc/buildkit-default-0 -o json | jq -ce '{name:.metadata.name, uid:.metadata.uid,
        storageClassName:.spec.storageClassName, storageSize:.spec.resources.requests.storage, volume:.spec.volumeName}')
    lc_uninstall
    lc_equal "$second_cache" "$(lc_caches)" 'retained dynamic cache'
    previous=$(lc_fingerprint "$NAMESPACE" "namespace/$jobs")
    lc_refuse_auto_adoption "${settings[@]}"
    current=$(lc_uid "$NAMESPACE" "configmap/$RELEASE-identity")
    [[ $current != "$anchor" ]] || die 'reinstall reused an installation identity'
    lc_equal "$previous" "$(lc_fingerprint "$NAMESPACE" "namespace/$jobs")" 'namespace before handoff'
    lc_equal "$second_cache" "$(lc_caches)" 'claim before handoff'
    mkdir -m 700 "$dir" "$dir/stale"
    jq -n --arg context "$CONTEXT" --arg ns "$NAMESPACE" --arg release "$RELEASE" \
        --arg old "$anchor" --arg new "$current" --arg jobs "$jobs" --arg nsUID "$ns_uid" \
        --arg op "$pool" --arg np "$(lc_uid "$NAMESPACE" runnerpool/ubuntu)" --argjson claim "$claim" \
        --arg ob "$builder" --arg nb "$(lc_uid "$NAMESPACE" buildkitpool/default)" '{
        context:$context, namespace:$ns, release:$release, installation:$new, previousInstallation:$old,
        claims:[$claim + {pool:"default",shard:0,previousPoolUID:$ob,poolUID:$nb}],
        namespaces:[{name:$jobs,uid:$nsUID,pool:"ubuntu",previousPoolUID:$op,poolUID:$np}]
    }' >"$dir/handoff.json"
    jq --arg wrong "$CLUSTER_UID" '.namespaces[0].uid=$wrong' "$dir/handoff.json" >"$dir/stale/handoff.json"
    if lc_handoff "$dir/stale" >"$WORK/stale-handoff" 2>&1; then die 'handoff accepted a stale UID'; fi
    grep -Fq 'retained namespace' "$WORK/stale-handoff" || die 'unexpected handoff failure'
    lc_equal "$previous" "$(lc_fingerprint "$NAMESPACE" "namespace/$jobs")" 'namespace after refused handoff'
    lc_equal "$second_cache" "$(lc_caches)" 'claim after refused handoff'
    lc_handoff "$dir"
    lc_dynamic "${settings[@]}"
    lc_identity
    lc_equal "$current" "$anchor" 'new installation identity'
    lc_equal "$ns_uid" "$(lc_uid "$NAMESPACE" "namespace/$jobs")" 'reassigned namespace'
    lc_equal "$second_cache" "$(lc_caches)" 'reassigned claim'
    run=$(lc_gate reinstalled)
    lc_finish "$run" reinstalled
    wait_cleanup
    lc_dynamic "${settings[@]}" --set buildkit.storage.retention=Delete
    lc_expect buildkitpool/default Reconciled True
    lc_uninstall
    until_ok 90 lc_absent "$NAMESPACE" pvc/buildkit-default-0
}

lc_finish_second() {
    local NAMESPACE=krunner-second SMOKE_REPO=actions-source anchor jobs release_hash
    lc_identity
    lc_equal "$second_anchor" "$anchor" 'independent installation identity'
    lc_equal "$second_tls" "$(lc_fingerprint "$jobs" secret/buildkit-client)" 'independent client identity'
    lc_equal "$second_cache" "$(lc_caches)" 'independent caches'
    lc_unchanged 1 "$second_live"
    lc_finish "$second_run" isolated
    wait_cleanup
    lc_dynamic_reinstall
}

lc_isolation() {
    local second_anchor second_run second_live second_cache second_tls tenant_uid
    tenant_uid=$(lc_uid "$NAMESPACE" namespace/tenant-jobs)
    lc_k "$jobs" create secret generic external-pull --from-literal=sentinel=preserve
    lc_start_second
    lc_blocked_uninstall
    lc_uninstall tenant-jobs
    lc_equal "$tenant_uid" "$(lc_uid "$NAMESPACE" namespace/tenant-jobs)" 'external grant namespace'
    lc_equal "$retained" "$(lc_caches)" 'retained restricted cache'
    lc_equal "$foreign_signature" "$(lc_foreign)" 'foreign inventory after uninstall'
    lc_finish_second
    lc_equal "$foreign_signature" "$(lc_foreign)" 'foreign inventory after dynamic handoff'
    api DELETE "/api/v1/repos/krunnerci/$SMOKE_REPO/actions/runners/$foreign_id" '' 204 >/dev/null
}
