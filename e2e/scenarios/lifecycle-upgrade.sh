lc_bad_storage() {
    local name=$1 class=$2
    jq -n --arg hash "$release_hash" --arg pool "$name" --arg sc "$class" '{
        apiVersion:"krunner.forgejo.org/v1alpha1", kind:"BuildKitPool",
        metadata:{name:$pool, labels:{"krunner.forgejo.org/release":$hash}},
        spec:{shards:1, slotsPerShard:1, storageSize:"1Gi", storageClassName:$sc, cacheRetention:"Delete"}
    }' | lc_k "$NAMESPACE" create -f -
    lc_expect "buildkitpool/$name" StorageProvisioningFailed
    lc_k "$NAMESPACE" delete "buildkitpool/$name" --timeout=150s
}

lc_unscheduled() {
    lc_k "$NAMESPACE" get pods -l krunner.forgejo.org/buildkit-pool=default -o json |
        jq -e 'any(.items[]; .status.phase=="Pending" and
            any(.status.conditions[]?; .type=="PodScheduled" and .reason=="Unschedulable"))' >/dev/null
}

lc_builders() {
    lc_restricted --set "buildkit.enabled=true,buildkit.storage.size=2Gi,buildkit.shards=$1,runner.maxConcurrent=2" \
        --set-string "images.job=$2"
}

lc_builder_failures() {
    local run pvc
    lc_seed_foreign
    lc_bad_storage intruder ''
    lc_bad_storage missing no-such-storage-class
    lc_absent "$NAMESPACE" pvc/buildkit-missing-0
    lc_equal "$foreign_signature" "$(lc_foreign)" 'foreign inventory after builder retirement'

    lc_patch runnerpool/ubuntu '{"buildkitPool":"absent"}'
    lc_expect runnerpool/ubuntu BuilderUnavailable
    lc_patch runnerpool/ubuntu '{"buildkitPool":null}'
    lc_expect runnerpool/ubuntu Reconciled True
    lc_builders 1 "$JOB_REF"
    lc_expect buildkitpool/default Reconciled True
    pvc=$(lc_uid "$NAMESPACE" pvc/buildkit-default-0)
    lc_patch buildkitpool/default '{"storageClassName":"other"}'
    lc_expect buildkitpool/default StorageUpdateFailed
    lc_patch buildkitpool/default '{"storageClassName":""}'
    lc_expect buildkitpool/default Reconciled True

    lc_patch buildkitpool/default '{"nodeSelector":{"krunner-test":"unavailable"}}'
    until_ok 120 lc_unscheduled
    lc_expect buildkitpool/default Provisioning
    lc_expect runnerpool/ubuntu BuilderUnavailable
    run=$(dispatch gate.yml '{"key":"worker"}')
    until_ok 90 lc_counts 0 1 true
    lc_unassigned
    lc_patch buildkitpool/default '{"nodeSelector":{"krunner-test":null}}'
    wait_gate "$run" worker
    lc_equal "$pvc" "$(lc_uid "$NAMESPACE" pvc/buildkit-default-0)" 'cache after worker recovery'
    lc_finish "$run" worker
    wait_cleanup
}

lc_caches() {
    lc_k "$NAMESPACE" get pvc -l "krunner.forgejo.org/installation=$anchor" -o json |
        jq -cer '[.items[] | select(.metadata.deletionTimestamp==null and .status.phase=="Bound") |
            {name:.metadata.name,uid:.metadata.uid,volume:.spec.volumeName}] | sort_by(.name) | select(length>0)'
}

lc_workers() {
    lc_k "$NAMESPACE" get pods -l krunner.forgejo.org/role=buildkit -o json |
        jq -cer '[.items[] | select(.metadata.deletionTimestamp==null and .status.phase=="Running") |
            {shard:.metadata.labels["krunner.forgejo.org/shard"], uid:.metadata.uid}] |
            sort_by(.shard) | select(map(.shard)==["0","1"])'
}

lc_restart() {
    local before after
    before=$(lc_controller True)
    lc_k "$NAMESPACE" rollout restart "deployment/$RELEASE-controller"
    lc_k "$NAMESPACE" rollout status "deployment/$RELEASE-controller" --timeout=180s
    after=$(until_ok 90 lc_controller True)
    [[ $after != "$before" ]] || die 'controller was not restarted'
    until_ok 90 lc_counts 1 0 true
    lc_unchanged 1 "$1"
}

lc_drift() {
    local both=$1
    lc_patch runnerpool/ubuntu '{"maxConcurrent":1}'
    lc_expect runnerpool/ubuntu Reconciled True
    until_ok 60 lc_counts 2 0 true
    lc_k "$NAMESPACE" get runnerpool/ubuntu -o json | jq -e '.status.availableSlots==0' >/dev/null
    lc_patch runnerpool/tenant '{"label":"ubuntu-latest"}'
    lc_expect runnerpool/ubuntu DuplicateLabel
    lc_expect runnerpool/tenant DuplicateLabel
    lc_unchanged 2 "$both"

    # Admission and reconciliation are separate boundaries. An invalid external
    # edit must fail at admission, without replacing the live pool.
    if lc_patch runnerpool/tenant '{"maxConcurrent":0}' 2>"$WORK/invalid-spec"; then
        die 'invalid external concurrency was accepted'
    fi
    grep -Fq 'spec.maxConcurrent' "$WORK/invalid-spec" || die 'unexpected external CR rejection'
    lc_patch runnerpool/tenant '{"label":"tenant"}'
    lc_patch runnerpool/ubuntu '{"label":"alternate"}'
    lc_expect runnerpool/ubuntu Reconciled True
    lc_unchanged 2 "$both"
    lc_patch runnerpool/ubuntu '{"label":"ubuntu-latest","maxConcurrent":2}'
    lc_expect runnerpool/ubuntu Reconciled True
}

lc_terminating() {
    lc_k "$NAMESPACE" get runnerpool/ubuntu -o json |
        jq -e '.metadata | .deletionTimestamp!=null and (.finalizers|index("krunner.forgejo.org/cleanup")!=null)' >/dev/null
}

lc_release_draining() {
    until_ok 180 lc_terminating
    until_ok 60 lc_counts 1 1 true
    lc_unchanged 1 "$1"
    lc_uid "$jobs" "configmap/$RELEASE-grant" >/dev/null
    lc_uid "$jobs" secret/buildkit-client >/dev/null
    lc_uid "$NAMESPACE" service/buildkit-default-0 >/dev/null
    release_gate "$2"
}

lc_remove_busy() {
    local monitor status=0
    # The upgrade cannot return before the gate opens. Join the bounded
    # observer even on Helm failure; neither path strips finalizers.
    lc_release_draining "$1" "$2" &
    monitor=$!
    lc_restricted --set runner.enabled=false || status=$?
    wait "$monitor" || die 'pool removal did not preserve the live assignment and grant'
    ((status == 0)) || die 'draining Helm upgrade failed'
    wait_run "$3"
    lc_absent "$NAMESPACE" runnerpool/ubuntu
    lc_absent "$NAMESPACE" buildkitpool/default
    lc_absent "$jobs" secret/buildkit-client
    lc_absent "$jobs" "configmap/$RELEASE-grant"
    lc_absent "$NAMESPACE" service/buildkit-default-0
    lc_equal "$retained" "$(lc_caches)" 'retained caches after pool removal'
}

lc_shrink() {
    local both=$1 workers=$2 first=$3 second=$4 queued draining=before remaining=after
    local drain_run=$first keep_run=$second survivor
    if jq -e --arg image "$JOB_REF" '.[0].image==$image' <<<"$both" >/dev/null; then
        draining=after remaining=before drain_run=$second keep_run=$first
    fi
    survivor=$(jq -c '.[0:1]' <<<"$both")
    lc_builders 1 "$second_image"
    lc_expect buildkitpool/default Draining
    lc_equal "$workers" "$(lc_workers)" 'busy workers during scale-down'
    lc_unchanged 2 "$both"
    queued=$(dispatch gate.yml '{"key":"queued"}')
    until_ok 90 lc_counts 2 1 true

    lc_finish "$drain_run" "$draining"
    lc_expect buildkitpool/default Reconciled True
    until_ok 120 lc_absent "$NAMESPACE" deployment/buildkit-default-1
    lc_absent "$NAMESPACE" service/buildkit-default-1
    lc_absent "$NAMESPACE" secret/buildkit-default-1-server
    until_ok 90 lc_counts 1 1 true
    lc_unchanged 1 "$survivor"
    lc_remove_busy "$survivor" "$remaining" "$keep_run"

    lc_builders 2 "$second_image"
    wait_gate "$queued" queued
    lc_equal "$retained" "$(lc_caches)" 'cache reuse after re-enable'
    lc_finish "$queued" queued
    wait_cleanup
}

lc_upgrade_and_drain() {
    local workers revision first second original both
    lc_builders 2 "$JOB_REF"
    lc_expect buildkitpool/default Reconciled True
    workers=$(lc_workers)
    retained=$(lc_caches)
    printf 'lifecycle: workers=%s claims=%s\n' "$workers" "$retained"
    revision=$(lc_helm status "$RELEASE" -o json | jq -er .version)
    first=$(lc_gate before)
    original=$(lc_attempts 1)
    jq -e --arg image "$JOB_REF" '.[0].image==$image' <<<"$original" >/dev/null
    lc_restart "$original"
    lc_builders 2 "$second_image"
    lc_equal "$workers" "$(lc_workers)" 'workers after image upgrade'
    lc_equal "$retained" "$(lc_caches)" 'claims after image upgrade'
    lc_unchanged 1 "$original"

    second=$(lc_gate after)
    both=$(lc_attempts 2)
    jq -e --argjson old "$original" --arg image "$second_image" '
        any(.[]; .==$old[0]) and any(.[]; .image==$image) and map(.builder)==["default-0","default-1"]
    ' <<<"$both" >/dev/null
    lc_drift "$both"
    lc_helm rollback "$RELEASE" "$revision" --wait --timeout 12m
    lc_expect runnerpool/ubuntu Reconciled True
    lc_k "$NAMESPACE" get runnerpool/ubuntu -o json | jq -e --arg image "$JOB_REF" '.spec.image==$image' >/dev/null
    lc_unchanged 2 "$both"
    lc_shrink "$both" "$workers" "$first" "$second"
}
