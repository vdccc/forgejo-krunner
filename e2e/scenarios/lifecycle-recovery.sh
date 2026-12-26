lc_controller() {
    lc_k "$NAMESPACE" get pods -l app.kubernetes.io/component=controller -o json |
        jq -er --arg ready "$1" 'if (.items|length)==1 and (.items[0] |
            .metadata.deletionTimestamp==null and
            any(.status.conditions[]?; .type=="Ready" and .status==$ready))
            then .items[0] | [.metadata.uid, .status.containerStatuses[0].restartCount] | @tsv else false end'
}

lc_token() {
    jq -en --rawfile token "$1" '($token | rtrimstr("\n")) as $v | select(($v|length)>0) |
        {data:{token:($v|@base64)}}' |
        lc_k "$NAMESPACE" patch secret/forgejo-token --type=merge --patch-file /dev/stdin >/dev/null 2>&1 ||
        die 'lifecycle: failed to rotate fixture token'
}

lc_test_denied() {
    create_pat lifecycle-read read:repository >"$WORK/read-only"
    lc_token "$WORK/read-only"
    if lc_helm test "$RELEASE" --timeout 2m >"$WORK/negative-test" 2>&1; then
        die 'read-only repository token unexpectedly registered a runner'
    fi
    lc_k "$NAMESPACE" logs "pod/$RELEASE-test" | grep -F 'check Forgejo ephemeral registration' >/dev/null ||
        die 'Helm test failed outside the registration check'
    lc_unassigned
    lc_token "$CTRL_TOKEN_FILE"
    lc_helm test "$RELEASE" --timeout 2m
    wait_cleanup
}

lc_rotation() {
    local held queued live controller token_uid
    controller=$(until_ok 90 lc_controller True)
    token_uid=$(lc_uid "$NAMESPACE" secret/forgejo-token)
    held=$(lc_gate auth)
    live=$(lc_attempts 1)
    queued=$(dispatch smoke.yml)
    until_ok 60 lc_counts 1 1 true
    revoke_pat controller
    lc_expect runnerpool/ubuntu ForgejoAuthenticationFailed
    until_ok 90 lc_counts 1 1 false
    lc_equal "$controller" "$(until_ok 90 lc_controller False)" 'controller after revocation'
    lc_unchanged 1 "$live"

    create_pat lifecycle-rotated write:repository >"$WORK/rotated"
    if cmp -s "$CTRL_TOKEN_FILE" "$WORK/rotated"; then die 'fixture token did not rotate'; fi
    lc_token "$WORK/rotated"
    CTRL_TOKEN_FILE="$WORK/rotated"
    lc_expect runnerpool/ubuntu Reconciled True
    lc_equal "$controller" "$(until_ok 90 lc_controller True)" 'controller after rotation'
    lc_equal "$token_uid" "$(lc_uid "$NAMESPACE" secret/forgejo-token)" 'rotated Secret UID'
    lc_unchanged 1 "$live"
    lc_finish "$held" auth
    wait_run "$queued"
    wait_cleanup
    lc_test_denied
}

lc_outage() {
    local controller run
    controller=$(until_ok 60 lc_controller True)
    until_ok 60 lc_counts 0 0 true
    # Cut the Service endpoints only. Fixture administration stays on the
    # authenticated Pod port-forward; no DNS override or TLS bypass is needed.
    lc_k fixture patch service/forgejo --type=merge -p '{"spec":{"selector":{"outage":"yes"}}}'
    lc_expect runnerpool/ubuntu ForgejoUnavailable Unknown
    until_ok 90 lc_counts 0 0 false
    lc_equal "$controller" "$(until_ok 90 lc_controller False)" 'controller during outage'
    run=$(dispatch smoke.yml)
    lc_k "$NAMESPACE" get runnerpool/ubuntu -o json | jq -e '.status.availableSlots==0' >/dev/null
    lc_unassigned
    lc_k fixture patch service/forgejo --type=merge -p '{"spec":{"selector":{"outage":null}}}'
    lc_expect runnerpool/ubuntu Reconciled True
    lc_equal "$controller" "$(until_ok 90 lc_controller True)" 'controller after outage'
    wait_run "$run"
    wait_cleanup
}

lc_register() {
    local digest body
    digest=$(openssl rand -hex 12)
    body=$(jq -nc --arg d "$digest" --arg install "$1" --arg uid "$CLUSTER_UID" '{
        name:("krunner-e-"+$d), ephemeral:true,
        description:(["forgejo-krunner",$install,$uid,$d]|join(":"))}')
    api POST "/api/v1/repos/krunnerci/$SMOKE_REPO/actions/runners" "$body" |
        jq -er '.id | select(type=="number" and .>0)'
}

lc_orphan_gone() {
    lc_remote | jq -e --argjson orphan "$1" --argjson foreign "$foreign_id" '
        all(.[]; .id != $orphan) and any(.[]; .id == $foreign and .ephemeral)' >/dev/null
}

lc_provider_recovery() {
    local orphan
    lc_rotation
    lc_outage
    foreign_id=$(lc_register "$CLUSTER_UID")
    orphan=$(lc_register "$anchor")
    lc_remote | jq -e --argjson id "$orphan" --arg p "forgejo-krunner:$anchor:" '
        any(.[]; .id==$id and .ephemeral and (.description|startswith($p)))' >/dev/null
    until_ok 90 lc_orphan_gone "$orphan"
    wait_cleanup
}

lc_pull_warning() {
    lc_k "$NAMESPACE" get events --field-selector "involvedObject.uid=$1" -o json |
        jq -e 'any(.items[]; .reason=="FailedToRetrieveImagePullSecret" and
            (.message|contains("lifecycle-pull")))' >/dev/null
}

lc_pull_recovery() {
    local blocked name run live
    # A missing pull Secret alone does not block public or cached layers. Ask
    # for an unpublished reference in this cluster's registry as well.
    lc_restricted --set 'imagePullSecrets[0].name=lifecycle-pull' \
        --set-string "images.runner=$REGISTRY/$CLUSTER/unpublished@sha256:$(openssl rand -hex 32)"
    run=$(dispatch gate.yml '{"key":"recovered"}')
    lc_expect runnerpool/ubuntu ImagePullBlocked False RunnerReady
    blocked=$(lc_k "$NAMESPACE" get pods -l krunner.forgejo.org/role=runner -o json |
        jq -ce 'select(.items|length==1) | .items[0].metadata | {uid,name,registration:
            .annotations["krunner.forgejo.org/registration-id"]} | select(.registration!=null)')
    until_ok 90 lc_pull_warning "$(jq -r .uid <<<"$blocked")"
    name=$(jq -er .name <<<"$blocked")
    lc_restricted
    lc_equal "$(jq -er .uid <<<"$blocked")" "$(lc_uid "$NAMESPACE" "pod/$name")" 'blocked runner'
    lc_k "$NAMESPACE" delete pod "$name" --timeout=90s
    wait_gate "$run" recovered
    live=$(lc_attempts 1)
    jq -e --argjson old "$blocked" '.[0].runner!=$old.uid' <<<"$live" >/dev/null
    lc_remote | jq -e --argjson old "$blocked" 'all(.[]; (.id|tostring)!=$old.registration)' >/dev/null
    lc_expect runnerpool/ubuntu Reconciled True RunnerReady
    lc_finish "$run" recovered
    wait_cleanup
}
