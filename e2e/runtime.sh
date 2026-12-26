#!/usr/bin/env bash
source "$ROOT/e2e/gates.sh"

runtime_get() {
    kubectl -n "$1" --request-timeout=10s get "${@:2}" -o json
}

runtime_success() {
    wait_run "$1"
    check_job_log "$1"
    wait_cleanup
}

verify_manifest() {
    local tag=$1 expected=$2 out="$WORK/$1.manifest" sum
    local accept='application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json'
    get_evidence "/v2/krunnerci/proof/manifests/$tag" "$out" -H "Accept: $accept"
    sum=$(sha256sum "$out")
    [[ sha256:${sum%% *} == "$expected" ]] || die "Registry manifest $tag differs from the action's digest"
}

verify_build() {
    local id=$1 layer sum member
    digest=$(sed -nE 's/.*krunner image: (sha256:[a-f0-9]{64})[[:space:]]*$/\1/p' "$WORK/run-$id.log")
    [[ $digest =~ ^sha256:[a-f0-9]{64}$ ]] || die 'Missing or ambiguous pushed digest'
    verify_manifest candidate "$digest"
    layer=$(jq -er 'select(.schemaVersion == 2 and (.layers|length) == 1) |
        .layers[0].digest | select(test("^sha256:[0-9a-f]{64}$"))' "$WORK/candidate.manifest")
    get_evidence "/v2/krunnerci/proof/blobs/$layer" "$WORK/layer.tgz"
    sum=$(sha256sum "$WORK/layer.tgz")
    [[ sha256:${sum%% *} == "$layer" ]] || die 'Registry layer bytes differ from the manifest'
    member=$(tar -tzf "$WORK/layer.tgz" | grep -Ex '(\./)?marker')
    tar -xOzf "$WORK/layer.tgz" "$member" | cmp -s - <(printf 'run=%s\n' "$id") ||
        die 'Registry layer does not contain the source marker'
    printf 'runtime: run %s built %s\n' "$id" "$digest"
}

verify_promotion() {
    local id=$1 chart="$WORK/proof-1.0.0.tgz" sum
    verify_manifest verified "$digest"
    get_evidence /api/packages/krunnerci/helm/proof-1.0.0.tgz "$chart"
    sum=$(sha256sum "$chart")
    grep -Fq "krunner chart: ${sum%% *}" "$WORK/run-$id.log" || die 'Uploaded chart digest mismatch'
    helm show values "$chart" | grep -Fxq "publishedBy: \"$id\"" || die 'Chart belongs to another run'
}

both_shards_ready() {
    runtime_get "$NAMESPACE" buildkitpool/default | jq -e '
        .metadata.generation == .status.observedGeneration and .status.readyShards == 2 and
        .status.availableSlots == 2 and .spec.slotsPerShard == 1
    ' >/dev/null
}

assert_pool_boundary() {
    local verb=$1 target=$2 expected=$3 result rc=0
    local -a resource=(pods)
    if [[ $verb == pods/exec ]]; then resource+=(--subresource=exec); fi
    result=$(kubectl -n "$target" --request-timeout=10s auth can-i create "${resource[@]}" \
        --as="system:serviceaccount:$NAMESPACE:krunner-runner-ubuntu") || rc=$?
    [[ $result == "$expected" && ( $rc == 0 && $result == yes || $rc == 1 && $result == no ) ]] ||
        die "Unexpected authorization to create $verb in $target"
}

# Associate each per-run marker with its live Pod and the exact reservation.
# The fixture checks the reverse links, registration IDs and inventory counts.
live_pair() {
    local first=$1 second=$2 result
    assert_owned_inventory 2
    result=$(runtime_get "$jobs" pods -l krunner.forgejo.org/role=job | jq -ce \
        --slurpfile a "$WORK/gate-$first.json" --slurpfile b "$WORK/gate-$second.json" --arg ns "$NAMESPACE" '
        .items as $pods | [($a[0], $b[0]) as $gate | $pods[] |
            select(.metadata.name == $gate.pod and .metadata.deletionTimestamp == null) |
            .metadata.labels as $labels | $labels["krunner.forgejo.org/builder"] as $shard |
            select($gate.builder == "tcp://buildkit-\($shard).\($ns).svc:1234") |
            select(.spec.serviceAccountName == "krunner-job" and .spec.automountServiceAccountToken == false) |
            select(any(.spec.containers[].volumeMounts[]; .mountPath == "/etc/buildkit" and .readOnly)) |
            {job: .metadata.uid, runner: $labels["krunner.forgejo.org/runner-uid"],
             reservation: $labels["krunner.forgejo.org/reservation-uid"], shard: $shard}
        ] | select((map(.shard)|sort) == ["default-0", "default-1"] and
            (map(.runner)|unique|length) == 2 and (map(.reservation)|unique|length) == 2 and
            (map(.job)|unique|length) == 2)
    ') || die 'Expected two isolated live jobs on different shards'
    printf '%s\n' "$result"
}

third_queued() {
    runtime_get "$NAMESPACE" runnerpool/ubuntu | jq -e '
        .status | .queueKnown and .activeRunners == 2 and .waitingJobs == 1 and .availableSlots == 0
    ' >/dev/null
}

run_overlap() {
    local first second third pair next
    first=$(dispatch gate.yml '{"key":"first","probe":"siblings"}')
    wait_gate "$first" first
    second=$(dispatch gate.yml '{"key":"second","probe":"siblings"}')
    wait_gate "$second" second
    pair=$(live_pair first second)
    printf 'runtime: concurrent attempts %s\n' "$pair"

    third=$(dispatch gate.yml '{"key":"third","probe":"siblings"}')
    until_ok 60 third_queued
    api GET "/api/v1/repos/krunnerci/smoke/actions/runs/$third" |
        jq -e --argjson id "$third" '.id == $id and .status == "waiting"' >/dev/null || die 'Third job not waiting'
    [[ $(live_pair first second) == "$pair" ]] || die 'Queueing a third run changed the live attempts'

    release_gate first
    wait_run "$first"
    check_job_log "$first"
    wait_gate "$third" third
    next=$(live_pair third second)
    jq -e --argjson old "$pair" '
        .[1] == $old[1] and .[0].shard == $old[0].shard and .[0].job != $old[0].job and
        .[0].runner != $old[0].runner and .[0].reservation != $old[0].reservation
    ' <<<"$next" >/dev/null || die 'Third job did not take only the released slot'
    printf 'runtime: after slot release %s\n' "$next"
    release_gate second
    release_gate third
    wait_run "$second"
    check_job_log "$second"
    runtime_success "$third"
}

unsupported_waiting() {
    api GET /api/v1/repos/krunnerci/smoke/actions/runners/jobs | jq -e '
        [.[]? | select(.status == "waiting" and .task_id == 0) | .runs_on | sort] | sort ==
        [["no-such-pool"], ["release-only", "ubuntu-latest"]]
    ' >/dev/null
}

run_label_checks() {
    local unmatched eligible drain
    unmatched=$(dispatch unmatched.yml)
    until_ok 30 unsupported_waiting
    # A later eligible attempt proves the planner processed this queue, even
    # though neither unsupported job should consume an otherwise free slot.
    eligible=$(dispatch gate.yml '{"key":"eligible"}')
    wait_gate "$eligible" eligible
    assert_owned_inventory
    unsupported_waiting || die 'Unsupported labels consumed a runner'
    release_gate eligible
    wait_run "$eligible"
    check_job_log "$eligible"
    drain=$(dispatch drain.yml)
    wait_run "$unmatched" cancelled 60
    runtime_success "$drain"
}

run_cancellation() {
    local id deadline
    id=$(dispatch gate.yml '{"key":"cancel","probe":"silent"}')
    wait_gate "$id" cancel
    assert_owned_inventory
    deadline=$((SECONDS + 60))
    api POST "/api/v1/repos/krunnerci/smoke/actions/runs/$id/cancel" '' 204 >/dev/null
    wait_run "$id" cancelled "$((deadline - SECONDS))"
    (( SECONDS < deadline )) || die 'Cancellation did not leave time for cleanup'
    wait_cleanup "$((deadline - SECONDS))"
    (( SECONDS <= deadline )) || die 'Cancellation leaked attempt resources beyond 60s'
    check_job_log "$id"
}

suite_runtime() {
    local build publish digest jobs unbound
    assert_cluster
    install_chart --set buildkit.enabled=true
    jobs=$(wait_pool)
    helm test "$RELEASE" -n "$NAMESPACE" --logs --timeout 12m
    build=$(dispatch build.yml)
    runtime_success "$build"
    verify_build "$build"

    install_chart --set buildkit.enabled=true,buildkit.shards=2,buildkit.slotsPerShard=1,runner.maxConcurrent=3 \
        --set runnerPools.publish.label=release-only,runnerPools.publish.maxConcurrent=1
    [[ $(wait_pool) == "$jobs" ]] || die 'Upgrade changed the job namespace'
    unbound=$(wait_pool publish)
    [[ $unbound != "$jobs" ]] || die 'Disjoint pools share a job namespace'
    until_ok 300 both_shards_ready
    assert_pool_boundary pods/exec "$jobs" yes
    assert_pool_boundary pods/exec "$unbound" no
    assert_pool_boundary pods "$unbound" no
    publish=$(dispatch publish.yml)
    runtime_success "$publish"
    verify_promotion "$publish"
    run_overlap
    run_label_checks
    if [[ $FORGEJO_VERSION == 17.* ]]; then run_cancellation; fi
}
