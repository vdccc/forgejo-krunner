#!/usr/bin/env bash
# Sourced by the suites. Generic package files are create-only: a reused key fails.

package_request() {
    local path=$1 output=$2
    shift 2
    local auth
    auth=$(printf 'krunnerci:%s' "$(<"$PACKAGE_TOKEN_FILE")" | openssl base64 -A) || return 2
    _fixture_curl -H @<(printf 'Authorization: Basic %s\n' "$auth") -w '%{http_code}' \
        --output "$output" "$@" "$FORGEJO_URL$path"
}

get_evidence() {
    local code
    code=$(package_request "$1" "$2" "${@:3}")
    [[ $code == 200 ]] || die "Fixture evidence $1 returned HTTP $code"
}

gate_ready() {
    local id=$1 key=$2 repo=$3 status code marker="$WORK/gate-$2.json"
    status=$(api GET "/api/v1/repos/$repo/actions/runs/$id" |
        jq -er --argjson id "$id" 'select(.id == $id) | .status') || return 2
    case $status in
        waiting|blocked) return 1 ;;
        running) ;;
        *) die "Run $id ended before gate $key" ;;
    esac

    code=$(package_request "/api/packages/krunnerci/generic/krunner-gates/1/$key.running" "$marker") || return 2
    [[ $code != 404 ]] || return 1
    [[ $code == 200 ]] || die "Gate $key returned HTTP $code"
    jq -e --arg id "$id" --arg repo "$repo" --arg key "$key" '
        .id == $id and .repo == $repo and .key == $key and (.pod | startswith("ci-"))
    ' "$marker" >/dev/null || die "Gate $key did not come from run $id"
}

wait_gate() {
    local repo=${3:-${SMOKE_REPO:-krunnerci/smoke}}
    [[ $repo == */* ]] || repo=krunnerci/$repo
    [[ $1 =~ ^[1-9][0-9]*$ && $2 =~ ^[a-z0-9-]+$ ]] || die 'Invalid gate run or key'
    until_ok 300 gate_ready "$1" "$2" "$repo"
}

release_gate() {
    local code
    [[ $1 =~ ^[a-z0-9-]+$ ]] || die 'Invalid gate key'
    code=$(package_request "/api/packages/krunnerci/generic/krunner-gates/1/$1.release" \
        /dev/null --request PUT -H 'Content-Type: application/octet-stream' --data-binary "$1")
    [[ $code == 201 ]] || die "Could not release gate $1: HTTP $code"
}

# All runs inspected here have one executed job and one attempt. Forgejo 15
# exposes plaintext logs via the public web route, indexed within the repo.
check_job_log() {
    local id=$1 actions=/api/v1/repos/krunnerci/smoke/actions log="$WORK/run-$1.log"
    local index code job
    if [[ $FORGEJO_VERSION == 15.* ]]; then
        index=$(api GET "$actions/runs/$id" | jq -er --argjson id "$id" '
            select(.id == $id) | .index_in_repo | select(. > 0)')
        code=$(_fixture_curl -w '%{http_code}' -o "$log" \
            "$FORGEJO_URL/krunnerci/smoke/actions/runs/$index/jobs/0/attempt/1/logs")
        [[ $code == 200 ]] || die "Run $id log returned HTTP $code"
    else
        job=$(api GET "$actions/runs/$id/jobs" | jq -er --argjson id "$id" '
            select(length == 1) | .[0] | select(.run_id == $id and .attempt == 1) | .id')
        api GET "$actions/jobs/$job/logs" >"$log"
    fi
    grep -Fq "krunner proof: $id" "$log" || die "Missing workflow evidence in run $id log"
    node - "$log" "$PACKAGE_TOKEN_FILE" "$CTRL_TOKEN_FILE" "$ADMIN_TOKEN_FILE" "$WORK/owner-password" <<'JS'
const fs = require('node:fs');
const read = file => fs.readFileSync(file, 'utf8').trim();
const log = read(process.argv[2]);
const leaked = value => log.includes(value) || log.includes(Buffer.from(value).toString('base64'));
for (const token of process.argv.slice(3).map(read)) {
    if (!token || leaked(token) || leaked(`krunnerci:${token}`) || leaked(`x-access-token:${token}`)) {
        throw new Error('Fixture credential in workflow log or empty credential file');
    }
}
if (/\b(?:Basic|Bearer)\s+[A-Za-z0-9._+/=-]{20,}|\beyJ[\w-]+\.eyJ[\w-]+\.[\w-]+/i.test(log)) {
    throw new Error('Authorization material in workflow log');
}
JS
}
