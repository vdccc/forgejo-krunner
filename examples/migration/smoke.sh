#!/usr/bin/env bash
# --smoke executable for the included migration-smoke.yml. Use a separate
# repository dispatch token, not the controller's mounted credential.
set -euo pipefail
file=${1:?inventory directory}/inventory.json
repo=${SMOKE_REPOSITORY:?owner/repository}
label=${SMOKE_LABEL:-ubuntu-latest}
ref=${SMOKE_REF:-main}
[[ $repo =~ ^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$ && ! $repo =~ (^|/)\.\.?(/|$) ]]
base=$(jq -er '.previous.forgejoURL' "$file")
api=${base%/}/api/v1/repos/$repo/actions
token=$(<"${SMOKE_TOKEN_FILE:?repository token file}")
[[ -n $token && ! $token =~ [[:space:]] ]]
args=(--disable --silent --fail --max-time 15 --header @-)
if [[ -n ${SMOKE_CA_FILE:-} ]]; then args+=(--cacert "$SMOKE_CA_FILE"); fi
request() {
    printf 'Authorization: token %s\n' "$token" | curl "${args[@]}" "$@"
}

# A successful run with expect_cache=true must pass the workflow's cache
# assertion. A detached builder cannot be tested through an unbound runner.
cache=$(jq -r --arg label "$label" '
    [.runners[] | select(.label == $label)] |
    if length != 1 then error("choose an inventoried SMOKE_LABEL") else (.[0].buildkitPool // "") != "" end' "$file")
payload=$(jq -cn --arg ref "$ref" --arg label "$label" --arg cache "$cache" \
    '{ref:$ref, inputs:{label:$label,expect_cache:$cache},return_run_info:true}')
response=$(request -H 'Content-Type: application/json' --data "$payload" --write-out '\n%{http_code}' \
    "$api/workflows/migration-smoke.yml/dispatches")
[[ ${response##*$'\n'} == 201 ]]
run=$(jq -er '.id | select(type == "number" and . > 0 and . == floor)' <<<"${response%$'\n'*}")
while ((SECONDS < 600)); do
    status=$(request "$api/runs/$run" | jq -er --argjson id "$run" 'select(.id == $id) | .status')
    case $status in
        success) jq -cn --argjson run "$run" --argjson hit "$cache" '{runID:$run,success:true,cacheHit:$hit}'; exit 0 ;;
        waiting|running|pending|queued) sleep 2 ;;
        *) exit 1 ;;
    esac
done
exit 1
