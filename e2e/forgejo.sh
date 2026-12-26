#!/usr/bin/env bash
# Sourced by the k3d harness and by the migration smoke callback.
source "${BASH_SOURCE[0]%/*}/fixtures/server.sh"
source "${BASH_SOURCE[0]%/*}/fixtures/seed.sh"
source "${BASH_SOURCE[0]%/*}/fixtures/inventory.sh"

_fixture_curl() {
  curl -q --silent --show-error --proto '=https' --noproxy '*' --cacert "$CA_FILE" \
    --connect-to "$FORGEJO_HOST:443:127.0.0.1:$FORGEJO_PORT" \
    --connect-timeout 5 --max-time 20 --max-filesize 33554432 "$@"
}

# Keep the bearer and JSON (which can include an Actions secret) off argv. Never
# return a redirect or server error body, including in the migration subprocess.
api() {
  local method=$1 path=$2 body=${3:-} expected=${4:-} output status
  local -a payload=()
  [[ $path == /api/* && $method =~ ^(GET|POST|PATCH|PUT|DELETE)$ ]] || return 2
  [[ -s $ADMIN_TOKEN_FILE ]] || return 2
  output=$(mktemp "$WORK/response.XXXXXXXX") || return 2
  if [[ -n $body ]]; then
    payload=(-H 'Content-Type: application/json' --data-binary @-)
  fi
  status=$(_fixture_curl -X "$method" -o "$output" -w '%{http_code}' \
    -H @<(printf 'Authorization: token %s\n' "$(<"$ADMIN_TOKEN_FILE")") \
    "${payload[@]}" "$FORGEJO_URL$path" <<<"$body") || status=transport
  if [[ $status != 2?? || $status == 206 || ( -n $expected && $status != "$expected" ) ]]; then
    printf 'Forgejo %s failed: %s\n' "$method" "$status" >&2
    rm -f "$output"
    return 1
  fi
  cat "$output" || return 1
  rm "$output"
}

dispatch() {
  local file=$1 inputs=${2:-} body repo=${SMOKE_REPO:-smoke}
  [[ $file =~ ^[a-zA-Z0-9_-]{1,100}\.ya?ml$ ]] || return 2
  if [[ -z $inputs ]]; then inputs='{}'; fi
  body=$(jq -ce 'select(type=="object" and all(.[];type=="string")) |
    {ref:"main", inputs:., return_run_info:true}' <<<"$inputs") || return 2
  api POST "/api/v1/repos/krunnerci/$repo/actions/workflows/$file/dispatches" "$body" 201 |
    jq -er '.id | select(type=="number" and .>0 and floor==.)'
}

wait_run() {
  local id=$1 expected=${2:-success} timeout=${3:-300} status end repo=${SMOKE_REPO:-smoke}
  [[ $id =~ ^[1-9][0-9]*$ && $timeout =~ ^[1-9][0-9]{0,4}$ ]] || return 2
  end=$((SECONDS + timeout))
  while (( SECONDS < end )); do
    status=$(api GET "/api/v1/repos/krunnerci/$repo/actions/runs/$id" '' 200 |
      jq -er --argjson id "$id" 'select(.id==$id) | .status') || return 1
    case $status in
      "$expected") return 0 ;;
      waiting|running|blocked|unknown) sleep 1 ;;
      failure|success|cancelled|skipped)
        printf 'Run %s: expected %s, got %s\n' "$id" "$expected" "$status" >&2
        return 1 ;;
      *) printf 'Unexpected Forgejo state for run %s\n' "$id" >&2; return 1 ;;
    esac
  done
  printf 'Timed out waiting for run %s\n' "$id" >&2
  return 1
}

_scope_roundtrip() {
  local ADMIN_TOKEN_FILE=$1 endpoint="/api/v1/$2/actions/runners" id body name
  name="scope-$(openssl rand -hex 12)"
  body=$(jq -cn --arg name "$name" '{name:$name,description:$name,ephemeral:true}')
  api GET "$endpoint/jobs" '' 200 | jq -e '.==null or type=="array"' >/dev/null
  id=$(api POST "$endpoint" "$body" 201 | jq -er '
    select((.uuid|length)>0 and (.token|length)>0) | .id | select(type=="number" and .>0 and floor==.)')
  local found=false
  if _fixture_runners "$endpoint" | jq -e --argjson id "$id" --arg name "$name" '
      any(.[]; .id==$id and .name==$name and .description==$name and .ephemeral)' >/dev/null; then
    found=true
  fi
  api DELETE "$endpoint/$id" '' 204 >/dev/null
  [[ $found == true ]] || die 'registered fixture runner missing from inventory'
  _fixture_runners "$endpoint" | jq -e --argjson id "$id" 'all(.[]; .id!=$id)' >/dev/null
  printf 'Forgejo %s: %s queue, registration, inventory, removal verified\n' "$FORGEJO_VERSION" "$2"
}

check_scopes() {
  _scope_roundtrip "$CTRL_TOKEN_FILE" repos/krunnerci/smoke
  _create_fixture_user krunneruser
  _fixture_pat krunneruser probe write:user >"$WORK/user-token"
  _scope_roundtrip "$WORK/user-token" user

  _create_fixture_user krunnerowner
  _fixture_pat krunnerowner probe write:organization >"$WORK/org-token"
  ADMIN_TOKEN_FILE="$WORK/org-token" api POST /api/v1/orgs '{"username":"krunnerorg"}' 201 >/dev/null
  _scope_roundtrip "$WORK/org-token" orgs/krunnerorg

  _create_fixture_user krunnersite --admin
  _fixture_pat krunnersite probe write:admin >"$WORK/site-token"
  _scope_roundtrip "$WORK/site-token" admin
}
