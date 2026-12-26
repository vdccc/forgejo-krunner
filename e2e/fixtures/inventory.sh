# The isolated repositories hold a handful of runners. Fail rather than prove
# absence from a truncated inventory, even if a server caps the requested limit.
_fixture_runners() {
  local url="$1?visible=false&limit=50"
  api GET "$url&page=2" '' 200 | jq -e '.==null or .==[]' >/dev/null || return 2
  api GET "$url&page=1" '' 200 | jq -ce '
    if .==null then [] else . end | select(type=="array" and length<50) |
    select(all(.[]; (.id|type)=="number" and .id>0 and (.description|type)=="string"))'
}

_installation_uid() {
  local uid
  uid=$(kubectl -n "$NAMESPACE" --request-timeout=10s get configmap "$RELEASE-identity" \
    -o jsonpath='{.metadata.uid}') || return 2
  [[ $uid =~ ^[0-9a-f-]{36}$ ]] || return 2
  printf '%s\n' "$uid"
}

_owned_registrations() {
  local repo=${SMOKE_REPO:-smoke}
  _fixture_runners "/api/v1/repos/krunnerci/$repo/actions/runners" |
    jq -ce --arg prefix "forgejo-krunner:$1:" 'map(select(.description|startswith($prefix)))'
}

_attempts_gone() {
  local selector="$2,krunner.forgejo.org/role" local_objects jobs remote
  local_objects=$(kubectl --request-timeout=10s -n "$NAMESPACE" get pods,secrets \
    -l "$selector=runner" -o name) || return 2
  jobs=$(kubectl --request-timeout=10s get pods -A -l "$selector=job" -o name) || return 2
  [[ -z $local_objects && -z $jobs ]] || return 1
  remote=$(_owned_registrations "$1") || return 2
  [[ $remote == '[]' ]]
}

wait_cleanup() {
  local uid selector anchor
  assert_cluster
  if [[ ${2:-} == legacy ]]; then
    [[ $SUITE == migration ]] || return 2
    anchor=$(kubectl --request-timeout=10s -n "$NAMESPACE" get configmap "$RELEASE-identity" \
      --ignore-not-found -o name) || return 2
    [[ -z $anchor ]] || return 2
    kubectl --request-timeout=10s -n "$NAMESPACE" get deployment controller >/dev/null || return 2
    uid=$NAMESPACE
    selector='app.kubernetes.io/managed-by=forgejo-krunner,!krunner.forgejo.org/installation'
  else
    [[ -z ${2:-} ]] || return 2
    uid=$(_installation_uid) || return 2
    selector="krunner.forgejo.org/installation=$uid"
  fi
  until_ok "${1:-60}" _attempts_gone "$uid" "$selector"
}

# Run while the workflow's release gate is closed. Only metadata and safe
# projected fields reach the join; no Secret payloads or command arguments.
assert_owned_inventory() {
  local uid selector expected=${1:-1}
  assert_cluster
  uid=$(_installation_uid) || return 2
  selector="krunner.forgejo.org/installation=$uid,krunner.forgejo.org/role"
  {
    timeout 15 kubectl -n "$NAMESPACE" get runnerpools -o json | jq '[.items[] |
      {name:.metadata.name,uid:.metadata.uid,namespace:.status.jobNamespace}]' || return 2
    timeout 15 kubectl -n "$NAMESPACE" get pods,secrets -l "$selector=runner" -o json | jq '[.items[] |
      {kind, name:.metadata.name,uid:.metadata.uid,labels:.metadata.labels,
       phase:.status.phase,annotations:(.metadata.annotations | with_entries(select(.key|test(
         "/(registration-id|runner-uuid|reservation-uid)$"))))}]' || return 2
    timeout 15 kubectl get pods -A -l "$selector=job" -o json | jq '[.items[] |
      {uid:.metadata.uid,namespace:.metadata.namespace,labels:.metadata.labels,
       phase:.status.phase,automount:.spec.automountServiceAccountToken,account:.spec.serviceAccountName}]' || return 2
    _owned_registrations "$uid" || return 2
  } | jq -se --arg uid "$uid" --argjson count "$expected" -f "$ROOT/e2e/fixtures/inventory.jq" >/dev/null
}
