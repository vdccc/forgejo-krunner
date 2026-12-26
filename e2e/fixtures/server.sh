# Sourced by e2e/forgejo.sh. No CA, password or PAT leaves the disposable environment.
_fixture_certificates() {
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 \
    -subj '/CN=KRunner disposable CA' -addext 'basicConstraints=critical,CA:TRUE' \
    -keyout "$WORK/ca.key" -out "$CA_FILE"
  openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
    -subj "/CN=$FORGEJO_HOST" -keyout "$WORK/tls.key" -out "$WORK/tls.csr"
  printf 'subjectAltName=DNS:%s\nextendedKeyUsage=serverAuth\n' "$FORGEJO_HOST" >"$WORK/extensions"
  openssl x509 -req -in "$WORK/tls.csr" -days 2 -CA "$CA_FILE" -CAkey "$WORK/ca.key" \
    -CAcreateserial -extfile "$WORK/extensions" -out "$WORK/tls.crt"
  openssl verify -CAfile "$CA_FILE" -verify_hostname "$FORGEJO_HOST" "$WORK/tls.crt"
}

_deploy_forgejo() {
  local image addr=127.0.0.1
  case $FORGEJO_VERSION in
    15.0.15) image=$FORGEJO_15_IMAGE ;;
    17.0.5) image=$FORGEJO_17_IMAGE ;;
    *) die 'unsupported Forgejo fixture version' ;;
  esac
  if [[ $SUITE == migration ]]; then addr=0.0.0.0; fi

  assert_cluster
  timeout 30 kubectl create namespace fixture
  timeout 30 kubectl -n fixture create secret tls forgejo-tls --cert="$WORK/tls.crt" --key="$WORK/tls.key"
  timeout 30 kubectl -n fixture create configmap nginx --from-file="$ROOT/e2e/fixtures/nginx.conf"
  sed -e "s|__SERVER_IMAGE__|$image|" -e "s|__HTTP_ADDR__|$addr|" \
    -e "s|__PROXY_IMAGE__|$FORGEJO_PROXY_IMAGE|" "$ROOT/e2e/fixtures/forgejo.yaml" |
    timeout 30 kubectl create -f -
  if [[ $SUITE == migration ]]; then
    timeout 30 kubectl -n fixture patch service forgejo --type=json -p \
      '[{"op":"add","path":"/spec/ports/-","value":{"name":"legacy","port":3000,"targetPort":3000}}]'
  fi
  kubectl -n fixture wait --for=condition=Ready pod/forgejo --timeout=180s
}

_forwarded_port() {
  local port
  port=$(awk -v target="$1" '$1=="Forwarding" && $5==target {split($3,p,":");print p[2];exit}' \
    "$WORK/forward.log") || return 2
  [[ $port =~ ^[1-9][0-9]{0,4}$ ]] || return 1
  printf '%s\n' "$port"
}

_fixture_ready() {
  local version
  version=$(_fixture_curl --fail "$FORGEJO_URL/api/v1/version" 2>/dev/null) || return 1
  jq -e --arg v "$FORGEJO_VERSION" '(.version|split("+")[0]) == $v' <<<"$version" >/dev/null || return 2
}

_forward_forgejo() {
  local -a ports=(:8443)
  if [[ $SUITE == migration ]]; then ports+=(:3000); fi
  kubectl -n fixture port-forward --address 127.0.0.1 pod/forgejo "${ports[@]}" \
    >"$WORK/forward.log" 2>&1 &
  FORGEJO_FORWARD_PID=$!
  FORGEJO_PORT=$(until_ok 30 _forwarded_port 8443)
  export FORGEJO_PORT
  if [[ $SUITE == migration ]]; then
    local legacy
    legacy=$(until_ok 30 _forwarded_port 3000)
    printf 'http://%s:3000\n' "$FORGEJO_HOST" >"$WORK/legacy-url"
    printf 'http://127.0.0.1:%s\n' "$legacy" >"$WORK/legacy-local-url"
  fi
  until_ok 120 _fixture_ready
}

stop_forgejo() {
  if [[ -n ${FORGEJO_FORWARD_PID:-} ]]; then
    kill "$FORGEJO_FORWARD_PID" 2>/dev/null || :
    wait "$FORGEJO_FORWARD_PID" 2>/dev/null || :
    unset FORGEJO_FORWARD_PID
  fi
}

_fixture_values() {
  assert_cluster
  timeout 30 kubectl -n "$NAMESPACE" create configmap forgejo-ca --from-file="ca.crt=$CA_FILE"
  timeout 30 kubectl -n "$NAMESPACE" create secret generic forgejo-token --from-file="token=$CTRL_TOKEN_FILE"
  jq -n --arg url "$FORGEJO_URL" '{
    forgejo: {url:$url, scope:"repo:krunnerci/smoke", caConfigMap:"forgejo-ca"},
    network: {extraJobEgress:[{
      to:[{namespaceSelector:{matchLabels:{"kubernetes.io/metadata.name":"fixture"}},
           podSelector:{matchLabels:{app:"forgejo"}}}],
      ports:[{protocol:"TCP",port:8443}]
    }]}
  }' >"$WORK/base.json"
}

setup_forgejo() {
  export FORGEJO_HOST=forgejo.fixture.svc CA_FILE="$WORK/ca.crt"
  export FORGEJO_URL="https://$FORGEJO_HOST" ADMIN_TOKEN_FILE="$WORK/admin-token"
  export CTRL_TOKEN_FILE="$WORK/controller-token" PACKAGE_TOKEN_FILE="$WORK/package-token"
  unset FORGEJO_FORWARD_PID SMOKE_REPO
  _fixture_certificates
  _deploy_forgejo
  _forward_forgejo
  _fixture_accounts
  _seed_repositories
  _fixture_values
}
