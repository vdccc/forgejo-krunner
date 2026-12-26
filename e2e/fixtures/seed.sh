# The official container starts as root and runs the web server as git.
_forgejo_user() {
  assert_cluster
  timeout 45 kubectl -n fixture exec -i pod/forgejo -c forgejo -- \
    su-exec git forgejo --config /data/gitea/conf/app.ini admin user "$@"
}

_create_fixture_user() {
  local user=$1
  shift
  _forgejo_user create --username "$user" --email "$user@example.test" \
    --must-change-password=false --random-password --random-password-length 48 "$@" </dev/null >/dev/null
}

_fixture_pat() {
  local pat
  [[ $2 =~ ^[a-zA-Z0-9._-]{1,40}$ && $3 =~ ^(read|write):[a-z]+(,(read|write):[a-z]+)*$ ]] || return 2
  pat=$(_forgejo_user generate-access-token --username "$1" --token-name "$2" \
    --scopes "$3" --raw </dev/null) || return 1
  [[ $pat =~ ^[a-f0-9]{40}$ ]] || { echo 'Unexpected Forgejo PAT response' >&2; return 1; }
  printf '%s' "$pat"
}

create_pat() {
  _fixture_pat krunnerci "$1" "$2"
}

revoke_pat() {
  [[ $1 =~ ^[a-zA-Z0-9._-]{1,40}$ && $1 != . && $1 != .. ]] || return 2
  # Forgejo requires Basic authentication, not an API token, on this route.
  local basic status
  basic=$(printf 'krunnerci:%s' "$(<"$WORK/owner-password")" | openssl base64 -A) || return 1
  status=$(printf 'Authorization: Basic %s\n' "$basic" | _fixture_curl -H @- -X DELETE \
    -o /dev/null -w '%{http_code}' "$FORGEJO_URL/api/v1/users/krunnerci/tokens/$1") || return 1
  [[ $status == 204 ]]
}

_fixture_accounts() {
  _forgejo_user --help </dev/null | grep 'generate-access-token' >/dev/null
  openssl rand -hex 32 >"$WORK/owner-password"
  # Keep the password out of kubectl's argv and API request URI.
  timeout 45 kubectl -n fixture exec -i pod/forgejo -c forgejo -- su-exec git sh -ec '
    read -r password
    exec forgejo --config /data/gitea/conf/app.ini admin user create --username krunnerci \
      --email krunnerci@example.test --restricted --must-change-password=false --password "$password"
  ' <"$WORK/owner-password" >/dev/null

  create_pat fixture-admin write:user,write:repository,read:package >"$ADMIN_TOKEN_FILE"
  create_pat controller write:repository >"$CTRL_TOKEN_FILE"
  create_pat registry write:package >"$PACKAGE_TOKEN_FILE"
  create_pat seed-git write:repository >"$WORK/git-token"
  api GET /api/v1/user | jq -e '.login=="krunnerci" and .restricted and (.is_admin==false)' >/dev/null
}

_fixture_git() {
  # Do not inherit checkout helpers, remotes, hooks, trace flags or proxy credentials.
  timeout 60 env -i PATH="$PATH" HOME="$WORK/git-home" GIT_CONFIG_NOSYSTEM=1 GIT_TERMINAL_PROMPT=0 \
    GIT_SSL_CAINFO="$CA_FILE" TOKEN_FILE="$WORK/git-token" git \
    -c user.name=krunnerci -c user.email=krunnerci@example.test -c http.followRedirects=false \
    -c "http.curloptResolve=$FORGEJO_HOST:$FORGEJO_PORT:127.0.0.1" \
    -c 'credential.helper=!f() { if test "$1" = get; then printf "username=krunnerci\npassword="; cat "$TOKEN_FILE"; printf "\n"; fi; }; f' \
    "$@"
}

_seed_repo() {
  local repo=$1 endpoint="/api/v1/repos/krunnerci/$1" body
  body=$(jq -cn --arg name "$repo" '{name:$name,private:false,auto_init:true,default_branch:"main"}')
  api POST /api/v1/user/repos "$body" 201 >/dev/null
  api PATCH "$endpoint" '{"has_actions":true}' 200 |
    jq -e '.has_actions and (.private==false) and .default_branch=="main"' >/dev/null
  api PUT "$endpoint/actions/secrets/REGISTRY_USER" '{"data":"krunnerci"}' 201 >/dev/null
  body=$(jq -cn --rawfile data "$PACKAGE_TOKEN_FILE" '{data:$data}')
  api PUT "$endpoint/actions/secrets/REGISTRY_TOKEN" "$body" 201 >/dev/null
  _fixture_git clone --quiet --branch main "$FORGEJO_URL:$FORGEJO_PORT/krunnerci/$repo.git" "$WORK/$repo"
}

_push_fixture() {
  local dir=$WORK/$1
  _fixture_git -C "$dir" add -- "$2"
  _fixture_git -C "$dir" commit --quiet -m 'Seed disposable fixture'
  _fixture_git -C "$dir" push --quiet origin HEAD:refs/heads/main
}

_seed_workflows() {
  local dest="$WORK/$1/.forgejo/workflows" source
  shift
  mkdir -p "$dest"
  for source in "$@"; do
    [[ -f $source && ! -L $source ]] || die 'missing or unsafe workflow fixture'
    sed -e "s|__FORGEJO_URL__|$FORGEJO_URL|g" -e "s|__ACTIONS_SHA__|$ACTIONS_SHA|g" \
      "$source" >"$dest/${source##*/}"
  done
}

_seed_repositories() {
  mkdir "$WORK/git-home"
  _seed_repo actions-source
  mkdir "$WORK/actions-source/actions"
  cp -R "$ROOT"/actions/{shared.cjs,configure,build-and-push,buildkit-output,promote,helm-upload} \
    "$WORK/actions-source/actions/"
  _push_fixture actions-source actions
  ACTIONS_SHA=$(_fixture_git -C "$WORK/actions-source" rev-parse HEAD)
  [[ $ACTIONS_SHA =~ ^[0-9a-f]{40}$ ]] || die 'expected actions-source commit ID'
  if [[ $SUITE == lifecycle ]]; then
    _seed_workflows actions-source "$ROOT/e2e/workflows/gate.yml"
    _push_fixture actions-source .forgejo
  fi

  _seed_repo smoke
  _seed_workflows smoke "$ROOT"/e2e/workflows/*.yml
  _push_fixture smoke .forgejo
  revoke_pat seed-git
  rm "$WORK/git-token"
}
