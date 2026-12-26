#!/usr/bin/env bash
# Shared by run.sh and the migration smoke subprocess.
die() {
    printf 'e2e: %s\n' "$*" >&2
    exit 1
}

# Predicates run in the calling shell. Return 1 while pending, >1 on a hard failure.
until_ok() {
    local poll_deadline=$((SECONDS + $1)) poll_file poll_rc
    shift
    poll_file=$(mktemp "$WORK/poll.XXXXXXXX") || return 2
    while :; do
        if "$@" >"$poll_file"; then
            cat "$poll_file" || return 2
            rm -f "$poll_file"
            return 0
        else
            poll_rc=$?
        fi
        (( poll_rc == 1 && SECONDS < poll_deadline )) || break
        sleep 1
    done
    rm -f "$poll_file"
    if (( poll_rc == 1 )); then
        printf 'e2e: %s timed out\n' "$1" >&2
    else
        printf 'e2e: %s failed (%d)\n' "$1" "$poll_rc" >&2
    fi
    return "$poll_rc"
}

cluster_uid() {
    [[ $KUBECONFIG == "$WORK/kubeconfig" && $CONTEXT == "k3d-$CLUSTER" ]] || return 1
    [[ $CLUSTER =~ ^krunner-[a-f0-9]{20}$ ]] || return 1
    kubectl config view --minify -o json | jq -e --arg ctx "$CONTEXT" '
        .["current-context"] == $ctx and .contexts[0].context.cluster == $ctx and
        (.clusters[0].cluster.server | test("^https://127[.]0[.]0[.]1:[0-9]+$")) and
        (.clusters[0].cluster["proxy-url"] == null)' >/dev/null || return 1
    kubectl --context "$CONTEXT" --request-timeout=10s get namespace kube-system -o jsonpath='{.metadata.uid}'
}

assert_cluster() {
    local observed
    observed=$(cluster_uid) || die 'refusing access: generated loopback cluster unavailable'
    [[ -n $observed && $observed == "$CLUSTER_UID" ]] || die 'refusing access: cluster UID changed'
}

create_registry() {
    local name="$CONTEXT-registry" existing
    existing=$(timeout 10 docker ps -aq --filter "name=^/$CONTEXT-")
    [[ -z $existing ]] || die 'generated k3d name already in use'
    existing=$(timeout 10 docker network ls --filter "name=^$CONTEXT$" -q)
    [[ -z $existing ]] || die 'generated k3d network already exists'
    registry_started=1
    timeout 180 k3d registry create "$CLUSTER-registry" --no-help \
        --port 127.0.0.1:random --image "$REGISTRY_IMAGE"
    LOCAL_REGISTRY=$(timeout 10 docker port "$name" 5000/tcp)
    [[ $LOCAL_REGISTRY =~ ^127\.0\.0\.1:[0-9]+$ ]] || die 'registry is not loopback-only'
    REGISTRY="$name:${LOCAL_REGISTRY##*:}"
    export REGISTRY LOCAL_REGISTRY
    curl -qfsS --noproxy '*' --max-time 3 --retry 5 --retry-connrefused --retry-max-time 20 \
        "http://$LOCAL_REGISTRY/v2/" >/dev/null \
        || die 'isolated registry API unavailable'
}

create_cluster() {
    # Preload the matching K3s system images. The default local-path helper
    # otherwise spends its entire provisioning deadline on a cold public pull.
    local tag=${K3S_IMAGE%@*} bundle="$WORK/system.tar.zst"
    tag=${tag##*:}
    local release="https://github.com/k3s-io/k3s/releases/download/${tag/-k3s/%2Bk3s}"
    curl -qfsSL --max-time 240 -o "$bundle" "$release/k3s-airgap-images-amd64.tar.zst"
    printf '%s  %s\n' "$K3S_SYSTEM_SHA256" "$bundle" | sha256sum -c -
    cluster_started=1
    # Keep Docker's embedded resolver: the bridge gateway is not a DNS server
    # and cannot resolve the generated registry name for the kubelet.
    K3D_FIX_DNS=false timeout 360 k3d cluster create "$CLUSTER" --image "$K3S_IMAGE" --registry-use "$REGISTRY" \
        --api-port 127.0.0.1:random --no-lb --timeout 5m --wait \
        --volume "$bundle:/var/lib/rancher/k3s/agent/images/system.tar.zst:ro@server:0" \
        --kubeconfig-update-default=false --kubeconfig-switch-context=false \
        --k3s-arg '--kubelet-arg=image-gc-high-threshold=100@server:0' \
        --k3s-arg '--disable=traefik,servicelb,metrics-server@server:0'
    timeout 30 k3d kubeconfig get "$CLUSTER" >"$KUBECONFIG"
    CLUSTER_UID=$(cluster_uid) || die 'cannot identify the new cluster'
    [[ -n $CLUSTER_UID ]] || die 'missing kube-system UID'
    readonly CLUSTER_UID
    export CLUSTER_UID
    assert_cluster
    kubectl --request-timeout=10s get --raw /version \
        | jq -e --arg version "${tag/-k3s/+k3s}" '.gitVersion == $version' >/dev/null \
        || die "unexpected Kubernetes server version (expected $tag)"
    kubectl wait --for=condition=Ready node --all --timeout=120s
    kubectl -n kube-system wait --for=create deployment/local-path-provisioner --timeout=120s \
        || die 'K3s storage provisioner missing'
    kubectl -n kube-system rollout status deployment/local-path-provisioner --timeout=120s \
        || die 'K3s storage provisioner unavailable'
    printf 'Cluster UID: %s\n' "$CLUSTER_UID"
}

build_image() {
    local dir=$1 dockerfile=$2 image=$3 revision=${4:-$SOURCE_REVISION} metadata digest actual
    local repo="$CLUSTER/$image"
    metadata=$(mktemp "$WORK/metadata.XXXXXXXX")
    timeout 20m docker buildx build --builder "$CLUSTER" --platform linux/amd64 \
        -f "$dir/$dockerfile" --tag "$LOCAL_REGISTRY/$repo:test" --push \
        --label "org.opencontainers.image.revision=$revision" --metadata-file "$metadata" \
        --provenance=false --sbom=false "$dir" >&2 || die "could not build and push $image"
    digest=$(jq -er '.["containerimage.digest"] | select(test("^sha256:[0-9a-f]{64}$"))' "$metadata") \
        || die "missing manifest digest for $image"
    actual=$(curl -qfsS --noproxy '*' --max-time 20 --max-filesize 1048576 \
        -H 'Accept: application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json' \
        "http://$LOCAL_REGISTRY/v2/$repo/manifests/test" | sha256sum) || die "cannot read manifest for $image"
    [[ $digest == "sha256:${actual%% *}" ]] || die "registry digest mismatch for $image"
    printf '%s/%s@%s\n' "$REGISTRY" "$repo" "$digest"
}

publish_images() {
    local ref
    SOURCE_REVISION=$(git rev-parse --verify HEAD)
    printf '[registry."%s"]\n  http = true\n' "$LOCAL_REGISTRY" >"$WORK/buildkitd.toml"
    builder_started=1
    timeout 240 docker buildx create --name "$CLUSTER" --bootstrap --driver docker-container \
        --driver-opt network=host --driver-opt "image=$BUILDX_IMAGE" --buildkitd-config "$WORK/buildkitd.toml"
    PLUGIN_REF=$(build_image "$ROOT" build/plugin.Dockerfile forgejo-krunner)
    JOB_REF=$(build_image "$ROOT" build/ubuntu.Dockerfile ci-ubuntu)
    export PLUGIN_REF JOB_REF
    printf 'Plugin: %s\nJob: %s\n' "$PLUGIN_REF" "$JOB_REF"
    for ref in "$PLUGIN_REF" "$JOB_REF"; do
        timeout 300 docker pull --platform linux/amd64 "$LOCAL_REGISTRY/${ref#*/}"
        local_images+=("$LOCAL_REGISTRY/${ref#*/}")
        timeout 300 docker exec "$CONTEXT-server-0" crictl pull "$ref" \
            || die "K3s could not pull $ref via the k3d registry"
    done
    timeout 90 bash "$ROOT/scripts/verify-images.sh" "${local_images[@]}"
}

publish_chart() {
    local version=0.0.0-test.1 destination="oci://$LOCAL_REGISTRY/charts" file
    file="forgejo-krunner-$version.tgz"
    mkdir "$WORK/package" "$WORK/pull"
    bash scripts/package-chart.sh "$version" test "$PLUGIN_REF" "$JOB_REF" "$WORK/package"
    timeout 60 helm push "$WORK/package/$file" "$destination" --plain-http
    timeout 60 helm pull "$destination/forgejo-krunner" --version "$version" --plain-http --destination "$WORK/pull"
    ARCHIVE="$WORK/pull/$file"
    export ARCHIVE
    cmp "$WORK/package/$file" "$ARCHIVE" || die 'pulled OCI archive differs from the packaged chart'
    bash scripts/verify-release.sh "$ARCHIVE" "$PLUGIN_REF" "$JOB_REF"
    sha256sum "$ARCHIVE"
}

# Fetch public fixture images on the host. A nested containerd pull can exceed
# the Pod startup deadline. Keep the original digest-pinned index, not a
# replacement tag or an amd64-only manifest standing in for the index.
preload_image() (
    set -euo pipefail
    local ref=$1 repo=${1%@*} digest=${1##*@} layout blob media size
    repo=${repo%:*}
    [[ $repo == moby/* ]] && repo=docker.io/$repo
    [[ $digest =~ ^sha256:[a-f0-9]{64}$ ]] || die 'expected a digest-pinned public image'
    layout=$(mktemp -d "$WORK/oci.XXXXXXXX")
    trap 'rm -rf -- "$layout"' EXIT
    mkdir "$layout/image"
    timeout 240 "$WORK/crane" pull --format=oci --platform linux/amd64 "$repo@$digest" "$layout/image"
    blob="$layout/image/blobs/sha256/${digest#sha256:}"
    if [[ ! -s $blob ]]; then
        timeout 40 "$WORK/crane" manifest "$repo@$digest" >"$blob"
        jq -e --arg manifest "$(jq -er '.manifests[0].digest' "$layout/image/index.json")" \
            'any(.manifests[]; .platform.os=="linux" and .platform.architecture=="amd64" and .digest==$manifest)' \
            "$blob" >/dev/null
    fi
    printf '%s  %s\n' "${digest#sha256:}" "$blob" | sha256sum -c - >/dev/null
    media=$(jq -er '.mediaType' "$blob")
    size=$(stat -c %s "$blob")
    jq -n --arg digest "$digest" --arg media "$media" --argjson size "$size" \
        '{schemaVersion:2,mediaType:"application/vnd.oci.image.index.v1+json",
          manifests:[{mediaType:$media,digest:$digest,size:$size}]}' >"$layout/image/index.json"
    tar -C "$layout/image" -cf - . | timeout 120 docker exec -i "$CONTEXT-server-0" \
        ctr -n k8s.io images import --local --platform linux/amd64 --digests --base-name "$repo" - >/dev/null
    docker exec "$CONTEXT-server-0" crictl inspecti "$repo@$digest" |
        jq -e --arg ref "$repo@$digest" '.status.repoDigests | index($ref) != null' >/dev/null
    printf 'Loaded %s\n' "$repo@$digest"
)

preload_public_images() {
    local url=https://github.com/google/go-containerregistry/releases/download/v0.22.1
    curl -qfsSL --max-time 120 -o "$WORK/crane.tgz" "$url/go-containerregistry_Linux_x86_64.tar.gz"
    printf '%s  %s\n' 0ab7a1d6932a213aed964ce97666c3077fe691c8606413674a8b3e0b9ec4cda0 \
        "$WORK/crane.tgz" | sha256sum -c -
    tar -C "$WORK" -xzf "$WORK/crane.tgz" crane
    local runner
    runner=$(helm show values "$ARCHIVE" | sed -nE "s/^  runner: ['\"]?([^ '\"]+@sha256:[a-f0-9]{64})['\"]?$/\1/p")
    preload_image "$runner"
    preload_image "$FORGEJO_PROXY_IMAGE"
    case $FORGEJO_VERSION in
        15.0.15) preload_image "$FORGEJO_15_IMAGE" ;;
        17.0.5) preload_image "$FORGEJO_17_IMAGE" ;;
    esac
}

# Use the shipped rootless worker image and security settings, and actually bind
# a default-class claim. A Ready node alone proves neither of these capabilities.
check_workers() {
    local worker
    worker=$(helm show values "$ARCHIVE" | sed -nE "s/^  buildkit: ['\"]?([^ '\"]+@sha256:[a-f0-9]{64})['\"]?$/\1/p")
    [[ -n $worker ]] || die 'cannot resolve packaged BuildKit image'
    preload_image "$worker"
    kubectl -n "$NAMESPACE" create -f - <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: worker-check}
spec:
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 64Mi}}
---
apiVersion: v1
kind: Pod
metadata: {name: worker-check}
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  securityContext: {runAsUser: 1000, runAsGroup: 1000, fsGroup: 1000}
  containers:
    - name: worker
      image: $worker
      command: [rootlesskit, /bin/true]
      securityContext:
        seccompProfile: {type: Unconfined}
        appArmorProfile: {type: Unconfined}
      volumeMounts: [{name: cache, mountPath: /home/user/.local/share/buildkit}]
  volumes:
    - name: cache
      persistentVolumeClaim: {claimName: worker-check}
YAML
    kubectl -n "$NAMESPACE" wait --for=jsonpath='{.status.phase}'=Succeeded pod/worker-check --timeout=300s \
        || die 'rootless worker user namespaces or default storage unavailable'
    kubectl -n "$NAMESPACE" delete pod/worker-check pvc/worker-check --timeout=90s
}

probe_http() {
    local status
    status=$(kubectl -n "$NAMESPACE" --request-timeout=8s exec policy-client -- bash -c '
        curl -qs --noproxy "*" -fo /dev/null --max-time 2 "$1"; echo "$?"' _ "$1") || return 2
    case $2:$status in
        open:0|blocked:7|blocked:28) return 0 ;;
        open:7|open:28|blocked:0) return 1 ;;
        *) return 2 ;;
    esac
}

check_network_policy() {
    local address opts=(--image="$JOB_REF" --restart=Never --overrides='{"spec":{"automountServiceAccountToken":false}}')
    kubectl -n "$NAMESPACE" run policy-server "${opts[@]}" --command -- node -e \
        'require("http").createServer((req,res)=>res.end("ok")).listen(8080,"0.0.0.0")'
    kubectl -n "$NAMESPACE" run policy-client "${opts[@]}" --command -- sleep 180
    kubectl -n "$NAMESPACE" wait --for=condition=Ready pod/policy-server pod/policy-client --timeout=60s
    address=$(kubectl -n "$NAMESPACE" get pod policy-server -o jsonpath='{.status.podIP}')
    [[ $address =~ ^[0-9.]+$ ]] || die 'expected IPv4 policy probe peer'
    local url="http://$address:8080/"
    until_ok 15 probe_http "$url" open
    kubectl -n "$NAMESPACE" create -f - <<'YAML'
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: {name: deny-probe}
spec:
  podSelector: {matchLabels: {run: policy-client}}
  policyTypes: [Egress]
YAML
    until_ok 30 probe_http "$url" blocked || die 'K3s NetworkPolicy egress is not enforced'
    kubectl -n "$NAMESPACE" delete networkpolicy deny-probe --timeout=15s
    until_ok 30 probe_http "$url" open || die 'policy probe connectivity did not recover'
    kubectl -n "$NAMESPACE" delete pod/policy-server pod/policy-client --timeout=45s
}

install_chart() {
    assert_cluster
    helm upgrade --install "$RELEASE" "$ARCHIVE" -n "$NAMESPACE" \
        --wait --timeout 12m -f "$WORK/base.json" "$@"
}

pool_ready() {
    local pool
    pool=$(kubectl -n "$NAMESPACE" --request-timeout=10s get runnerpool "$1" -o json --ignore-not-found) || return 2
    [[ -n $pool ]] || return 1
    jq -er '.metadata.generation as $gen | .status |
        if .observedGeneration == $gen and (.jobNamespace | length > 0) and
            any(.conditions[]?; .type == "Ready" and .status == "True" and .observedGeneration == $gen)
        then .jobNamespace else false end' <<<"$pool"
}

wait_pool() {
    assert_cluster
    until_ok 300 pool_ready "${1:-ubuntu}"
}

diagnostics() {
    # Emit only termination metadata and sanitized Go source locations, never
    # raw log messages, Event messages, annotations or environment values.
    kubectl --request-timeout=8s get pods -A -l app.kubernetes.io/component=controller -o json |
        jq -r '.items[] | select(.status.containerStatuses[0].restartCount > 0) |
            [.metadata.namespace,.metadata.name,.status.containerStatuses[0].lastState.terminated.reason,
             .status.containerStatuses[0].lastState.terminated.exitCode] | @tsv' |
        while read -r ns pod reason code; do
            printf 'controller %s/%s: %s (%s)\n' "$ns" "$pod" "$reason" "$code"
            kubectl --request-timeout=8s -n "$ns" logs "$pod" -c controller --previous |
                awk '/^\t.*\/[a-zA-Z0-9_]+\.go:[0-9]+ / && n++ < 15 {
                    sub(/^.*\//, "", $1); print "  " $1
                }'
        done
    kubectl --request-timeout=8s get pods -A -o json | jq -c '.items[] |
        [.metadata.namespace,.metadata.name,.metadata.uid,.status.phase,
         (.status.containerStatuses[]? | .state.waiting.reason // .state.terminated.reason // empty)]'
    kubectl --request-timeout=8s get runnerpools,buildkitpools -A -o json | jq -c '.items[] |
        [.metadata.namespace,.kind,.metadata.name,.metadata.uid,
         (.status.conditions[]? | [.type,.status,.reason,.observedGeneration])]'
    kubectl --request-timeout=8s get events -A -o json | jq -c '.items[] | select(.type == "Warning") |
        [.involvedObject.uid,.reason,.count]'
}
