#!/usr/bin/env bash

# Permit published versions and staged image defaults, never different templates,
# hooks, dependencies, CRDs or effective manifests. Check before any installation.
validate_legacy_archive() {
    local baseline=$1 supplied=$2 path archive
    for archive in "$baseline" "$supplied"; do
        tar -tzf "$archive" | LC_ALL=C sort >"$WORK/chart.files"
        helm template "$RELEASE" "$archive" -n "$NAMESPACE" --kube-version 1.33.0 \
            --include-crds -f "$WORK/legacy.json" >"$WORK/chart.render"
        if [[ $archive == "$baseline" ]]; then
            mv "$WORK/chart.files" "$WORK/expected.files"
            mv "$WORK/chart.render" "$WORK/expected.render"
        fi
    done
    cmp -s "$WORK/expected.files" "$WORK/chart.files" || die 'legacy chart file set differs from pinned revision'
    cmp -s "$WORK/expected.render" "$WORK/chart.render" || die 'legacy chart renders different resources'
    while read -r path; do
        case $path in
            forgejo-krunner/Chart.yaml|forgejo-krunner/values.yaml) continue ;;
        esac
        tar -xOzf "$supplied" "$path" | cmp -s - "$WORK/legacy/examples/${path#*/}" ||
            die "legacy chart differs from pinned revision: $path"
    done <"$WORK/expected.files"
}

prepare_legacy() {
    local tree=$WORK/legacy baseline url
    mkdir "$tree"
    [[ $LEGACY_REVISION =~ ^[0-9a-f]{40}$ ]] || die 'expected a full legacy commit ID'
    git -C "$ROOT" archive --format=tar "$LEGACY_REVISION" | tar -xf - -C "$tree" ||
        die "cannot extract baseline: fetch revision $LEGACY_REVISION before running migration"
    LEGACY_PLUGIN=$(build_image "$tree" build/plugin.Dockerfile legacy-plugin "$LEGACY_REVISION")
    LEGACY_JOB=$(build_image "$tree" build/ubuntu.Dockerfile legacy-job "$LEGACY_REVISION")

    url=$(<"$WORK/legacy-url")
    [[ $url == http://forgejo.fixture.svc:3000 ]] || die 'unexpected legacy Forgejo endpoint'
    jq -n --arg url "$url" --arg plugin "$LEGACY_PLUGIN" --arg job "$LEGACY_JOB" '{
        forgejoURL:$url, forgejoScope:"repo:krunnerci/smoke", pluginImage:$plugin, jobImage:$job,
        imagePullSecrets:[{name:"migration-pull"}], defaultPool:{buildkitPool:"default"},
        defaultBuildkitPool:{enabled:true,storageSize:"4Gi",storageClassName:"local-path"}
    }' >"$WORK/legacy.json"

    helm package "$tree/examples" --destination "$WORK"
    baseline=$WORK/forgejo-krunner-0.2.0.tgz
    PREVIOUS_CHART=$baseline
    if [[ -n $LEGACY_CHART ]]; then
        cp -- "$LEGACY_CHART" "$WORK/supplied.tgz"
        validate_legacy_archive "$baseline" "$WORK/supplied.tgz"
        PREVIOUS_CHART=$WORK/supplied.tgz
    fi
}

seed_pull_secret() {
    # The disposable registry permits anonymous pulls. A random extra key
    # makes replacement with another valid, empty Docker config detectable.
    openssl rand 32 | migration_kube -n "$1" create secret generic migration-pull \
        --type=kubernetes.io/dockerconfigjson --from-literal='.dockerconfigjson={"auths":{}}' \
        --from-file=sentinel=/dev/stdin
}

legacy_ready() {
    local ns
    migration_kube rollout status deployment/controller --timeout=120s
    ns=$(wait_pool ubuntu)
    [[ $ns == "$LEGACY_NAMESPACE" ]] || die 'legacy controller reported the wrong job namespace'
    migration_kube get deployment controller -o json | jq -e --arg plugin "$LEGACY_PLUGIN" '
        .spec.replicas == 1 and .status.readyReplicas == 1 and
        .spec.template.spec.containers[0].image == $plugin' >/dev/null
    migration_kube get clusterrolebinding krunner-controller -o json | jq -e --arg ns "$NAMESPACE" '
        .roleRef.name == "krunner-controller" and .subjects[0].name == "controller" and
        .subjects[0].namespace == $ns' >/dev/null
    migration_kube get pvc buildkit-default-0 -o json | jq -e '
        .status.phase == "Bound" and .metadata.labels["krunner.forgejo.org/installation"] == null and
        .metadata.annotations["krunner.forgejo.org/cache-consumer"] == null' >/dev/null
}

install_legacy() {
    assert_cluster
    seed_pull_secret "$NAMESPACE"
    # Helm 3 concatenates the legacy CRDs without document separators.
    # Apply the verified revision's files individually, not a merged YAML map.
    migration_kube apply --server-side --field-manager=krunner-crds -f "$WORK/legacy/examples/crds/"
    migration_kube wait --for=condition=Established --timeout=90s \
        crd/runnerpools.krunner.forgejo.org crd/buildkitpools.krunner.forgejo.org
    helm --kube-context "$CONTEXT" -n "$NAMESPACE" install "$RELEASE" "$PREVIOUS_CHART" \
        --skip-crds --wait --timeout 12m -f "$WORK/legacy.json"
    legacy_ready
    seed_pull_secret "$LEGACY_NAMESPACE"
}

# Stable identities, volume binding and private hashes only. Never save Secret bodies.
migration_assets() {
    local ns
    migration_kube get pvc buildkit-default-0 -o json | jq -ce '
        select(.metadata.deletionTimestamp == null and .status.phase == "Bound") |
        [.metadata.uid, .spec.volumeName, .spec.storageClassName, .spec.resources.requests.storage]'
    migration_kube get namespace "$LEGACY_NAMESPACE" -o jsonpath='{.metadata.uid}{"\n"}'
    migration_kube get secret forgejo-token -o json | jq -Sc '[.metadata.uid,.type,.data]' | sha256sum
    for ns in "$NAMESPACE" "$LEGACY_NAMESPACE" "$@"; do
        migration_kube -n "$ns" get secret migration-pull -o json |
            jq -Sc '[.metadata.uid,.type,.data]' | sha256sum
    done
}

check_assets() {
    migration_assets "$@" >"$WORK/current-assets"
    cmp -s "$WORK/expected-assets" "$WORK/current-assets" || die 'PVC, legacy namespace or external Secret changed'
    printf 'migration retained claim: %s\n' "$(head -n1 "$WORK/current-assets")"
}

legacy_snapshot() {
    local ns kinds=deployments,pods,services,pvc,configmaps,secrets,serviceaccounts,roles,rolebindings,networkpolicies,resourcequotas
    local columns=custom-columns=UID:.metadata.uid,VERSION:.metadata.resourceVersion
    migration_kube get clusterrole/krunner-controller clusterrolebinding/krunner-controller \
        "namespace/$NAMESPACE" "namespace/$LEGACY_NAMESPACE" -o "$columns" --no-headers
    migration_kube get runnerpools,buildkitpools -o "$columns" --no-headers
    for ns in "$NAMESPACE" "$LEGACY_NAMESPACE"; do
        migration_kube -n "$ns" get "$kinds" -o "$columns" --no-headers
    done
}

# Do not confuse the final status and quota updates for the preceding job
# with a write during inspection.
legacy_idle() {
    migration_kube get runnerpool ubuntu -o json |
        jq -e '(.status.activeRunners // 0) == 0 and (.status.waitingJobs // 0) == 0' >/dev/null || return 1
    migration_kube -n "$LEGACY_NAMESPACE" get quota krunner-jobs -o json |
        jq -e '.status.used["count/pods"] == "0"' >/dev/null
}
