{{- define "krunner.hash" -}}
{{- printf "%s/%s" .Release.Namespace .Release.Name | sha256sum | trunc 12 -}}
{{- end -}}

{{- define "krunner.identity" -}}
app.kubernetes.io/name: {{ .Chart.Name | quote }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
krunner.forgejo.org/release: {{ include "krunner.hash" . | quote }}
{{- end -}}

{{- define "krunner.labels" -}}
{{ include "krunner.identity" . }}
app.kubernetes.io/managed-by: {{ .Release.Service | quote }}
app.kubernetes.io/version: {{ .Chart.AppVersion | replace "+" "_" | trunc 63 | trimAll "-_." | quote }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimAll "-_." | quote }}
{{- end -}}

{{- define "krunner.annotations" -}}
meta.helm.sh/release-name: {{ .Release.Name | quote }}
meta.helm.sh/release-namespace: {{ .Release.Namespace | quote }}
{{- end -}}

{{- define "krunner.selector" -}}
{{ include "krunner.identity" . }}
app.kubernetes.io/component: "controller"
{{- end -}}

{{- define "krunner.controllerSA" -}}
{{- default (printf "%s-controller" .Release.Name) .Values.serviceAccount.name -}}
{{- end -}}

{{- define "krunner.maintenanceSA" -}}
{{- printf "%s-maintenance" .Release.Name -}}
{{- end -}}

{{/* Only the default pool follows the single BuildKit switch. Never mutate .Values. */}}
{{- define "krunner.runnerPools" -}}
{{- $pools := dict -}}
{{- $runner := .Values.runner -}}
{{- if $runner.enabled -}}
  {{- $spec := omit $runner "enabled" "name" -}}
  {{- $_ := set $spec "image" .Values.images.job -}}
  {{- if .Values.buildkit.enabled -}}
    {{- $_ := set $spec "buildkitPool" .Values.buildkit.name -}}
  {{- end -}}
  {{- $_ := set $pools $runner.name $spec -}}
{{- end -}}
{{- range $name, $spec := .Values.runnerPools -}}
  {{- if hasKey $pools $name -}}
    {{- fail (printf "duplicate RunnerPool name %s" $name) -}}
  {{- end -}}
  {{- $pool := omit $spec "image" -}}
  {{- $_ := set $pool "image" (default $.Values.images.job $spec.image) -}}
  {{- $_ := set $pools $name $pool -}}
{{- end -}}
{{- $labels := dict -}}
{{- range $name, $spec := $pools -}}
  {{- if hasKey $labels $spec.label -}}
    {{- fail (printf "duplicate RunnerPool label %s" $spec.label) -}}
  {{- end -}}
  {{- $_ := set $labels $spec.label true -}}
  {{- $job := dig "job" "nodeSelector" "kubernetes.io/arch" "amd64" $spec -}}
  {{- $runner := dig "runner" "nodeSelector" "kubernetes.io/arch" "amd64" $spec -}}
  {{- if ne $job $runner -}}
    {{- fail (printf "RunnerPool %s: job and runner architectures must match" $name) -}}
  {{- end -}}
{{- end -}}
{{- mustToJson $pools -}}
{{- end -}}

{{- define "krunner.buildkitPools" -}}
{{- $pools := omit .Values.buildkitPools -}}
{{- $builder := .Values.buildkit -}}
{{- if $builder.enabled -}}
  {{- if hasKey $pools $builder.name -}}
    {{- fail (printf "duplicate BuildKitPool name %s" $builder.name) -}}
  {{- end -}}
  {{- $spec := omit $builder "enabled" "name" "storage" -}}
  {{- $_ := set $spec "storageSize" $builder.storage.size -}}
  {{- $_ := set $spec "storageClassName" $builder.storage.storageClassName -}}
  {{- $_ := set $spec "cacheRetention" $builder.storage.retention -}}
  {{- $_ := set $pools $builder.name $spec -}}
{{- end -}}
{{- mustToJson $pools -}}
{{- end -}}

{{/* The maintenance hook and the grants ConfigMap use exactly the same inventory. */}}
{{- define "krunner.managed" -}}
{{- $runners := include "krunner.runnerPools" . | fromJson -}}
{{- $builders := include "krunner.buildkitPools" . | fromJson -}}
{{- dict "runnerPools" (keys $runners | sortAlpha) "buildkitPools" (keys $builders | sortAlpha) | mustToJson -}}
{{- end -}}

{{- define "krunner.grants" -}}
{{- $grants := dict -}}
{{- if eq .Values.rbac.mode "dynamic" -}}
  {{- if .Values.grants -}}
    {{- fail "grants are only supported in restricted mode" -}}
  {{- end -}}
{{- else if eq .Values.rbac.mode "restricted" -}}
  {{- $hash := include "krunner.hash" . | trunc 8 -}}
  {{- range $name, $grant := .Values.grants -}}
    {{- $create := and $.Values.rbac.create (default false $grant.createNamespace) -}}
    {{- $_ := set $grants $name (dict "namespace" $grant.namespace "createNamespace" $create) -}}
  {{- end -}}
  {{- range $name, $_ := include "krunner.runnerPools" . | fromJson -}}
    {{- if not (hasKey $grants $name) -}}
      {{- $ns := printf "krunner-jobs-%s-%s" $hash $name -}}
      {{- $_ := set $grants $name (dict "namespace" $ns "createNamespace" $.Values.rbac.create) -}}
    {{- end -}}
  {{- end -}}
  {{- $seen := dict -}}
  {{- range $name, $grant := $grants -}}
    {{- $ns := $grant.namespace -}}
    {{- if or (eq $ns $.Release.Namespace) (eq $ns "default") (hasPrefix "kube-" $ns) -}}
      {{- fail (printf "grants.%s: namespace %s cannot be used for jobs" $name $ns) -}}
    {{- end -}}
    {{- if hasKey $seen $ns -}}
      {{- fail (printf "job namespace %s is granted to more than one RunnerPool" $ns) -}}
    {{- end -}}
    {{- $_ := set $seen $ns true -}}
  {{- end -}}
{{- else -}}
  {{- fail "rbac.mode must be restricted or dynamic" -}}
{{- end -}}
{{- mustToJson $grants -}}
{{- end -}}

{{- define "krunner.namespaces" -}}
{{- $namespaces := dict -}}
{{- range $name, $grant := include "krunner.grants" . | fromJson -}}
  {{- $_ := set $namespaces $name $grant.namespace -}}
{{- end -}}
{{- mustToJson $namespaces -}}
{{- end -}}

{{- define "krunner.desired" -}}
{{- $desired := include "krunner.managed" . | fromJson -}}
{{- $_ := set $desired "grants" (include "krunner.namespaces" . | fromJson) -}}
{{- $_ := set $desired "mode" .Values.rbac.mode -}}
{{- $_ := set $desired "forgejoURL" .Values.forgejo.url -}}
{{- $_ := set $desired "scope" .Values.forgejo.scope -}}
{{- mustToJson $desired -}}
{{- end -}}

{{/* Mirror the Forgejo client's private HTTP exception without resolving DNS. */}}
{{- define "krunner.validateURL" -}}
{{- $url := urlParse .Values.forgejo.url -}}
{{- $port := regexFind `:[0-9]+$` $url.host | trimPrefix ":" -}}
{{- if and $port (or (lt (int $port) 1) (gt (int $port) 65535)) -}}
  {{- fail "forgejo.url has an invalid port" -}}
{{- end -}}
{{- if eq $url.scheme "http" -}}
  {{- $host := lower $url.hostname | trimSuffix "." -}}
  {{- $privateName := regexMatch `^([a-z0-9-]+|.+\.(localhost|svc|local|internal|test))$` $host -}}
  {{- $privateIPv4 := regexMatch `^(127\.|10\.|172\.(1[6-9]|2[0-9]|3[01])\.|192\.168\.)` $host -}}
  {{- $ipv4 := regexMatch `^([0-9]{1,3}\.){3}[0-9]{1,3}$` $host -}}
  {{- $privateIPv6 := regexMatch `^(::1|f[cd][0-9a-f]{2}:.*)$` $host -}}
  {{- if not (or $privateName (and $ipv4 $privateIPv4) $privateIPv6) -}}
    {{- fail "forgejo.url requires HTTPS outside private or development endpoints" -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{- define "krunner.validateIntervals" -}}
{{- $units := dict "ns" 1 "us" 1000 "µs" 1000 "μs" 1000 "ms" 1000000 "s" 1000000000 "m" 60000000000 "h" 3600000000000 -}}
{{- range $field := list "pollInterval" "resyncInterval" "sweepInterval" -}}
  {{- $duration := get $.Values.controller $field -}}
  {{- $ns := 0.0 -}}
  {{- range $part := regexFindAll `[0-9.]+[^0-9.]+` $duration -1 -}}
    {{- $number := regexFind `^[0-9.]+` $part -}}
    {{- $scale := get $units (trimPrefix $number $part) -}}
    {{- $ns = addf $ns (mulf $number $scale | floor) -}}
  {{- end -}}
  {{- if or (lt $ns 1.0) (ge $ns 9223372036854775808.0) -}}
    {{- fail (printf "controller.%s must be a positive Go duration" $field) -}}
  {{- end -}}
  {{- if and (eq $field "pollInterval") (lt $ns 1000000000.0) -}}
    {{- fail "controller.pollInterval must be at least 1s" -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{- define "krunner.validate" -}}
{{- range $key := list "forgejoURL" "forgejoScope" "pluginImage" "runnerImage" "jobImage" "buildkitImage" "defaultPool" "defaultBuildkitPool" "logLevel" "extraJobEgress" -}}
  {{- if hasKey $.Values $key -}}
    {{- fail (printf "retired value %s: migrate to the current chart values" $key) -}}
  {{- end -}}
{{- end -}}
{{- if and (not .Values.serviceAccount.create) (not .Values.serviceAccount.name) -}}
  {{- fail "serviceAccount.name is required when serviceAccount.create=false" -}}
{{- end -}}
{{- $controller := include "krunner.controllerSA" . -}}
{{- $maintenance := include "krunner.maintenanceSA" . -}}
{{- if or (eq $controller "default") (eq $controller $maintenance) (hasPrefix "krunner-runner-" $controller) (hasPrefix "krunner-runner-" $maintenance) -}}
  {{- fail "controller and maintenance require distinct, dedicated ServiceAccounts outside the krunner-runner- prefix" -}}
{{- end -}}
{{- include "krunner.validateURL" . -}}
{{- include "krunner.validateIntervals" . -}}
{{- range $rule := .Values.network.extraJobEgress -}}
  {{- range $port := $rule.ports -}}
    {{- if and $port.endPort (lt (int $port.endPort) (int $port.port)) -}}
      {{- fail "network.extraJobEgress: endPort must not be less than port" -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- end -}}
