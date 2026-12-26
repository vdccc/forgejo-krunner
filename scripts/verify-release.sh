#!/usr/bin/env bash
set -euo pipefail
umask 077
if (( $# != 3 )) || [[ ! -f $1 ]]; then
  echo 'Usage: verify-release.sh ARCHIVE PLUGIN_REF JOB_REF' >&2
  exit 2
fi
archive=$(realpath -- "$1")
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
helm show chart "$archive" >"$work/Chart.yaml"
helm show values "$archive" >"$work/values.yaml"
flags=(--namespace krunner --kube-version 1.33.0
  --set-string forgejo.url=https://forgejo.example.org
  --set-string forgejo.scope=repo:example/project)
helm lint --strict "$archive" "${flags[@]}"
helm template krunner "$archive" "${flags[@]}" >"$work/base"
helm template krunner "$archive" "${flags[@]}" --set buildkit.enabled=true >"$work/builder"

# Use Helm's YAML decoder for both rendered streams. Only the assertions below
# run here, not the packaged templates; expected refs are never chart overrides.
printf %s "$2" >"$work/plugin"
printf %s "$3" >"$work/job"
mkdir "$work/templates"
cat >"$work/templates/check.yaml" <<'HELM'
{{- $plugin := .Files.Get "plugin" -}}
{{- $job := .Files.Get "job" -}}
{{- if or (ne .Chart.Name "forgejo-krunner") (not .Chart.AppVersion) -}}
  {{- fail "invalid release metadata" -}}
{{- end -}}
{{- if or (ne .Values.images.plugin $plugin) (ne .Values.images.job $job) -}}
  {{- fail "packaged image defaults differ from published digests" -}}
{{- end -}}
{{- range $mode := list "base" "builder" -}}
  {{- $objects := dict -}}
  {{- range regexSplit "(?m)^---[ \\t]*$" ($.Files.Get $mode) -1 -}}
    {{- if not (trim .) }}{{ continue }}{{ end -}}
    {{- $doc := fromYaml . -}}
    {{- if hasKey $doc "Error" }}{{ fail "invalid manifest YAML" }}{{ end -}}
    {{- if not (has $doc.kind (list "Deployment" "RunnerPool" "BuildKitPool")) }}{{ continue }}{{ end -}}
    {{- if hasKey $objects $doc.kind }}{{ fail (printf "duplicate %s" $doc.kind) }}{{ end -}}
    {{- $_ := set $objects $doc.kind $doc -}}
  {{- end -}}
  {{- $deployment := required "missing Deployment" $objects.Deployment -}}
  {{- $controller := first $deployment.spec.template.spec.containers -}}
  {{- if or (ne $controller.name "controller") (ne $controller.image $plugin) -}}
    {{- fail "wrong controller image" -}}
  {{- end -}}
  {{- if not (has "--plugin-image" $controller.args) }}{{ fail "missing plugin image" }}{{ end -}}
  {{- range $i, $arg := $controller.args -}}
    {{- if and (eq $arg "--plugin-image") (ne (index $controller.args (add1 $i)) $plugin) -}}
      {{- fail "wrong plugin image" -}}
    {{- end -}}
  {{- end -}}
  {{- $runner := required "missing RunnerPool" $objects.RunnerPool -}}
  {{- if or (ne $runner.metadata.name "ubuntu") (ne $runner.spec.image $job) -}}
    {{- fail "wrong default runner or job image" -}}
  {{- end -}}
  {{- if eq $mode "builder" -}}
    {{- $builder := required "missing BuildKitPool" $objects.BuildKitPool -}}
    {{- if or (ne $builder.metadata.name "default") (ne $runner.spec.buildkitPool "default") -}}
      {{- fail "default runner not bound to default builder" -}}
    {{- end -}}
  {{- else if or $objects.BuildKitPool (hasKey $runner.spec "buildkitPool") -}}
    {{- fail "unexpected builder or binding in minimal installation" -}}
  {{- end -}}
{{- end -}}
HELM
helm template check "$work" --kube-version 1.33.0 >/dev/null
