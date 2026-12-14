{{- define "krunner.name" -}}
{{ .Release.Name }}-operator
{{- end -}}

{{- define "krunner.labels" -}}
app.kubernetes.io/name: forgejo-krunner-operator
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end -}}

{{- define "krunner.validate" -}}
{{- $credentials := default .Release.Namespace .Values.credentialNamespace -}}
{{- if not (kindIs "slice" .Values.runnerNamespaces) -}}
  {{- fail "runnerNamespaces must be a list of trusted control namespaces" -}}
{{- end -}}
{{- if not .Values.runnerNamespaces -}}
  {{- fail "set at least one trusted runnerNamespaces entry" -}}
{{- end -}}
{{- if ne (len .Values.runnerNamespaces) (len (uniq .Values.runnerNamespaces)) -}}
  {{- fail "runnerNamespaces contains duplicate entries" -}}
{{- end -}}
{{- range $ns := append .Values.runnerNamespaces $credentials -}}
  {{- if or (not (kindIs "string" $ns)) (gt (len $ns) 63) (not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" $ns)) -}}
    {{- fail "invalid runner or credential namespace" -}}
  {{- end -}}
{{- end -}}
{{- if or (has $credentials .Values.runnerNamespaces) (has .Release.Namespace .Values.runnerNamespaces) -}}
  {{- fail "runnerNamespaces must exclude operator and credential namespaces" -}}
{{- end -}}
{{- if or (gt (len .Values.clusterDomain) 253) (not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?([.][a-z0-9]([-a-z0-9]*[a-z0-9])?)*$" .Values.clusterDomain)) -}}
  {{- fail "clusterDomain must be a DNS name without a trailing dot" -}}
{{- end -}}
{{- range $name, $value := dict "operatorImage" .Values.operatorImage "pluginImage" .Values.pluginImage "jobImage" .Values.jobImage "buildkit.image" .Values.buildkit.image -}}
  {{- if not (regexMatch "^[^[:space:]@]+@sha256:[a-f0-9]{64}$" $value) -}}
    {{- fail (printf "set %s to a full image reference pinned by @sha256 digest" $name) -}}
  {{- end -}}
{{- end -}}
{{- if not (and (kindIs "bool" .Values.leaderElect) (kindIs "bool" .Values.buildkit.enabled)) -}}
  {{- fail "leaderElect and buildkit.enabled must be booleans" -}}
{{- end -}}
{{- end -}}
