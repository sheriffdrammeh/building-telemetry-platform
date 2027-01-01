{{- define "telemetry-api.selectorLabels" -}}
app.kubernetes.io/name: telemetry-api
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "telemetry-api.labels" -}}
{{ include "telemetry-api.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end }}
