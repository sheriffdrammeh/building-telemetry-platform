{{- define "telemetry-consumer.selectorLabels" -}}
app.kubernetes.io/name: telemetry-consumer
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "telemetry-consumer.labels" -}}
{{ include "telemetry-consumer.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end }}

{{- define "telemetry-consumer.validate" -}}
{{- if not (has .Values.mode (list "cloud" "emulator")) }}
{{- fail "mode must be cloud or emulator" }}
{{- end }}
{{- $groups := dict "telemetry_pipeline.consumer" "processing" "telemetry_pipeline.alerting" "alerting" }}
{{- if ne .Values.consumer.group (get $groups .Values.consumer.module) }}
{{- fail "consumer.module must be telemetry_pipeline.consumer with group processing, or telemetry_pipeline.alerting with group alerting" }}
{{- end }}
{{- if not (has .Values.auth.type (list "connectionString" "workloadIdentity")) }}
{{- fail "auth.type must be connectionString or workloadIdentity" }}
{{- end }}
{{- if and (eq .Values.mode "emulator") (eq .Values.auth.type "workloadIdentity") }}
{{- fail "emulator mode trusts spoofable identities and must not be combined with workloadIdentity" }}
{{- end }}
{{- end }}
