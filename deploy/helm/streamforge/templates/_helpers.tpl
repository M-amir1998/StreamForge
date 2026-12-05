{{- define "streamforge.name" -}}
{{- .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "streamforge.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "streamforge.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
app.kubernetes.io/name: {{ include "streamforge.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Values.image.tag | default .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: streamforge
{{- end -}}

{{/* selector labels of one service: call with (dict "root" $ "svc" "ingest") */}}
{{- define "streamforge.selectorLabels" -}}
app.kubernetes.io/name: {{ include "streamforge.name" .root }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .svc }}
{{- end -}}

{{- define "streamforge.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "streamforge.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "streamforge.image" -}}
{{- printf "%s:%s" .Values.image.repository (.Values.image.tag | default .Chart.AppVersion) -}}
{{- end -}}

{{/* services that use PostgreSQL */}}
{{- define "streamforge.usesPostgres" -}}
{{- if has . (list "aggregator" "sink" "query") -}}true{{- end -}}
{{- end -}}

{{/* services that read the hashed tokens */}}
{{- define "streamforge.usesTokens" -}}
{{- if has . (list "ingest" "query") -}}true{{- end -}}
{{- end -}}
