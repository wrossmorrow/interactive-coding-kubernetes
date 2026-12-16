{{- define "k8s-agents.name" -}}
{{- default "session-hub" .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "k8s-agents.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- include "k8s-agents.name" . -}}
{{- end -}}
{{- end -}}

{{- define "k8s-agents.labels" -}}
app.kubernetes.io/name: {{ include "k8s-agents.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: k8s-agents
{{- end -}}

{{- define "k8s-agents.selectorLabels" -}}
app.kubernetes.io/name: {{ include "k8s-agents.name" . }}
{{- end -}}

{{- /* Opt-in ingestor topology (issue #521): name of the ingestor Deployment
       / Service. Deliberately NOT labeled with the hub's
       app.kubernetes.io/name selector label: the hub Deployment's selector
       must never match ingestor pods (two controllers may not claim the
       same pods), so the ingestor carries its own name label. */}}
{{- define "k8s-agents.ingestorName" -}}
{{- printf "%s-ingestor" (include "k8s-agents.fullname" .) -}}
{{- end -}}

{{- define "k8s-agents.ingestorLabels" -}}
app.kubernetes.io/name: {{ include "k8s-agents.ingestorName" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: k8s-agents
app.kubernetes.io/component: ingestor
{{- end -}}

{{- define "k8s-agents.ingestorSelectorLabels" -}}
app.kubernetes.io/name: {{ include "k8s-agents.ingestorName" . }}
app.kubernetes.io/component: ingestor
{{- end -}}

{{- /* Unique prefix for envoy-backend resources in sandboxNamespace (issue
     #368): combines .Release.Name with the release fullname so two
     default-value k8s-agents releases sharing one sandbox namespace do not
     collide on decision-point ServiceAccount/Role/RoleBinding/ConfigMap
     names. */}}
{{- define "k8s-agents.envoySandboxPrefix" -}}
{{- printf "%s-%s" .Release.Name (include "k8s-agents.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "k8s-agents.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "k8s-agents.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}
