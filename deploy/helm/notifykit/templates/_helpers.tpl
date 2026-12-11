{{- define "notifykit.name" -}}
{{- .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "notifykit.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "notifykit.selectorLabels" -}}
app.kubernetes.io/name: {{ include "notifykit.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "notifykit.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{ include "notifykit.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{/*
The workloads to run: one doing everything, or one per role (split.enabled).
*/}}
{{- define "notifykit.roles" -}}
{{- if .Values.split.enabled -}}api gateway worker{{- else -}}all{{- end -}}
{{- end -}}

{{/* Deployment name of a role. */}}
{{- define "notifykit.workloadName" -}}
{{- $root := index . 0 -}}{{- $role := index . 1 -}}
{{- if eq $role "all" -}}
{{- include "notifykit.fullname" $root -}}
{{- else -}}
{{- printf "%s-%s" (include "notifykit.fullname" $root) $role | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/*
Service name of a role: the API keeps the release's name, so clients address
it the same split or not.
*/}}
{{- define "notifykit.serviceName" -}}
{{- $root := index . 0 -}}{{- $role := index . 1 -}}
{{- if or (eq $role "all") (eq $role "api") -}}
{{- include "notifykit.fullname" $root -}}
{{- else -}}
{{- printf "%s-%s" (include "notifykit.fullname" $root) $role | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/*
Selector of a role's pods. The all-in-one Deployment keeps the selector it
always had (selectors can't change on upgrade).
*/}}
{{- define "notifykit.roleSelectorLabels" -}}
{{- $root := index . 0 -}}{{- $role := index . 1 -}}
{{ include "notifykit.selectorLabels" $root }}
{{- if ne $role "all" }}
app.kubernetes.io/component: {{ $role }}
{{- end }}
{{- end -}}

{{/* A role's settings: split.<role>.<key>, else the top-level value. */}}
{{- define "notifykit.roleValue" -}}
{{- $root := index . 0 -}}{{- $role := index . 1 -}}{{- $key := index . 2 -}}
{{- $value := index $root.Values $key -}}
{{- if ne $role "all" -}}
{{- $own := index (index $root.Values.split $role) $key -}}
{{- if $own -}}{{- $value = $own -}}{{- end -}}
{{- end -}}
{{- toYaml $value -}}
{{- end -}}

{{/* Serves gRPC: Publish on API nodes, Subscribe on gateways. */}}
{{- define "notifykit.servesGrpc" -}}
{{- $root := index . 0 -}}{{- $role := index . 1 -}}
{{- if and $root.Values.grpc.enabled (ne $role "worker") -}}true{{- end -}}
{{- end -}}

{{/*
limits.overrides in the server's inline syntax, e.g.
[{tenant="acme", publish_per_sec=5000, connections=0}]
*/}}
{{- define "notifykit.limitOverrides" -}}
{{- $items := list -}}
{{- range . -}}
{{- $tenant := required "every limits.overrides entry needs a tenant" .tenant | toString -}}
{{- $fields := list (printf "tenant=%s" (toJson $tenant)) -}}
{{- if hasKey . "publishPerSecond" -}}
{{- $fields = append $fields (printf "publish_per_sec=%d" (int64 .publishPerSecond)) -}}
{{- end -}}
{{- if hasKey . "publishBurst" -}}
{{- $fields = append $fields (printf "publish_burst=%d" (int64 .publishBurst)) -}}
{{- end -}}
{{- if hasKey . "connectionsPerTenant" -}}
{{- $fields = append $fields (printf "connections=%d" (int64 .connectionsPerTenant)) -}}
{{- end -}}
{{- $items = append $items (printf "{%s}" (join ", " $fields)) -}}
{{- end -}}
[{{ join ", " $items }}]
{{- end }}
