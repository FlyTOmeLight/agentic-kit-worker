{{/*
Bounded K8s resource/label names (<= 63 chars, DNS-1123 safe) for up to 53-char Helm release names.
*/}}
{{- define "agentic-kit-worker.metricsServiceName" -}}
{{- $full := printf "%s-worker-metrics" .Release.Name -}}
{{- if le (len $full) 63 -}}
  {{- $full -}}
{{- else -}}
  {{- printf "%s-%s-worker-metrics" (.Release.Name | trunc 39 | trimSuffix "-") (sha256sum .Release.Name | trunc 8) -}}
{{- end -}}
{{- end -}}

{{- define "agentic-kit-worker.serviceMonitorName" -}}
{{- $full := printf "%s-worker" .Release.Name -}}
{{- if le (len $full) 63 -}}
  {{- $full -}}
{{- else -}}
  {{- printf "%s-%s-worker" (.Release.Name | trunc 47 | trimSuffix "-") (sha256sum .Release.Name | trunc 8) -}}
{{- end -}}
{{- end -}}

{{/*
Parse and validate metrics.adminListen ONLY when metrics.service or metrics.serviceMonitor is enabled.
When both are disabled, returns "" so legacy values remain untouched.
Rejects invalid host:port syntax, leading-zero/out-of-range ports, and IPv4/IPv6 loopback binds.
*/}}
{{- define "agentic-kit-worker.metricsAdminPort" -}}
{{- $metrics := default dict .Values.metrics -}}
{{- $svc := default dict $metrics.service -}}
{{- $sm := default dict $metrics.serviceMonitor -}}
{{- if or $svc.enabled $sm.enabled -}}
  {{- $addr := trim (default "" $metrics.adminListen) -}}
  {{- if $addr -}}
    {{- if not (regexMatch "^(\\[[^\\]]+\\]|[^:]*):([0-9]+)$" $addr) -}}
      {{- fail (printf "metrics.adminListen %q must be a valid host:port (e.g. :9091, 0.0.0.0:9091, or [::]:9091)" $addr) -}}
    {{- end -}}
    {{- $hostRaw := regexReplaceAll "^(\\[[^\\]]+\\]|[^:]*):([0-9]+)$" $addr "${1}" -}}
    {{- $portStr := regexReplaceAll "^(\\[[^\\]]+\\]|[^:]*):([0-9]+)$" $addr "${2}" -}}
    {{- if not (regexMatch "^[1-9][0-9]*$" $portStr) -}}
      {{- fail (printf "metrics.adminListen %q port must be a decimal integer 1..65535 without leading zeros" $addr) -}}
    {{- end -}}
    {{- $port := atoi $portStr -}}
    {{- if or (lt $port 1) (gt $port 65535) (eq $port 8081) -}}
      {{- fail (printf "metrics.adminListen %q port must be a dedicated admin port 1..65535 (not health port 8081)" $addr) -}}
    {{- end -}}
    {{- $host := trimPrefix "[" (trimSuffix "]" (lower $hostRaw)) -}}
    {{- if or (eq $host "localhost") (hasSuffix ".localhost" $host) (regexMatch "^127\\." $host) (regexMatch "^(0*:)+0*1$" $host) (regexMatch "^(0*:)*:0*1$" $host) (regexMatch "^(0*:)+0*ffff:(127\\.|0*7f[0-9a-f]{2}:[0-9a-f]{1,4}$)" $host) -}}
      {{- fail (printf "metrics.adminListen %q binds loopback and is unreachable from Kubernetes Service/ServiceMonitor; use :%s or 0.0.0.0:%s" $addr $portStr $portStr) -}}
    {{- end -}}
    {{- $portStr -}}
  {{- end -}}
{{- end -}}
{{- end -}}
