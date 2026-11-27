{{- define "s3-hydra.fullname" -}}
{{- $name := .Release.Name | replace "." "-" -}}
{{- if not (regexMatch "^[a-z]" $name) -}}
  {{- $name = printf "h-%s" $name -}}
{{- end -}}
{{- if or (gt (len $name) 52) (ne $name .Release.Name) -}}
  {{- $name = printf "%s-%s" (trunc 43 $name | trimSuffix "-") (sha256sum .Release.Name | trunc 8) -}}
{{- end -}}
{{- $name -}}
{{- end -}}

{{- define "s3-hydra.releaseLabels" -}}
app.kubernetes.io/name: {{ .Chart.Name | quote }}
s3-hydra.io/release: {{ .Release.Name | quote }}
{{- end -}}

{{- define "s3-hydra.labels" -}}
{{ include "s3-hydra.releaseLabels" . }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service | quote }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" | quote }}
{{- end -}}

{{- define "s3-hydra.runtimeSelector" -}}
{{ include "s3-hydra.releaseLabels" . }}
app.kubernetes.io/component: runtime
{{- end -}}

{{- define "s3-hydra.hook" -}}
{{- if eq .root.Values.migration.hook "argo" -}}
argocd.argoproj.io/hook: PreSync
argocd.argoproj.io/sync-wave: {{ .weight | toString | quote }}
argocd.argoproj.io/hook-delete-policy: BeforeHookCreation,HookSucceeded
{{- else -}}
helm.sh/hook: pre-install,pre-upgrade
helm.sh/hook-weight: {{ .weight | toString | quote }}
helm.sh/hook-delete-policy: before-hook-creation,hook-succeeded
{{- end -}}
{{- end -}}

{{- define "s3-hydra.jsonConfig" -}}
{{- $root := .root -}}
{{- $v := $root.Values -}}
{{- $listeners := dict "allowNonLoopback" true -}}
{{- range $name, $port := $v.ports -}}
  {{- $address := ternary "127.0.0.1" "0.0.0.0" (and (eq $name "peer") (not $v.peer.enabled)) -}}
  {{- $_ := set $listeners $name (printf "%s:%d" $address (int $port)) -}}
{{- end -}}
{{- $ca := $v.database.ca -}}
{{- $caPath := ternary "/etc/s3-hydra/pg/ca.crt" "/etc/ssl/certs/ca-certificates.crt" (not (empty (or $ca.configMapName $ca.secretName))) -}}
{{- $database := omit $v.database "ca" -}}
{{- $_ := set $database "dsnEnv" "HYDRA_DATABASE_DSN" -}}
{{- $_ := set $database "migrationDsnEnv" "HYDRA_MIGRATION_DSN" -}}
{{- $_ := set $database "tlsRequired" true -}}
{{- $_ := set $database "caCertPath" $caPath -}}
{{- $replication := deepCopy $v.replication -}}
{{- $_ := set $replication "enabled" $v.peer.enabled -}}
{{- if $v.peer.enabled -}}
  {{- $_ := set $replication "initialPrimarySiteId" $v.peer.initialPrimarySiteId -}}
  {{- $_ := set $replication "peer" (mergeOverwrite (deepCopy $v.peer.settings) (dict
      "sites" $v.peer.sites
      "caCertPath" "/etc/s3-hydra/peer/ca.crt"
      "certPath" "/etc/s3-hydra/peer/tls.crt"
      "keyPath" "/etc/s3-hydra/peer/tls.key")) -}}
{{- end -}}
{{- $s3 := printf "%s-s3" (include "s3-hydra.fullname" $root) -}}
{{- $domains := concat (list "localhost" $s3 (printf "%s.%s" $s3 $root.Release.Namespace) (printf "%s.%s.svc" $s3 $root.Release.Namespace)) $v.frontend.virtualHostDomains -}}
{{- if $v.ingress.s3.enabled -}}
  {{- $domains = append $domains $v.ingress.s3.host -}}
{{- end -}}
{{- $domains = uniq $domains -}}
{{- range $domain := $domains -}}
  {{- range $other := $domains -}}
    {{- if hasSuffix (printf ".%s" $domain) $other -}}
      {{- fail "frontend.virtualHostDomains contains overlapping domains (including chart S3 hosts)" -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- $frontend := mergeOverwrite (deepCopy $v.frontend) (dict "virtualHostDomains" $domains) -}}
{{- $config := dict
    "installationId" $v.identity.installationId
    "siteId" $v.identity.siteId
    "instanceIdEnv" "HYDRA_POD_UID"
    "listeners" $listeners
    "database" $database
    "encryption" (dict "keyRingEnv" "HYDRA_MASTER_KEYRING")
    "bootstrap" (dict "loginEnv" "HYDRA_BOOTSTRAP_LOGIN" "passwordEnv" "HYDRA_BOOTSTRAP_PASSWORD")
    "replication" $replication
    "limits" $v.limits
    "management" $v.management
    "frontend" $frontend
    "observation" $v.observation
    "connections" $v.connections
    "recovery" $v.recovery
    "shutdown" (dict "gracePeriod" (printf "%ds" (int $v.shutdown.gracePeriodSeconds))) -}}
{{- if .runtime -}}
  {{- $_ := set $config "sources" $v.sources -}}
{{- end -}}
{{- mustToPrettyJson $config -}}
{{- end -}}
