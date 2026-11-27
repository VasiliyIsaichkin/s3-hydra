{{- define "s3-hydra.podSpec" -}}
{{- $v := .root.Values -}}
{{- $ca := $v.database.ca -}}
serviceAccountName: {{ .workload.serviceAccountName | quote }}
automountServiceAccountToken: {{ .workload.automountServiceAccountToken }}
securityContext:
  runAsNonRoot: true
  runAsUser: 65532
  runAsGroup: 65532
  fsGroup: 65532
  seccompProfile:
    type: RuntimeDefault
{{- with $v.imagePullSecrets }}
imagePullSecrets: {{ toYaml . | nindent 2 }}
{{- end }}
{{- with $v.nodeSelector }}
nodeSelector: {{ toYaml . | nindent 2 }}
{{- end }}
{{- with $v.tolerations }}
tolerations: {{ toYaml . | nindent 2 }}
{{- end }}
volumes:
  - name: config
    configMap:
      name: {{ .configName | quote }}
{{- if or $ca.configMapName $ca.secretName }}
  - name: postgres-ca
    {{- if $ca.configMapName }}
    configMap:
      name: {{ $ca.configMapName | quote }}
    {{- else }}
    secret:
      secretName: {{ $ca.secretName | quote }}
    {{- end }}
      items:
        - key: {{ $ca.key | quote }}
          path: ca.crt
{{- end }}
{{- if and $v.peer.enabled (eq .command "serve") }}
  - name: peer-tls
    secret:
      secretName: {{ $v.peer.tlsSecretName | quote }}
      defaultMode: 288
      items:
        - key: ca.crt
          path: ca.crt
        - key: tls.crt
          path: tls.crt
        - key: tls.key
          path: tls.key
{{- end }}
{{- with .workload.extraVolumes }}
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{- define "s3-hydra.container" -}}
{{- $root := .root -}}
{{- $v := $root.Values -}}
{{- $ca := $v.database.ca -}}
name: s3-hydra
image: {{ printf "%s:%s" $v.image.repository (default $root.Chart.AppVersion $v.image.tag) | quote }}
imagePullPolicy: {{ $v.image.pullPolicy }}
args: [{{ .command | quote }}, "--config", "/etc/s3-hydra/config/config.json"]
securityContext:
  allowPrivilegeEscalation: false
  readOnlyRootFilesystem: true
  capabilities:
    drop: ["ALL"]
env:
  - name: HYDRA_POD_UID
    valueFrom:
      fieldRef:
        fieldPath: metadata.uid
{{- with .workload.env }}
  {{- toYaml . | nindent 2 }}
{{- end }}
volumeMounts:
  - name: config
    mountPath: /etc/s3-hydra/config
    readOnly: true
{{- if or $ca.configMapName $ca.secretName }}
  - name: postgres-ca
    mountPath: /etc/s3-hydra/pg
    readOnly: true
{{- end }}
{{- if and $v.peer.enabled (eq .command "serve") }}
  - name: peer-tls
    mountPath: /etc/s3-hydra/peer
    readOnly: true
{{- end }}
{{- with .workload.extraVolumeMounts }}
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}
