{{- define "hub.labels" -}}
app.kubernetes.io/name: event-hub
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
helm.sh/chart: {{ .root.Chart.Name }}-{{ .root.Chart.Version }}
{{- end }}

{{- define "hub.selector" -}}
app.kubernetes.io/name: event-hub
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end }}

{{- define "hub.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag }}
{{- end }}

{{/* Environment shared by every hub pod: database URL built from the secret, Kafka, OTLP, mocks, settings. */}}
{{- define "hub.env" -}}
- name: POSTGRES_PASSWORD
  valueFrom: { secretKeyRef: { name: {{ .Values.existingSecret }}, key: database-password } }
- name: HUB_DATABASE_URL
  value: postgresql://hub:$(POSTGRES_PASSWORD)@postgres:5432/hub
- name: HUB_KAFKA_BOOTSTRAP
  value: kafka:9092
- name: OTEL_EXPORTER_OTLP_ENDPOINT
  value: http://otel-collector:4318
- name: HUB_ERP_URL
  value: http://erp-mock:8080
- name: HUB_GMAIL_URL
  value: http://gmail-mock:8081
- name: HUB_STRIPE_WEBHOOK_SECRET
  valueFrom: { secretKeyRef: { name: {{ .Values.existingSecret }}, key: stripe-webhook-secret } }
- name: HUB_GENERIC_WEBHOOK_SECRET
  valueFrom: { secretKeyRef: { name: {{ .Values.existingSecret }}, key: generic-webhook-secret } }
{{- range $k, $v := .Values.hub.env }}
- name: {{ $k }}
  value: {{ $v | quote }}
{{- end }}
{{- end }}

{{/* Runs the idempotent, advisory-locked migration before the app container starts. */}}
{{- define "hub.migrateInit" -}}
- name: migrate
  image: {{ include "hub.image" . }}
  imagePullPolicy: {{ .Values.image.pullPolicy }}
  command: ["python", "-m", "hub.db"]
  env:
    {{- include "hub.env" . | nindent 4 }}
  resources:
    requests: { cpu: 10m, memory: 64Mi }
    limits: { memory: 128Mi }
  securityContext:
    allowPrivilegeEscalation: false
    readOnlyRootFilesystem: true
{{- end }}

{{- define "hub.podSecurity" -}}
runAsNonRoot: true
runAsUser: 10001
seccompProfile: { type: RuntimeDefault }
{{- end }}

{{- define "hub.containerSecurity" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities: { drop: ["ALL"] }
{{- end }}
