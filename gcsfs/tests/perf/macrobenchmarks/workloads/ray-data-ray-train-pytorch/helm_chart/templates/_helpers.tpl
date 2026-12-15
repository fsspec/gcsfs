{{- define "ray.accelerator" -}}
{{- $raw := toString .Values.accelerator -}}
{{- if and (has $raw (list "cpu" "gpu")) (or (eq $raw "gpu") .Values.workload.gpu) -}}
gpu
{{- else -}}
{{- $raw -}}
{{- end -}}
{{- end -}}

{{- define "ray.validate" -}}
{{- $rawAcc := toString .Values.accelerator -}}
{{- if not (has $rawAcc (list "cpu" "gpu")) -}}
  {{- fail (printf "accelerator must be 'cpu' or 'gpu' (got %q)" $rawAcc) -}}
{{- end -}}
{{- $acc := include "ray.accelerator" . -}}
{{- if eq $acc "gpu" -}}
  {{- $ranks := int (default 4 .Values.workload.ranksPerNode) -}}
  {{- $gpusPerNode := int .Values.gpu.gpusPerNode -}}
  {{- if and .Values.kueueQueue (gt (int .Values.workload.nodes) 1) (lt $ranks $gpusPerNode) -}}
    {{- fail (printf "kueueQueue with workload.nodes > 1 needs full nodes (workload.ranksPerNode=%d is below gpu.gpusPerNode=%d)" $ranks $gpusPerNode) -}}
  {{- end -}}
{{- end -}}
{{- $seedTarget := .Values.workload.seedTargetAccelerator | default "" | toString -}}
{{- if $seedTarget -}}
  {{- if ne $acc "cpu" -}}
    {{- fail "workload.seedTargetAccelerator requires accelerator=cpu" -}}
  {{- end -}}
  {{- if not (has $seedTarget (list "gpu" "tpu")) -}}
    {{- fail (printf "workload.seedTargetAccelerator must be empty, 'gpu', or 'tpu' (got %q)" $seedTarget) -}}
  {{- end -}}
{{- end -}}
{{- end -}}
