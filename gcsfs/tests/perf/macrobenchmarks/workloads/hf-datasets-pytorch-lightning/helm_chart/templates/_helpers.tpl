{{- define "lightning.validate" -}}
{{- $acc := toString .Values.accelerator -}}
{{- if not (has $acc (list "cpu" "gpu")) -}}
  {{- fail (printf "accelerator must be 'cpu' or 'gpu' (got %q)" $acc) -}}
{{- end -}}
{{- if eq $acc "gpu" -}}
  {{- $ranks := int (default 4 .Values.workload.ranksPerNode) -}}
  {{- $gpusPerNode := int .Values.gpu.gpusPerNode -}}
  {{- if gt $ranks $gpusPerNode -}}
    {{- fail (printf "workload.ranksPerNode=%d exceeds gpu.gpusPerNode=%d" $ranks $gpusPerNode) -}}
  {{- end -}}
  {{- if and .Values.kueueQueue (gt (int .Values.workload.nodes) 1) (lt $ranks $gpusPerNode) -}}
    {{- fail (printf "kueueQueue with workload.nodes > 1 needs full nodes (workload.ranksPerNode=%d is below gpu.gpusPerNode=%d)" $ranks $gpusPerNode) -}}
  {{- end -}}
{{- end -}}
{{- if and (hasKey .Values "extraTolerations") (not (kindIs "slice" .Values.extraTolerations)) -}}
  {{- fail (printf "extraTolerations must be a list (got %s)" (kindOf .Values.extraTolerations)) -}}
{{- end -}}
{{- $seedTarget := .Values.workload.seedTargetAccelerator | default "" | toString -}}
{{- if $seedTarget -}}
  {{- if ne $acc "cpu" -}}
    {{- fail "workload.seedTargetAccelerator requires accelerator=cpu" -}}
  {{- end -}}
  {{- if ne $seedTarget "gpu" -}}
    {{- fail (printf "workload.seedTargetAccelerator must be empty or 'gpu' (got %q)" $seedTarget) -}}
  {{- end -}}
{{- end -}}
{{- end -}}
