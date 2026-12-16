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
{{- if not (has $rawAcc (list "cpu" "gpu" "tpu")) -}}
  {{- fail (printf "accelerator must be 'cpu', 'gpu' or 'tpu' (got %q)" $rawAcc) -}}
{{- end -}}
{{- if and (eq $rawAcc "tpu") .Values.workload.gpu -}}
  {{- fail "workload.gpu is only supported when accelerator is cpu or gpu" -}}
{{- end -}}
{{- $acc := include "ray.accelerator" . -}}
{{- if and (ne $acc "gpu") (not (empty .Values.gpu.rdmaClaimTemplate)) -}}
  {{- fail "gpu.rdmaClaimTemplate is only supported when accelerator=gpu" -}}
{{- end -}}
{{- if eq $acc "gpu" -}}
  {{- $ranks := int .Values.workload.ranksPerNode -}}
  {{- $gpusPerNode := int .Values.gpu.gpusPerNode -}}
  {{- if and .Values.kueueQueue (gt (int .Values.workload.nodes) 1) (lt $ranks $gpusPerNode) -}}
    {{- fail (printf "kueueQueue with workload.nodes > 1 needs full nodes (workload.ranksPerNode=%d is below gpu.gpusPerNode=%d)" $ranks $gpusPerNode) -}}
  {{- end -}}
{{- end -}}
{{- if eq $acc "tpu" -}}
  {{- if gt (len .Release.Name) 20 -}}
    {{- fail (printf "TPU JobSet release name must be <= 20 characters (got %d: %q)" (len .Release.Name) .Release.Name) -}}
  {{- end -}}
  {{- $tpuAcc := .Values.tpu.accelerator | default "" | toString -}}
  {{- if not $tpuAcc -}}
    {{- fail "tpu.accelerator is required when accelerator=tpu" -}}
  {{- end -}}
  {{- if ne $tpuAcc "tpu7x" -}}
    {{- fail (printf "tpu.accelerator must be 'tpu7x' when accelerator=tpu (got %q)" $tpuAcc) -}}
  {{- end -}}
  {{- $strategy := .Values.workload.trainingStrategy | default "" | toString -}}
  {{- if ne $strategy "fsdp_sharded" -}}
    {{- fail (printf "TPU accelerator supports workload.trainingStrategy='fsdp_sharded' only (got %q)" $strategy) -}}
  {{- end -}}
  {{- $topology := .Values.tpu.topology | default "" | toString -}}
  {{- if not $topology -}}
    {{- fail "tpu.topology is required when accelerator=tpu" -}}
  {{- end -}}
  {{- $ranks := int .Values.workload.ranksPerNode -}}
  {{- $chips := int .Values.tpu.chipsPerNode -}}
  {{- if or (lt $chips 1) (ne $ranks (mul 2 $chips)) -}}
    {{- fail (printf "TPU workload.ranksPerNode must equal 2x tpu.chipsPerNode (one rank per TensorCore), got ranksPerNode=%d chipsPerNode=%d" $ranks $chips) -}}
  {{- end -}}
  {{- $topoParts := splitList "x" $topology -}}
  {{- if ne (len $topoParts) 3 -}}
    {{- fail (printf "tpu.topology must be WxHxD chip dimensions (got %q)" $topology) -}}
  {{- end -}}
  {{- $topoChips := 1 -}}
  {{- range $part := $topoParts -}}
    {{- if not (regexMatch "^[1-9][0-9]*$" $part) -}}
      {{- fail (printf "tpu.topology must be WxHxD positive integers (got %q)" $topology) -}}
    {{- end -}}
    {{- $topoChips = mul $topoChips (int $part) -}}
  {{- end -}}
  {{- $nodes := int .Values.workload.nodes -}}
  {{- $expectedChips := mul $nodes $chips -}}
  {{- if ne $topoChips $expectedChips -}}
    {{- fail (printf "tpu.topology=%q (%d chips) does not match workload.nodes=%d * tpu.chipsPerNode=%d (%d chips)" $topology $topoChips $nodes $chips $expectedChips) -}}
  {{- end -}}
  {{- $rayAcc := .Values.tpu.rayAcceleratorType | default "" | toString -}}
  {{- if not $rayAcc -}}
    {{- fail "tpu.rayAcceleratorType is required when accelerator=tpu" -}}
  {{- end -}}
  {{- $prio := .Values.tpu.priority | default "" | toString -}}
  {{- if and $prio (not (has $prio (list "medium" "low" "very-low"))) -}}
    {{- fail (printf "tpu.priority must be empty or one of medium, low, very-low (got %q)" $prio) -}}
  {{- end -}}
  {{- $nodeSelector := .Values.nodeSelector | default dict -}}
  {{- $tpuSelector := dict "cloud.google.com/gke-tpu-accelerator" $tpuAcc "cloud.google.com/gke-tpu-topology" $topology -}}
  {{- range $key, $value := $tpuSelector -}}
    {{- if and (hasKey $nodeSelector $key) (ne (toString (index $nodeSelector $key)) $value) -}}
      {{- fail (printf "nodeSelector %s=%q conflicts with the chart's %q. Set it through the tpu.* values instead" $key (toString (index $nodeSelector $key)) $value) -}}
    {{- end -}}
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
  {{- if not (has $seedTarget (list "gpu" "tpu")) -}}
    {{- fail (printf "workload.seedTargetAccelerator must be empty, 'gpu', or 'tpu' (got %q)" $seedTarget) -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{/* TorchTPU slice hint: 3D chip topology dims plus TensorCores per chip (e.g. 2x2x2 with 8 ranks on 4 chips -> 2,2,2,2; 2x2x1 -> 2,2,1,2). Validation guarantees ranksPerNode == 2 * chipsPerNode. */}}
{{- define "ray.tpuTopologyHint" -}}
{{- $dims := .Values.tpu.topology | toString | replace "x" "," -}}
{{- $ranks := int .Values.workload.ranksPerNode -}}
{{- $chips := int .Values.tpu.chipsPerNode -}}
{{- printf "%s,%d" $dims (div $ranks $chips) -}}
{{- end -}}
