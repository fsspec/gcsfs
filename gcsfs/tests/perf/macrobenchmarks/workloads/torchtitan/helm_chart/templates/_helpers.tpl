{{- define "torchtitan.validate" -}}
{{- $acc := toString .Values.accelerator -}}
{{- if not (has $acc (list "gpu" "tpu")) -}}
  {{- fail (printf "accelerator must be 'gpu' or 'tpu', got %q" $acc) -}}
{{- end -}}
{{- $model := .Values.workload.model | default "llama3_70b" | toString -}}
{{- if not (has $model (list "llama3_70b" "qwen3_5_397b" "deepseek_v3_671b")) -}}
  {{- fail (printf "workload.model must be one of llama3_70b, qwen3_5_397b, deepseek_v3_671b (got %q)" $model) -}}
{{- end -}}
{{- $precisionDtype := .Values.workload.precisionDtype | default "" | toString -}}
{{- if not (has $precisionDtype (list "" "float32" "bfloat16")) -}}
  {{- fail (printf "workload.precisionDtype must be empty, 'float32', or 'bfloat16' (got %q)" $precisionDtype) -}}
{{- end -}}
{{- $optimMomentDtype := .Values.workload.optimMomentDtype | default "" | toString -}}
{{- if not (has $optimMomentDtype (list "" "parameter" "bfloat16")) -}}
  {{- fail (printf "workload.optimMomentDtype must be empty, 'parameter', or 'bfloat16' (got %q)" $optimMomentDtype) -}}
{{- end -}}
{{- if eq $acc "gpu" -}}
  {{- $useDra := not (empty .Values.gpu.rdmaClaimTemplate) -}}
  {{- if and $useDra (not (empty .Values.network.gibVersion)) -}}
    {{- fail "gpu.rdmaClaimTemplate and network.gibVersion cannot both be set; clear gpu.rdmaClaimTemplate=\"\" for legacy gIB" -}}
  {{- end -}}
  {{- if and $useDra .Values.network.hostNetwork -}}
    {{- fail "network.hostNetwork=true pods cannot claim the DRA RDMA devices. Set network.hostNetwork=false, or clear gpu.rdmaClaimTemplate=\"\" for legacy gIB" -}}
  {{- end -}}
  {{- $ranks := int .Values.workload.ranksPerNode -}}
  {{- $gpusPerNode := int .Values.gpu.gpusPerNode -}}
  {{- if and .Values.kueueQueue (gt (int .Values.workload.nodes) 1) (lt $ranks $gpusPerNode) -}}
    {{- fail (printf "kueueQueue with workload.nodes > 1 needs full nodes (workload.ranksPerNode=%d is below gpu.gpusPerNode=%d). Kueue topology-aware scheduling packs partial-node pods onto one host and ignores pod anti-affinity" $ranks $gpusPerNode) -}}
  {{- end -}}
  {{- $declared := include "torchtitan.declaredDuration" . -}}
  {{- if and $declared (not (regexMatch "^[1-9][0-9]*$" $declared)) -}}
    {{- fail (printf "declaredDurationMinutes must be empty or a positive integer, got %q" $declared) -}}
  {{- end -}}
{{- end -}}
{{- $nodeSelector := .Values.nodeSelector | default dict -}}
{{- $zoneKey := "topology.kubernetes.io/zone" -}}
{{- if and .Values.zone (hasKey $nodeSelector $zoneKey) -}}
  {{- if ne (toString (index $nodeSelector $zoneKey)) (toString .Values.zone) -}}
    {{- fail (printf "zone=%q conflicts with nodeSelector %s=%q" (toString .Values.zone) $zoneKey (toString (index $nodeSelector $zoneKey))) -}}
  {{- end -}}
{{- end -}}
{{- if eq $acc "tpu" -}}
  {{- if eq $model "deepseek_v3_671b" -}}
    {{- fail "workload.model=deepseek_v3_671b is only supported when accelerator=gpu (this chart scopes DeepSeek-V3 to GPU)" -}}
  {{- end -}}
  {{- if $optimMomentDtype -}}
    {{- fail "workload.optimMomentDtype is only supported when accelerator=gpu" -}}
  {{- end -}}
  {{- if gt (len .Release.Name) 20 -}}
    {{- fail (printf "TPU JobSet release name must be <= 20 characters (got %d: %q)" (len .Release.Name) .Release.Name) -}}
  {{- end -}}
  {{- if not .Values.serviceAccount -}}
    {{- fail "serviceAccount must be set when accelerator=tpu" -}}
  {{- end -}}
  {{- $ranks := int .Values.workload.ranksPerNode -}}
  {{- $chips := int .Values.tpu.chipsPerNode -}}
  {{- if or (lt $chips 1) (not (has (toString $ranks) (list (toString $chips) (toString (mul 2 $chips))))) -}}
    {{- fail (printf "TPU workload.ranksPerNode must equal tpu.chipsPerNode or 2x it (one rank per chip or per TensorCore), got ranksPerNode=%d chipsPerNode=%d" $ranks $chips) -}}
  {{- end -}}
  {{- if .Values.network.gibVersion -}}
    {{- fail "network.gibVersion is only supported when accelerator=gpu" -}}
  {{- end -}}
  {{- if .Values.network.hostNetwork -}}
    {{- fail "network.hostNetwork=true is only supported with legacy gIB on accelerator=gpu. Host networking bypasses the GKE metadata server that Workload Identity needs" -}}
  {{- end -}}
  {{- $prio := .Values.tpu.priority | default "" | toString -}}
  {{- if and $prio (not (has $prio (list "medium" "low" "very-low"))) -}}
    {{- fail (printf "tpu.priority must be empty or one of medium, low, very-low (got %q)" $prio) -}}
  {{- end -}}
  {{- $declared := include "torchtitan.declaredDuration" . -}}
  {{- if or (not (regexMatch "^[1-9][0-9]*$" $declared)) (gt (int $declared) 180) -}}
    {{- fail (printf "declaredDurationMinutes or tpu.durationMinutes must be in [1, 180] (the TPU queue limit), got %q" $declared) -}}
  {{- end -}}
  {{- $topology := include "torchtitan.tpuTopology" . -}}
  {{- if kindIs "map" .Values.tpu.topology -}}
    {{- if not (index .Values.tpu.topology (toString (int .Values.workload.nodes))) -}}
      {{- fail (printf "no tpu.topology entry configured for workload.nodes=%v" .Values.workload.nodes) -}}
    {{- end -}}
  {{- else if not (regexMatch "^[1-9][0-9]*x[1-9][0-9]*x[1-9][0-9]*$" $topology) -}}
    {{- fail (printf "tpu.topology must be a WxHxD string or a map keyed by workload.nodes (got %q)" $topology) -}}
  {{- else -}}
    {{- $topologyChips := 1 -}}
    {{- range splitList "x" $topology -}}
      {{- $topologyChips = mul $topologyChips (int .) -}}
    {{- end -}}
    {{- if ne (int $topologyChips) (mul (int .Values.workload.nodes) $chips) -}}
      {{- fail (printf "tpu.topology=%s has %d chips, but workload.nodes * tpu.chipsPerNode = %d" $topology (int $topologyChips) (mul (int .Values.workload.nodes) $chips)) -}}
    {{- end -}}
  {{- end -}}
  {{- $tpuSelector := dict "cloud.google.com/gke-tpu-accelerator" (toString .Values.tpu.accelerator) "cloud.google.com/gke-tpu-topology" (include "torchtitan.tpuTopology" .) -}}
  {{- if and (gt (int .Values.workload.nodes) 1) .Values.tpu.multiNodePlacementPolicy -}}
    {{- $_ := set $tpuSelector "cloud.google.com/placement-policy-name" (toString .Values.tpu.multiNodePlacementPolicy) -}}
  {{- end -}}
  {{- range $key, $value := $tpuSelector -}}
    {{- if and (hasKey $nodeSelector $key) (ne (toString (index $nodeSelector $key)) $value) -}}
      {{- fail (printf "nodeSelector %s=%q conflicts with the chart's %q. Set it through the tpu.* values instead" $key (toString (index $nodeSelector $key)) $value) -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- $flavorsByModel := dict "llama3_70b" (list "70B" "debugmodel") "qwen3_5_397b" (list "397B-A17B_mm" "debugmodel_moe_mm") "deepseek_v3_671b" (list "671B" "debugmodel") -}}
{{- if eq $acc "tpu" -}}
  {{- $_ := set $flavorsByModel "qwen3_5_397b" (list "397B-A17B" "debugmodel_moe") -}}
{{- end -}}
{{- $flavor := .Values.workload.modelFlavor | default "" | toString -}}
{{- $flavors := index $flavorsByModel $model -}}
{{- if and $flavor (not (has $flavor $flavors)) -}}
  {{- fail (printf "workload.modelFlavor=%q is not a %s flavor on accelerator=%s (supported: %s). Pass the model's values_<model>_<accelerator>.yaml preset" $flavor $model $acc (join ", " $flavors)) -}}
{{- end -}}
{{- end -}}

{{/* A WxHxD string (as the macrobenchmark pipeline passes it) or a map from workload.nodes to WxHxD. */}}
{{- define "torchtitan.tpuTopology" -}}
{{- if kindIs "map" .Values.tpu.topology -}}
{{- index .Values.tpu.topology (toString (int .Values.workload.nodes)) -}}
{{- else -}}
{{- .Values.tpu.topology | default "" | toString -}}
{{- end -}}
{{- end -}}

{{/* Pod label declared-duration-minutes: declaredDurationMinutes, or tpu.durationMinutes on TPU. Empty or null omits the label. A numeric 0 (from --set) and the string "0" (from --set-string) both render "0". */}}
{{- define "torchtitan.declaredDuration" -}}
{{- $raw := .Values.declaredDurationMinutes -}}
{{- $declared := ternary "" (toString $raw) (kindIs "invalid" $raw) -}}
{{- if and (not $declared) (eq (toString .Values.accelerator) "tpu") -}}
{{- $declared = toString .Values.tpu.durationMinutes -}}
{{- end -}}
{{- $declared -}}
{{- end -}}

{{/* TorchTPU slice hint: chip topology dims, plus TensorCores per chip when ranks run per core (2x2x4 with 8 ranks on 4 chips -> 2,2,4,2). Validation guarantees ranksPerNode is chipsPerNode or 2x it. */}}
{{- define "torchtitan.tpuTopologyHint" -}}
{{- $dims := include "torchtitan.tpuTopology" . | replace "x" "," -}}
{{- $ranks := int .Values.workload.ranksPerNode -}}
{{- $chips := int .Values.tpu.chipsPerNode -}}
{{- if gt $ranks $chips -}}
  {{- printf "%s,%d" $dims (div $ranks $chips) -}}
{{- else -}}
  {{- $dims -}}
{{- end -}}
{{- end -}}

{{- define "torchtitan.masterAddr" -}}
{{- printf "%s-workload-0-0.%s.%s.svc.cluster.local" .Release.Name .Release.Name .Release.Namespace -}}
{{- end -}}
