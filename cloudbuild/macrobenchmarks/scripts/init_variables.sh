#!/usr/bin/env bash
# init-variables: validate the substitutions and operator-supplied buckets,
# derive the region and run identifiers, and write them to
# /workspace/build_vars.env for later steps. Everything here fails fast, before
# any GKE cluster or bucket is provisioned (and billed).
source "$(dirname "$0")/lib.sh"

SHORT_BUILD_ID=${BUILD_ID:0:8}
SAFE_BRANCH=$(echo -n "${BRANCH_NAME:-unknown}" | tr -c 'a-zA-Z0-9_.-' '-')
if [ "${SAFE_BRANCH}" = "unknown" ]; then
  echo "ERROR: BRANCH_NAME unset."; exit 1
fi
if [ -z "${_INFRA_PREFIX}" ] || [ -z "${_ZONE}" ] || [ -z "${_MACHINE_TYPE:-}" ] || [ -z "${_REQUIREMENTS}" ] || { [ -z "${_CLUSTER:-}" ] && [ -z "${_GKE_SERVICE_ACCOUNT}" ]; }; then
  echo "ERROR: required substitution missing (_INFRA_PREFIX,_ZONE,_MACHINE_TYPE,_GKE_SERVICE_ACCOUNT,_REQUIREMENTS)."; exit 1
fi
INFRA_PREFIX_RE='^[a-z0-9]([-a-z0-9]*[a-z0-9])?$'
if ! [[ "${_INFRA_PREFIX}" =~ ${INFRA_PREFIX_RE} ]]; then
  echo "ERROR: _INFRA_PREFIX must be a lowercase DNS label (got '${_INFRA_PREFIX}')."; exit 1
fi
if [ -n "${_CLUSTER:-}" ]; then
  if (( ${#_INFRA_PREFIX} > 25 )); then
    echo "ERROR: _INFRA_PREFIX must be <= 25 chars in shared-cluster mode so bucket names stay <= 63 chars (got '${_INFRA_PREFIX}')."; exit 1
  fi
elif (( ${#_INFRA_PREFIX} > 27 )); then
  echo "ERROR: _INFRA_PREFIX must be <= 27 chars so cluster/bucket names stay within GCP limits (got '${_INFRA_PREFIX}')."; exit 1
fi
ACCELERATOR="${_ACCELERATOR:-cpu}"
if [ -z "${_CLUSTER:-}" ]; then
  if [ "${ACCELERATOR}" != "cpu" ]; then
    echo "ERROR: _ACCELERATOR must be cpu when _CLUSTER is unset (got '${ACCELERATOR}')."; exit 1
  fi
  if [ -n "${_SEED_TOLERATIONS:-}" ]; then
    echo "ERROR: _SEED_TOLERATIONS is only supported in shared-cluster mode (_CLUSTER must be set)."; exit 1
  fi
  if [ "${_K8S_SERVICE_ACCOUNT:-default}" != "default" ]; then
    echo "ERROR: _K8S_SERVICE_ACCOUNT is only supported in shared-cluster mode (_CLUSTER must be set)."; exit 1
  fi
fi
if [ "${ACCELERATOR}" != "tpu" ]; then
  for pair in "_TPU_ACCELERATOR=${_TPU_ACCELERATOR:-}" \
    "_TPU_TOPOLOGY=${_TPU_TOPOLOGY:-}" \
    "_TPU_PRIORITY=${_TPU_PRIORITY:-}"; do
    key=${pair%%=*}; val=${pair#*=}
    if [ -n "$val" ]; then
      echo "ERROR: $key is only supported when _ACCELERATOR=tpu (got '${val}' with _ACCELERATOR=${ACCELERATOR})."; exit 1
    fi
  done
fi
# Reject an unknown workload before provisioning anything (lib.sh defaults
# _WORKLOAD and normalizes legacy hf-pytorch-lightning-cpu to
# hf-datasets-pytorch-lightning).
case "${_WORKLOAD}" in
  hf-datasets-pytorch-lightning|ray-data-ray-train-pytorch)
    if [ -z "${_DATASET_PATH}" ]; then
      echo "ERROR: _DATASET_PATH is required for ${_WORKLOAD}."; exit 1
    fi
    ;;
  adk-agent)
    # The ADK workload reads no dataset and restores no checkpoint: it writes
    # artifacts to the per-run checkpoint bucket and reads them back.
    case "${_SCENARIO}" in
      iterative-workspace|genmedia-pipeline|hitl-handoff) ;;
      *) echo "ERROR: _SCENARIO must be iterative-workspace, genmedia-pipeline or hitl-handoff (got '${_SCENARIO}')."; exit 1 ;;
    esac
    if [ "${_SEED_CHECKPOINT}" != "false" ] || [ -n "${_CHECKPOINT_LOAD_PATH}" ]; then
      echo "ERROR: _WORKLOAD=adk-agent needs _SEED_CHECKPOINT=false and an empty _CHECKPOINT_LOAD_PATH."; exit 1
    fi
    # One pod: every pod would run the same scenario on the same paths.
    if [ "${_NODES}" != "1" ]; then
      echo "ERROR: _WORKLOAD=adk-agent needs _NODES=1 (got '${_NODES}')."; exit 1
    fi
    if ! [[ "${_BUCKET_TYPE}" =~ ^(regional|zonal|hns)$ ]]; then
      echo "ERROR: _WORKLOAD=adk-agent supports _BUCKET_TYPE regional, zonal or hns (got '${_BUCKET_TYPE}')."; exit 1
    fi
    ;;
  torchtitan)
    # The TorchTitan chart runs only on GPUs or TPUs, so it needs a shared
    # cluster. Seeding and restore are not wired up for it yet.
    if [ -z "${_DATASET_PATH}" ] || [ -z "${_CLUSTER:-}" ]; then
      echo "ERROR: _WORKLOAD=torchtitan needs _DATASET_PATH and _CLUSTER."; exit 1
    fi
    if [ "${_SEED_CHECKPOINT}" != "false" ] || [ -n "${_CHECKPOINT_LOAD_PATH}" ]; then
      echo "ERROR: _WORKLOAD=torchtitan needs _SEED_CHECKPOINT=false and an empty _CHECKPOINT_LOAD_PATH (seeded TorchTitan runs are not supported yet)."; exit 1
    fi
    case "${_TRAINING_STRATEGY}" in
      fsdp_sharded|model_parallel_sharded) ;;
      *) echo "ERROR: _WORKLOAD=torchtitan needs _TRAINING_STRATEGY fsdp_sharded or model_parallel_sharded (got '${_TRAINING_STRATEGY}')."; exit 1 ;;
    esac
    # TorchTitan rejects 1 (it purges before each save). The pipeline-wide
    # positive-integer check below rejects 0 (keep all), which would also never
    # measure a checkpoint delete. So TorchTitan runs need >= 2.
    if ! [[ "${_CKPT_TO_KEEP}" =~ ^[0-9]+$ ]] || (( 10#${_CKPT_TO_KEEP} < 2 )); then
      echo "ERROR: _WORKLOAD=torchtitan needs _CKPT_TO_KEEP >= 2 (got '${_CKPT_TO_KEEP}')."; exit 1
    fi
    if ! [[ "${_TORCHTITAN_SEQ_LEN:-}" =~ ^([1-9][0-9]*)?$ ]]; then
      echo "ERROR: _TORCHTITAN_SEQ_LEN must be empty or a positive integer (got '${_TORCHTITAN_SEQ_LEN}')."; exit 1
    fi
    case "${_TORCHTITAN_PRESET:-}" in
      "") ;;
      qwen3_5_397b_gpu|qwen3_5_397b_tpu|deepseek_v3_671b_gpu)
        if [ "${_TORCHTITAN_PRESET##*_}" != "${ACCELERATOR}" ]; then
          echo "ERROR: _TORCHTITAN_PRESET=${_TORCHTITAN_PRESET} does not match _ACCELERATOR=${ACCELERATOR}."; exit 1
        fi
        ;;
      *) echo "ERROR: _TORCHTITAN_PRESET must be empty, qwen3_5_397b_gpu, qwen3_5_397b_tpu or deepseek_v3_671b_gpu (got '${_TORCHTITAN_PRESET}')."; exit 1 ;;
    esac
    TORCHTITAN_PRESET_MODEL="${_TORCHTITAN_PRESET%_*}"
    if [ -n "${_TORCHTITAN_MODEL:-}" ] && [ -n "${TORCHTITAN_PRESET_MODEL}" ] && [ "${_TORCHTITAN_MODEL}" != "${TORCHTITAN_PRESET_MODEL}" ]; then
      echo "ERROR: _TORCHTITAN_MODEL=${_TORCHTITAN_MODEL} does not match _TORCHTITAN_PRESET=${_TORCHTITAN_PRESET}."; exit 1
    fi
    # Mirror the chart's flavor check (torchtitan.validate in _helpers.tpl). An
    # empty flavor keeps the preset's, else the chart default 70B.
    TORCHTITAN_MODEL_CHECK="${_TORCHTITAN_MODEL:-${TORCHTITAN_PRESET_MODEL:-llama3_70b}}"
    case "${ACCELERATOR}:${TORCHTITAN_MODEL_CHECK}" in
      gpu:llama3_70b|tpu:llama3_70b) TORCHTITAN_FLAVORS="70B debugmodel" ;;
      gpu:qwen3_5_397b) TORCHTITAN_FLAVORS="397B-A17B_mm debugmodel_moe_mm" ;;
      tpu:qwen3_5_397b) TORCHTITAN_FLAVORS="397B-A17B debugmodel_moe" ;;
      gpu:deepseek_v3_671b) TORCHTITAN_FLAVORS="671B debugmodel" ;;
      tpu:deepseek_v3_671b)
        echo "ERROR: _TORCHTITAN_MODEL=deepseek_v3_671b is only supported with _ACCELERATOR=gpu."; exit 1 ;;
      gpu:*|tpu:*)
        echo "ERROR: _TORCHTITAN_MODEL must be empty, llama3_70b, qwen3_5_397b or deepseek_v3_671b (got '${_TORCHTITAN_MODEL}')."; exit 1 ;;
      # Shared-cluster validation below rejects other accelerators.
      *) TORCHTITAN_FLAVORS="" ;;
    esac
    TORCHTITAN_FLAVOR_CHECK="${_TORCHTITAN_FLAVOR:-}"
    if [ -z "${TORCHTITAN_FLAVOR_CHECK}" ] && [ -z "${_TORCHTITAN_PRESET:-}" ]; then
      TORCHTITAN_FLAVOR_CHECK="70B"
    fi
    if [ -n "${TORCHTITAN_FLAVORS}" ] && [ -n "${TORCHTITAN_FLAVOR_CHECK}" ] && [[ " ${TORCHTITAN_FLAVORS} " != *" ${TORCHTITAN_FLAVOR_CHECK} "* ]]; then
      echo "ERROR: _TORCHTITAN_FLAVOR=${TORCHTITAN_FLAVOR_CHECK} is not a ${TORCHTITAN_MODEL_CHECK} flavor on _ACCELERATOR=${ACCELERATOR} (supported: ${TORCHTITAN_FLAVORS})."; exit 1
    fi
    # Every preset uses expert parallelism, which needs model_parallel_sharded.
    if [ -n "${_TORCHTITAN_PRESET:-}" ] && [ "${_TRAINING_STRATEGY}" != "model_parallel_sharded" ]; then
      echo "ERROR: _TORCHTITAN_PRESET=${_TORCHTITAN_PRESET} needs _TRAINING_STRATEGY=model_parallel_sharded (its expert parallelism is > 1, got '${_TRAINING_STRATEGY}')."; exit 1
    fi
    # The multimodal GPU Qwen3.5 recipes read one sample per microbatch.
    if [ "${ACCELERATOR}:${TORCHTITAN_MODEL_CHECK}" = "gpu:qwen3_5_397b" ] && [ "${_PER_DEVICE_BATCH}" != "1" ]; then
      echo "ERROR: _TORCHTITAN_MODEL=qwen3_5_397b on _ACCELERATOR=gpu needs _PER_DEVICE_BATCH=1 (got '${_PER_DEVICE_BATCH}')."; exit 1
    fi
    # The launcher stages the tokenizer only from gs://.
    if [[ "${_MODEL_ID}" != gs://?* ]]; then
      echo "ERROR: _WORKLOAD=torchtitan needs a gs:// _MODEL_ID with the tokenizer files (got '${_MODEL_ID}')."; exit 1
    fi
    if ! [[ "${_STEPS}" =~ ^[1-9][0-9]*$ ]]; then
      echo "ERROR: _WORKLOAD=torchtitan needs a positive _STEPS (got '${_STEPS}')."; exit 1
    fi
    # The launcher runs `git fetch --depth 1 origin <ref>`, which needs a
    # branch, a tag or a full commit SHA.
    TORCHTITAN_REF="${_TORCHTITAN_REF:-main}"
    if (( ${#TORCHTITAN_REF} > 128 )) || ! [[ "${TORCHTITAN_REF}" =~ ^[A-Za-z0-9][A-Za-z0-9._/-]*$ ]] \
      || [[ "${TORCHTITAN_REF}" == *..* || "${TORCHTITAN_REF}" == *//* || "${TORCHTITAN_REF}" == */ || "${TORCHTITAN_REF}" == *.lock ]]; then
      echo "ERROR: _TORCHTITAN_REF must be a git branch, tag or full commit SHA (got '${_TORCHTITAN_REF}')."; exit 1
    fi
    if [[ "${TORCHTITAN_REF}" =~ ^[0-9a-f]{7,39}$ ]]; then
      echo "ERROR: _TORCHTITAN_REF looks like an abbreviated commit SHA, use the full 40-character SHA (got '${_TORCHTITAN_REF}')."; exit 1
    fi
    if [ "${ACCELERATOR}" != "tpu" ] && [ "${TORCHTITAN_REF}" != "main" ]; then
      echo "ERROR: _TORCHTITAN_REF is only supported with _ACCELERATOR=tpu (the GPU recipe installs TorchTitan from its chart's requirements.txt, got '${_TORCHTITAN_REF}')."; exit 1
    fi
    ;;
  *) echo "ERROR: _WORKLOAD must be hf-datasets-pytorch-lightning, ray-data-ray-train-pytorch, torchtitan or adk-agent (got '${_WORKLOAD}')."; exit 1 ;;
esac
if [ "${_WORKLOAD}" != "torchtitan" ]; then
  for pair in "_TORCHTITAN_MODEL=${_TORCHTITAN_MODEL:-}" \
    "_TORCHTITAN_FLAVOR=${_TORCHTITAN_FLAVOR:-}" \
    "_TORCHTITAN_SEQ_LEN=${_TORCHTITAN_SEQ_LEN:-}" \
    "_TORCHTITAN_PRESET=${_TORCHTITAN_PRESET:-}"; do
    key=${pair%%=*}; val=${pair#*=}
    if [ -n "$val" ]; then
      echo "ERROR: $key is only supported when _WORKLOAD=torchtitan (got '${val}' with _WORKLOAD=${_WORKLOAD})."; exit 1
    fi
  done
  if [ "${_TORCHTITAN_REF:-main}" != "main" ]; then
    echo "ERROR: _TORCHTITAN_REF is only supported when _WORKLOAD=torchtitan (got '${_TORCHTITAN_REF}' with _WORKLOAD=${_WORKLOAD})."; exit 1
  fi
fi
# Validate config before provisioning anything: an unsupported _BUCKET_TYPE
# silently skips checkpoint-bucket creation, and a non-positive _CHECKPOINT_INTERVAL
# divides-by-zero in scrape-metrics. Fail fast here so misconfig never reaches
# (and bills) GKE.
if ! [[ "${_BUCKET_TYPE}" =~ ^(regional|zonal|hns|(standard|hns)_rcu_(z|warm|cold))$ ]]; then
  echo "ERROR: _BUCKET_TYPE must be regional|zonal|hns or {standard,hns}_rcu_{z,warm,cold} (got '${_BUCKET_TYPE}')."; exit 1
fi
# The RCU types control the storage state of every object the run reads, which
# an external checkpoint would bypass.
if [ -n "${RCU_STATE}" ] && [ -n "${_CHECKPOINT_LOAD_PATH}" ]; then
  echo "ERROR: _CHECKPOINT_LOAD_PATH is not supported with _BUCKET_TYPE=${_BUCKET_TYPE}; use _SEED_CHECKPOINT=true."; exit 1
fi
if ! [[ "${_RCU_WARMUP_SETTLE_SECONDS:-}" =~ ^[0-9]*$ ]]; then
  echo "ERROR: _RCU_WARMUP_SETTLE_SECONDS must be empty or a non-negative integer (got '${_RCU_WARMUP_SETTLE_SECONDS}')."; exit 1
fi
# Reject an unknown parallel strategy before provisioning anything.
case "${_TRAINING_STRATEGY:-ddp}" in
  ddp|fsdp_sharded|fsdp_full) ;;
  model_parallel_sharded|model_parallel_full) ;;
  *) echo "ERROR: _TRAINING_STRATEGY must be ddp, fsdp_sharded, fsdp_full, or a model_parallel_* value (got '${_TRAINING_STRATEGY}')."; exit 1 ;;
esac
case "${_PARALLEL_UPLOAD:-}" in
  "") ;;
  true|false)
    if [ "${_WORKLOAD}" != "hf-datasets-pytorch-lightning" ]; then
      echo "ERROR: _PARALLEL_UPLOAD needs _WORKLOAD=hf-datasets-pytorch-lightning (got '${_WORKLOAD}')."; exit 1
    fi
    if [ "${_PARALLEL_UPLOAD}" = "true" ]; then
      case "${_TRAINING_STRATEGY:-ddp}" in
        ddp|fsdp_full|model_parallel_full) ;;
        *) echo "ERROR: _PARALLEL_UPLOAD=true needs _TRAINING_STRATEGY ddp, fsdp_full or model_parallel_full (got '${_TRAINING_STRATEGY}')."; exit 1 ;;
      esac
    fi
    ;;
  *) echo "ERROR: _PARALLEL_UPLOAD must be true, false or empty (got '${_PARALLEL_UPLOAD}')."; exit 1 ;;
esac
# Reject an unknown seed-checkpoint toggle before provisioning anything.
case "${_SEED_CHECKPOINT:-true}" in
  true|false) ;;
  *) echo "ERROR: _SEED_CHECKPOINT must be true|false (got '${_SEED_CHECKPOINT}')."; exit 1 ;;
esac
# Reject an unknown TIER_1-networking toggle before provisioning anything.
case "${_ENABLE_TIER1_NETWORKING:-true}" in
  true|false) ;;
  *) echo "ERROR: _ENABLE_TIER1_NETWORKING must be true|false (got '${_ENABLE_TIER1_NETWORKING}')."; exit 1 ;;
esac
# Reject an unknown run source before provisioning anything; default to manual
# (fail-closed) so ad-hoc runs never land in the scheduled BigQuery dataset.
RUN_SOURCE="${_RUN_SOURCE:-manual}"
case "${RUN_SOURCE}" in
  manual|scheduled) ;;
  *) echo "ERROR: _RUN_SOURCE must be manual|scheduled (got '${_RUN_SOURCE}')."; exit 1 ;;
esac
# An external checkpoint, if supplied, takes precedence and the seed step
# no-ops; note it so a run that set both does not look mis-wired.
if [ "${_SEED_CHECKPOINT:-true}" = "true" ] && [ -n "${_CHECKPOINT_LOAD_PATH}" ]; then
  echo "NOTE: _CHECKPOINT_LOAD_PATH is set; it overrides _SEED_CHECKPOINT (seed step will be skipped)."
fi
# Reject a non-numeric / negative simulated compute time before provisioning.
if ! echo "${_SIMULATED_STEP_COMPUTE_SECONDS:-1.0}" | grep -Eq '^[0-9]+(\.[0-9]+)?$'; then
  echo "ERROR: _SIMULATED_STEP_COMPUTE_SECONDS must be a non-negative number (got '${_SIMULATED_STEP_COMPUTE_SECONDS}')."; exit 1
fi
# Reject malformed zones before anything keys off them.
if ! echo "${_ZONE}" | grep -Eq '^[a-z]+-[a-z]+[0-9]+-[a-z]$'; then
  echo "ERROR: _ZONE must be a GCP zone like us-central1-a (got '${_ZONE}')."; exit 1
fi
# Derive the region from the zone so buckets and cluster co-locate; do NOT use
# the worker-pool LOCATION, which may differ from _ZONE.
ZONE="${_ZONE}"
REGION="${ZONE%-*}"
for pair in "_NODES=${_NODES}" "_RANKS_PER_NODE=${_RANKS_PER_NODE}" \
  "_CHECKPOINT_INTERVAL=${_CHECKPOINT_INTERVAL}" "_CKPT_TO_KEEP=${_CKPT_TO_KEEP}" \
  "_PER_DEVICE_BATCH=${_PER_DEVICE_BATCH}" "_GRAD_ACCUM=${_GRAD_ACCUM}" \
  "_TENSOR_PARALLEL_SIZE=${_TENSOR_PARALLEL_SIZE}" \
  "_DATA_PARALLEL_SIZE=${_DATA_PARALLEL_SIZE}" \
  "_DATALOADER_WORKERS=${_DATALOADER_WORKERS}" "_EPOCHS=${_EPOCHS}" \
  "_SHUFFLE_MAX_BUFFER_INPUT_SHARDS=${_SHUFFLE_MAX_BUFFER_INPUT_SHARDS}" \
  "_DATALOADER_PREFETCH_FACTOR=${_DATALOADER_PREFETCH_FACTOR}" \
  "_TORCH_DISTRIBUTED_TIMEOUT_SECONDS=${_TORCH_DISTRIBUTED_TIMEOUT_SECONDS:-900}" \
  "_WORKLOAD_TIMEOUT_SECONDS=${_WORKLOAD_TIMEOUT_SECONDS:-14400}"; do
  key=${pair%%=*}; val=${pair#*=}
  if ! echo "$val" | grep -Eq '^[1-9][0-9]*$'; then
    echo "ERROR: $key must be a positive integer (got '$val')."; exit 1
  fi
done
# model_parallel mesh must tile the world (TP * DP == nodes * ranks_per_node);
# fail fast before provisioning. A TorchTitan preset can add pipeline, context
# and replicate dimensions, so with a preset TP * DP only has to divide the
# world; TorchTitan validates the full mesh at startup.
case "${_TRAINING_STRATEGY:-ddp}" in
  model_parallel_*)
    WORLD=$(( _NODES * _RANKS_PER_NODE ))
    MESH=$(( _TENSOR_PARALLEL_SIZE * _DATA_PARALLEL_SIZE ))
    if [ "${_WORKLOAD}" = "torchtitan" ] && [ -n "${_TORCHTITAN_PRESET:-}" ]; then
      if (( WORLD % MESH != 0 )); then
        echo "ERROR: _TENSOR_PARALLEL_SIZE * _DATA_PARALLEL_SIZE (${_TENSOR_PARALLEL_SIZE} * ${_DATA_PARALLEL_SIZE} = ${MESH}) must divide _NODES * _RANKS_PER_NODE (${_NODES} * ${_RANKS_PER_NODE} = ${WORLD})."
        exit 1
      fi
    elif [ "${MESH}" -ne "${WORLD}" ]; then
      echo "ERROR: _TENSOR_PARALLEL_SIZE * _DATA_PARALLEL_SIZE (${_TENSOR_PARALLEL_SIZE} * ${_DATA_PARALLEL_SIZE} = ${MESH}) must equal _NODES * _RANKS_PER_NODE (${_NODES} * ${_RANKS_PER_NODE} = ${WORLD})."
      exit 1
    fi
    ;;
esac
# Validated non-negative (0 disables shuffling).
if ! echo "${_SHUFFLE_BUFFER_SIZE}" | grep -Eq '^(0|[1-9][0-9]*)$'; then
  echo "ERROR: _SHUFFLE_BUFFER_SIZE must be a non-negative integer (got '${_SHUFFLE_BUFFER_SIZE}')."; exit 1
fi

WORKLOAD_TIMEOUT_VAL="${_WORKLOAD_TIMEOUT_SECONDS:-14400}"
if [ -n "${_CLUSTER:-}" ]; then
  CLUSTER_RE='^[a-z][-a-z0-9]{4,28}[a-z0-9]/[a-z]+-[a-z]+[0-9]+(-[a-z])?/[a-z]([-a-z0-9]*[a-z0-9])?$'
  if ! [[ "${_CLUSTER}" =~ ${CLUSTER_RE} ]]; then
    echo "ERROR: _CLUSTER must match <project>/<location>/<name> (got '${_CLUSTER}')."; exit 1
  fi
  IFS='/' read -r CLUSTER_PROJECT CLUSTER_LOCATION CLUSTER_NAME <<< "${_CLUSTER}"
  if [[ "${CLUSTER_LOCATION}" != "${REGION}" && "${CLUSTER_LOCATION}" != "${REGION}-"* ]]; then
    echo "ERROR: _CLUSTER location '${CLUSTER_LOCATION}' does not match _ZONE region '${REGION}' (got _CLUSTER='${_CLUSTER}', _ZONE='${_ZONE}')."; exit 1
  fi
  if [ -n "${_HF_TOKEN:-}" ]; then
    echo "ERROR: _HF_TOKEN is not supported in shared-cluster mode (Helm ConfigMaps and JobSet specs are readable across the namespace); stage weights in GCS and set _MODEL_ID=gs://... instead."; exit 1
  fi
  GPUS_PER_NODE_VAL="${_GPUS_PER_NODE:-8}"
  if ! [[ "${GPUS_PER_NODE_VAL}" =~ ^[1-9][0-9]*$ ]]; then
    echo "ERROR: _GPUS_PER_NODE must be a positive integer (got '${GPUS_PER_NODE_VAL}')."; exit 1
  fi
  if [ "${ACCELERATOR}" = "gpu" ]; then
    if (( _RANKS_PER_NODE > GPUS_PER_NODE_VAL )); then
      echo "ERROR: _RANKS_PER_NODE (${_RANKS_PER_NODE}) exceeds _GPUS_PER_NODE (${GPUS_PER_NODE_VAL})."; exit 1
    fi
    if [ -n "${_KUEUE_QUEUE:-}" ] && (( _NODES > 1 && _RANKS_PER_NODE < GPUS_PER_NODE_VAL )); then
      echo "ERROR: _KUEUE_QUEUE with _NODES > 1 requires full nodes (_RANKS_PER_NODE=${_RANKS_PER_NODE} is below _GPUS_PER_NODE=${GPUS_PER_NODE_VAL})."; exit 1
    fi
  fi
  case "${ACCELERATOR}" in
    gpu|tpu) ;;
    *)
      echo "ERROR: shared-cluster mode requires _ACCELERATOR=gpu or tpu (got '${ACCELERATOR}')."; exit 1
      ;;
  esac
  case "${_WORKLOAD}" in
    hf-datasets-pytorch-lightning|ray-data-ray-train-pytorch|torchtitan) ;;
    *)
      echo "ERROR: shared-cluster mode requires _WORKLOAD=hf-datasets-pytorch-lightning, ray-data-ray-train-pytorch or torchtitan (got '${_WORKLOAD}')."; exit 1
      ;;
  esac
  if ! [[ "${_BUCKET_TYPE}" =~ ^(regional|zonal|hns)$ ]]; then
    echo "ERROR: shared-cluster mode supports _BUCKET_TYPE regional, zonal or hns (got '${_BUCKET_TYPE}')."; exit 1
  fi
  if (( WORKLOAD_TIMEOUT_VAL > 10800 )); then
    echo "ERROR: _WORKLOAD_TIMEOUT_SECONDS must be <= 10800 in shared-cluster mode (got '${WORKLOAD_TIMEOUT_VAL}')."; exit 1
  fi
  if ! [[ "${_SIMULATED_STEP_COMPUTE_SECONDS:-1.0}" =~ ^0+(\.0+)?$ ]]; then
    echo "ERROR: _SIMULATED_STEP_COMPUTE_SECONDS must be 0 in shared-cluster mode (got '${_SIMULATED_STEP_COMPUTE_SECONDS:-1.0}')."; exit 1
  fi
  K8S_NAME_RE='^[a-z0-9]([-a-z0-9]*[a-z0-9])?$'
  K8S_NAMESPACE="${_NAMESPACE:-default}"
  if ! [[ "${K8S_NAMESPACE}" =~ ${K8S_NAME_RE} ]]; then
    echo "ERROR: _NAMESPACE must be a valid DNS label (got '${K8S_NAMESPACE}')."; exit 1
  fi
  # ServiceAccount names are RFC 1123 subdomains: dot-separated labels, up to
  # 253 characters.
  K8S_SUBDOMAIN_RE='^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$'
  K8S_SERVICE_ACCOUNT="${_K8S_SERVICE_ACCOUNT:-default}"
  if (( ${#K8S_SERVICE_ACCOUNT} > 253 )) || ! [[ "${K8S_SERVICE_ACCOUNT}" =~ ${K8S_SUBDOMAIN_RE} ]]; then
    echo "ERROR: _K8S_SERVICE_ACCOUNT must be a valid RFC 1123 subdomain of at most 253 characters (got '${_K8S_SERVICE_ACCOUNT}')."; exit 1
  fi
  if [ -n "${_KUEUE_QUEUE:-}" ] && ! [[ "${_KUEUE_QUEUE}" =~ ${K8S_NAME_RE} ]]; then
    echo "ERROR: _KUEUE_QUEUE must be a valid DNS label (got '${_KUEUE_QUEUE}')."; exit 1
  fi
  if [ -n "${_GPU_RDMA_CLAIM_TEMPLATE:-}" ] && ! [[ "${_GPU_RDMA_CLAIM_TEMPLATE}" =~ ${K8S_NAME_RE} ]]; then
    echo "ERROR: _GPU_RDMA_CLAIM_TEMPLATE must be a valid DNS label (got '${_GPU_RDMA_CLAIM_TEMPLATE}')."; exit 1
  fi
  if [ -n "${_SEED_TOLERATIONS:-}" ]; then
    seed_tolerations_json "${_SEED_TOLERATIONS}" || exit 1
  fi
  if [ "${ACCELERATOR}" = "tpu" ]; then
    case "${_WORKLOAD}" in
      ray-data-ray-train-pytorch|torchtitan) ;;
      *)
        echo "ERROR: _ACCELERATOR=tpu requires _WORKLOAD=ray-data-ray-train-pytorch or torchtitan (got '${_WORKLOAD}')."; exit 1
        ;;
    esac
    if [ -z "${_TPU_ACCELERATOR:-}" ]; then
      echo "ERROR: _TPU_ACCELERATOR is required when _ACCELERATOR=tpu."; exit 1
    fi
    if [ "${_TPU_ACCELERATOR}" != "tpu7x" ]; then
      echo "ERROR: _TPU_ACCELERATOR must be tpu7x when _ACCELERATOR=tpu (got '${_TPU_ACCELERATOR}')."; exit 1
    fi
    if ! [[ "${_TPU_TOPOLOGY:-}" =~ ^[1-9][0-9]*x[1-9][0-9]*x[1-9][0-9]*$ ]]; then
      echo "ERROR: _TPU_TOPOLOGY must match WxHxD positive integers when _ACCELERATOR=tpu (got '${_TPU_TOPOLOGY:-}')."; exit 1
    fi
    TPU_CHIPS_PER_NODE_VAL="${_TPU_CHIPS_PER_NODE:-4}"
    if ! [[ "${TPU_CHIPS_PER_NODE_VAL}" =~ ^[1-9][0-9]*$ ]]; then
      echo "ERROR: _TPU_CHIPS_PER_NODE must be a positive integer (got '${TPU_CHIPS_PER_NODE_VAL}')."; exit 1
    fi
    TPU_TOPO_CHIPS=1
    IFS='x' read -ra TPU_TOPO_PARTS <<< "${_TPU_TOPOLOGY}"
    for part in "${TPU_TOPO_PARTS[@]}"; do
      TPU_TOPO_CHIPS=$(( TPU_TOPO_CHIPS * part ))
    done
    EXPECTED_TPU_CHIPS=$(( _NODES * TPU_CHIPS_PER_NODE_VAL ))
    if [ "${TPU_TOPO_CHIPS}" -ne "${EXPECTED_TPU_CHIPS}" ]; then
      echo "ERROR: _TPU_TOPOLOGY=${_TPU_TOPOLOGY} (${TPU_TOPO_CHIPS} chips) does not match _NODES * _TPU_CHIPS_PER_NODE (${_NODES} * ${TPU_CHIPS_PER_NODE_VAL} = ${EXPECTED_TPU_CHIPS})."; exit 1
    fi
    EXPECTED_TPU_RANKS=$(( TPU_CHIPS_PER_NODE_VAL * 2 ))
    if [ "${_RANKS_PER_NODE}" -ne "${EXPECTED_TPU_RANKS}" ]; then
      echo "ERROR: _RANKS_PER_NODE (${_RANKS_PER_NODE}) must equal 2 * _TPU_CHIPS_PER_NODE (${EXPECTED_TPU_RANKS}) when _ACCELERATOR=tpu."; exit 1
    fi
    # TorchTitan's strategies were validated with the workload above.
    if [ "${_WORKLOAD}" != "torchtitan" ] && [ "${_TRAINING_STRATEGY:-ddp}" != "fsdp_sharded" ]; then
      echo "ERROR: _ACCELERATOR=tpu supports _TRAINING_STRATEGY=fsdp_sharded (got '${_TRAINING_STRATEGY:-ddp}')."; exit 1
    fi
    if [ -n "${_GPU_RDMA_CLAIM_TEMPLATE:-}" ]; then
      echo "ERROR: _GPU_RDMA_CLAIM_TEMPLATE must be empty when _ACCELERATOR=tpu (got '${_GPU_RDMA_CLAIM_TEMPLATE}')."; exit 1
    fi
    case "${_TPU_PRIORITY:-}" in
      ""|medium|low|very-low) ;;
      *)
        echo "ERROR: _TPU_PRIORITY must be empty or one of medium, low, very-low (got '${_TPU_PRIORITY}')."; exit 1
        ;;
    esac
  fi
  if [ "${_SEED_CHECKPOINT:-true}" = "true" ] && [ -z "${_CHECKPOINT_LOAD_PATH:-}" ]; then
    if [ -z "${_SEED_MACHINE_TYPE:-}" ]; then
      echo "ERROR: _SEED_MACHINE_TYPE is required when seeding is enabled in shared-cluster mode."; exit 1
    fi
    for pair in "_SEED_NODES=${_SEED_NODES:-}" "_SEED_RANKS_PER_NODE=${_SEED_RANKS_PER_NODE:-}"; do
      key=${pair%%=*}; val=${pair#*=}
      if ! [[ "$val" =~ ^[1-9][0-9]*$ ]]; then
        echo "ERROR: $key must be a positive integer when seeding is enabled in shared-cluster mode (got '$val')."; exit 1
      fi
    done
    SEED_WORLD=$(( _SEED_NODES * _SEED_RANKS_PER_NODE ))
    MEASURED_WORLD=$(( _NODES * _RANKS_PER_NODE ))
    if [ "${SEED_WORLD}" -ne "${MEASURED_WORLD}" ]; then
      echo "ERROR: _SEED_NODES * _SEED_RANKS_PER_NODE (${_SEED_NODES} * ${_SEED_RANKS_PER_NODE} = ${SEED_WORLD}) must equal _NODES * _RANKS_PER_NODE (${_NODES} * ${_RANKS_PER_NODE} = ${MEASURED_WORLD})."; exit 1
    fi
    case "${_TRAINING_STRATEGY:-ddp}" in
      model_parallel_*)
        if (( _SEED_RANKS_PER_NODE % _TENSOR_PARALLEL_SIZE != 0 )); then
          echo "ERROR: _SEED_RANKS_PER_NODE (${_SEED_RANKS_PER_NODE}) must be a multiple of _TENSOR_PARALLEL_SIZE (${_TENSOR_PARALLEL_SIZE}) for ${_TRAINING_STRATEGY}."; exit 1
        fi
        ;;
    esac
  fi
fi
# Validate that operator-supplied buckets actually match _BUCKET_TYPE and the
# run's region/zone. Project-owned buckets are describable by the build SA
# (storage admin), so these are hard fail-fast (nothing is provisioned yet).
# Field-name-robust: one JSON describe, then grep the JSON for RAPID / the zone,
# and read location explicitly via gcloud's formatter (this step runs on the
# gcloud image, which has no python3).
validate_bucket() {
  BPATH="$1"; KIND="$2"
  BUCKET=$(echo "$BPATH" | sed -E 's#^gs://([^/]+).*#\1#')
  JSON=$(gcloud storage buckets describe "gs://$BUCKET" --project=${PROJECT_ID} --format=json 2>/dev/null) || {
    echo "ERROR: cannot describe $KIND bucket gs://$BUCKET (missing or no read access)."; exit 1; }
  LOC=$(gcloud storage buckets describe "gs://$BUCKET" --project=${PROJECT_ID} --format='value(location)' 2>/dev/null | tr '[:upper:]' '[:lower:]')
  IS_RAPID=no; echo "$JSON" | grep -qiF 'RAPID' && IS_RAPID=yes
  if [ "$KIND" = dataset ]; then
    echo "export DATASET_SRC_IS_RAPID=${IS_RAPID}" >> "${BUILD_VARS_FILE}"
    echo "OK: dataset source gs://$BUCKET ($LOC, rapid=$IS_RAPID) will be copied into a fresh ${_BUCKET_TYPE} bucket in ${REGION}."
    return 0
  fi
  case "$LOC" in
    $REGION|$REGION-*) : ;;
    *) echo "ERROR: $KIND bucket gs://$BUCKET is in '$LOC', not region '$REGION'."; exit 1 ;;
  esac
  case "${_BUCKET_TYPE}" in
    regional)
      if [ "$IS_RAPID" = yes ]; then echo "ERROR: regional run but $KIND bucket gs://$BUCKET is RAPID/zonal."; exit 1; fi ;;
    zonal)
      if [ "$IS_RAPID" != yes ]; then echo "ERROR: zonal run requires a RAPID $KIND bucket (gs://$BUCKET)."; exit 1; fi
      if ! echo "$JSON" | grep -qiF "${_ZONE}"; then echo "ERROR: zonal $KIND bucket gs://$BUCKET is not placed in zone ${_ZONE}."; exit 1; fi ;;
    hns)
      if [ "$IS_RAPID" = yes ]; then echo "ERROR: hns run but $KIND bucket gs://$BUCKET is RAPID/zonal."; exit 1; fi ;;
  esac
  echo "OK: $KIND bucket gs://$BUCKET matches ${_BUCKET_TYPE} in $LOC."
}
if [ "${_WORKLOAD}" != "adk-agent" ]; then
  validate_bucket "${_DATASET_PATH}" dataset
fi
if [ -n "${_CHECKPOINT_LOAD_PATH}" ]; then validate_bucket "${_CHECKPOINT_LOAD_PATH}" checkpoint-load; fi


# Prepend 'buildid-' to ensure RUN_ID starts with a letter, satisfying GKE/K8s
# DNS-1035 naming restrictions (since Cloud Build UUIDs can start with numbers).
RUN_ID="buildid-${SHORT_BUILD_ID}"
SEED_RELEASE="${RUN_ID}-s"
NOW_EPOCH=$(date +%s)

printf 'export BRANCH_NAME=%q\n' "${SAFE_BRANCH}" >> "${BUILD_VARS_FILE}"
printf 'export RUN_ID=%q\n' "${RUN_ID}" >> "${BUILD_VARS_FILE}"
printf 'export SEED_RELEASE=%q\n' "${SEED_RELEASE}" >> "${BUILD_VARS_FILE}"
if [ -n "${_CLUSTER:-}" ]; then
  DECLARED_DURATION_MINUTES=$(( (WORKLOAD_TIMEOUT_VAL + 59) / 60 ))
  BUILD_BUDGET="${BUILD_TIMEOUT_SECONDS:-86400}"
  BUILD_DEADLINE_EPOCH=$(( NOW_EPOCH + BUILD_BUDGET - 1800 ))
  printf 'export SHARED_CLUSTER=true\n' >> "${BUILD_VARS_FILE}"
  printf 'export CLUSTER_PROJECT=%q\n' "${CLUSTER_PROJECT}" >> "${BUILD_VARS_FILE}"
  printf 'export CLUSTER_LOCATION=%q\n' "${CLUSTER_LOCATION}" >> "${BUILD_VARS_FILE}"
  printf 'export CLUSTER_NAME=%q\n' "${CLUSTER_NAME}" >> "${BUILD_VARS_FILE}"
  printf 'export K8S_NAMESPACE=%q\n' "${K8S_NAMESPACE}" >> "${BUILD_VARS_FILE}"
  printf 'export DECLARED_DURATION_MINUTES=%q\n' "${DECLARED_DURATION_MINUTES}" >> "${BUILD_VARS_FILE}"
  printf 'export CHECKPOINT_BUCKET=%q\n' "${_INFRA_PREFIX}-macrobench-shared-checkpoint-${SHORT_BUILD_ID}" >> "${BUILD_VARS_FILE}"
  if [ -n "${_DATASET_PATH:-}" ]; then
    printf 'export DATASET_BUCKET=%q\n' "${_INFRA_PREFIX}-macrobench-shared-dataset-${SHORT_BUILD_ID}" >> "${BUILD_VARS_FILE}"
  fi
else
  # Machine-type availability is best-effort (container.admin lacks
  # compute.machineTypes.get); the node-pool create fails fast if wrong.
  gcloud compute machine-types describe "${_MACHINE_TYPE}" --zone="${_ZONE}" --project="${PROJECT_ID}" >/dev/null 2>&1 || \
    echo "WARNING: could not verify ${_MACHINE_TYPE} in ${_ZONE} (may be a permissions gap, not a real problem)."
  BUILD_DEADLINE_EPOCH=$(( NOW_EPOCH + 21600 - 1800 ))
  printf 'export CLUSTER_NAME=%q\n' "${_INFRA_PREFIX}-gke-${SHORT_BUILD_ID}" >> "${BUILD_VARS_FILE}"
  printf 'export NETWORK_NAME=%q\n' "${_INFRA_PREFIX}-net-${SHORT_BUILD_ID}" >> "${BUILD_VARS_FILE}"
  printf 'export SUBNET_NAME=%q\n' "${_INFRA_PREFIX}-subnet-${SHORT_BUILD_ID}" >> "${BUILD_VARS_FILE}"
  printf 'export CHECKPOINT_BUCKET=%q\n' "${_INFRA_PREFIX}-macrobench-checkpoint-${SHORT_BUILD_ID}" >> "${BUILD_VARS_FILE}"
  if [ -n "${_DATASET_PATH:-}" ]; then
    printf 'export DATASET_BUCKET=%q\n' "${_INFRA_PREFIX}-macrobench-dataset-${SHORT_BUILD_ID}" >> "${BUILD_VARS_FILE}"
  fi
fi
printf 'export BUILD_DEADLINE_EPOCH=%q\n' "${BUILD_DEADLINE_EPOCH}" >> "${BUILD_VARS_FILE}"
printf 'export RESULTS_BUCKET=%q\n' "${_INFRA_PREFIX}-macrobench-results" >> "${BUILD_VARS_FILE}"
printf 'export REGION=%q\n' "${REGION}" >> "${BUILD_VARS_FILE}"
printf 'export TORCH_DISTRIBUTED_TIMEOUT_SECONDS=%q\n' "${_TORCH_DISTRIBUTED_TIMEOUT_SECONDS:-900}" >> "${BUILD_VARS_FILE}"
printf 'export WORKLOAD_TIMEOUT_SECONDS=%q\n' "${WORKLOAD_TIMEOUT_VAL}" >> "${BUILD_VARS_FILE}"
printf 'export RUN_SOURCE=%q\n' "${RUN_SOURCE}" >> "${BUILD_VARS_FILE}"
