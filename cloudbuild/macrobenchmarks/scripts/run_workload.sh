#!/usr/bin/env bash
# run-workload: helm install the workload chart, then poll the JobSet until it
# completes (recording start/end timestamps for the metric scrape) or fails /
# times out.
# -E: also run the ERR trap for failures inside lib.sh functions.
set -eE
source "$(dirname "$0")/lib.sh"
trap 'record_failure run-workload' ERR
skip_if_failed
source "${BUILD_VARS_FILE}"
install_helm
connect_cluster
CHART="gcsfs/tests/perf/macrobenchmarks/workloads/${_WORKLOAD}/helm_chart"
# Restore precedence: an external checkpoint wins; otherwise, when seeding is on,
# restore the per-run seed produced by the seed-checkpoint step. Empty => fresh
# run (no restore), as before.
EFFECTIVE_LOAD_PATH="${_CHECKPOINT_LOAD_PATH}"
if [ -z "$EFFECTIVE_LOAD_PATH" ] && [ "${_SEED_CHECKPOINT}" = "true" ]; then
  EFFECTIVE_LOAD_PATH="${SEEDED_CKPT_PATH:-}"
fi
echo "$(date -u +%Y-%m-%dT%H:%M:%SZ)" > "${WORKSPACE_DIR}/start_time.txt"
# shared_workload_helm_args sets gcsfs.rcuRapidWrite=true for *_rcu_z so
# checkpoint writes stay RAPID, while *_rcu_warm and *_rcu_cold write STANDARD
# over HTTP by default.
shared_workload_helm_args
# Parallel upload is set on the measured run only, so both arms restore the same
# seed checkpoint. Zonal writes use parallel upload only when finalized.
PARALLEL_UPLOAD_ARGS=()
if [ -n "${_PARALLEL_UPLOAD:-}" ]; then
  PARALLEL_UPLOAD_ARGS+=(--set-string gcsfs.parallelUpload="${_PARALLEL_UPLOAD}")
  if [ "${_PARALLEL_UPLOAD}" = "true" ] && [ "${_BUCKET_TYPE}" = "zonal" ]; then
    PARALLEL_UPLOAD_ARGS+=(--set gcsfs.finalizeOnClose=true)
  fi
fi
helm install "$RUN_ID" "$CHART" -f "$CHART/values_base.yaml" \
  "${SHARED_HELM_ARGS[@]}" \
  "${PARALLEL_UPLOAD_ARGS[@]}" \
  --set gcsfs.ckptWritePath="gs://$CHECKPOINT_BUCKET/checkpoints" \
  --set-string gcsfs.ckptLoadPath="${EFFECTIVE_LOAD_PATH}" \
  --set workload.steps="${_STEPS}" \
  --set workload.ckptWriterInterval="${_CHECKPOINT_INTERVAL}" \
  --set workload.ckptToKeep="${_CKPT_TO_KEEP}" \
  --set workload.perDeviceBatch="${_PER_DEVICE_BATCH}" \
  --set workload.gradAccum="${_GRAD_ACCUM}" \
  --set workload.simulatedStepComputeSeconds="${_SIMULATED_STEP_COMPUTE_SECONDS}" \
  --set-string workload.scenario="${_SCENARIO:-}"
if [ "${_WORKLOAD}" = "torchtitan" ]; then
  # Record what the chart rendered (after preset and chart defaults) for the
  # summary row: workload_name, image and global_batch_size.
  JSONPATH='{range .spec.replicatedJobs[0].template.spec.template.spec.containers[?(@.name=="workload")]}{.image}'
  for name in TORCHTITAN_MODEL TORCHTITAN_FLAVOR SEQ_LEN PIPELINE_PARALLEL_SIZE DP_REPLICATE_SIZE; do
    JSONPATH+="{\"|\"}{.env[?(@.name==\"${name}\")].value}"
  done
  RENDERED=$(kubectl get jobset "$RUN_ID" -o jsonpath="${JSONPATH}{end}")
  IFS='|' read -r WORKLOAD_IMAGE TORCHTITAN_MODEL_NAME TORCHTITAN_FLAVOR_NAME RENDERED_SEQ_LEN \
    TORCHTITAN_PP_SIZE TORCHTITAN_DP_REPLICATE_SIZE <<< "${RENDERED}"
  # The sequence length names the series only when the run sets it.
  TORCHTITAN_SEQ_LEN_NAME=""
  if [ -n "${_TORCHTITAN_SEQ_LEN:-}" ]; then
    TORCHTITAN_SEQ_LEN_NAME="${RENDERED_SEQ_LEN}"
  fi
  for var in WORKLOAD_IMAGE TORCHTITAN_MODEL_NAME TORCHTITAN_FLAVOR_NAME TORCHTITAN_SEQ_LEN_NAME \
    TORCHTITAN_PP_SIZE TORCHTITAN_DP_REPLICATE_SIZE; do
    printf 'export %s=%q\n' "${var}" "${!var}" >> "${BUILD_VARS_FILE}"
  done
fi
if ! wait_for_jobset "$RUN_ID" run-workload 2700 "${WORKSPACE_DIR}/start_time.txt"; then
  exit 1
fi
echo "$(date -u +%Y-%m-%dT%H:%M:%SZ)" > "${WORKSPACE_DIR}/end_time.txt"
if [[ "${SHARED_CLUSTER:-false}" == "true" ]]; then
  # Only the final attempt's pods are left, so they give both the measured
  # nodes and the start of the metrics window (see capture_final_attempt_pods).
  capture_final_attempt_pods "$RUN_ID" "${WORKSPACE_DIR}/start_time.txt"
else
  MEASURED_NODE_NAMES=$(kubectl get pods -l "jobset.sigs.k8s.io/jobset-name=${RUN_ID}" \
    -o jsonpath='{.items[*].spec.nodeName}' 2>/dev/null \
    | tr ' ' '\n' | awk 'NF && !seen[$0]++' | paste -sd, - || true)
fi
printf 'export MEASURED_NODE_NAMES=%q\n' "${MEASURED_NODE_NAMES}" >> "${BUILD_VARS_FILE}"
# z rows measure RAPID saves; helper skips if no checkpoint was written (possible on short Ray runs).
if [ "${RCU_STATE}" = "z" ]; then
  verify_written_as_rapid "gs://${CHECKPOINT_BUCKET}/checkpoints/"
fi
