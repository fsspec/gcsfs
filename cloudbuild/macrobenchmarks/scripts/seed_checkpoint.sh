#!/usr/bin/env bash
# seed-checkpoint: when _SEED_CHECKPOINT=true and no external _CHECKPOINT_LOAD_PATH
# is supplied, run the real workload once (1 step) to write a single,
# format-exact checkpoint into the per-run checkpoint bucket, then export its
# path for run-workload to restore from. The seed runs under its own helm
# release (${RUN_ID}-s) so its logs never enter the benchmark's metrics
# (the scraper filters by the benchmark RUN_ID). Skips entirely when seeding is
# disabled or an external checkpoint is supplied (that path takes precedence).
set -eE
source "$(dirname "$0")/lib.sh"
trap 'record_failure seed-checkpoint' ERR
skip_if_failed
source "${BUILD_VARS_FILE}" || { record_failure seed-checkpoint; exit 1; }

if [ "${_SEED_CHECKPOINT}" != "true" ] || [ -n "${_CHECKPOINT_LOAD_PATH}" ]; then
  echo "Seeding disabled or external checkpoint supplied; skipping seed-checkpoint."
  exit 0
fi

SEED_RUN_ID="${SEED_RELEASE:-${RUN_ID}-s}"
SEED_CKPT_DIR="gs://$CHECKPOINT_BUCKET/seed"
install_helm
connect_cluster
CHART="gcsfs/tests/perf/macrobenchmarks/workloads/${_WORKLOAD}/helm_chart"

# One optimizer step with ckptWriterInterval=1 writes exactly one checkpoint at
# global_step 1. Passing _PER_DEVICE_BATCH and _GRAD_ACCUM keeps the seed's
# dataloader state and memory envelope aligned with the measured run. The
# checkpoint is full-size regardless of step count: the frozen ~16 GB model plus
# eagerly-materialized AdamW state are serialized the same as in a long run.
# simulatedStepComputeSeconds=0 makes the single step instant.
# RCU writes default to STANDARD over HTTP (wanted for *_rcu_warm and
# *_rcu_cold); shared_workload_helm_args sets gcsfs.rcuRapidWrite=true for
# *_rcu_z so the seed checkpoint is written as RAPID objects over gRPC.
echo "Installing seed release $SEED_RUN_ID to write one checkpoint to $SEED_CKPT_DIR ..."
seed_workload_helm_args
SEED_BATCH_ARGS=()
if [ -n "${_PER_DEVICE_BATCH:-}" ]; then
  SEED_BATCH_ARGS+=(--set workload.perDeviceBatch="${_PER_DEVICE_BATCH}")
fi
if [ -n "${_GRAD_ACCUM:-}" ]; then
  SEED_BATCH_ARGS+=(--set workload.gradAccum="${_GRAD_ACCUM}")
fi
helm install "$SEED_RUN_ID" "$CHART" -f "$CHART/values_base.yaml" \
  "${SHARED_HELM_ARGS[@]}" \
  "${SEED_BATCH_ARGS[@]}" \
  --set gcsfs.ckptWritePath="$SEED_CKPT_DIR" \
  --set-string gcsfs.ckptLoadPath="" \
  --set workload.steps="1" \
  --set workload.ckptWriterInterval="1" \
  --set workload.simulatedStepComputeSeconds="0"

SEED_RESERVE=$(( ${WORKLOAD_TIMEOUT_SECONDS:-${_WORKLOAD_TIMEOUT_SECONDS:-14400}} + 2700 ))
if ! wait_for_jobset "$SEED_RUN_ID" seed-checkpoint "$SEED_RESERVE"; then
  # In shared-cluster mode with BUILD_DEADLINE_EPOCH set, wait_for_jobset's
  # failure handler already ran foreground uninstall_release.
  if [[ "${SHARED_CLUSTER:-false}" != "true" || -z "${BUILD_DEADLINE_EPOCH:-}" ]]; then
    uninstall_release "$SEED_RUN_ID" || true
  fi
  exit 1
fi

# The workload writes to ${ckptWritePath}/${RUN_ID}/...; RUN_ID inside the seed
# pod is the seed release name. Select the checkpoint entry: a *.ckpt object for
# DDP, a *.ckpt/ prefix for FSDP. Strip any trailing slash. If a shared-cluster
# seed was evicted and re-admitted, Lightning may have left both <base>.ckpt and
# <base>-v<N>.ckpt; validate every candidate and select the highest version.
SEED_PREFIX="${SEED_CKPT_DIR}/${SEED_RUN_ID}/"
LS_OUTPUT=$(gcloud storage ls "$SEED_PREFIX" || true)
CKPT_CANDIDATES=$(printf '%s\n' "$LS_OUTPUT" | grep -E '\.ckpt/?$' | sed 's#/$##' || true)
if [ -z "$CKPT_CANDIDATES" ]; then
  echo "ERROR: no seed checkpoint found under $SEED_PREFIX."
  uninstall_release "$SEED_RUN_ID" || true
  record_failure seed-checkpoint
  exit 1
fi

valid_seed_ckpt_path() {
  local LC_ALL=C path="$1" rel line pat='^[A-Za-z0-9._=/-]+\.ckpt$'
  while IFS= read -r line; do
    [[ -z "$line" || "$line" == "${SEED_CKPT_DIR}/${SEED_RUN_ID}" || "$line" == "${SEED_PREFIX}"* ]] || return 1
  done <<< "$LS_OUTPUT"
  [[ "$path" != *$'\n'* && "$path" != *$'\r'* && "$path" == "${SEED_PREFIX}"* ]] || return 1
  rel="${path#"${SEED_PREFIX}"}"
  [[ "$rel" != /* && "$rel" != *//* && "/$rel/" != */../* && "$rel" =~ $pat ]]
}

SEEDED_CKPT_PATH=""
SEED_BASE=""
SEED_MAX_VER=-1
while IFS= read -r candidate; do
  [[ -z "$candidate" ]] && continue
  if ! valid_seed_ckpt_path "$candidate"; then
    printf 'ERROR: invalid seed checkpoint path %q (expected under %s).\n' "$candidate" "$SEED_PREFIX"
    uninstall_release "$SEED_RUN_ID" || true
    record_failure seed-checkpoint
    exit 1
  fi
  stem="${candidate%.ckpt}"
  ver=0
  if [[ "$stem" =~ ^(.+)-v([0-9]+)$ ]]; then
    stem="${BASH_REMATCH[1]}"
    ver=$(( 10#${BASH_REMATCH[2]} ))
  fi
  if [[ -z "$SEED_BASE" ]]; then
    SEED_BASE="$stem"
  elif [[ "$stem" != "$SEED_BASE" ]]; then
    printf 'ERROR: multiple unrelated seed checkpoints found under %s (%q vs %q).\n' "$SEED_PREFIX" "$SEEDED_CKPT_PATH" "$candidate"
    uninstall_release "$SEED_RUN_ID" || true
    record_failure seed-checkpoint
    exit 1
  fi
  if (( ver >= SEED_MAX_VER )); then
    SEED_MAX_VER=$ver
    SEEDED_CKPT_PATH="$candidate"
  fi
done <<< "$CKPT_CANDIDATES"
echo "Seed checkpoint: $SEEDED_CKPT_PATH"
printf 'export SEEDED_CKPT_PATH=%q\n' "$SEEDED_CKPT_PATH" >> "${BUILD_VARS_FILE}"

# Free the node pool so the benchmark run can schedule on all $_NODES nodes.
uninstall_release "$SEED_RUN_ID" --wait || true
