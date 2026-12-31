#!/usr/bin/env bash
# create-buckets: create the per-run checkpoint bucket (co-located with the
# cluster's region) and ensure the shared results bucket exists in the
# worker-pool LOCATION so BigQuery ingestion can read it.
# -E: also run the ERR trap for failures inside lib.sh functions.
set -eE
source "$(dirname "$0")/lib.sh"
trap 'record_failure create-buckets' ERR
skip_if_failed
source "${BUILD_VARS_FILE}" || { record_failure create-buckets; exit 1; }
ensure_results_bucket "${RESULTS_BUCKET}" "${PROJECT_ID}" "${LOCATION}"
create_typed_bucket "$CHECKPOINT_BUCKET"

# The ADK workload writes its artifacts to the checkpoint bucket and reads no
# dataset, so it skips the dataset bucket.
if [ "${_WORKLOAD}" != "adk-agent" ]; then
  # Per-run dataset bucket (same config as CHECKPOINT_BUCKET), populated by an
  # in-region copy, so its egress is attributable to one run for the dataset
  # read-amplification metric.
  create_typed_bucket "$DATASET_BUCKET"
  SRC_OBJECT_PATH=$(echo "${_DATASET_PATH}" | sed -E 's#^gs://[^/]+/?##')
  SRC_OBJECT_PATH="${SRC_OBJECT_PATH%/}"
  # *_rcu_z needs RAPID objects, which gcloud cannot write on an RCU bucket; the
  # rcu-stage step copies the dataset with gcsfs instead.
  if [ "${RCU_STATE}" != "z" ]; then
    copy_dataset_into_run_bucket
  fi
  printf 'export RUN_DATASET_PATH=%q\n' "gs://${DATASET_BUCKET}/${SRC_OBJECT_PATH}" >> "${BUILD_VARS_FILE}"
fi
