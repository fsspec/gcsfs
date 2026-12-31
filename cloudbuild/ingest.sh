#!/usr/bin/env bash
# Shared BigQuery ingestion step helper for benchmark Cloud Build ingestion
# pipelines (pure bash, no python3).
set -euo pipefail
export LC_ALL=C

fail() {
  echo "ERROR: $*" >&2
  exit 1
}

namespace_dataset=false
if [[ "${1:-}" == "--namespace-dataset" ]]; then
  namespace_dataset=true
  shift
fi

action="${1:-}"
shift || fail "missing action (expected ensure-dataset|update-staging-table|run-ingestion)."

[[ -n "${_DATASET_NAME:-}" && -n "${_INFRA_PREFIX:-}" ]] \
  || fail "_DATASET_NAME and _INFRA_PREFIX are required."
[[ "${_INFRA_PREFIX}" =~ ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ ]] \
  || fail "_INFRA_PREFIX must be a lowercase DNS label (got '${_INFRA_PREFIX}')."
if [[ "${namespace_dataset}" == "true" ]]; then
  dataset_re='^[A-Za-z0-9_-]+$'
else
  dataset_re='^[A-Za-z0-9_]+$'
fi
[[ "${_DATASET_NAME}" =~ ${dataset_re} ]] \
  || fail "_DATASET_NAME must match ${dataset_re} (got '${_DATASET_NAME}')."
project_id_re='^(([a-z0-9]([-a-z0-9]*[a-z0-9])?\.)+[a-z0-9]([-a-z0-9]*[a-z0-9])?:)?[a-z0-9]([-a-z0-9]*[a-z0-9])?$'
[[ "${PROJECT_ID:-}" =~ ${project_id_re} ]] \
  || fail "PROJECT_ID must be a valid project identifier (got '${PROJECT_ID:-}')."

if [[ "${namespace_dataset}" == "true" ]]; then
  dataset_name="${_INFRA_PREFIX}_${_DATASET_NAME}"
  dataset_name="${dataset_name//-/_}"
else
  dataset_name="${_DATASET_NAME}"
fi
workspace_dir="${WORKSPACE_DIR-/workspace}"

case "${action}" in
  ensure-dataset)
    [[ $# -eq 0 ]] || fail "ensure-dataset takes no extra arguments."
    [[ -n "${LOCATION:-}" ]] || fail "LOCATION is required."
    [[ "${LOCATION}" =~ ^[A-Za-z0-9]([-A-Za-z0-9]*[A-Za-z0-9])?$ ]] \
      || fail "LOCATION must be a valid location identifier (got '${LOCATION}')."
    bq show "${PROJECT_ID}:${dataset_name}" || \
      bq mk --dataset --location="${LOCATION}" "${PROJECT_ID}:${dataset_name}"
    ;;
  update-staging-table)
    [[ $# -eq 2 ]] || fail "usage: update-staging-table <schema_path> <staging_table>"
    schema_path="$1"
    staging_table="$2"
    [[ "${staging_table}" =~ ^[A-Za-z0-9_]+$ ]] \
      || fail "invalid staging table name '${staging_table}'."
    [[ -f "${schema_path}" && -r "${schema_path}" ]] \
      || fail "schema file '${schema_path}' does not exist or is not readable."
    [[ -d "${workspace_dir}" ]] \
      || fail "workspace directory '${workspace_dir}' does not exist."
    rendered_schema="${workspace_dir}/staging_schema.json"
    [[ ! "${schema_path}" -ef "${rendered_schema}" ]] \
      || fail "rendered schema path '${rendered_schema}' must differ from input '${schema_path}'."
    sed -e "s/@INFRA_PREFIX@/${_INFRA_PREFIX}/g" < "${schema_path}" > "${rendered_schema}"
    if grep -q -e '@INFRA_PREFIX@' -- "${rendered_schema}"; then
      fail "_INFRA_PREFIX was not applied to the staging schema."
    fi
    # Drop and recreate so schema updates always take effect (bq mk --force is a no-op).
    bq --project_id="${PROJECT_ID}" rm -f "${dataset_name}.${staging_table}"
    bq --project_id="${PROJECT_ID}" mk \
      --external_table_definition="${rendered_schema}" \
      "${dataset_name}.${staging_table}"
    ;;
  run-ingestion)
    [[ $# -eq 1 ]] || fail "usage: run-ingestion <sql_path>"
    sql_path="$1"
    [[ -f "${sql_path}" && -r "${sql_path}" ]] \
      || fail "SQL file '${sql_path}' does not exist or is not readable."
    [[ -d "${workspace_dir}" ]] \
      || fail "workspace directory '${workspace_dir}' does not exist."
    rendered_sql="${workspace_dir}/ingest.sql"
    [[ ! "${sql_path}" -ef "${rendered_sql}" ]] \
      || fail "rendered SQL path '${rendered_sql}' must differ from input '${sql_path}'."
    sed -e "s/@PROJECT_ID@/${PROJECT_ID}/g" \
        -e "s/@DATASET_NAME@/${dataset_name}/g" \
        < "${sql_path}" > "${rendered_sql}"
    if grep -qE -e '@(PROJECT_ID|DATASET_NAME)@' -- "${rendered_sql}"; then
      fail "placeholders were not applied to ingest.sql."
    fi
    bq query --use_legacy_sql=false --project_id="${PROJECT_ID}" < "${rendered_sql}"
    ;;
  *)
    fail "unknown action '${action}' (expected ensure-dataset|update-staging-table|run-ingestion)."
    ;;
esac
