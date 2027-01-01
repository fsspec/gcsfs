#!/usr/bin/env bash
set -euo pipefail

export PIP_RETRIES=5
export PIP_DEFAULT_TIMEOUT=60

# Retry transient mirror/network failures (apt mirror 404s, GitHub SSL timeouts).
retry() {
  local max_attempts="${SETUP_RETRY_ATTEMPTS:-3}"
  local delay="${SETUP_RETRY_SLEEP_SECONDS:-10}"
  local attempt=1
  local rc=0
  while true; do
    rc=0
    "$@" && return 0 || rc=$?
    if (( attempt >= max_attempts )); then
      return "$rc"
    fi
    # Log only the command name (never full args, which may contain credentialed URLs).
    echo "Command '$1' failed (attempt ${attempt}/${max_attempts}, exit ${rc}), retrying in ${delay}s" >&2
    sleep "$delay"
    delay=$((delay * 2))
    attempt=$((attempt + 1))
  done
}

source "$HOME/ssb_cloudbuild.env"
cd "$HOME/gcsfs"

retry bash -c 'sudo apt-get update >/dev/null && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y python3-pip python3-venv git >/dev/null'
python3 -m venv env
source env/bin/activate
retry pip install --upgrade pip >/dev/null

# Manual gcloud builds submit omits .git, which leaves hatch-vcs without a version.
if [[ ! -d .git ]]; then
  export SETUPTOOLS_SCM_PRETEND_VERSION="0.0.0"
fi
retry pip install -e . >/dev/null
retry pip install -r "gcsfs/tests/perf/subsystembenchmarks/requirements-cpu.txt" \
  -r "gcsfs/tests/perf/subsystembenchmarks/$GROUP/requirements.txt" >/dev/null

if [[ "${GROUP}" == "checkpointing/pytorch_lightning" || "${GROUP}" == "checkpointing/ray_pytorch" ]]; then
  STAGE_MODEL_ID="${MODEL_ID:-}"
  if [[ -z "${STAGE_MODEL_ID}" ]]; then
    STAGE_MODEL_ID=$(python -c 'import sys, yaml
with open(sys.argv[1]) as f:
    print((yaml.safe_load(f) or {}).get("common", {}).get("model_id", ""))' \
      "gcsfs/tests/perf/subsystembenchmarks/${GROUP}/configs.yaml")
  fi
  if [[ "${STAGE_MODEL_ID}" == gs://* ]]; then
    echo "Staging legacy checkpointing model from GCS: $STAGE_MODEL_ID"
    DIR_NAME=$(basename "${STAGE_MODEL_ID%/}")
    LOCAL_MODEL_PATH="/tmp/$DIR_NAME"
    if [[ ! -d "$LOCAL_MODEL_PATH" ]]; then
      echo "Installing standalone gcloud CLI..."
      # Install in /tmp/gcloud-install
      mkdir -p /tmp/gcloud-install
      (
        cd /tmp/gcloud-install
        curl -fsSL --retry 3 --connect-timeout 15 --max-time 300 -O https://dl.google.com/dl/cloudsdk/channels/rapid/downloads/google-cloud-cli-linux-x86_64.tar.gz
        tar -xf google-cloud-cli-linux-x86_64.tar.gz
      )
      GCLOUD="/tmp/gcloud-install/google-cloud-sdk/bin/gcloud"

      echo "Downloading model from GCS to $LOCAL_MODEL_PATH..."
      # gcloud storage cp -r gs://bucket/dir /tmp/ will create /tmp/dir/
      $GCLOUD storage cp -r "${STAGE_MODEL_ID%/}" /tmp/
      echo "Download complete."

      # Clean up gcloud installation to free space
      rm -rf /tmp/gcloud-install
    else
      echo "Model already exists at $LOCAL_MODEL_PATH, skipping download."
    fi
  fi
fi

read -r -a REQUIREMENT_SPECS <<< "$REQUIREMENTS_OVERRIDE"
if ((${#REQUIREMENT_SPECS[@]})); then
  # Resolve any dependencies needed by the override, then reinstall only the
  # requested packages in case an existing installation has the same version.
  retry pip install -- "${REQUIREMENT_SPECS[@]}"
  retry pip install --no-deps --force-reinstall -- "${REQUIREMENT_SPECS[@]}"
fi
REQUIREMENTS_OVERRIDE="${REQUIREMENT_SPECS[*]}"
REQUIREMENTS_RESOLVED=$(pip list --format=json)
{
  printf 'export GCSFS_SUBSYSTEM_REQUIREMENTS_OVERRIDE=%q\n' "$REQUIREMENTS_OVERRIDE"
  printf 'export GCSFS_SUBSYSTEM_REQUIREMENTS_RESOLVED=%q\n' "$REQUIREMENTS_RESOLVED"
} >> "$HOME/ssb_cloudbuild.env"
