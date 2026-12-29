#!/bin/bash
# Wait for SSH on a GCE VM via internal IP, dumping serial port 1 on timeout.
#
# Usage: wait_for_ssh.sh <VM_NAME> <ZONE> [PROJECT_ID]
#
# Optional environment variables:
#   SSH_KEY_FILE       Path to the SSH private key (default: /workspace/.ssh/google_compute_engine)
#   SSH_MAX_ATTEMPTS   Number of SSH attempts before failing (default: 10)
#   SSH_SLEEP_SECONDS  Seconds to sleep between attempts (default: 15)
set -euo pipefail

VM_NAME="$1"
ZONE="$2"
PROJECT_ID="${3:-}"
SSH_KEY_FILE="${SSH_KEY_FILE:-/workspace/.ssh/google_compute_engine}"
MAX_ATTEMPTS="${SSH_MAX_ATTEMPTS:-10}"
SLEEP_SECONDS="${SSH_SLEEP_SECONDS:-15}"

PROJECT_ARGS=()
if [[ -n "$PROJECT_ID" ]]; then
  PROJECT_ARGS=(--project="$PROJECT_ID")
fi

for ((i = 1; i <= MAX_ATTEMPTS; i++)); do
  if gcloud compute ssh "$VM_NAME" \
    "${PROJECT_ARGS[@]+"${PROJECT_ARGS[@]}"}" \
    --zone="$ZONE" \
    --internal-ip \
    --ssh-key-file="$SSH_KEY_FILE" \
    --ssh-flag="-oConnectTimeout=15" \
    --ssh-flag="-oBatchMode=yes" \
    --command="echo VM is ready";
  then
    exit 0
  fi
  echo "Waiting for VM ${VM_NAME} to become available... (attempt ${i}/${MAX_ATTEMPTS})"
  if (( i < MAX_ATTEMPTS )); then
    sleep "$SLEEP_SECONDS"
  fi
done

echo "ERROR: Timed out waiting for SSH on VM ${VM_NAME} after ${MAX_ATTEMPTS} attempts." >&2
echo "=== Serial port 1 tail for ${VM_NAME} ===" >&2
(gcloud compute instances get-serial-port-output "$VM_NAME" \
  "${PROJECT_ARGS[@]+"${PROJECT_ARGS[@]}"}" \
  --zone="$ZONE" \
  --port=1 2>&1 || true) | tail -n 100 >&2 || true
exit 1
