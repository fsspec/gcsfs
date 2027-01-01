#!/bin/bash
# Wait for SSH on a GCE VM via internal IP, dumping serial port 1 on timeout.
#
# Usage: wait_for_ssh.sh <VM_NAME> <ZONE> [PROJECT_ID]
#
# Optional environment variables:
#   SSH_KEY_FILE         Path to the SSH private key (default: /workspace/.ssh/google_compute_engine)
#   SSH_MAX_ATTEMPTS     Number of SSH attempts before failing (default: 10)
#   SSH_SLEEP_SECONDS    Seconds to sleep between attempts (default: 15)
#   SSH_ATTEMPT_TIMEOUT  Per-attempt hard timeout in seconds (default: 45)
set -euo pipefail

VM_NAME="$1"
ZONE="$2"
PROJECT_ID="${3:-}"
SSH_KEY_FILE="${SSH_KEY_FILE:-/workspace/.ssh/google_compute_engine}"
MAX_ATTEMPTS="${SSH_MAX_ATTEMPTS:-10}"
SLEEP_SECONDS="${SSH_SLEEP_SECONDS:-15}"
ATTEMPT_TIMEOUT="${SSH_ATTEMPT_TIMEOUT:-45}"

PROJECT_ARGS=()
if [[ -n "$PROJECT_ID" ]]; then
  PROJECT_ARGS=(--project="$PROJECT_ID")
fi

# Wrap each attempt in `timeout` (without --foreground so it signals the entire
# process group): `gcloud compute ssh --internal-ip` runs an initial
# PreliminarilyVerifyInstance probe that omits --ssh-flag options, so
# -oConnectTimeout/-oBatchMode alone cannot bound a stalled handshake.
for ((i = 1; i <= MAX_ATTEMPTS; i++)); do
  if timeout --kill-after=5 "$ATTEMPT_TIMEOUT" \
    gcloud compute ssh "$VM_NAME" \
    "${PROJECT_ARGS[@]+"${PROJECT_ARGS[@]}"}" \
    --zone="$ZONE" \
    --internal-ip \
    --ssh-key-file="$SSH_KEY_FILE" \
    --ssh-flag="-oConnectTimeout=15" \
    --ssh-flag="-oBatchMode=yes" \
    --command="echo VM is ready" < /dev/null;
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
(timeout --kill-after=5 30 gcloud compute instances get-serial-port-output "$VM_NAME" \
  "${PROJECT_ARGS[@]+"${PROJECT_ARGS[@]}"}" \
  --zone="$ZONE" \
  --port=1 2>&1 || true) | tail -n 100 >&2 || true
exit 1
