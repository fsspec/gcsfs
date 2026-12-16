#!/usr/bin/env bash
# cleanup-helm: uninstall the workload release (best-effort).
if [[ "${_SKIP_CLEANUP}" == "true" ]]; then
  echo "Skipping cleanup-helm as requested."
  exit 0
fi
source "$(dirname "$0")/lib.sh"
source "${BUILD_VARS_FILE}"
install_helm || true
if connect_cluster; then
  helm_uninstall_retry "$RUN_ID"
  # Best-effort: the seed release is normally uninstalled by the seed-checkpoint
  # step; clean up here in case that step failed mid-way.
  helm_uninstall_retry "${SEED_RELEASE:-${RUN_ID}-s}"
fi
