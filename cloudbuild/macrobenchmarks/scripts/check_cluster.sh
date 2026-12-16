#!/usr/bin/env bash
# check-cluster: in shared-cluster mode, verify connectivity, JobSet CRD
# availability, and permission to create JobSets before running workloads.
# No-ops in ephemeral CPU mode.
set -eE
source "$(dirname "$0")/lib.sh"
trap 'record_failure check-cluster' ERR
skip_if_failed
source "${BUILD_VARS_FILE}"

if [[ "${SHARED_CLUSTER:-false}" != "true" ]]; then
  echo "Ephemeral cluster mode; skipping check-cluster."
  exit 0
fi

connect_cluster

if ! JOBSET_API=$(kubectl get --raw /apis/jobset.x-k8s.io/v1alpha2 2>&1) \
    || ! printf '%s\n' "${JOBSET_API}" | grep -q '"name"[[:space:]]*:[[:space:]]*"jobsets"'; then
  echo "ERROR: JobSet API jobset.x-k8s.io/v1alpha2 (jobsets.jobset.x-k8s.io) is not available on cluster ${CLUSTER_NAME}." >&2
  record_failure check-cluster
  exit 1
fi

CAN_CREATE=$(kubectl auth can-i create jobsets.jobset.x-k8s.io 2>&1 || true)
if [[ "${CAN_CREATE}" != "yes" ]]; then
  echo "ERROR: missing permission to create jobsets.jobset.x-k8s.io in namespace ${K8S_NAMESPACE} (kubectl auth can-i returned: '${CAN_CREATE}')." >&2
  record_failure check-cluster
  exit 1
fi

echo "Cluster ${CLUSTER_NAME} (namespace ${K8S_NAMESPACE}) ready for JobSets."
