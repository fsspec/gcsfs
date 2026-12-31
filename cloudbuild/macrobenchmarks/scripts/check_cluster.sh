#!/usr/bin/env bash
# check-cluster: in shared-cluster mode, verify connectivity, JobSet CRD
# availability, the namespace permissions the pipeline uses, and that the Kueue
# LocalQueue and pod Kubernetes service account exist, before any bucket is
# created or workload is queued.
# No-ops in ephemeral CPU mode.
set -eE
source "$(dirname "$0")/lib.sh"
trap 'record_failure check-cluster' ERR
skip_if_failed
source "${BUILD_VARS_FILE}" || { record_failure check-cluster; exit 1; }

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

# What the pipeline does in the namespace: Helm (HELM_DRIVER=configmap) keeps
# its release state in ConfigMaps and creates and deletes the chart's JobSet,
# ConfigMaps and Service; the wait loop reads the JobSet; run-workload lists the
# pods. A missing verb otherwise shows up late: without get on jobsets the wait
# loop polls until the queue deadline.
REQUIRED_PERMISSIONS=(
  "create jobsets.jobset.x-k8s.io" "get jobsets.jobset.x-k8s.io"
  "list jobsets.jobset.x-k8s.io" "delete jobsets.jobset.x-k8s.io"
  "create services" "get services" "list services" "delete services"
  "create configmaps" "get configmaps" "list configmaps"
  "update configmaps" "delete configmaps"
  "get pods" "list pods"
)
MISSING_PERMISSIONS=()
for permission in "${REQUIRED_PERMISSIONS[@]}"; do
  # Unquoted on purpose: "<verb> <resource>" is two arguments.
  # shellcheck disable=SC2086
  answer=$(kubectl auth can-i ${permission} 2>&1 || true)
  # Allowed only when one output line is exactly "yes": kubectl may add
  # warnings on stderr, and a denial can carry a reason after "no".
  if ! grep -qx "yes" <<< "${answer}"; then
    MISSING_PERMISSIONS+=("${permission} (kubectl auth can-i returned: '${answer}')")
  fi
done
if (( ${#MISSING_PERMISSIONS[@]} > 0 )); then
  echo "ERROR: missing permissions in namespace ${K8S_NAMESPACE} on cluster ${CLUSTER_NAME}:" >&2
  printf '  %s\n' "${MISSING_PERMISSIONS[@]}" >&2
  record_failure check-cluster
  exit 1
fi

# A JobSet labeled with a LocalQueue that does not exist stays suspended until
# the queue deadline. Reading LocalQueues is not a required permission, so the
# lookup is skipped without it.
if [[ -n "${_KUEUE_QUEUE:-}" ]]; then
  if [[ "$(kubectl auth can-i get localqueues.kueue.x-k8s.io 2>/dev/null || true)" == "yes" ]]; then
    if ! QUEUE_LOOKUP=$(kubectl get localqueues.kueue.x-k8s.io "${_KUEUE_QUEUE}" -o name 2>&1); then
      if printf '%s\n' "${QUEUE_LOOKUP}" | grep -qiE 'notfound|not found'; then
        echo "ERROR: Kueue LocalQueue '${_KUEUE_QUEUE}' does not exist in namespace ${K8S_NAMESPACE} on cluster ${CLUSTER_NAME}: ${QUEUE_LOOKUP}" >&2
        record_failure check-cluster
        exit 1
      fi
      echo "WARNING: could not look up Kueue LocalQueue '${_KUEUE_QUEUE}' in namespace ${K8S_NAMESPACE}: ${QUEUE_LOOKUP}" >&2
    fi
  else
    echo "No permission to read Kueue LocalQueues in namespace ${K8S_NAMESPACE}; skipping the check that '${_KUEUE_QUEUE}' exists."
  fi
fi

# Pods that name a service account that does not exist are never created, so
# the JobSet would sit without pods until the queue deadline. Reading service
# accounts is not a required permission, so the lookup is skipped without it.
K8S_SERVICE_ACCOUNT="${_K8S_SERVICE_ACCOUNT:-default}"
if [[ "${K8S_SERVICE_ACCOUNT}" != "default" ]]; then
  if [[ "$(kubectl auth can-i get serviceaccounts 2>/dev/null || true)" == "yes" ]]; then
    if ! SERVICE_ACCOUNT_LOOKUP=$(kubectl get serviceaccounts "${K8S_SERVICE_ACCOUNT}" -o name 2>&1); then
      if printf '%s\n' "${SERVICE_ACCOUNT_LOOKUP}" | grep -qiE 'notfound|not found'; then
        echo "ERROR: Kubernetes service account '${K8S_SERVICE_ACCOUNT}' does not exist in namespace ${K8S_NAMESPACE} on cluster ${CLUSTER_NAME}: ${SERVICE_ACCOUNT_LOOKUP}" >&2
        record_failure check-cluster
        exit 1
      fi
      echo "WARNING: could not look up Kubernetes service account '${K8S_SERVICE_ACCOUNT}' in namespace ${K8S_NAMESPACE}: ${SERVICE_ACCOUNT_LOOKUP}" >&2
    fi
  else
    echo "No permission to read service accounts in namespace ${K8S_NAMESPACE}; skipping the check that '${K8S_SERVICE_ACCOUNT}' exists."
  fi
fi

echo "Cluster ${CLUSTER_NAME} (namespace ${K8S_NAMESPACE}) ready for JobSets."
