#!/usr/bin/env bash
# Shared helpers for the macrobenchmarks run-pipeline step scripts.
#
# Each step of ../macrobenchmarks-cloudbuild.yaml invokes one script in this
# directory. Cloud Build substitutions reach the scripts as environment
# variables (wired through each step's `env:` block) because Cloud Build does
# not substitute ${...} inside a file read from disk -- so the scripts read
# e.g. ${_ZONE} and ${PROJECT_ID} as ordinary env vars.

# Cross-step state files live on the /workspace volume that Cloud Build shares
# between steps. The defaults are overridable so the scripts can be exercised
# outside Cloud Build (e.g. unit tests) without writing to /workspace.
WORKSPACE_DIR="${WORKSPACE_DIR:-/workspace}"
FAILED_FILE="${FAILED_FILE:-${WORKSPACE_DIR}/FAILED}"
BUILD_VARS_FILE="${BUILD_VARS_FILE:-${WORKSPACE_DIR}/build_vars.env}"

# Default the workload in one place so every step script agrees when it is
# unset/empty, then normalize the legacy name so existing callers or triggers
# passing _WORKLOAD=hf-pytorch-lightning-cpu continue to work without breaking.
_WORKLOAD="${_WORKLOAD:-hf-datasets-pytorch-lightning}"
if [[ "${_WORKLOAD}" == "hf-pytorch-lightning-cpu" ]]; then
  _WORKLOAD="hf-datasets-pytorch-lightning"
fi

# Object state the Rapid Cache Ultra (RCU) bucket types measure reads from:
# z (written RAPID), warm (STANDARD, ingested into the cache before the run) or
# cold (STANDARD, never read in the cache zone). Empty for the other types.
RCU_STATE=""
if [[ "${_BUCKET_TYPE:-}" == *_rcu_* ]]; then
  RCU_STATE="${_BUCKET_TYPE##*_rcu_}"
fi
# By default, gcsfs writes STANDARD objects over HTTP to RCU buckets; *_rcu_z
# opts in via FSSPEC_GCS_RCU_RAPID_WRITE="true" so writes stay RAPID.
RCU_RAPID_WRITE=false
if [[ "${RCU_STATE}" == "z" ]]; then
  RCU_RAPID_WRITE=true
fi

# Record a step id in the failure ledger. The allowFailure provisioning steps
# append here on error so the final check-failure step can fail the build with
# the list of culprits.
record_failure() {
  echo "$1" >> "${FAILED_FILE}"
}

# Short-circuit the rest of a step when an earlier step already failed. Cloud
# Build keeps running later steps after an allowFailure step fails; this turns
# them into no-ops instead of compounding the failure.
skip_if_failed() {
  if [[ -f "${FAILED_FILE}" ]]; then
    echo "Skipping: previous step failed"
    exit 0
  fi
}

# Helm release the helm steps install, pinned with its SHA-256 so the build
# only ever runs this exact binary. To bump: set HELM_VERSION and copy the
# digest from https://get.helm.sh/helm-${HELM_VERSION}-linux-amd64.tar.gz.sha256sum
# (cross-check it against the GitHub release notes).
HELM_VERSION="v4.3.3"
HELM_SHA256="6cdf79e68da335e67f615c89c9ff090ff4733dbfef5ee8fd5f93ffbdd7460656"

# Put the pinned helm first on PATH. Downloads the release tarball, verifies it
# against HELM_SHA256 and only then unpacks it; returns non-zero (with no new
# helm on PATH and the temp dir removed) on any failure. A no-op when the pinned
# helm is already on PATH.
install_helm() {
  if [[ "$(helm version --template '{{.Version}}' 2>/dev/null)" == "${HELM_VERSION}" ]]; then
    return 0
  fi
  local tarball="helm-${HELM_VERSION}-linux-amd64.tar.gz" dir
  dir="$(mktemp -d)" || return 1
  if ! curl -fsSL --connect-timeout 15 --max-time 60 --retry 3 --retry-max-time 120 -o "${dir}/${tarball}" "https://get.helm.sh/${tarball}"; then
    rm -rf "${dir}"
    return 1
  fi
  if ! echo "${HELM_SHA256}  ${dir}/${tarball}" | sha256sum -c --quiet - >/dev/null 2>&1; then
    echo "ERROR: ${tarball} does not match the pinned SHA-256 checksum" >&2
    rm -rf "${dir}"
    return 1
  fi
  if ! tar -xzf "${dir}/${tarball}" -C "${dir}" linux-amd64/helm; then
    rm -rf "${dir}"
    return 1
  fi
  rm -f "${dir}/${tarball}"
  export PATH="${dir}/linux-amd64:${PATH}"
}

# Create a per-run bucket per _BUCKET_TYPE (regional | zonal-RAPID | hns |
# regional or HNS with a Rapid Cache Ultra cache). The RCU buckets are
# throwaway, so soft delete is off: deleted objects free their storage right away.
create_typed_bucket() {
  local bucket="$1"
  case "${_BUCKET_TYPE}" in
    regional)
      gcloud storage buckets create "gs://$bucket" --project="${PROJECT_ID}" --location="$REGION" --uniform-bucket-level-access ;;
    zonal)
      gcloud storage buckets create "gs://$bucket" --project="${PROJECT_ID}" --location="$REGION" --placement="${_ZONE}" --default-storage-class=RAPID --enable-hierarchical-namespace --uniform-bucket-level-access ;;
    hns)
      gcloud storage buckets create "gs://$bucket" --project="${PROJECT_ID}" --location="$REGION" --enable-hierarchical-namespace --uniform-bucket-level-access ;;
    standard_rcu_*)
      gcloud storage buckets create "gs://$bucket" --project="${PROJECT_ID}" --location="$REGION" --uniform-bucket-level-access --soft-delete-duration=0
      create_rapid_cache "$bucket" ;;
    hns_rcu_*)
      gcloud storage buckets create "gs://$bucket" --project="${PROJECT_ID}" --location="$REGION" --enable-hierarchical-namespace --uniform-bucket-level-access --soft-delete-duration=0
      create_rapid_cache "$bucket" ;;
    *)
      echo "ERROR: unknown _BUCKET_TYPE='${_BUCKET_TYPE}' (expected regional|zonal|hns|{standard,hns}_rcu_{z,warm,cold})" >&2
      return 1 ;;
  esac
}

# Add an admit-on-first-miss Rapid Cache Ultra cache in ${_ZONE}, the zone of
# the workload node pool, and wait until it is running: gcsfs only uses the RCU
# data path while it is. Creation is tried up to 3 times.
create_rapid_cache() {
  local bucket="$1" attempt=0 output state="" i
  until output=$(gcloud alpha storage buckets rapid-caches create "gs://$bucket" "${_ZONE}" --project="${PROJECT_ID}" \
      --cache-type=rapid-cache-ultra --admission-policy=admit-on-first-miss --no-async --quiet 2>&1); do
    echo "$output" >&2
    # An earlier attempt may have created the cache before it failed.
    if (( attempt > 0 )) && grep -qi "already exists" <<< "$output"; then
      break
    fi
    attempt=$((attempt + 1))
    if (( attempt >= 3 )); then
      echo "ERROR: could not create a rapid cache for gs://$bucket in ${_ZONE} after $attempt attempts." >&2
      return 1
    fi
    echo "Rapid cache create failed for gs://$bucket in ${_ZONE} (attempt $attempt/3), retrying..." >&2
    sleep $((RANDOM % 8 + 3))
  done
  echo "$output"
  for i in 1 2 3 4 5 6 7 8 9 10; do
    # A failed describe counts as not running yet.
    state=$(gcloud alpha storage buckets rapid-caches describe "$bucket/${_ZONE}" --project="${PROJECT_ID}" --format="value(state)" || true)
    [ "${state,,}" = running ] && return 0
    sleep 30
  done
  echo "ERROR: rapid cache $bucket/${_ZONE} is '$state', not running." >&2
  return 1
}

# Ensure the persistent HNS results bucket exists and is co-located with
# <location> (where BigQuery ingestion creates its dataset). Prints errors to
# stderr and returns non-zero on missing location, mismatch, or create failure
# (surfacing describe stderr when create also fails).
# Usage: ensure_results_bucket <bucket> <project> <location>
ensure_results_bucket() {
  local LC_ALL=C bucket="$1" project="$2" location="$3" existing_loc want_loc err_file rc
  if [[ -z "${location}" ]]; then
    echo "ERROR: LOCATION is required to create or verify gs://${bucket}." >&2
    return 1
  fi
  err_file=$(mktemp "${TMPDIR:-/tmp}/bucket-describe-err.XXXXXX") || return 1
  if existing_loc=$(gcloud storage buckets describe "gs://${bucket}" --project="${project}" --format="value(location)" 2>"${err_file}"); then
    rm -f "${err_file}"
    existing_loc="${existing_loc,,}"
    want_loc="${location,,}"
    if [[ "${existing_loc}" != "${want_loc}" ]]; then
      echo "ERROR: results bucket gs://${bucket} is in '${existing_loc}' but this build's LOCATION is '${want_loc}'; ingestion (dataset in ${location}) cannot read it. Run from a ${location} worker pool or use a different _INFRA_PREFIX." >&2
      return 1
    fi
    echo "Results bucket gs://${bucket} already exists in ${existing_loc}"
  elif gcloud storage buckets create "gs://${bucket}" --project="${project}" \
      --location="${location}" --enable-hierarchical-namespace --uniform-bucket-level-access; then
    rm -f "${err_file}"
  else
    rc=$?
    if [[ -s "${err_file}" ]]; then
      cat "${err_file}" >&2 || true
    fi
    rm -f "${err_file}"
    return "${rc}"
  fi
}

# Best-effort delete of a per-run bucket of any type: its objects first, then
# its Rapid Cache Ultra caches (disable runs async), then the bucket. The bucket
# delete fails while a disable is still running; cleanup-leaked-resources
# retries it in a later build.
delete_bucket_and_caches() {
  local bucket="$1" cache_id
  # An empty name would make the commands below act on every bucket (gs://).
  [ -n "$bucket" ] || return 1
  gcloud storage rm --recursive --project="${PROJECT_ID}" "gs://$bucket" || true
  while read -r cache_id _; do
    [ -n "$cache_id" ] || continue
    gcloud alpha storage buckets rapid-caches disable "$cache_id" --project="${PROJECT_ID}" --quiet || true
  done <<< "$(gcloud alpha storage buckets rapid-caches list "gs://$bucket" --project="${PROJECT_ID}" --format="value(id,state)" || true)"
  gcloud storage buckets delete "gs://$bucket" --project="${PROJECT_ID}" --quiet || true
}

# Best-effort delete of all firewall rules attached to <network> in PROJECT_ID.
# Filters server-side by network suffix and re-checks the exact network basename
# client-side (matching both bare names and full self-link URLs).
delete_network_firewalls() {
  local LC_ALL=C network="${1:-}" fw_name fw_net
  local -a FIREWALLS=()
  [[ "$network" =~ ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ ]] || return 1
  while IFS=$'\t ' read -r fw_name fw_net _; do
    if [[ -n "$fw_name" && -n "$fw_net" && "${fw_net##*/}" == "$network" ]]; then
      FIREWALLS+=("$fw_name")
    fi
  done < <(gcloud compute firewall-rules list --project="${PROJECT_ID}" --filter="network~'/networks/${network}$'" --format="value(name,network)" < /dev/null || true)
  if (( ${#FIREWALLS[@]} > 0 )); then
    echo "Deleting firewall rules: ${FIREWALLS[*]}"
    gcloud compute firewall-rules delete "${FIREWALLS[@]}" --project="${PROJECT_ID}" --quiet < /dev/null || true
  fi
}

# Copy _DATASET_PATH into the per-run dataset bucket with gcloud, which writes
# STANDARD objects (RAPID on a zonal bucket).
copy_dataset_into_run_bucket() {
  # Guard against empty/non-GCS paths so "${_DATASET_PATH%/}/*" cannot become
  # a local path such as "/*" if a caller skips init_variables.sh or drops the env var.
  if [[ "${_DATASET_PATH:-}" != gs://[!/]* ]]; then
    echo "ERROR: _DATASET_PATH must be a gs:// bucket path (got '${_DATASET_PATH:-}')." >&2
    return 1
  fi
  local src_object_path
  src_object_path=$(echo "${_DATASET_PATH}" | sed -E 's#^gs://[^/]+/?##')
  src_object_path="${src_object_path%/}"
  if [ "${_BUCKET_TYPE}" = "zonal" ] || [ "${DATASET_SRC_IS_RAPID:-no}" = "yes" ]; then
    # RAPID (zonal) objects lack the server-side rewrite rsync uses, so daisy-chain
    # (download+reupload).
    ulimit -n 65536
    # `cp --recursive` on a directory/bucket source without a trailing wildcard
    # copies the source's own name into the destination (e.g. _DATASET_PATH
    # "gs://bucket" would land at "gs://DATASET_BUCKET/bucket/..."); "/*" copies
    # the source's contents directly into the target prefix (with trailing slash).
    CLOUDSDK_STORAGE_PROCESS_COUNT=16 CLOUDSDK_STORAGE_THREAD_COUNT=16 \
    CLOUDSDK_STORAGE_ATTEMPT_GRPC_DIRECT_PATH=False \
      gcloud storage cp --recursive --daisy-chain "${_DATASET_PATH%/}/*" "gs://${DATASET_BUCKET}/${src_object_path:+${src_object_path}/}"
  else
    # Regional/HNS support server-side copy; rsync mirrors the source into the dest.
    gcloud storage rsync --recursive "${_DATASET_PATH}" "gs://${DATASET_BUCKET}/${src_object_path}"
  fi
}

# Fail unless every object at PATH (an object or a prefix) has storage class
# CLASS. Lists the objects instead of describing each one: a GET from the cache
# zone could start ingesting the object.
verify_storage_class() {
  local path="$1" want="$2" listing
  listing=$(gcloud storage objects list "${path}**" --format="value(name,storage_class)")
  if [ -z "$listing" ]; then
    echo "ERROR: no objects at $path." >&2
    return 1
  fi
  if awk -F'\t' -v want="$want" '$2 != want' <<< "$listing" | grep .; then
    echo "ERROR: the objects above at $path are not $want." >&2
    return 1
  fi
  echo "All $(wc -l <<< "$listing") objects at $path are $want."
}

# Fail unless every object at PATH was written as RAPID; skip cleanly when no
# objects exist (possible on short Ray runs). Objects still in RAPID pass
# directly; objects that GCS later transitioned to STANDARD in the background
# pass when storage_class_update_time is strictly later than creation_time.
# Direct STANDARD writes have equal timestamps and fail.
verify_written_as_rapid() {
  local path="$1" listing
  if ! listing=$(gcloud storage objects list "${path}**" \
    --format="value(name,storage_class,creation_time,storage_class_update_time)"); then
    return 1
  fi
  if [ -z "$listing" ]; then
    echo "No objects at $path; skipping RAPID save check."
    return 0
  fi
  if ! awk -F'\t' -v path="$path" '
    $2 == "RAPID" { rapid++; next }
    $2 == "STANDARD" && $3 != "" && $4 > $3 { next }
    { print; bad = 1 }
    END {
      if (bad) exit 1
      printf "All %d objects at %s were written as RAPID (%d RAPID, %d transitioned to STANDARD).\n", NR, path, rapid + 0, NR - (rapid + 0)
    }' <<< "$listing"; then
    echo "ERROR: the objects above at $path were not written as RAPID." >&2
    return 1
  fi
}

# Run ../rcu/prepare.py with the given arguments in a Job on the workload node
# pool, which is in ${_ZONE} (the RCU cache zone), and wait for it.
# Usage: run_rcu_job <name> <prepare.py args...>
run_rcu_job() {
  local job="${RUN_ID}-rcu-$1" status="" i
  shift
  gcloud container clusters get-credentials "$CLUSTER_NAME" --zone="${CLUSTER_LOCATION:-${_ZONE}}" --project="${PROJECT_ID}"
  kubectl create configmap "$job" --from-file=prepare.py="$(dirname "${BASH_SOURCE[0]}")/../rcu/prepare.py"
  kubectl apply -f - <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: $job
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      serviceAccountName: default
      nodeSelector:
        cloud.google.com/gke-nodepool: "${_MACHINE_TYPE}"
      containers:
        - name: prepare
          image: "${_IMAGE}"
          command:
            - bash
            - -c
            - 'pip3 install --no-cache-dir \$REQUIREMENTS && python3 /rcu/prepare.py "\$@"'
            - prepare
          args:
$(printf '            - "%s"\n' "$@")
          env:
            - name: REQUIREMENTS
              value: "${_REQUIREMENTS}"
          volumeMounts:
            - name: rcu
              mountPath: /rcu
      volumes:
        - name: rcu
          configMap:
            name: $job
EOF
  for ((i = 0; i < 360; i++)); do
    status=$(kubectl get job "$job" -o jsonpath='{.status.succeeded}/{.status.failed}' || true)
    [[ "$status" == 1/* || "$status" == */1 ]] && break
    sleep 10
  done
  kubectl logs "job/$job" || true
  if [[ "$status" != 1/* ]]; then
    echo "ERROR: Job $job did not succeed (succeeded/failed: '$status')." >&2
    return 1
  fi
}

# Authenticate kubectl to the target GKE cluster. In shared-cluster mode,
# target CLUSTER_PROJECT / CLUSTER_LOCATION, scope the context to K8S_NAMESPACE,
# and store Helm releases in ConfigMaps (no cluster-wide Secrets access needed).
connect_cluster() {
  local kubeconfig_dir
  kubeconfig_dir=$(mktemp -d "${TMPDIR:-/tmp}/kubeconfig.XXXXXX") || return 1
  export KUBECONFIG="${kubeconfig_dir}/config"
  if [[ "${SHARED_CLUSTER:-false}" == "true" ]]; then
    gcloud container clusters get-credentials "${CLUSTER_NAME}" --location="${CLUSTER_LOCATION}" --project="${CLUSTER_PROJECT}" || return 1
    kubectl config set-context --current --namespace="${K8S_NAMESPACE}" || return 1
    export HELM_DRIVER=configmap
  else
    gcloud container clusters get-credentials "${CLUSTER_NAME}" --zone="${CLUSTER_LOCATION:-${_ZONE}}" --project="${PROJECT_ID}" || return 1
  fi
}

shared_workload_helm_args() {
  local acc="${1:-${_ACCELERATOR:-}}"
  SHARED_HELM_ARGS=(
    --set gcsfs.datasetPath="${RUN_DATASET_PATH:-${_DATASET_PATH}}"
    --set gcsfs.rcuRapidWrite="${RCU_RAPID_WRITE}"
    --set workload.modelId="${_MODEL_ID}"
    --set-string workload.image="${_IMAGE}"
    --set-string workload.hfToken="${_HF_TOKEN}"
    --set workload.nodes="${_NODES}"
    --set workload.ranksPerNode="${_RANKS_PER_NODE}"
    --set-literal workload.requirements="${_REQUIREMENTS}"
    --set workload.trainingStrategy="${_TRAINING_STRATEGY}"
    --set workload.tensorParallelSize="${_TENSOR_PARALLEL_SIZE}"
    --set workload.dataParallelSize="${_DATA_PARALLEL_SIZE}"
    --set workload.epochs="${_EPOCHS}"
    --set workload.shuffleBufferSize="${_SHUFFLE_BUFFER_SIZE}"
    --set workload.shuffleMaxBufferInputShards="${_SHUFFLE_MAX_BUFFER_INPUT_SHARDS}"
    --set workload.dataloaderPrefetchFactor="${_DATALOADER_PREFETCH_FACTOR}"
    --set workload.dataloaderWorkers="${_DATALOADER_WORKERS}"
    --set workload.torchDistributedTimeoutSeconds="${TORCH_DISTRIBUTED_TIMEOUT_SECONDS:-${_TORCH_DISTRIBUTED_TIMEOUT_SECONDS:-900}}"
    --set-string serviceAccount="${_K8S_SERVICE_ACCOUNT:-default}"
  )
  if [[ "${SHARED_CLUSTER:-false}" == "true" ]]; then
    # Replace values_base.yaml's nodeSelector map via --set-json (Helm leaves
    # null values intact when overriding -f files without a chart values.yaml).
    SHARED_HELM_ARGS+=(
      --set accelerator="${acc}"
      --set gpu.gpusPerNode="${_GPUS_PER_NODE:-8}"
      --set-json 'nodeSelector={}'
      --set "nodeSelector.node\.kubernetes\.io/instance-type=${_MACHINE_TYPE}"
      --set "nodeSelector.topology\.kubernetes\.io/zone=${_ZONE}"
      --set-string kueueQueue="${_KUEUE_QUEUE:-}"
      --set-string declaredDurationMinutes="${DECLARED_DURATION_MINUTES:-}"
      # Backstop for a build that is cancelled or times out (no cleanup-helm):
      # the Job stops itself 10 minutes after the pipeline's own run timeout
      # would have. Kubernetes restarts this clock when a suspended Job
      # resumes, so queue time and earlier evicted attempts do not count.
      --set activeDeadlineSeconds="$(( ${WORKLOAD_TIMEOUT_SECONDS:-${_WORKLOAD_TIMEOUT_SECONDS:-14400}} + 600 ))"
      --set-string gpu.rdmaClaimTemplate="${_GPU_RDMA_CLAIM_TEMPLATE:-}"
      --set-string workload.hostCachePath=""
      --set workload.exclusiveNode=true
      --set-string "jobsetLabels.gcsfs-macrobench/infra-prefix=${_INFRA_PREFIX}"
    )
    if [[ "${_WORKLOAD}" == "ray-data-ray-train-pytorch" ]]; then
      # Evicted Ray JobSets are re-admitted with the same RUN_ID/SEED_RELEASE;
      # clear any partial run directory from a prior attempt before starting.
      SHARED_HELM_ARGS+=(--set workload.overwriteExistingRun=true)
    fi
    if [[ "${acc}" == "tpu" ]]; then
      SHARED_HELM_ARGS+=(
        --set-string tpu.accelerator="${_TPU_ACCELERATOR:-}"
        --set-string tpu.topology="${_TPU_TOPOLOGY:-}"
        --set-string tpu.priority="${_TPU_PRIORITY:-}"
        --set tpu.chipsPerNode="${_TPU_CHIPS_PER_NODE:-4}"
      )
    fi
  else
    SHARED_HELM_ARGS+=(
      --set "nodeSelector.cloud\.google\.com/gke-nodepool=${_MACHINE_TYPE}"
    )
  fi
}

# Validate a comma-separated list of key=value seed-pool taints and set
# SEED_TOLERATIONS_JSON to the matching Kubernetes toleration list (Equal /
# NoSchedule). Clears SEED_TOLERATIONS_JSON and returns 0 when empty; prints an
# ERROR naming the bad item and returns 1 on invalid input.
seed_tolerations_json() {
  local LC_ALL=C raw="$1"
  SEED_TOLERATIONS_JSON=""
  if [[ -z "${raw}" ]]; then
    return 0
  fi
  local dns_sub_re='^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$'
  local name_re='^[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$'
  local rest="${raw}," item key val prefix name
  local json="[" sep=""
  while [[ -n "${rest}" ]]; do
    item="${rest%%,*}"
    rest="${rest#*,}"
    if [[ -z "${item}" ]]; then
      echo "ERROR: _SEED_TOLERATIONS contains an empty item (got '${raw}')."
      return 1
    fi
    if [[ "${item}" != *=* ]]; then
      echo "ERROR: _SEED_TOLERATIONS item '${item}' must have the form key=value."
      return 1
    fi
    key="${item%%=*}"
    val="${item#*=}"
    if [[ "${val}" == *=* ]]; then
      echo "ERROR: _SEED_TOLERATIONS item '${item}' must contain exactly one '='."
      return 1
    fi
    if [[ "${key}" == */* ]]; then
      prefix="${key%%/*}"
      name="${key#*/}"
      if [[ "${name}" == */* ]] || (( ${#prefix} < 1 || ${#prefix} > 253 )) || ! [[ "${prefix}" =~ ${dns_sub_re} ]]; then
        echo "ERROR: _SEED_TOLERATIONS item '${item}' has an invalid key prefix '${prefix}'."
        return 1
      fi
    else
      name="${key}"
    fi
    if (( ${#name} < 1 || ${#name} > 63 )) || ! [[ "${name}" =~ ${name_re} ]]; then
      echo "ERROR: _SEED_TOLERATIONS item '${item}' has an invalid key name '${name}'."
      return 1
    fi
    if [[ -n "${val}" ]] && { (( ${#val} > 63 )) || ! [[ "${val}" =~ ${name_re} ]]; }; then
      echo "ERROR: _SEED_TOLERATIONS item '${item}' has an invalid value '${val}'."
      return 1
    fi
    json+="${sep}{\"key\":\"${key}\",\"operator\":\"Equal\",\"value\":\"${val}\",\"effect\":\"NoSchedule\"}"
    sep=","
  done
  SEED_TOLERATIONS_JSON="${json}]"
}

# Build SHARED_HELM_ARGS for the seed-checkpoint JobSet. In shared-cluster mode,
# seeds run on a CPU node pool (no GPUs, TPUs, or RDMA) and tag the target
# accelerator so checkpoint format matches the measured run.
seed_workload_helm_args() {
  if [[ "${SHARED_CLUSTER:-false}" == "true" ]]; then
    shared_workload_helm_args cpu
    SHARED_HELM_ARGS+=(
      --set workload.nodes="${_SEED_NODES}"
      --set workload.ranksPerNode="${_SEED_RANKS_PER_NODE}"
      --set "nodeSelector.node\.kubernetes\.io/instance-type=${_SEED_MACHINE_TYPE}"
      --set-string gpu.rdmaClaimTemplate=""
    )
    if [[ -n "${_ACCELERATOR:-}" && "${_ACCELERATOR}" != "cpu" ]]; then
      SHARED_HELM_ARGS+=(
        --set-string workload.seedTargetAccelerator="${_ACCELERATOR}"
      )
    fi
    if [[ -n "${_SEED_TOLERATIONS:-}" ]]; then
      seed_tolerations_json "${_SEED_TOLERATIONS}" || return 1
      SHARED_HELM_ARGS+=(
        --set-json "extraTolerations=${SEED_TOLERATIONS_JSON}"
      )
    fi
  else
    shared_workload_helm_args
  fi
}

# Uninstall a Helm release. In shared-cluster mode, use foreground cascading
# deletion and wait so accelerator pods terminate cleanly (never force-deleted).
uninstall_release() {
  local name="$1"
  shift
  if [[ "${SHARED_CLUSTER:-false}" == "true" || -n "${_CLUSTER:-}" ]]; then
    helm_uninstall_retry "$name" --cascade=foreground --wait --timeout 10m
  else
    helm_uninstall_retry "$@" "$name"
  fi
}

# Retry helm uninstall up to 3 times on transient API/webhook errors while
# treating an already-deleted release ("not found") as done. Always returns 0;
# a release it could not remove is reported as an ERROR line on stderr.
helm_uninstall_retry() {
  local out rc attempt
  for attempt in 1 2 3; do
    if out=$(helm uninstall "$@" 2>&1); then
      [[ -n "$out" ]] && printf '%s\n' "$out"
      return 0
    else
      rc=$?
    fi
    [[ -n "$out" ]] && printf '%s\n' "$out" >&2
    if printf '%s\n' "$out" | grep -qiE 'release: not found|not found'; then
      return 0
    fi
    if (( attempt < 3 )); then
      echo "helm uninstall $* failed (attempt ${attempt}/3, rc=${rc}); retrying in 5s..." >&2
      sleep 5
    fi
  done
  # Best-effort for every caller, so say plainly that the release is still there.
  echo "ERROR: helm uninstall $* still failed after 3 attempts (rc=${rc}); the release may be left on the cluster, and a JobSet it owns keeps its place in the queue or keeps running." >&2
  return 0
}

# Redact plaintext env values matching known secret key patterns (e.g.,
# HF_TOKEN) from `kubectl describe jobset` CRD output (`Name:` / `Value:`
# blocks, including multi-line values) without touching benign keys like
# `Topology Key:`, `Key:`, or `TOKENIZE_BATCH_SIZE`.
_redact_kubectl_describe_secrets() {
  awk '
    BEGIN {
      redact = 0
      in_redacted_value = 0
      val_indent = 0
      secret_re = "(TOKEN|SECRETS?|PASSWORD|PASSWD|CREDENTIALS?)([^A-Z0-9]|$)|(^|[^A-Z0-9])((API|ACCESS|PRIVATE|SSH|AUTH)[_.-]?KEY|AUTH_HEADER|AUTHORIZATION|BEARER|COOKIE|DSN)([^A-Z0-9]|$)"
    }
    in_redacted_value {
      tmp = $0
      sub(/[^[:space:]].*/, "", tmp)
      line_indent = length(tmp)
      if ((val_indent > 0 && line_indent > 0 && line_indent >= val_indent - 2 && line_indent <= val_indent && $0 ~ /^[[:space:]]+[A-Z][A-Za-z0-9 ]*:([[:space:]]|$)/) ||
          (val_indent > 0 && line_indent == 0 && $0 ~ /^(Status|Events):([[:space:]]|$)/) ||
          (val_indent == 0 && $0 ~ /^[A-Z][A-Za-z0-9 ]*:([[:space:]]|$)/)) {
        in_redacted_value = 0
      } else {
        next
      }
    }
    /^[[:space:]]*Name:[[:space:]]*/ {
      val = $0
      sub(/^[[:space:]]*Name:[[:space:]]*/, "", val)
      sub(/[[:space:]]+$/, "", val)
      if (toupper(val) ~ secret_re) {
        redact = 1
      } else {
        redact = 0
      }
      print
      next
    }
    redact && /^[[:space:]]*Value:[[:space:]]*/ {
      val_indent = index($0, "V") - 1
      sub(/:[[:space:]]*.*/, ": <REDACTED>")
      redact = 0
      in_redacted_value = 1
      print
      next
    }
    {
      if (redact && $0 !~ /^[[:space:]]*$/) {
        redact = 0
      }
      print
    }
  '
}

# Filter and chronologically sort `kubectl get events -o go-template=...` rows
# (tab-separated: timestamp, type, reason, kind/name, quoted message) for a
# JobSet. Keeps only events whose involvedObject is the JobSet itself, one of
# its listed pods, a child object prefixed with `${jobset}-` (excluding sibling
# `${jobset}-s` / `${jobset}-s-*` seed releases and `${jobset}-rcu-*` RCU jobs),
# or its Kueue Workload (`jobset-${jobset}-<5-hex>`). Normalizes RFC 3339
# timestamps to fixed-width UTC nanoseconds so fractional-second events sort
# after whole-second events and missing timestamps sort earliest, then keeps the
# last 100 matching events.
_filter_and_sort_jobset_events() {
  local jobset="$1" pods="$2" pods_csv
  pods_csv="${pods//$'\n'/,}"
  JOBSET="$jobset" PODS_CSV="$pods_csv" awk -F'\t' '
    function is_leap(y) {
      return (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0)
    }
    function days_in_month(y, m) {
      if (m == 2) return is_leap(y) ? 29 : 28
      if (m == 4 || m == 6 || m == 9 || m == 11) return 30
      return 31
    }
    function norm_rfc3339(ts,    u, base, rest, frac, sign, oh, om, y, mo, d, h, mi, s, sec) {
      if (ts == "") return "0000-00-00T00:00:00.000000000Z"
      u = toupper(ts)
      if (u !~ /^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]:[0-9][0-9]:[0-9][0-9](\.[0-9]+)?(Z|[+-][0-9][0-9]:[0-9][0-9])$/) {
        return ts
      }
      base = substr(u, 1, 19)
      rest = substr(u, 20)
      frac = ""
      if (substr(rest, 1, 1) == ".") {
        rest = substr(rest, 2)
        if (match(rest, /^[0-9]+/)) {
          frac = substr(rest, 1, RLENGTH)
          rest = substr(rest, RLENGTH + 1)
        }
      }
      frac = substr(frac "000000000", 1, 9)
      if (rest == "Z" || rest == "+00:00" || rest == "-00:00") {
        return base "." frac "Z"
      }
      sign = (substr(rest, 1, 1) == "+") ? 1 : -1
      oh = substr(rest, 2, 2) + 0
      om = substr(rest, 5, 2) + 0
      y = substr(base, 1, 4) + 0
      mo = substr(base, 6, 2) + 0
      d = substr(base, 9, 2) + 0
      h = substr(base, 12, 2) + 0
      mi = substr(base, 15, 2) + 0
      s = substr(base, 18, 2) + 0
      sec = h * 3600 + mi * 60 + s - sign * (oh * 3600 + om * 60)
      while (sec < 0) {
        sec += 86400
        d--
        if (d < 1) {
          mo--
          if (mo < 1) {
            mo = 12
            y--
          }
          d = days_in_month(y, mo)
        }
      }
      while (sec >= 86400) {
        sec -= 86400
        d++
        if (d > days_in_month(y, mo)) {
          d = 1
          mo++
          if (mo > 12) {
            mo = 1
            y++
          }
        }
      }
      h = int(sec / 3600)
      mi = int((sec % 3600) / 60)
      s = sec % 60
      return sprintf("%04d-%02d-%02dT%02d:%02d:%02d.%sZ", y, mo, d, h, mi, s, frac)
    }
    BEGIN {
      jobset = ENVIRON["JOBSET"]
      js_prefix = jobset "-"
      seed_exact = jobset "-s"
      seed_prefix = jobset "-s-"
      rcu_prefix = jobset "-rcu-"
      wl_prefix = "jobset-" jobset "-"
      n = split(ENVIRON["PODS_CSV"], pod_arr, ",")
      for (i = 1; i <= n; i++) {
        if (pod_arr[i] != "") pod_set[pod_arr[i]] = 1
      }
    }
    {
      slash = index($4, "/")
      if (slash == 0) next
      obj_kind = substr($4, 1, slash - 1)
      obj_name = substr($4, slash + 1)
      if (obj_name == "") next
      keep = 0
      if (obj_name == jobset || (obj_name in pod_set)) {
        keep = 1
      } else if (substr(obj_name, 1, length(js_prefix)) == js_prefix &&
                 obj_name != seed_exact &&
                 substr(obj_name, 1, length(seed_prefix)) != seed_prefix &&
                 substr(obj_name, 1, length(rcu_prefix)) != rcu_prefix) {
        keep = 1
      } else if (obj_kind == "Workload" &&
                 substr(obj_name, 1, length(wl_prefix)) == wl_prefix &&
                 substr(obj_name, length(wl_prefix) + 1) ~ /^[0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f]$/) {
        keep = 1
      }
      if (keep) {
        print norm_rfc3339($1) "\t" $0
      }
    }
  ' | LC_ALL=C sort | cut -f2- | tail -n 100
}

# Dump bounded diagnostics for a failed or timed-out JobSet before Helm
# uninstall / cluster teardown removes its pods, redacting known secret env
# vars from `kubectl describe jobset` and avoiding `kubectl describe pods`.
# Caps pod logs at 500 lines per container, at most 16 pods (prioritizing
# Failed, then other non-Succeeded pods ahead of Succeeded), and a 300s overall
# pod-log wall-clock budget.
dump_jobset_diagnostics() {
  local jobset="$1" pod pods total_pods remaining i
  local selector="jobset.sigs.k8s.io/jobset-name=${jobset}"
  local tail_lines=500
  local max_log_pods=16
  local log_budget_seconds=300
  local log_deadline
  local -a pod_list=()
  (kubectl describe jobset "$jobset" --request-timeout=30s 2>&1 || true) \
    | _redact_kubectl_describe_secrets || true
  kubectl get pods -l "$selector" -o wide --request-timeout=30s || true
  # Print pod/container status fields without `kubectl describe pods`, which
  # dumps plaintext container env vars (e.g. HF_TOKEN).
  kubectl get pods -l "$selector" \
    -o jsonpath='{range .items[*]}Pod: {.metadata.name} phase={.status.phase} reason={.status.reason} message={.status.message}{"\n"}{range .status.conditions[*]}  condition {.type}={.status} ({.reason}: {.message}){"\n"}{end}{range .status.initContainerStatuses[*]}  initContainer={.name} ready={.ready} restarts={.restartCount} state={.state} lastState={.lastState}{"\n"}{end}{range .status.containerStatuses[*]}  container={.name} ready={.ready} restarts={.restartCount} state={.state} lastState={.lastState}{"\n"}{end}{end}' \
    --request-timeout=30s || true
  pods=$( { kubectl get pods -l "$selector" \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.phase}{"\n"}{end}' \
    --request-timeout=30s 2>/dev/null || true; } \
    | awk -F'\t' '$1 != "" { prio = ($2 == "Failed" ? 0 : ($2 == "Succeeded" ? 2 : 1)); printf "%d\t%s\n", prio, $1 }' \
    | LC_ALL=C sort -u | cut -f2 || true)
  # shellcheck disable=SC2016 # Go template variables ($ts, $kind, $name) are literal.
  local events_tmpl='{{range .items}}{{$ts := ""}}{{with .series}}{{with .lastObservedTime}}{{$ts = .}}{{end}}{{end}}{{if not $ts}}{{with .lastTimestamp}}{{$ts = .}}{{end}}{{end}}{{if not $ts}}{{with .eventTime}}{{$ts = .}}{{end}}{{end}}{{if not $ts}}{{with .metadata}}{{with .creationTimestamp}}{{$ts = .}}{{end}}{{end}}{{end}}{{$kind := ""}}{{$name := ""}}{{with .involvedObject}}{{with .kind}}{{$kind = .}}{{end}}{{with .name}}{{$name = .}}{{end}}{{end}}{{$ts}}{{"\t"}}{{or .type ""}}{{"\t"}}{{or .reason ""}}{{"\t"}}{{$kind}}/{{$name}}{{"\t"}}{{printf "%q" (or .message "")}}{{"\n"}}{{end}}'
  (kubectl get events --field-selector type!=Normal \
    -o "go-template=${events_tmpl}" --request-timeout=30s || true) \
    | _filter_and_sort_jobset_events "$jobset" "$pods" || true
  while IFS= read -r pod; do
    [ -n "$pod" ] || continue
    pod_list+=("$pod")
  done <<< "$pods"
  total_pods=${#pod_list[@]}
  log_deadline=$((SECONDS + log_budget_seconds))
  for ((i = 0; i < total_pods; i++)); do
    if (( i >= max_log_pods )); then
      remaining=$((total_pods - i))
      echo "Skipping logs for ${remaining} remaining pod(s) (cap: ${max_log_pods})."
      break
    fi
    if (( SECONDS >= log_deadline )); then
      echo "Reached pod log diagnostics time budget (${log_budget_seconds}s); skipping remaining pods."
      break
    fi
    pod="${pod_list[i]}"
    echo "=== Logs for pod ${pod} (last ${tail_lines} lines per container) ==="
    kubectl logs "$pod" --all-containers=true --ignore-errors=true --prefix=true --tail="${tail_lines}" --timestamps=true --request-timeout=30s || true
  done
}

_fail_wait_jobset() {
  local jobset="$1" step="$2" msg="$3" uninstall="${4:-false}"
  echo "$msg"
  dump_jobset_diagnostics "$jobset"
  if [[ "$uninstall" == "true" ]]; then
    uninstall_release "$jobset" || true
  fi
  record_failure "$step"
  return 1
}

# Read the pods of a completed JobSet. They belong to the final attempt only:
# suspending a JobSet (a Kueue eviction) deletes its running pods, and
# re-admission creates new ones.
# Sets MEASURED_NODE_NAMES (comma-separated, deduplicated). When start_time_file
# is given, moves it to the earliest pod start time, so the metrics window
# covers the final attempt even when an eviction and re-admission fell between
# two polls of wait_for_jobset and were never seen.
# Never fails the step: a listing error (after 3 attempts) or missing start
# times is reported on stderr and start_time_file keeps its poll-based value.
# Usage: capture_final_attempt_pods <jobset-name> [<start-time-file>]
capture_final_attempt_pods() {
  local jobset="$1" start_time_file="${2:-}" pods="" attempt node started earliest=""
  MEASURED_NODE_NAMES=""
  for attempt in 1 2 3; do
    if pods=$(kubectl get pods -l "jobset.sigs.k8s.io/jobset-name=${jobset}" \
        -o jsonpath='{range .items[*]}{.spec.nodeName}{"|"}{.status.startTime}{"\n"}{end}') \
        && [[ -n "$pods" ]]; then
      break
    fi
    pods=""
    if (( attempt < 3 )); then
      sleep 5
    fi
  done
  if [[ -z "$pods" ]]; then
    echo "WARNING: could not list the pods of JobSet ${jobset} after 3 attempts; node names are unknown (utilization columns will be N/A) and the metrics window keeps its poll-based start." >&2
    return 0
  fi
  MEASURED_NODE_NAMES=$(printf '%s\n' "$pods" | cut -d'|' -f1 | awk 'NF && !seen[$0]++' | paste -sd, -)
  while IFS='|' read -r node started; do
    # RFC 3339 UTC timestamps of equal length order as plain strings.
    if [[ "$started" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]] \
        && [[ -z "$earliest" || "$started" < "$earliest" ]]; then
      earliest="$started"
    fi
  done <<< "$pods"
  if [[ -z "$start_time_file" ]]; then
    return 0
  fi
  if [[ -z "$earliest" ]]; then
    echo "WARNING: the pods of JobSet ${jobset} report no start time; the metrics window keeps its poll-based start." >&2
    return 0
  fi
  printf '%s\n' "$earliest" > "$start_time_file"
  echo "Metrics window starts at ${earliest}, the earliest pod start of JobSet ${jobset}'s final attempt."
}

# Maximum number of Kueue evictions tolerated per JobSet in shared-cluster mode
# before failing the step. Overridable via environment for tests.
MAX_EVICTIONS="${MAX_EVICTIONS:-5}"

# Poll a JobSet until it reports Completed (return 0) or Failed/timeout/too many
# evictions (record the failure in the ledger, dump diagnostics, return 1).
# Shared by the seed-checkpoint and run-workload steps so the polling loop lives
# in one place.
# In CPU mode (SHARED_CLUSTER != true), runs the single-phase poll loop (no
# queue phase, no eviction check, no helm uninstall, ignoring reserve_seconds
# and start_time_file), also stopping once date +%s reaches BUILD_DEADLINE_EPOCH
# when set.
# In shared-cluster mode with BUILD_DEADLINE_EPOCH set, loops over:
#   phase 1: wait for Kueue admission (.spec.suspend != true) up to
#            BUILD_DEADLINE_EPOCH - reserve - run_timeout;
#   phase 2: run up to min(run_timeout, BUILD_DEADLINE_EPOCH - reserve).
# If Kueue evicts an admitted JobSet (.spec.suspend == true), returns to phase 1
# up to MAX_EVICTIONS times; the next eviction (or any .status.restarts > 0 or
# Failed condition) fails and uninstalls the release. When start_time_file is
# given, stamps each admission's UTC time there (the last poll that still saw
# the JobSet suspended); capture_final_attempt_pods then tightens it to the
# final attempt's pod start time, which also covers an eviction no poll saw.
# Usage: wait_for_jobset <jobset-name> <step-id> [<reserve-seconds>] [<start-time-file>]
wait_for_jobset() {
  local jobset="$1" step="$2" reserve_seconds="${3:-0}" start_time_file="${4:-}" complete failed i now
  local timeout_seconds="${WORKLOAD_TIMEOUT_SECONDS:-${_WORKLOAD_TIMEOUT_SECONDS:-14400}}"
  if [[ "${SHARED_CLUSTER:-false}" != "true" || -z "${BUILD_DEADLINE_EPOCH:-}" ]]; then
    local max_iterations=$(( (timeout_seconds + 29) / 30 ))
    echo "Waiting for JobSet $jobset to complete (timeout: ${timeout_seconds}s, up to ${max_iterations} checks)..."
    for ((i = 1; i <= max_iterations; i++)); do
      complete=$(kubectl get jobset "$jobset" -o jsonpath='{.status.conditions[?(@.type=="Completed")].status}' 2>/dev/null || echo "")
      failed=$(kubectl get jobset "$jobset" -o jsonpath='{.status.conditions[?(@.type=="Failed")].status}' 2>/dev/null || echo "")
      if [ "$complete" = "True" ]; then echo "JobSet $jobset completed."; return 0; fi
      if [ "$failed" = "True" ]; then
        _fail_wait_jobset "$jobset" "$step" "JobSet $jobset failed." false
        return 1
      fi
      if [[ -n "${BUILD_DEADLINE_EPOCH:-}" ]]; then
        now=$(date +%s)
        if (( now >= BUILD_DEADLINE_EPOCH )); then
          break
        fi
      fi
      sleep 30
    done
    _fail_wait_jobset "$jobset" "$step" "Timed out waiting for JobSet $jobset to complete after ${timeout_seconds}s." false
    return 1
  fi

  local hard_deadline=$(( BUILD_DEADLINE_EPOCH - reserve_seconds ))
  local queue_deadline=$(( hard_deadline - timeout_seconds ))
  local max_evictions="${MAX_EVICTIONS:-5}"
  local evictions=0
  local not_found_polls=0
  local max_not_found_polls=3
  local err_file
  err_file=$(mktemp "${TMPDIR:-/tmp}/kubectl-err.XXXXXX")
  local suspend restarts start_epoch run_deadline effective_timeout evicted
  local last_suspended_epoch="" poll_not_found window_start_epoch
  while true; do
    while true; do
      if suspend=$(kubectl get jobset "$jobset" -o jsonpath='{.spec.suspend}' 2>"$err_file"); then
        not_found_polls=0
        if [[ "$suspend" != "true" ]]; then
          break
        fi
        failed=$(kubectl get jobset "$jobset" -o jsonpath='{.status.conditions[?(@.type=="Failed")].status}' 2>/dev/null || echo "")
        if [ "$failed" = "True" ]; then
          rm -f "$err_file"
          echo "JobSet $jobset evictions: ${evictions}"
          _fail_wait_jobset "$jobset" "$step" "JobSet $jobset failed while suspended." true
          return 1
        fi
      elif grep -qiE 'notfound|not found' "$err_file"; then
        not_found_polls=$(( not_found_polls + 1 ))
        if (( not_found_polls >= max_not_found_polls )); then
          rm -f "$err_file"
          echo "JobSet $jobset evictions: ${evictions}"
          _fail_wait_jobset "$jobset" "$step" "JobSet $jobset was deleted (NotFound)." true
          return 1
        fi
      else
        not_found_polls=0
      fi
      now=$(date +%s)
      if [[ "$suspend" == "true" ]]; then
        last_suspended_epoch=$now
      fi
      if (( now >= queue_deadline )); then
        rm -f "$err_file"
        echo "JobSet $jobset evictions: ${evictions}"
        _fail_wait_jobset "$jobset" "$step" "Timed out waiting in the queue for JobSet $jobset" true
        return 1
      fi
      sleep 30
    done

    start_epoch=$(date +%s)
    if [[ -n "$start_time_file" ]]; then
      if [[ -n "$last_suspended_epoch" ]]; then
        # Anchor to the last poll where the JobSet was still suspended so logs
        # emitted in the up-to-30s gap after admission are never clipped.
        window_start_epoch=$last_suspended_epoch
        date -u -d "@${window_start_epoch}" +%Y-%m-%dT%H:%M:%SZ > "$start_time_file"
      elif (( evictions > 0 )) || [[ ! -s "$start_time_file" ]]; then
        date -u -d "@${start_epoch}" +%Y-%m-%dT%H:%M:%SZ > "$start_time_file"
      fi
    fi
    last_suspended_epoch=""
    run_deadline=$(( start_epoch + timeout_seconds ))
    if (( hard_deadline < run_deadline )); then
      run_deadline=$hard_deadline
    fi
    effective_timeout=$(( run_deadline - start_epoch ))
    if (( effective_timeout < 0 )); then
      effective_timeout=0
    fi
    echo "Waiting for JobSet $jobset to complete (timeout: ${effective_timeout}s)..."
    evicted=false
    while true; do
      poll_not_found=false
      if complete=$(kubectl get jobset "$jobset" -o jsonpath='{.status.conditions[?(@.type=="Completed")].status}' 2>"$err_file"); then
        not_found_polls=0
      else
        complete=""
        if grep -qiE 'notfound|not found' "$err_file"; then
          poll_not_found=true
        else
          not_found_polls=0
        fi
      fi
      if [[ "$poll_not_found" == "true" ]]; then
        not_found_polls=$(( not_found_polls + 1 ))
        if (( not_found_polls >= max_not_found_polls )); then
          rm -f "$err_file"
          echo "JobSet $jobset evictions: ${evictions}"
          _fail_wait_jobset "$jobset" "$step" "JobSet $jobset was deleted (NotFound)." true
          return 1
        fi
        now=$(date +%s)
        if (( now >= run_deadline )); then
          break
        fi
        sleep 30
        continue
      fi
      failed=$(kubectl get jobset "$jobset" -o jsonpath='{.status.conditions[?(@.type=="Failed")].status}' 2>/dev/null || echo "")
      if [ "$complete" = "True" ]; then
        rm -f "$err_file"
        echo "JobSet $jobset completed."
        echo "JobSet $jobset evictions: ${evictions}"
        return 0
      fi
      if [ "$failed" = "True" ]; then
        rm -f "$err_file"
        echo "JobSet $jobset evictions: ${evictions}"
        _fail_wait_jobset "$jobset" "$step" "JobSet $jobset failed." true
        return 1
      fi
      suspend=$(kubectl get jobset "$jobset" -o jsonpath='{.spec.suspend}' 2>/dev/null || echo "")
      restarts=$(kubectl get jobset "$jobset" -o jsonpath='{.status.restarts}' 2>/dev/null || echo "")
      if [[ "$restarts" =~ ^[0-9]+$ && "$restarts" -gt 0 ]]; then
        rm -f "$err_file"
        echo "JobSet $jobset evictions: ${evictions}"
        _fail_wait_jobset "$jobset" "$step" "JobSet $jobset restarted after admission (restarts=${restarts})." true
        return 1
      fi
      if [[ "$suspend" == "true" ]]; then
        evictions=$(( evictions + 1 ))
        if (( evictions > max_evictions )); then
          rm -f "$err_file"
          echo "JobSet $jobset evictions: ${evictions}"
          _fail_wait_jobset "$jobset" "$step" "JobSet $jobset was evicted ${evictions} times (limit: ${max_evictions})." true
          return 1
        fi
        echo "JobSet $jobset was evicted (${evictions}/${max_evictions}); returning to queue to wait for re-admission..."
        last_suspended_epoch=$(date +%s)
        evicted=true
        break
      fi
      now=$(date +%s)
      if (( now >= run_deadline )); then
        break
      fi
      sleep 30
    done
    if [[ "$evicted" == "true" ]]; then
      sleep 30
      continue
    fi
    rm -f "$err_file"
    echo "JobSet $jobset evictions: ${evictions}"
    _fail_wait_jobset "$jobset" "$step" "Timed out waiting for JobSet $jobset to complete after ${effective_timeout}s." true
    return 1
  done
}
