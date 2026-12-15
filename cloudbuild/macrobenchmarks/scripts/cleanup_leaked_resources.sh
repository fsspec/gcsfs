#!/usr/bin/env bash
# cleanup-leaked-resources: reap clusters and per-run buckets left behind by
# builds that have already ended, without touching resources that might belong
# to a build still in flight.
source "$(dirname "$0")/lib.sh"
if [[ -f "${BUILD_VARS_FILE}" ]]; then
  source "${BUILD_VARS_FILE}"
fi

CURRENT_TIME=$(date +%s)

if [[ -n "${_CLUSTER:-}" || "${SHARED_CLUSTER:-false}" == "true" ]]; then
  # Shared-cluster mode: never touch clusters, networks, or subnets. Only reap
  # this pipeline's shared per-run buckets in PROJECT_ID and labeled Helm
  # releases older than 24h on the shared cluster.
  THRESHOLD=86400
  BUCKETS=$(gcloud storage buckets list --project="${PROJECT_ID}" --filter="name~'${_INFRA_PREFIX}-macrobench-shared-(checkpoint|dataset)-'" --format="value(name,creation_time)" || true)
  while read -r name creation_time; do
    if [ -z "$name" ]; then continue; fi
    if [[ "$name" =~ ^${_INFRA_PREFIX}-macrobench-shared-(checkpoint|dataset)- ]]; then
      CREATED=$(date -d "$creation_time" +%s 2>/dev/null) || continue
      AGE=$((CURRENT_TIME - CREATED))
      if [ "$AGE" -gt "$THRESHOLD" ]; then
        echo "Deleting leaked shared bucket gs://$name"
        delete_bucket_and_caches "$name"
      fi
    fi
  done <<< "$BUCKETS"

  install_helm || true
  if connect_cluster; then
    JOBSETS=$(kubectl get jobsets -l "gcsfs-macrobench/infra-prefix=${_INFRA_PREFIX}" \
      -o jsonpath='{range .items[*]}{.metadata.annotations.meta\.helm\.sh/release-name}{" "}{.metadata.creationTimestamp}{"\n"}{end}' || true)
    while read -r release creation_time; do
      if [ -z "$release" ] || [ -z "$creation_time" ]; then continue; fi
      CREATED=$(date -d "$creation_time" +%s 2>/dev/null) || continue
      AGE=$((CURRENT_TIME - CREATED))
      if [ "$AGE" -gt "$THRESHOLD" ]; then
        echo "Uninstalling leaked Helm release $release (age: ${AGE}s)"
        uninstall_release "$release" || true
      fi
    done <<< "$JOBSETS"
  fi
  exit 0
fi

# A CPU run aims to finish within 6 h, but only its JobSet waits enforce that
# (BUILD_DEADLINE_EPOCH); the build itself may run up to the pipeline timeout.
# Age alone therefore does not show that a resource is orphaned, so anything
# whose build is still QUEUED or WORKING is kept too. Resource names end in the
# first 8 characters of the owning build's ID. If the running builds cannot be
# listed, only an age past the pipeline timeout proves the build has ended.
# The list covers this build's Cloud Build region only, which is where every
# build that uses this pipeline's worker pool runs.
THRESHOLD=21600
ONGOING_BUILD_IDS=""
if [[ -z "${LOCATION:-}" ]] || ! ONGOING_BUILD_IDS=$(gcloud builds list --ongoing --limit=unlimited \
    --project="${PROJECT_ID}" --region="${LOCATION}" --format="value(id)"); then
  ONGOING_BUILD_IDS=""
  THRESHOLD="${BUILD_TIMEOUT_SECONDS:-86400}"
  echo "WARNING: could not list running builds; only reaping resources older than the pipeline timeout (${THRESHOLD}s)."
fi

# Usage: is_leaked <resource-name> <age-seconds>
is_leaked() {
  local name="$1" age="$2" owner="${1##*-}" id
  if [ "$age" -le "$THRESHOLD" ]; then
    return 1
  fi
  while read -r id; do
    if [[ -n "$id" && -n "$owner" && "$id" == "$owner"* ]]; then
      echo "Keeping $name (age: ${age}s): build $id is still running."
      return 1
    fi
  done <<< "$ONGOING_BUILD_IDS"
  return 0
}

CLUSTERS=$(gcloud container clusters list --project="${PROJECT_ID}" --filter="name~'${_INFRA_PREFIX}-gke-'" --format="value(name,location,createTime)")
while read -r name location create_time; do
  if [ -z "$name" ]; then continue; fi
  # Skip rather than mis-compute if the create time is empty/unparseable (e.g. a
  # gcloud field-name change): a bad date would otherwise make AGE garbage.
  CREATED=$(date -d "$create_time" +%s 2>/dev/null) || continue
  AGE=$((CURRENT_TIME - CREATED))
  if is_leaked "$name" "$AGE"; then
    echo "Deleting leaked cluster $name"
    gcloud container clusters delete "$name" --location="$location" --project="${PROJECT_ID}" --quiet || true
  fi
done <<< "$CLUSTERS"

# Clean up leaked per-run checkpoint and dataset buckets, with their Rapid
# Cache Ultra caches. Scope the listing to this prefix's ephemeral buckets so
# the shared results bucket is never a candidate; the in-loop anchored match is
# kept as a second guard.
BUCKETS=$(gcloud storage buckets list --project="${PROJECT_ID}" --filter="name~'${_INFRA_PREFIX}-macrobench-(checkpoint|dataset)-'" --format="value(name,creation_time)")
while read -r name creation_time; do
  if [ -z "$name" ]; then continue; fi
  if [[ "$name" =~ ^${_INFRA_PREFIX}-macrobench-(checkpoint|dataset)- ]]; then
    CREATED=$(date -d "$creation_time" +%s 2>/dev/null) || continue
    AGE=$((CURRENT_TIME - CREATED))
    if is_leaked "$name" "$AGE"; then
      echo "Deleting leaked bucket gs://$name"
      delete_bucket_and_caches "$name"
    fi
  fi
done <<< "$BUCKETS"

# Clean up leaked subnets
SUBNETS=$(gcloud compute networks subnets list --project="${PROJECT_ID}" --filter="name~'${_INFRA_PREFIX}-subnet-'" --format="value(name,region,creationTimestamp)")
while read -r name region creation_time; do
  if [ -z "$name" ]; then continue; fi
  CREATED=$(date -d "$creation_time" +%s 2>/dev/null) || continue
  AGE=$((CURRENT_TIME - CREATED))
  if is_leaked "$name" "$AGE"; then
    REGION_NAME=$(basename "$region")
    echo "Deleting leaked subnet $name in region $REGION_NAME"
    gcloud compute networks subnets delete "$name" --region="$REGION_NAME" --project="${PROJECT_ID}" --quiet || true
  fi
done <<< "$SUBNETS"

# Clean up leaked networks
NETWORKS=$(gcloud compute networks list --project="${PROJECT_ID}" --filter="name~'${_INFRA_PREFIX}-net-'" --format="value(name,creationTimestamp)")
while read -r name creation_time; do
  if [ -z "$name" ]; then continue; fi
  CREATED=$(date -d "$creation_time" +%s 2>/dev/null) || continue
  AGE=$((CURRENT_TIME - CREATED))
  if is_leaked "$name" "$AGE"; then
    echo "Deleting firewall rules on leaked network $name"
    FIREWALLS=$(gcloud compute firewall-rules list --project="${PROJECT_ID}" --filter="network=$name" --format="value(name)" | tr '\n' ' ')
    if [ -n "$FIREWALLS" ]; then
      gcloud compute firewall-rules delete $FIREWALLS --project="${PROJECT_ID}" --quiet || true
    fi
    echo "Deleting leaked VPC network $name"
    gcloud compute networks delete "$name" --project="${PROJECT_ID}" --quiet || true
  fi
done <<< "$NETWORKS"
