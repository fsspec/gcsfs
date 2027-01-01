# GCSFS Macrobenchmarks Automation

## Introduction

This directory contains the Cloud Build automation that runs the GCSFS
macrobenchmark end to end: it provisions an **ephemeral** CPU GKE cluster (or
connects to an existing shared GKE cluster when `_CLUSTER` is set), runs the
selected workload as a Kubernetes JobSet, scrapes the resulting metrics from
Cloud Logging and Cloud Monitoring into a single summary CSV, uploads it to a
results bucket, and (via a second pipeline) ingests it into BigQuery for
historical analysis. `_WORKLOAD` selects `hf-datasets-pytorch-lightning`,
`ray-data-ray-train-pytorch`, `torchtitan`, or `adk-agent`.

By default (`_CLUSTER` empty), the pipeline runs in ephemeral CPU mode: it
creates a per-run CPU node pool and runs CPU workloads. Setting
`_CLUSTER=<project>/<location>/<cluster>` and `_ACCELERATOR=gpu` runs
`hf-datasets-pytorch-lightning`, `ray-data-ray-train-pytorch` or `torchtitan`
with real GPU training, and setting `_ACCELERATOR=tpu` runs
`ray-data-ray-train-pytorch` or `torchtitan` with real TorchTPU training, on an
already-provisioned shared GKE cluster without
creating or deleting any cluster, network, or subnet (see
[Shared GPU/TPU clusters](#shared-gputpu-clusters)). Deploying the Ray chart
directly via Helm with `--set accelerator=gpu` (or the legacy alias
`--set workload.gpu=true`) or `--set accelerator=tpu` remains available as a
manual alternative outside this pipeline.

The workload being run -- what it simulates and what each metric means -- is
documented separately in
[`gcsfs/tests/perf/macrobenchmarks/README.md`](../../gcsfs/tests/perf/macrobenchmarks/README.md).
**This README is the operational guide: how to stand the benchmark up in your own
GCP project and get the metrics.**

There are two pipelines:

* **Run pipeline** (`macrobenchmarks-cloudbuild.yaml`) -- provisions infra, runs
  the workload, scrapes metrics, tears infra down.
* **Ingestion pipeline** (`macrobenchmarks-ingestion-cloudbuild.yaml`) -- loads
  the summary CSVs from the results bucket into BigQuery.

## Cost and runtime

> **A run bills real compute and storage in your own project.** With the
> defaults it provisions **2 × `c4-standard-192`** (192 vCPU each) plus a GKE
> control plane and a small system node pool, copies your entire dataset into a
> fresh per-run bucket, and self-limits ephemeral CPU runs to **6 hours**
> (within the **24-hour** Cloud Build pipeline timeout used to accommodate queue
> wait in shared-cluster mode).
>
> The infrastructure is ephemeral and torn down at the end of every run (and a
> best-effort `cleanup-leaked-resources` step reaps orphans from prior failed
> builds), but a hard crash can still leave billable resources behind -- check
> your project after failures.
>
> **The footprint is tunable.** `c4-standard-192` is only the default. You can
> reduce cost with a smaller `_MACHINE_TYPE`, fewer `_NODES`, fewer
> `_RANKS_PER_NODE`, fewer `_DATALOADER_WORKERS`, or a smaller model -- all of
> which lower the CPU/memory the run needs. (Note the 4-ranks/node cap exists so
> a checkpoint-restoring run fits host RAM; see the substitutions notes below.)

## Prerequisites

Before creating the triggers, set up the following in your GCP project.

1. **APIs**: Cloud Build, GKE (`container`), Compute Engine, Cloud Storage, Cloud
   Logging, Cloud Monitoring, and BigQuery.

2. **A private Cloud Build worker pool** named **exactly**
   `cloud-build-worker-pool`, in the same `LOCATION` you run the builds from.
   Both pipeline YAMLs hardcode
   `options.pool.name = projects/${PROJECT_ID}/locations/${LOCATION}/workerPools/cloud-build-worker-pool`.

3. **A GKE node service account** (passed as `_GKE_SERVICE_ACCOUNT`). The nodes
   run with `cloud-platform` scope, but scope is not IAM -- grant it at minimum:
   * `roles/storage.objectAdmin` -- read the dataset, write/read/delete checkpoints.
   * `roles/logging.logWriter` -- pods emit the metric logs the scraper reads.
   * `roles/monitoring.metricWriter` -- system metrics.

4. **The Cloud Build service account** that executes the pipelines. Grant it at
   minimum:
   * `roles/container.admin` -- create the cluster and node pools.
   * `roles/compute.networkAdmin` -- create the dedicated VPC and subnet.
   * `roles/storage.admin` -- create/describe/delete the run buckets and upload results.
   * `roles/logging.viewer` and `roles/monitoring.viewer` -- scrape metrics.
   * `roles/cloudbuild.builds.viewer` (optional) -- lets
     `cleanup-leaked-resources` see which builds are still running. Without it,
     leaked CPU-run infra is reaped after 24 hours instead of 6.
   * `roles/iam.serviceAccountUser` on the GKE node service account -- so the
     build can attach it to the cluster.
   * `roles/bigquery.admin` (ingestion pipeline) -- create the dataset/tables and
     run the load query. `roles/bigquery.dataEditor` + `roles/bigquery.jobUser`
     is a tighter alternative.

   > These are starting points -- tighten to least privilege for your
   > environment.

5. **A pre-existing dataset bucket** (`_DATASET_PATH`) holding `*.parquet` shards
   with a `text` column. It must already match the run's **region** and
   **bucket type** -- `init-variables` hard-fails a mismatch before provisioning
   anything. (Regional/HNS buckets in `region`; zonal/RAPID buckets placed in
   `_ZONE`.)

6. **Gated Llama 3.1 8B access**: either set `_HF_TOKEN` and let `_MODEL_ID`
   point at the HuggingFace repo, or pre-stage the weights + tokenizer to a
   `gs://` path and set `_MODEL_ID` to it (the default).

7. **The build overrides under test**: supplied via `_REQUIREMENTS` as
   whitespace-separated pip specs/URLs and installed last on every pod. The
   Lightning and Ray workloads both need only the gcsfs build under test --
   the Ray workload runs on the released Ray pinned in its chart. Include a
   SHA-256 URL fragment and record the artifact checksum with the run:

   ```text
   _REQUIREMENTS="https://.../gcsfs.whl#sha256=<sha256>"
   ```

   The Ray launcher checks the required callback/iterator capabilities after
   installing these overrides and fails before starting the cluster workload if
   the wrong wheel was supplied.

## Run pipeline flow

`macrobenchmarks-cloudbuild.yaml` runs these steps (each step's logic lives in
`scripts/<step>.sh`):

| Step | What it does |
| :--- | :----------- |
| `init-variables` | Validates all substitutions and the operator-supplied buckets, derives the region and run identifiers. **Fails fast before anything is provisioned or billed.** |
| `cleanup-leaked-resources` | Best-effort reap of orphaned infra from prior failed builds with the same `_INFRA_PREFIX`: resources older than 6 h whose build (the ID suffix in their name) is no longer running. In shared-cluster mode, never touches clusters, networks, or subnets; only reaps this pipeline's shared per-run buckets and labeled Helm releases older than 24 h. |
| `create-buckets` | Creates the per-run checkpoint bucket and per-run dataset bucket (copying `_DATASET_PATH` in), and ensures the shared results bucket exists. |
| `create-cluster` | Ephemeral mode only (skipped when `_CLUSTER` is set): creates the dedicated VPC/subnet, the GKE cluster + a `_MACHINE_TYPE` node pool in `_ZONE` (with TIER_1 networking when enabled), and installs the JobSet controller. If the control plane can't be created in `_ZONE`, it retries in the region's other zones. |
| `check-cluster` | Shared-cluster mode only (no-op in ephemeral mode): authenticates to `_CLUSTER`, verifies the `jobsets.jobset.x-k8s.io` CRD exists, checks the JobSet, ConfigMap, Service, and Pod permissions the pipeline uses in `_NAMESPACE`, and, when it may read LocalQueues, that `_KUEUE_QUEUE` exists, and, when it may read service accounts, that a non-default `_K8S_SERVICE_ACCOUNT` exists. Runs before any bucket is created. |
| `rcu-stage` | RCU bucket types only: stages the dataset in the state the type measures and checks its storage class (see [Rapid Cache Ultra bucket types](#rapid-cache-ultra-bucket-types)). |
| `seed-checkpoint` | When `_SEED_CHECKPOINT=true` and no external checkpoint is given, generates a per-run checkpoint so the measured run exercises the **restore** path. In shared-cluster mode, runs on a CPU node pool (`_SEED_*`). |
| `rcu-prepare-reads` | RCU bucket types only: checks the seed checkpoint's storage class, then warms the cache (warm) or replaces the objects the seed run read (cold). |
| `run-workload` | `helm install`s the chart and polls the JobSet to completion, recording start/end timestamps for the scrape. |
| `scrape-metrics` | Parses Cloud Logging into raw CSVs, aggregates them into one summary row (retrying for ingestion lag), and folds in system metrics. Runs on `python:3.12-slim` (the gcloud image ships no system `python3`). |
| `upload-summary` | Uploads the summary CSV from `scrape-metrics` to the results bucket. |
| `cleanup-helm` / `cleanup-cluster` / `delete-buckets` | Tear down the workload, ephemeral cluster/network (`cleanup-cluster` is skipped when `_CLUSTER` is set), and per-run buckets (skipped when `_SKIP_CLEANUP=true`). |
| `check-failure` | Fails the build if any earlier step recorded a failure (steps run with `allowFailure` so cleanup always happens). |

## Substitutions reference

### Required (no default)

| Substitution | Description |
| :----------- | :---------- |
| `_INFRA_PREFIX` | Prefix for all created resources (cluster, network, buckets, BigQuery dataset). Also selects the shared results bucket `gs://<_INFRA_PREFIX>-macrobench-results`. |
| `_ZONE` | GCP zone for the workload node pool and zonal buckets (e.g. `us-central1-a`), and the preferred zone for the ephemeral cluster's control plane (which may fall back to another zone in the region). In shared-cluster mode, set this to the accelerator nodes' zone. The region is derived from it. |
| `_GKE_SERVICE_ACCOUNT` | Email of the node service account (see prerequisites). Required in ephemeral mode only; ignored when `_CLUSTER` is set. |
| `_DATASET_PATH` | `gs://` directory of `*.parquet` shards (with a `text` column) to train on. Must match the run's region and bucket type. Not used by `adk-agent`. |
| `_REQUIREMENTS` | Whitespace-separated immutable pip specs/URLs installed last. Every workload requires the gcsfs build under test; the Ray workload needs nothing else. |
| `_HF_TOKEN` | HuggingFace token. Required only when `_MODEL_ID` is a gated HF repo (not a `gs://` path). |

### Tuning / optional (with defaults)

| Substitution | Default | Description |
| :----------- | :------ | :---------- |
| `_WORKLOAD` | `hf-datasets-pytorch-lightning` | Workload directory under `gcsfs/tests/perf/macrobenchmarks/workloads/`: `hf-datasets-pytorch-lightning`, `ray-data-ray-train-pytorch`, `torchtitan` or `adk-agent`. `hf-datasets-pytorch-lightning` supports ephemeral CPU and shared-cluster GPU runs (no TPU mode); `ray-data-ray-train-pytorch` supports ephemeral CPU, shared-cluster GPU, and shared-cluster TPU runs; `torchtitan` supports shared-cluster GPU and TPU runs only (see [TorchTitan on a shared cluster](#torchtitan-on-a-shared-cluster)); `adk-agent` is ephemeral CPU only in this pipeline. |
| `_BUCKET_TYPE` | `regional` | `regional`, `zonal`, `hns`, or a Rapid Cache Ultra type `{standard,hns}_rcu_{z,warm,cold}` (see below). `_DATASET_PATH` is copied into a fresh per-run bucket of this type, so its own type need not match. |
| `_MACHINE_TYPE` | `c4-standard-192` | Node machine type for the workload pool. |
| `_ENABLE_TIER1_NETWORKING` | `true` | Enable TIER_1 high-bandwidth egress (requires gVNIC / C-series). |
| `_NODES` | `2` | Number of workload nodes. |
| `_RANKS_PER_NODE` | `4` | Processes per node (stand-ins for GPU chips). |
| `_STEPS` | `100` | Training steps. |
| `_CHECKPOINT_INTERVAL` | `25` | Steps between checkpoint writes. |
| `_CKPT_TO_KEEP` | `1` | Checkpoints retained (older ones are deleted). |
| `_MODEL_ID` | `gs://huggingface-model-weights/Llama-3.1-8B` | HF repo id or `gs://` pre-staged weights. |
| `_CHECKPOINT_LOAD_PATH` | `""` | External `gs://` checkpoint to resume from (exercises restore). |
| `_SEED_CHECKPOINT` | `true` | Auto-generate a per-run seed checkpoint and restore from it. |
| `_TRAINING_STRATEGY` | `ddp` | `ddp`, `fsdp_sharded`, `fsdp_full`, `model_parallel_sharded`, or `model_parallel_full`. |
| `_TENSOR_PARALLEL_SIZE` | `4` | Tensor parallel size (used only for `model_parallel_*` strategies). |
| `_DATA_PARALLEL_SIZE` | `2` | Data parallel size (used only for `model_parallel_*` strategies). |
| `_SIMULATED_STEP_COMPUTE_SECONDS` | `1.0` | Per-step sleep standing in for GPU compute. |
| `_PER_DEVICE_BATCH` | `8` | Per-rank micro-batch size. |
| `_GRAD_ACCUM` | `1` | Gradient-accumulation steps. |
| `_DATALOADER_WORKERS` | `16` | Dataloader worker processes per rank. |
| `_IMAGE` | `""` | Container image for the pods. Empty uses `nvcr.io/nvidia/pytorch:26.10-py3`, except for `torchtitan`, which then uses its chart's pinned GPU or TPU image. |
| `_TORCH_DISTRIBUTED_TIMEOUT_SECONDS` | `900` | Per-collective Torch distributed timeout in seconds. |
| `_WORKLOAD_TIMEOUT_SECONDS` | `14400` | Workload/JobSet completion timeout in seconds (default 4 hours). |
| `_JOBSET_VERSION` | `v0.12.0` | JobSet controller release to install. |
| `_SKIP_CLEANUP` | `false` | Leave infra standing after the run (for debugging). |
| `_RUN_SOURCE` | `manual` | `manual` or `scheduled`. Only `scheduled` runs upload under `branch=<branch>/` for BigQuery ingestion; manual runs upload under `manual/branch=<branch>/` so ad-hoc runs on `main` stay off the dashboard. |
| `_RCU_WARMUP_SETTLE_SECONDS` | `""` | `*_rcu_warm` only: seconds to wait after the warm-up reads. Empty means 120 + 1.5 per GiB of the warmed objects. |
| `_SCENARIO` | `iterative-workspace` | `adk-agent` only: `iterative-workspace`, `genmedia-pipeline` or `hitl-handoff`. Each scenario is its own `workload_name` (`adk-<scenario>`). |
| `_ACCELERATOR` | `cpu` | Accelerator type (`cpu`, `gpu`, or `tpu`). Non-`cpu` requires `_CLUSTER`. Shared-cluster mode accepts `gpu` (`hf-datasets-pytorch-lightning`, `ray-data-ray-train-pytorch` or `torchtitan`) or `tpu` (`ray-data-ray-train-pytorch` or `torchtitan`). |
| `_CLUSTER` | `""` | Existing shared GKE cluster in `<project>/<location>/<cluster>` form. Empty runs in ephemeral CPU mode. |
| `_NAMESPACE` | `default` | Kubernetes namespace on the shared cluster (DNS label). |
| `_K8S_SERVICE_ACCOUNT` | `default` | Shared-cluster mode only: Kubernetes service account in `_NAMESPACE` (RFC 1123 subdomain, up to 253 characters) that the seed and measured pods run as. A dedicated service account keeps pods that do not name one from using the run's GCS identity. It does not isolate that identity from other tenants of `_NAMESPACE` (see [Prerequisites (shared-cluster mode)](#prerequisites-shared-cluster-mode)). Must be `default` in ephemeral CPU mode. |
| `_KUEUE_QUEUE` | `""` | Kueue `LocalQueue` name for shared-cluster scheduling (empty disables Kueue). |
| `_GPU_RDMA_CLAIM_TEMPLATE` | `""` | DRA `ResourceClaimTemplate` name for GPU RDMA NICs (empty disables DRA; must be empty when `_ACCELERATOR=tpu`). |
| `_GPUS_PER_NODE` | `8` | Physical GPUs per node on the shared GPU pool (enforces `_RANKS_PER_NODE <= _GPUS_PER_NODE` and full-node multi-node Kueue runs). |
| `_TPU_ACCELERATOR` | `""` | Shared-cluster TPU only: GKE TPU accelerator selector (`cloud.google.com/gke-tpu-accelerator`, must be `tpu7x`). Required when `_ACCELERATOR=tpu`; must be empty in CPU/GPU modes. |
| `_TPU_TOPOLOGY` | `""` | Shared-cluster TPU only: 3D GKE TPU chip topology (`cloud.google.com/gke-tpu-topology`, `WxHxD` such as `2x2x2`). Required when `_ACCELERATOR=tpu` (product must equal `_NODES × _TPU_CHIPS_PER_NODE`); must be empty in CPU/GPU modes. |
| `_TPU_PRIORITY` | `""` | Shared-cluster TPU only: optional Kueue priority class (`""`, `medium`, `low`, or `very-low`). When set, sets both `kueue.x-k8s.io/priority-class` on the JobSet and `priorityClassName` on pods; must be empty in CPU/GPU modes. |
| `_TPU_CHIPS_PER_NODE` | `4` | Shared-cluster TPU only: TPU chips (`google.com/tpu`) requested per pod. |
| `_SEED_MACHINE_TYPE` | `""` | Shared-cluster mode with seeding enabled: GCE instance type of the CPU node pool in `_ZONE` that runs `seed-checkpoint` (e.g. `n2d-standard-64`). |
| `_SEED_NODES` | `""` | Shared-cluster mode with seeding enabled: node count for `seed-checkpoint`. |
| `_SEED_RANKS_PER_NODE` | `""` | Shared-cluster mode with seeding enabled: ranks per node for `seed-checkpoint`. `_SEED_NODES × _SEED_RANKS_PER_NODE` must equal `_NODES × _RANKS_PER_NODE`. |
| `_SEED_TOLERATIONS` | `""` | Shared-cluster mode only: optional comma-separated `key=value` taints of the seed CPU node pool (e.g. `example.com/pool=cpu-pool`). Each pair adds an `Equal` / `NoSchedule` toleration to the seed pods only (never the measured run). |
| `_TORCHTITAN_MODEL` | `""` | `torchtitan` only: `llama3_70b`, `qwen3_5_397b` or `deepseek_v3_671b` (GPU only). Empty keeps the preset's model, else `llama3_70b`. |
| `_TORCHTITAN_FLAVOR` | `""` | `torchtitan` only: model flavor, such as `70B` or `debugmodel`, checked against the model and accelerator. Empty keeps the preset's flavor, else `70B`. |
| `_TORCHTITAN_SEQ_LEN` | `""` | `torchtitan` only: training sequence length. Empty keeps the preset's or chart's value. When set, it is part of `workload_name` (`-s<seq-len>`). |
| `_TORCHTITAN_PRESET` | `""` | `torchtitan` only: chart model preset `values_<preset>.yaml` (`qwen3_5_397b_gpu`, `qwen3_5_397b_tpu` or `deepseek_v3_671b_gpu`). Its suffix must match `_ACCELERATOR`, a set `_TORCHTITAN_MODEL` must match its model, and it needs `_TRAINING_STRATEGY=model_parallel_sharded`. Set `_MODEL_ID` to the preset's tokenizer. |
| `_TORCHTITAN_REF` | `main` | `torchtitan` on TPU only: `google-pytorch/torchtitan` branch, tag or full commit SHA the recipe clones. Must stay `main` on GPU and for other workloads. |

### Interaction notes

* **Restore precedence**: `_CHECKPOINT_LOAD_PATH` (if set) wins and the
  `seed-checkpoint` step no-ops. Otherwise, with `_SEED_CHECKPOINT=true`, the run
  restores from the auto-generated per-run seed. With both empty/false it is a
  fresh run with no restore measured.
* **Ranks/node cap**: keep `_RANKS_PER_NODE` at 4 on `c4-standard-192`. A
  restoring run's per-rank peak RSS roughly doubles (resident model+optimizer
  plus the `torch.load`'d checkpoint, ~92GB); 8 ranks × 92GB OOMs the 720GB host.
* **ADK workload**: `_WORKLOAD=adk-agent` needs `_SEED_CHECKPOINT=false`, an
  empty `_CHECKPOINT_LOAD_PATH` and a `regional`, `zonal` or `hns`
  `_BUCKET_TYPE`. It needs no `_DATASET_PATH`. Its artifacts go to the per-run
  checkpoint bucket, and no dataset bucket is created. Its chart installs
  `google-adk[fsspec]` from `requirements.txt` before `_REQUIREMENTS`, so a
  custom ADK build can be supplied alongside `gcsfs` in `_REQUIREMENTS`. Set
  `_IMAGE` to a plain Python image that includes `git` (for `git+https`
  requirements), such as `python:3.12`, with `_NODES=1` and
  `_MACHINE_TYPE=c4-standard-48` (the smallest C4 machine that supports
  `TIER_1` networking).
* **Region/type coupling**: `_BUCKET_TYPE`, `_ZONE`, and `_DATASET_PATH` must
  agree, and the results bucket must be co-located with the build `LOCATION` (the
  BigQuery dataset is created there and cannot read a cross-region bucket).

### Rapid Cache Ultra bucket types

`standard_rcu_{z,warm,cold}` (flat) and `hns_rcu_{z,warm,cold}` (HNS) give both
per-run buckets an admit-on-first-miss Rapid Cache Ultra cache in `_ZONE`, the
workload node pool's zone. The suffix sets the state of the objects the
measured run reads:

| State | Dataset | Seed checkpoint | Before `run-workload` |
| :-- | :-- | :-- | :-- |
| `z` | Copied in by gcsfs with `rcu_rapid_write=True` (`RAPID`), in a Job on the workload node pool | Written by gcsfs with `gcsfs.rcuRapidWrite=true` (`RAPID`) | Nothing |
| `warm` | Copied in by gcloud (`STANDARD`) | Written over HTTP (`STANDARD`, default) | A Job reads the first MiB of every dataset and seed object from `_ZONE`, then the step waits `_RCU_WARMUP_SETTLE_SECONDS` |
| `cold` | Copied in by gcloud (`STANDARD`) | Written over HTTP (`STANDARD`, default) | Restore runs copy the dataset in again and the seed to a new prefix, because the seed run read them from `_ZONE` |

* The storage class of every staged object is checked by listing, except the cold-restore re-copies, which gcloud writes as `STANDARD`.
* Writes to RCU buckets default to HTTP (`STANDARD` objects). `*_rcu_z` sets
  `gcsfs.rcuRapidWrite=true` (`FSSPEC_GCS_RCU_RAPID_WRITE="true"`) on both the
  seed and workload releases so checkpoint saves write `RAPID` objects;
  `*_rcu_warm` and `*_rcu_cold` leave it `false`, so their checkpoint saves
  write `STANDARD` objects over HTTP (only `z` rows measure `RAPID` saves;
  schedule fresh runs on `z` only).
* Requirements: the project is allowlisted for Rapid Cache Ultra (flat buckets
  have their own allowlist), `_ZONE` supports it, the gcsfs in `_REQUIREMENTS`
  supports it (`rcu-stage` checks this), and `_CHECKPOINT_LOAD_PATH` is empty.
* Warm rows are only meaningful where the zone ingests objects on read.
* Bucket-level read metrics may not count bytes served by the cache. Compare
  `standard_rcu_z` with a `zonal` run before trusting the read-bytes and
  amplification columns of RCU rows.
* `delete-buckets` disables the caches asynchronously, so deleting the buckets
  can fail; `cleanup-leaked-resources` deletes them in a later build.

## Shared GPU/TPU clusters

Setting `_CLUSTER=<project>/<location>/<cluster>` switches the run pipeline from
ephemeral CPU mode to **shared-cluster mode**, targeting an existing GKE cluster
(possibly in another GCP project, and optionally managed by Kueue).

### What changes in shared-cluster mode

* **No cluster or network lifecycle**: `create-cluster` and `cleanup-cluster`
  are skipped, and `cleanup-leaked-resources` never touches clusters, networks,
  or subnets.
* **Scoped Helm releases and graceful uninstall**: the pipeline installs only
  its own Helm releases into `_NAMESPACE` (with `HELM_DRIVER=configmap`, so no
  Secrets access is needed), disables `workload.hostCachePath`, and labels every
  JobSet with `gcsfs-macrobench/infra-prefix=<infra-prefix>`. In shared-cluster
  mode, every release uninstall (`cleanup-helm`, `seed-checkpoint`,
  `wait_for_jobset` on failure/timeout/eviction-limit, and
  `cleanup-leaked-resources`)
  uses `helm uninstall --cascade=foreground --wait --timeout 10m` so accelerator
  pods terminate cleanly instead of being orphaned or force-deleted (TPU pods
  must never be force-deleted). `cleanup-leaked-resources` only reaps this
  pipeline's per-run shared buckets
  (`<infra-prefix>-macrobench-shared-{checkpoint,dataset}-*`) in the build
  project and JobSets carrying that label in `_NAMESPACE` once older than 24
  hours.
* **Node selection**: pods select nodes with
  `node.kubernetes.io/instance-type=<_MACHINE_TYPE>` and
  `topology.kubernetes.io/zone=<_ZONE>` instead of
  `cloud.google.com/gke-nodepool`. On TPU runs, the chart also adds
  `cloud.google.com/gke-tpu-accelerator=<_TPU_ACCELERATOR>` and
  `cloud.google.com/gke-tpu-topology=<_TPU_TOPOLOGY>`. The pipeline also sets
  `workload.exclusiveNode=true` so macrobenchmark pods of different runs never
  share a node on a shared cluster; a second concurrent run's seed waits for
  free nodes, so the seed CPU node pool must have at least `_SEED_NODES` free
  nodes.
* **Cross-project metric scraping**: `scrape-metrics` queries Cloud Logging
  (scoped to the cluster name and `_NAMESPACE`) and pod/node Cloud Monitoring
  series (pods scoped to the cluster name and `_NAMESPACE`; node capacity
  scoped to the measured pods' node names) in the cluster's project, while
  per-run GCS bucket metrics and sizes remain in the build project.

### Substitutions for a shared-cluster GPU run

In addition to the shared-cluster substitutions (`_CLUSTER`, `_ACCELERATOR=gpu`,
`_NAMESPACE`, and optionally `_KUEUE_QUEUE` and `_GPU_RDMA_CLAIM_TEMPLATE`), set
these existing substitutions explicitly for a GPU run:

| Substitution | Requirement in shared-cluster GPU mode |
| :----------- | :------------------------------------- |
| `_MACHINE_TYPE` | Accelerator node instance type (e.g. `a3-ultragpu-8g`), matched via `node.kubernetes.io/instance-type`. |
| `_RANKS_PER_NODE` | Processes/GPUs per node (e.g. `8` on `a3-ultragpu-8g`). Multi-node runs with `_KUEUE_QUEUE` set must use full nodes (at least `_GPUS_PER_NODE`, default `8`). |
| `_GPUS_PER_NODE` | Optional (default `8`). Physical GPUs per node on the accelerator pool; set to e.g. `4` on 4-GPU node pools so multi-node `_KUEUE_QUEUE` validation matches the hardware. |
| `_SIMULATED_STEP_COMPUTE_SECONDS` | Must be `0` (`init-variables` rejects non-zero values in shared-cluster mode). |
| `_WORKLOAD_TIMEOUT_SECONDS` | At most `10800` (3 hours; `init-variables` rejects higher values). Also sets the pod label `declared-duration-minutes` (rounded up to whole minutes). |
| `_ZONE` | Zone of the accelerator nodes (used for `topology.kubernetes.io/zone` and zonal bucket placement). |

`_GKE_SERVICE_ACCOUNT` is not required when `_CLUSTER` is set. `_HF_TOKEN` is
disallowed in shared-cluster mode (`init-variables` rejects non-empty values),
because Helm release values (stored in ConfigMaps) and JobSet pod specs are
readable by any user with read access in `_NAMESPACE`; stage weights in GCS and
set `_MODEL_ID=gs://...` instead.

**Image and NCCL compatibility**: the workload image's `torch` must be
compatible with the NCCL the cluster provides to GPU pods (a cluster-provided
NCCL can take precedence over the image's); pick `_IMAGE` accordingly. A
mismatch fails at `import torch` with an undefined NCCL symbol.

### Substitutions for a shared-cluster TPU run

Only `ray-data-ray-train-pytorch` and `torchtitan` support `_ACCELERATOR=tpu`
(`hf-datasets-pytorch-lightning` has no TPU mode). Set the shared-cluster
substitutions (`_CLUSTER`, `_ACCELERATOR=tpu`, `_WORKLOAD`,
`_NAMESPACE`, and optionally `_KUEUE_QUEUE`) together with the TPU knobs below:

| Substitution | Requirement in shared-cluster TPU mode |
| :----------- | :------------------------------------- |
| `_WORKLOAD` | `ray-data-ray-train-pytorch` or `torchtitan`. |
| `_MACHINE_TYPE` | TPU host instance type (e.g. `tpu7x-standard-4t`), matched via `node.kubernetes.io/instance-type`. |
| `_TPU_ACCELERATOR` | Required. GKE TPU accelerator label (`cloud.google.com/gke-tpu-accelerator`, must be `tpu7x`). |
| `_TPU_TOPOLOGY` | Required. 3D chip topology (`cloud.google.com/gke-tpu-topology`, `WxHxD` positive integers such as `2x2x2`). Its product must equal `_NODES × _TPU_CHIPS_PER_NODE`. |
| `_TPU_CHIPS_PER_NODE` | Positive integer (default `4`). Sets `google.com/tpu` requests/limits per pod. |
| `_RANKS_PER_NODE` | Must equal `2 × _TPU_CHIPS_PER_NODE` (one rank per TensorCore, e.g. `8` on 4-chip hosts). |
| `_TRAINING_STRATEGY` | `fsdp_sharded` (`torchtitan` also accepts `model_parallel_sharded`). |
| `_TPU_PRIORITY` | Optional (`""`, `medium`, `low`, or `very-low`). When set, adds `kueue.x-k8s.io/priority-class` on the JobSet and `priorityClassName` on pods; the cluster must define a matching `PriorityClass`. |
| `_GPU_RDMA_CLAIM_TEMPLATE` | Must be empty. |
| `_IMAGE` | TorchTPU container image bundling `torch`, `torch-tpu`, and `libtpu` (the launcher pins those packages so `pip` does not replace them). Leave empty for `torchtitan` to use its chart's pinned image. |
| `_SIMULATED_STEP_COMPUTE_SECONDS` | Must be `0`. |
| `_WORKLOAD_TIMEOUT_SECONDS` | At most `10800` (3 hours). Sets the pod label `declared-duration-minutes` (rounded up to whole minutes). |
| `_ZONE` | Zone of the TPU slice and seed CPU node pool (`topology.kubernetes.io/zone` and zonal bucket placement). |

`_GKE_SERVICE_ACCOUNT` is not required when `_CLUSTER` is set.

* **Fail-fast validation (`init-variables`)**: before creating buckets or
  touching the cluster, `init-variables` verifies `_WORKLOAD` is
  `ray-data-ray-train-pytorch` or `torchtitan`,
  `_TPU_ACCELERATOR=tpu7x`, 3D `_TPU_TOPOLOGY` format (`WxHxD`) and
  chip-count match (`product(_TPU_TOPOLOGY) == _NODES × _TPU_CHIPS_PER_NODE`),
  positive `_TPU_CHIPS_PER_NODE`, `_RANKS_PER_NODE == 2 × _TPU_CHIPS_PER_NODE`,
  `_TRAINING_STRATEGY=fsdp_sharded` (or `model_parallel_sharded` for
  `torchtitan`), empty `_GPU_RDMA_CLAIM_TEMPLATE`,
  `_TPU_PRIORITY` in `{"", medium, low, very-low}`, plus the standard
  shared-cluster checks (`_BUCKET_TYPE` in `{regional, zonal, hns}`,
  `_WORKLOAD_TIMEOUT_SECONDS <= 10800`, `_SIMULATED_STEP_COMPUTE_SECONDS == 0`,
  and matching seed world size when seeding is enabled). In CPU and GPU modes,
  setting `_TPU_ACCELERATOR`, `_TPU_TOPOLOGY`, or `_TPU_PRIORITY` is rejected.
* **Cluster requirements**: the target cluster must have the JobSet CRD
  (`jobsets.jobset.x-k8s.io`), TPU nodes matching
  `node.kubernetes.io/instance-type`, `topology.kubernetes.io/zone`,
  `cloud.google.com/gke-tpu-accelerator`, and `cloud.google.com/gke-tpu-topology`
  exposing `google.com/tpu` (the chart tolerates `google.com/tpu:NoSchedule`),
  a CPU node pool in `_ZONE` matching `_SEED_MACHINE_TYPE` when seeding is
  enabled, and (if set) the `_KUEUE_QUEUE` `LocalQueue` and `_TPU_PRIORITY`
  `PriorityClass`. Multi-host slices (`_NODES > 1`) are kept in one node pool:
  with `_KUEUE_QUEUE` set, the queue's TPU `ResourceFlavor` needs a Kueue
  `Topology` with a `cloud.google.com/gke-nodepool` level (the chart requests
  `kueue.x-k8s.io/podset-required-topology`); without it, the chart uses
  JobSet's `alpha.jobset.sigs.k8s.io/exclusive-topology`.
* **20-character release name limit**: TPU JobSet release names must be at most
  20 characters (enforced by the Ray and TorchTitan charts). Cloud Build's `RUN_ID`
  (`buildid-<8-char build id>`, 16 characters) and `SEED_RELEASE`
  (`<RUN_ID>-s`, 18 characters) satisfy this automatically.

Example ad-hoc `gcloud builds triggers run` invocation using the run trigger
created in [Setting up the triggers](#setting-up-the-triggers) (replace
placeholders with your own values; use `gcloud builds triggers run --branch=...`
rather than `gcloud builds submit` so Cloud Build populates `BRANCH_NAME`):

```bash
gcloud builds triggers run gcsfs-macrobench-run \
  --project=my-project \
  --region=us-west1 \
  --branch=main \
  --substitutions=\
_INFRA_PREFIX=my-prefix,\
_CLUSTER=my-tpu-project/us-west1/my-tpu-cluster,\
_ZONE=us-west1-a,\
_NAMESPACE=default,\
_KUEUE_QUEUE=my-local-queue,\
_ACCELERATOR=tpu,\
_WORKLOAD=ray-data-ray-train-pytorch,\
_MACHINE_TYPE=tpu7x-standard-4t,\
_TPU_ACCELERATOR=tpu7x,\
_TPU_TOPOLOGY=2x2x2,\
_TPU_CHIPS_PER_NODE=4,\
_TPU_PRIORITY=low,\
_NODES=2,\
_RANKS_PER_NODE=8,\
_TRAINING_STRATEGY=fsdp_sharded,\
_SIMULATED_STEP_COMPUTE_SECONDS=0,\
_WORKLOAD_TIMEOUT_SECONDS=3600,\
_SEED_MACHINE_TYPE=c4-standard-96,\
_SEED_NODES=4,\
_SEED_RANKS_PER_NODE=4,\
_IMAGE=<tpu-image>,\
_DATASET_PATH=gs://my-dataset-bucket/parquet,\
_MODEL_ID=gs://my-model-bucket/Llama-3.1-8B,\
_REQUIREMENTS=https://example.invalid/gcsfs.whl#sha256=<sha256>,\
_STEPS=20,\
_CHECKPOINT_INTERVAL=10,\
_RUN_SOURCE=manual
```

### TorchTitan on a shared cluster

`_WORKLOAD=torchtitan` runs the TorchTitan chart on a shared GPU or TPU
cluster as a fresh run. Seeding and restore are not supported for it yet.

* **Required settings**: `_CLUSTER`, `_DATASET_PATH`, a `gs://` `_MODEL_ID`, a
  positive `_STEPS`, `_SEED_CHECKPOINT=false`, an empty
  `_CHECKPOINT_LOAD_PATH`, `_TRAINING_STRATEGY` `fsdp_sharded` or
  `model_parallel_sharded`, and `_CKPT_TO_KEEP >= 2` (TorchTitan rejects `1`
  because it purges before each save, and the pipeline rejects `0`). The
  defaults `ddp` and `1` are rejected.
* **Model**: `_TORCHTITAN_MODEL`, `_TORCHTITAN_FLAVOR`, `_TORCHTITAN_SEQ_LEN`
  and `_TORCHTITAN_PRESET` select the model. `init-variables` checks the flavor
  against the model and accelerator (the same lists as the chart), that
  `_TORCHTITAN_MODEL` matches the preset when both are set, that a preset runs
  with `model_parallel_sharded` (every preset uses expert parallelism), and
  that GPU `qwen3_5_397b` (multimodal) runs with `_PER_DEVICE_BATCH=1`. The
  pipeline's own substitutions (`_NODES`, `_RANKS_PER_NODE`, `_MODEL_ID`,
  `_TRAINING_STRATEGY`, `_TENSOR_PARALLEL_SIZE`, `_DATA_PARALLEL_SIZE` and
  `_PER_DEVICE_BATCH`) override a preset's values, so set them to match it.
  For `model_parallel_sharded`, `_TENSOR_PARALLEL_SIZE × _DATA_PARALLEL_SIZE`
  must equal the world size, or only divide it with a preset, because a preset
  can add pipeline, context and replicate dimensions. TorchTitan validates the
  full mesh at startup.
* **TorchTitan version**: on TPU, the recipe clones
  `google-pytorch/torchtitan` at `_TORCHTITAN_REF` (default `main`). Set it to
  a branch, a tag or a full 40-character commit SHA to pin a known-good
  commit. The GPU recipe installs TorchTitan from its chart's
  `requirements.txt`, so `_TORCHTITAN_REF` must stay `main` on GPU.
* **Tokenizer**: `_MODEL_ID` is the `gs://` directory of the tokenizer files,
  and it overrides the preset's. The default is the Llama 3.1 tokenizer, so set
  `_MODEL_ID=gs://huggingface-model-weights/Qwen3.5-397B-A17B` with the
  `qwen3_5_397b_*` presets and
  `_MODEL_ID=gs://huggingface-model-weights/DeepSeek-V3.1-Base` with
  `deepseek_v3_671b_gpu` (the values in the presets). The `debugmodel` flavors
  need a 2048-token tokenizer such as TorchTitan's `tests/assets/tokenizer`.
* **Placement**: the pipeline sets `workload.exclusiveNode=true`, so
  macrobenchmark pods of different runs never share a node. Multi-host TPU
  slices stay in one node pool (Kueue's
  `kueue.x-k8s.io/podset-required-topology` with `_KUEUE_QUEUE`, JobSet's
  `alpha.jobset.sigs.k8s.io/exclusive-topology` without it).
* **Eviction**: the pipeline sets `workload.overwriteExistingRun=true`, so
  node 0 of a re-admitted JobSet deletes the checkpoints of its evicted
  attempt and trains all `_STEPS` again.
* **Results**: rows use `workload_name`
  `torchtitan-<model>-<flavor>-<accelerator>`, or
  `torchtitan-<model>-<flavor>-s<seq-len>-<accelerator>` when
  `_TORCHTITAN_SEQ_LEN` is set (for example
  `torchtitan-llama3_70b-debugmodel-tpu`), and record the image the chart ran.
  `run-workload` reads these from the installed JobSet, so they include the
  preset's and chart's defaults. `global_batch_size` counts TorchTitan's
  pipeline microbatches and DP replicate groups as well as the DP shards.

### Queueing, timeouts, and eviction

* **Pipeline timeout**: `macrobenchmarks-cloudbuild.yaml` has a 24-hour
  (`86400s`) timeout for all runs. Ephemeral CPU runs still aim for 6 hours:
  CPU JobSet waits stop 5 h 30 min after `init-variables`
  (`BUILD_DEADLINE_EPOCH`), which normally leaves enough time for scrape and
  cleanup. The other steps are not capped, so a CPU build can run past 6 hours
  (for example when the metrics scrape retries);
  `cleanup-leaked-resources` therefore also keeps the resources of builds that
  are still running.
* **Two-phase wait**: in shared-cluster mode, a JobSet may wait in the Kueue
  queue for many hours before admission. The run timeout
  (`_WORKLOAD_TIMEOUT_SECONDS`) starts only after the JobSet is admitted
  (`.spec.suspend != true`).
* **Queue timeout and eviction**: if a JobSet is never admitted in time to
  finish before the build deadline (leaving margin for scrape/cleanup, and for
  the measured run when waiting on the seed), or if it fails or restarts
  (`.status.restarts > 0`), the step fails and immediately uninstalls the Helm
  release. If Kueue evicts an admitted JobSet (`.spec.suspend == true`), the
  step leaves the suspended JobSet, per-run buckets, and generated seed
  checkpoint in place and returns to the queue to wait for re-admission with a
  fresh run timeout (still capped by the build deadline), up to 5 evictions;
  the next eviction fails the step and uninstalls the release. The seed
  checkpoint is reused on re-admission. After completion the step reads the
  JobSet's pods, which belong to the final attempt only (an eviction deletes
  the running pods): their node names become `MEASURED_NODE_NAMES` and their
  earliest start time becomes the start of the measurement window, so the
  metrics scrape covers only the final, completed attempt, even when an
  eviction and re-admission fell between two 30-second polls.
* **Job deadline**: Cloud Build skips the cleanup steps of a build that is
  cancelled or times out, so each Job also carries `activeDeadlineSeconds` of
  `_WORKLOAD_TIMEOUT_SECONDS` plus 10 minutes. A run that hangs after such a
  build still stops by itself. Kubernetes restarts this clock when a
  suspended Job resumes, so queue time and evicted attempts do not count. A
  JobSet that is still queued when its build ends is not removed until a later
  shared-cluster build with the same `_INFRA_PREFIX` reaps it (after 24 hours),
  and may be admitted and run before then.

### Seeding on a CPU node pool

When `_SEED_CHECKPOINT=true` and `_CHECKPOINT_LOAD_PATH` is empty,
`seed-checkpoint` runs on a CPU node pool of the shared cluster instead of
consuming accelerator capacity, because it only needs to write a 1-step
checkpoint that the GPU or TPU run can restore.

* Set `_SEED_MACHINE_TYPE` (e.g. `n2d-standard-64`), `_SEED_NODES`, and
  `_SEED_RANKS_PER_NODE`. The seed CPU node pool (`_SEED_MACHINE_TYPE`) must
  have nodes in `_ZONE` (the chart keeps the `topology.kubernetes.io/zone`
  selector). When `_KUEUE_QUEUE` is set, the backing ClusterQueue must also
  admit CPU pods on `_SEED_MACHINE_TYPE` (for GPU-only queues, pass
  `_CHECKPOINT_LOAD_PATH` or set `_SEED_CHECKPOINT=false`).
* If the seed CPU node pool carries `NoSchedule` taints (for example, a
  dedicated CPU pool), set `_SEED_TOLERATIONS` to a comma-separated list of
  `key=value` pairs (e.g. `example.com/pool=cpu-pool`). Each pair becomes an
  `Equal` / `NoSchedule` toleration passed via `extraTolerations` to the seed
  pods only — it is never applied to the measured run.
* The seed runs with the same `_IMAGE` and the same world size
  (`_SEED_NODES × _SEED_RANKS_PER_NODE` must equal
  `_NODES × _RANKS_PER_NODE`). For `model_parallel_*` strategies,
  `_SEED_RANKS_PER_NODE` must also be a multiple of `_TENSOR_PARALLEL_SIZE`.
* The pipeline passes `accelerator=cpu`, clears `gpu.rdmaClaimTemplate`, omits
  `tpu.*` overrides (so seed pods request no GPUs or TPUs and carry no TPU node
  selectors), and sets `workload.seedTargetAccelerator=<_ACCELERATOR>` (`gpu`
  or `tpu`) so the launcher preserves the image's CUDA or TorchTPU `torch`
  stack (and disables TPU backend autoload on CPU seed pods when targeting
  `tpu`) and writes a checkpoint format the measured run can restore.
* **Seed sizing**: the seed CPU nodes need enough ephemeral storage for the
  workload image. With the host cache disabled in shared-cluster mode, the
  model is staged in the pod's memory-backed `/dev/shm` (for both Lightning
  and Ray), so count the model size in the pod's memory. Under `ddp`, each
  rank holds the full model and optimizer state (about 48 GB for Llama 3.1
  8B).
* **Ray CPU seed memory sizing**: in addition to the staged model in
  `/dev/shm` (when the host cache is off) and the per-rank model and optimizer
  state under `ddp`, each Ray pod also holds the Ray object store
  (`workload.rayObjectStoreMemoryBytes`, default 50 GB). Choose
  `_SEED_RANKS_PER_NODE` (and `_SEED_NODES` to keep the world size equal) so
  each seed pod fits in the `_SEED_MACHINE_TYPE` nodes' memory.

### Prerequisites (shared-cluster mode)

Grant these generic IAM roles and Kubernetes RBAC permissions in addition to the
build-project storage/BigQuery roles from [Prerequisites](#prerequisites):

* **Cloud Build service account on the cluster's project**:
  * `roles/container.clusterViewer` -- fetch cluster credentials.
  * `roles/logging.viewer` and `roles/monitoring.viewer` -- scrape pod logs and
    pod/node metrics from the cluster's project.
* **Cloud Build service account in-cluster RBAC**:
  * In `_NAMESPACE`: `create`, `get`, `list`, and `delete` on
    `jobsets.jobset.x-k8s.io` and `services`; `create`, `get`, `list`,
    `update`, and `delete` on `configmaps` (Helm stores and updates release
    state in ConfigMaps via `HELM_DRIVER=configmap`, so no Secrets access is
    needed); plus `get`/`list` on `pods` and `get` on `pods/log`.
    `check-cluster` fails the build up front when one of these is missing
    (`pods/log` is only used for diagnostics and is not checked).
  * Optional: `get` on `localqueues.kueue.x-k8s.io`, so `check-cluster` can
    reject a `_KUEUE_QUEUE` that does not exist instead of leaving the JobSet
    suspended until the queue timeout.
  * Optional: `get` on `serviceaccounts`, so `check-cluster` can reject a
    non-default `_K8S_SERVICE_ACCOUNT` that does not exist instead of leaving
    the JobSet without pods until the queue timeout.
  * No cluster-scoped CRD RBAC is required (`check-cluster` verifies
    `jobset.x-k8s.io/v1alpha2` via standard Kubernetes API discovery).
* **Pod identity** (the `_K8S_SERVICE_ACCOUNT` Kubernetes service account in
  `_NAMESPACE`, `default` unless set, via Workload Identity or node SA):
  * `roles/storage.objectAdmin` on the per-run dataset and checkpoint buckets.
    Their names change every run, so scope the grant with an IAM condition on
    the bucket name prefix, for example
    `resource.name.startsWith("projects/_/buckets/<_INFRA_PREFIX>-macrobench-shared-")`.
    IAM conditions only apply to buckets with uniform bucket-level access.
    A grant on the whole build project also works, but it reaches every
    bucket in the project, so avoid it when other tenants share `_NAMESPACE`.
  * Read access (`roles/storage.objectViewer`) to `_MODEL_ID` when staged in
    GCS.

  Any pod in `_NAMESPACE` that runs as `_K8S_SERVICE_ACCOUNT` gets these
  grants. A dedicated service account only keeps pods that omit
  `serviceAccountName` (and so run as `default`) from picking them up. Anyone
  who can create pods or JobSets in `_NAMESPACE` can still set
  `serviceAccountName` to it. To isolate the grants from other tenants, run in
  a dedicated namespace or enforce an admission policy that restricts which
  workloads may use the service account.

Shared-cluster TPU runs need the same IAM roles and in-cluster RBAC as GPU
runs (no extra Kubernetes permissions are required). When `_TPU_PRIORITY` is
set, the cluster must also have a matching `PriorityClass`.

### Summary `workload_name`

* Lightning GPU runs (`_WORKLOAD=hf-datasets-pytorch-lightning`,
  `_ACCELERATOR=gpu`) record `workload_name` as `hf-pytorch-lightning-gpu`.
* Ray GPU runs (`_WORKLOAD=ray-data-ray-train-pytorch`, `_ACCELERATOR=gpu`)
  record `workload_name` as `ray-data-ray-train-pytorch-gpu`.
* Ray TPU runs (`_WORKLOAD=ray-data-ray-train-pytorch`, `_ACCELERATOR=tpu`)
  record `workload_name` as `ray-data-ray-train-pytorch-tpu`.
* CPU `workload_name` values are unchanged (`hf-pytorch-lightning-cpu`,
  `ray-data-ray-train-pytorch`, `adk-<scenario>`).

### Not supported in shared-cluster mode

`init-variables` rejects the following in shared-cluster mode:

* Rapid Cache Ultra bucket types (`*_rcu_*`) -- only `regional`, `zonal`, and
  `hns` are supported.
* `adk-agent`.
* Lightning on TPU (`_WORKLOAD=hf-datasets-pytorch-lightning` with
  `_ACCELERATOR=tpu`) -- only `ray-data-ray-train-pytorch` has a TPU mode.

## Setting up the triggers

Create two Cloud Build triggers (adjust the substitution values for your
project):

**Run trigger:**
```bash
gcloud builds triggers create manual \
  --name=gcsfs-macrobench-run \
  --region=<LOCATION> \
  --repo=<YOUR_REPO> --repo-type=<GITHUB|CLOUD_SOURCE_REPOSITORIES> \
  --branch=main \
  --build-config=cloudbuild/macrobenchmarks/macrobenchmarks-cloudbuild.yaml \
  --substitutions=_INFRA_PREFIX=gcsfs-macrobench,_ZONE=us-central1-a,_GKE_SERVICE_ACCOUNT=<SA_EMAIL>,_DATASET_PATH=gs://<YOUR_DATASET_BUCKET>/parquet,_REQUIREMENTS=gcsfs,_HF_TOKEN=<TOKEN_IF_NEEDED>
```

**Ingestion trigger** (run after the run pipeline, or on a schedule):
```bash
gcloud builds triggers create manual \
  --name=gcsfs-macrobench-ingest \
  --region=<LOCATION> \
  --repo=<YOUR_REPO> --repo-type=<GITHUB|CLOUD_SOURCE_REPOSITORIES> \
  --branch=main \
  --build-config=cloudbuild/macrobenchmarks/macrobenchmarks-ingestion-cloudbuild.yaml \
  --substitutions=_INFRA_PREFIX=gcsfs-macrobench,_DATASET_NAME=macrobenchmarks
```

`_INFRA_PREFIX` **must match** between the two triggers -- the ingestion pipeline
reads `gs://<_INFRA_PREFIX>-macrobench-results/branch=*.csv` and writes to a
dataset named `<_INFRA_PREFIX>_<_DATASET_NAME>` (hyphens collapsed to
underscores).

Leave `_RUN_SOURCE` unset on the run trigger itself (so ad-hoc Cloud Build UI
and `gcloud builds triggers run` runs default to `manual` and upload under
`manual/branch=...`, outside BigQuery ingestion). For scheduled runs, pass
`_RUN_SOURCE=scheduled` per invocation in the Cloud Scheduler regional `:run`
request with `Content-Type: application/json` and body
`{"source":{"substitutions":{"_RUN_SOURCE":"scheduled"}}}` (or pass
`--substitutions=_RUN_SOURCE=scheduled` for an intentional one-off publish).
Note that Cloud Build UI **Retry** on a scheduled build and Cloud Scheduler
**Force run** both inherit `_RUN_SOURCE=scheduled`; use Triggers → Run or
`gcloud builds triggers run` for ad-hoc debugging.

## Metrics: summary schema, results, and ingestion

### Where results land

Each run uploads one summary CSV to:

```
gs://<_INFRA_PREFIX>-macrobench-results/branch=<branch>/<YYYYMMDD>/<run_id>/<timestamp>.csv         # _RUN_SOURCE=scheduled (ingested)
gs://<_INFRA_PREFIX>-macrobench-results/manual/branch=<branch>/<YYYYMMDD>/<run_id>/<timestamp>.csv  # _RUN_SOURCE=manual (default, not ingested)
```

### Summary schema

The summary row is one wide record. Its columns -- and their BigQuery types --
are defined once in
[`macrobenchmarks_schema.json`](macrobenchmarks_schema.json) (the single source
of truth; the calculator derives its CSV header from it). The columns, by family:

* **Run configuration**: `run_id`, `workload_name`, `requirements`, `image`,
  `bucket_type`, `zone`, `region`, `machine_type`, `nodes`, `ranks_per_node`,
  `steps`, `checkpoint_interval`, `checkpoints_to_keep`, `dataset_path`,
  `model_id`, `training_strategy`, `simulated_step_compute_seconds`,
  `per_device_train_batch_size`, `gradient_accumulation_steps`,
  `global_batch_size`, `dataloader_num_workers`.
* **Step time**: `mean_step_time`, `stable_window_avg_step_time`,
  `stable_window_total_step_duration`, `training_window_avg_step_time`,
  `training_window_total_step_duration`.
* **Checkpoint write / restore / delete**: `checkpoint_<op>_time_{min,max,avg,stddev,p50,p90,p99,p100}`,
  `num_checkpoint_<op>_datapoints`, plus `checkpoint_restore_time_initial`.
* **Data loading**: `accelerator_blocked_time`, `accelerator_blocked_percent`.
  Ray also populates `data_wait_total_time`, `data_wait_iterator_setup_time`,
  and `data_wait_batch_fetch_time` from the same bottleneck iterator snapshot.
  These four families are defined per workload and are only comparable within a
  single `workload_name`: Lightning measures profiler spans around the fit
  loop's dataloader calls, Ray measures its iterator's cumulative blocked
  timers. `num_data_wait_spans` is Lightning-only -- Ray's equivalent counter
  counts every batch fetch, so it is deliberately left `N/A` rather than put a
  differently-scaled value in a shared column.
* **System / resource**: `cpu_usage_{peak,mean}_cores`,
  `memory_usage_{peak,mean}_bytes`, `memory_limit_utilization_peak`,
  `cpu_limit_utilization_peak`,
  `network_{received,sent}_{peak,mean}_bytes_per_sec`.
* **Read amplification**: `checkpoint_read_bytes`, `checkpoint_read_request_count`,
  `checkpoint_restored_bytes`, `checkpoint_read_amplification_ratio`,
  `dataset_read_bytes`, `dataset_read_request_count`, `dataset_size_bytes`,
  `dataset_sample_count`, `dataset_read_amplification_ratio`.

`global_batch_size` is derived, not passed in. For `model_parallel_*` strategies
it is `per_device_batch x grad_accum x data_parallel_size`, because
tensor-parallel ranks cooperate on one sample rather than each consuming their
own; every other strategy uses `nodes x ranks_per_node`. The model-parallel case
changed with the Ray workload and applies to both workloads, so a `model_parallel_*`
series that spans that change will step -- compare across it with care.

The per-metric aggregation logic lives in `metrics/` (`calculate.py`,
`stats.py`, `parsers/hf.py`, `parsers/ray_train.py`, `monitoring.py`,
`gcs_monitoring.py`). Both
workloads emit the same Lightning-style text records for shared metrics and use
regex parsers; Ray adds one record for its iterator snapshot. Ray actors write
each metric atomically to the container's original stdout, bypassing Ray's
asynchronous worker-log forwarding. Its strict profile still makes missing
steps, checkpoint commits/sizes, dataset build, data-leader snapshots, required
restores, or retention deletions fail collection and prevent summary upload.
External Cloud Monitoring enrichment remains best effort and can leave its
fields `N/A`.

### Ingestion into BigQuery

`macrobenchmarks-ingestion-cloudbuild.yaml`:

1. Ensures the dataset `<_INFRA_PREFIX>_<_DATASET_NAME>` exists (created in
   `LOCATION`).
2. Recreates an external **`staging`** table pointing at `branch=*.csv` in the
   results bucket (excluding `manual/`), using `macrobenchmarks_schema.json`.
3. Runs `ingest.sql`, which maintains a **`history`** table partitioned by
   `run_date`: it auto-evolves the schema when new columns appear, extracts
   metadata (`run_date`, `build_id`, `run_timestamp`) from the source path,
   excludes `manual/` URIs as defense-in-depth, and inserts new rows --
   deduplicating on `source_uri` so re-runs don't double-count.

After ingestion, the metrics are available as rows in the **`history`** table of
the `<_INFRA_PREFIX>_<_DATASET_NAME>` BigQuery dataset.
