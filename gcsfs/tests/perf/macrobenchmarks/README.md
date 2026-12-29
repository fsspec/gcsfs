# GCSFS Macrobenchmarks

A macrobenchmark is an end-to-end, training-shaped run on GKE that measures
one `gcsfs` build under realistic storage I/O:

- streaming Parquet dataset reads,
- periodic checkpoint writes,
- checkpoint restore, and
- deletion of old checkpoints.

Dataset reads and checkpoint transfers to and from `gs://` go through
`gcsfs`/`fsspec`.

To run it, use Cloud Build; see
[`cloudbuild/macrobenchmarks/README.md`](../../../../cloudbuild/macrobenchmarks/README.md).

## Workloads

Choose a workload with the Cloud Build substitution `_WORKLOAD`.

| Workload | Stack | Compute |
| :-- | :-- | :-- |
| `hf-datasets-pytorch-lightning` (Cloud Build `_WORKLOAD` default) | Hugging Face Datasets streaming → PyTorch Lightning, launched with `torchrun` | CPU by default. GPU with `accelerator=gpu`. |
| `ray-data-ray-train-pytorch` (Cloud Build `_WORKLOAD`) | Ray Data → Ray Train `TorchTrainer` | CPU by default. GPU with `accelerator=gpu` (or legacy alias `workload.gpu=true`). TPU (TorchTPU) with `accelerator=tpu`. |
| `torchtitan` (Helm deployment on GPU or TPU cluster) | TorchTitan `Trainer` / `TpuGraphTrainer` (up to 6D parallelism on GPU: `PP` + `HSDP` + `CP` + `TP` + `EP`. TPU has no `CP`, and TPU Qwen3.5 has no `TP` or `PP`) with a Grain dataloader streaming Parquet (or WebDataset `.tar` shards for GPU Qwen3.5) over `gcsfs` and TorchTitan's DCP checkpointer writing to `gs://` | Multi-node GPU (`pytorch/torchtitan@main`) and TPU (`google-pytorch/torchtitan@main` over TorchTPU) training and checkpointing benchmarks for **Llama 3.1 70B**, **Qwen3.5-397B-A17B** (multimodal VL on GPU, text-only on TPU), and **DeepSeek-V3 671B** (GPU only). |
| `adk-agent` (Cloud Build `_WORKLOAD`, with `_SCENARIO`) | ADK `FsspecArtifactService` over `gcsfs`, driven by `adk_bench.py` | CPU only, one pod. See below. |

**Lightning workload**

- **CPU mode (`accelerator=cpu`, default):** the chart requests no GPUs.
  Llama-3.1-8B is loaded and frozen, a small `Linear(8, 8)` layer provides the
  loss, with `ddp` (the default) the optimizer holds only the frozen model so no
  weights change, and each step sleeps for `SIMULATED_STEP_COMPUTE_SECONDS` in
  place of real compute.
- **GPU mode (`accelerator=gpu`):** real Llama-3.1-8B forward/backward training
  over NCCL. The chart requests `workload.ranksPerNode` GPUs (`nvidia.com/gpu`)
  per pod and adds GPU, impending-node-termination, and GKE-managed-components
  tolerations. Under `model_parallel_*` with `TENSOR_PARALLEL_SIZE > 1`, GPU
  runs (and CPU seed runs targeting GPU via `workload.seedTargetAccelerator=gpu`)
  shard the streaming dataset by data-parallel rank (`rank // TP` of `DP`) so
  tensor-parallel partners consume identical batches and saved dataloader state
  matches on GPU resume; CPU benchmark runs keep per-global-rank sharding.
- **Declared accelerator check:** `ACCELERATOR` is passed to every pod. On GPU
  pods, `launcher.sh` fails fast if neither `nvidia-smi` nor `/dev/nvidia0` is
  present, and `train_pytorch_lightning.py` checks `ACCELERATOR` against
  `torch.cuda.is_available()` and exits on any mismatch.
- **Image `torch` preservation:** when `accelerator=gpu` (or when seeding on CPU
  with `workload.seedTargetAccelerator` set), `launcher.sh` pins the container
  image's `torch`, `torchvision`, `torchaudio`, `triton`, and `nvidia-*`
  packages via `PIP_CONSTRAINT` instead of installing PyTorch's CPU wheel.
- The legacy name `hf-pytorch-lightning-cpu` is still accepted for `_WORKLOAD`.
  BigQuery records `workload_name` as `hf-pytorch-lightning-cpu` for CPU runs
  and `hf-pytorch-lightning-gpu` for GPU runs.

**Ray workload**

- **CPU mode (`accelerator=cpu`, default):** the chart requests no GPUs.
  Llama-3.1-8B is loaded and frozen, a small probe model provides the loss, and
  each step sleeps for `SIMULATED_STEP_COMPUTE_SECONDS`.
- **GPU mode (`accelerator=gpu`, or legacy alias `workload.gpu=true`):** real
  Llama-3.1-8B training over NCCL. The chart requests `workload.ranksPerNode`
  GPUs (`nvidia.com/gpu`) per pod and adds GPU, impending-node-termination, and
  GKE-managed-components tolerations.
- **TPU mode (`accelerator=tpu`):** real Llama-3.1-8B training over TorchTPU
  (`tpu_dist` backend) with `fsdp_sharded`, bf16 weights and bf16 autocast (no
  `GradScaler`, non-fused `AdamW`). The chart targets `tpu7x`, requests
  `tpu.chipsPerNode` TPU chips (`google.com/tpu`, default `4`) per pod, requires
  3D `WxHxD` `tpu.topology` and `workload.ranksPerNode == 2 × tpu.chipsPerNode`
  (one rank per TensorCore, e.g. `8` on 4-chip hosts), adds
  `cloud.google.com/gke-tpu-accelerator` and `cloud.google.com/gke-tpu-topology`
  node selectors plus a `google.com/tpu:NoSchedule` toleration, and enforces a
  20-character release name limit.
- **Declared accelerator check:** `ACCELERATOR` and `USE_GPU` are passed to
  every pod. On GPU pods, `launcher.sh` fails fast if neither `nvidia-smi` nor
  `/dev/nvidia0` is present. In `llama_3_1_8b_ray_train.py`, every worker checks
  that its observed device (`cuda` → `gpu`, `tpu` → `tpu`, else `cpu`) matches
  `ACCELERATOR`, and TPU workers also verify that each host's ranks are
  contiguous by Ray Train's `node_rank` (`rank // ranks_per_node == node_rank`).
- **Image `torch` preservation and CPU seed restore:** when `accelerator=gpu`
  (or `workload.gpu=true`), `accelerator=tpu`, or on CPU seed runs with
  `workload.seedTargetAccelerator` set (`gpu` or `tpu`), `launcher.sh` pins the
  container image's `torch`, `torch-tpu`/`torch_tpu`, `libtpu`, `torchvision`,
  `torchaudio`, `triton`, and `nvidia-*` packages via `PIP_CONSTRAINT` instead
  of installing `requirements-cpu.txt` (for TPU and TPU-targeted seeds it also
  defaults `PIP_CONFIG_FILE=/dev/null` and runs setup/driver/seed Python
  processes with `TORCH_DEVICE_BACKEND_AUTOLOAD=0`). A seed checkpoint written
  by a CPU run restores into the GPU or TPU run.
- BigQuery records `workload_name` as `ray-data-ray-train-pytorch` for CPU runs,
  `ray-data-ray-train-pytorch-gpu` for GPU runs, and
  `ray-data-ray-train-pytorch-tpu` for TPU runs.

**TorchTitan workload**

- Deployed directly via Helm onto a GPU (`accelerator=gpu`, default) or TPU
  (`accelerator=tpu`, TorchTPU) GKE cluster. Rejected by the Cloud Build
  `init_variables.sh` pipeline.
- Both accelerators share one Helm chart, one `launcher.sh` (static `torchrun`
  rendezvous so global rank 0 stays on node 0), and shared helpers in
  `torchtitan_common.py`, emitting the exact metric lines parsed by
  `metrics/parsers/hf.py`.
- **GPU (`accelerator=gpu`):** runs the latest upstream `pytorch/torchtitan`
  `main` via `python -m torchtitan.train`. `workload.model` selects the recipe:
  `llama3_70b` (`llama3_70b_gcsfs`, default), `qwen3_5_397b`
  (`qwen3_5_397b_gcsfs`, multimodal VL), or `deepseek_v3_671b`
  (`deepseek_v3_671b_gcsfs`). Replaces the image's `torch`/`torchao` with
  PyTorch nightlies from `workload.torchNightlyIndex` (plus nightly
  `torchvision`, `av`, and the FlashAttention build for the GPU (FA4 on B200,
  FA3 on H200) only for `qwen3_5_397b`), defaults to `flex` attention
  (`varlen` needs FlashAttention 3) and `model_parallel_sharded`.
- **TPU (`accelerator=tpu`):** runs the latest `google-pytorch/torchtitan`
  `main` (`torchtitan/experiments/tpu`) via `python -m torchtitan_tpu_train`.
  `workload.model` selects `llama3_70b` (`llama3_70b_tpu_gcsfs`, default) or
  `qwen3_5_397b` (`qwen3_5_397b_tpu_gcsfs`, text-only via `TpuGraphTrainer`).
  `deepseek_v3_671b` is rejected by Helm on TPU because this chart scopes
  DeepSeek-V3 to GPU. Keeps the container's pre-installed `torch`,
  `torch_tpu`, and `libtpu` constrained in a `--system-site-packages` venv,
  installs `jax` and `jaxlib` from `google-pytorch/torchtitan`'s TPU
  requirements (auto-skips cloning if the image already bundles
  `torchtitan.experiments.tpu`), installs `gcsfs` last, and defaults to `sdpa`
  (with SplashAttention on Llama `70B`). Llama defaults to `fsdp_sharded`
  (SimpleFSDP, enabling `enable_tpu_topo_mesh` when `DeviceMesh` supports
  `preserve_rank_order` on `torch>=2.15`), while Qwen3.5 uses
  `model_parallel_sharded` with expert parallelism (`EP`).
- Logs exact package versions and the TorchTitan commit in a
  `Workload Versions : ...` line.
- Data: Grain `HuggingFaceStreamingSource` (`datasets` streaming via `gcsfs`) →
  tokenize → upstream concatenate-then-split packing into `SEQ_LEN` rows for
  Parquet text models, or WebDataset `*.tar` (`jpg` + `txt`) with
  `MultiModalCollator` for GPU `qwen3_5_397b`. Each rank reads through one
  Grain iterator thread (no `DataLoader` worker processes).
- The recipes default to FP32 parameter weights and FP32 AdamW states (12 B/param
  checkpoint) with BF16 compute. The DeepSeek-V3 preset uses BF16 weights, gradients and AdamW states (6 B/param,
  about 4.03 TB). For
  smaller clusters, override `workload.precisionDtype=bfloat16` (6 B/param) or,
  on GPU only, `workload.optimMomentDtype=bfloat16` (8 B/param).

CPU results measure I/O behavior, not model compute speed.

**ADK workload (`adk-agent`)**

- Benchmarks ADK's `FsspecArtifactService` on `gs://`. It is not a training
  workload: there is no dataset, model or checkpoint restore.
- `adk_bench.py` calls the artifact service directly and replays the call
  sequences of three `google/adk-recipes` patterns. `_SCENARIO` picks one:
  - `iterative-workspace`: 32 sessions of 50 turns of small artifacts
    (4–256 KB), with `LoadArtifactsTool`'s list before every model request,
    version listing and one session rewind.
  - `genmedia-pipeline`: 8 sessions saving and loading 2–100 MB images and a
    video, then deleting the intermediate images.
  - `hitl-handoff`: 32 sessions that upload 50–200 documents through the
    `SaveFilesAsArtifactsPlugin` pattern, then resume in a fresh process.
- Each scenario starts with a serial probe that counts gcsfs HTTP JSON API
  requests per op with `microbenchmarks/request_counter.py` (shipped into the
  chart as a symlink). Storage Control gRPC calls (HNS and zonal folder ops)
  and Rapid data gRPC calls are not counted.
- Correctness checks (payload hashes, metadata, versions, keys, rewind,
  deletes, concurrent saves) run outside the timed calls. Any failure fails
  the pod, and the build uploads no row.
- Simulated model think time is excluded from op latency.

## How a run executes

Cloud Build runs these steps:

1. Validate the substitutions.
2. In parallel:
   - clean up resources leaked by earlier builds,
   - create the per-run buckets and copy the dataset into one of them, and
   - create a GKE cluster (or connect to an existing shared cluster when
     `_CLUSTER` is set).
3. Optionally make a seed checkpoint (see below). For the Rapid Cache Ultra
   bucket types, the steps before and after it also put the dataset and the
   seed in the state the type measures (see the Cloud Build README).
4. Install the workload's Helm chart.
5. Scrape the metrics.
6. Clean up. Fail the build if an earlier step recorded a failure.

Inside the cluster:

1. **Helm chart**: renders an indexed JobSet from `values_base.yaml` plus
   `--set` overrides.
2. **`launcher.sh`** (in every pod):
   - installs the requirements, including the `gcsfs` build under test;
   - stages the model (the order and the supported model sources differ per
     chart);
   - then starts training:
     - Lightning: `torchrun` starts `ranksPerNode` processes per pod.
     - Ray: pod 0 starts the Ray head and the driver, and the other pods join
       as Ray workers. Ray Train starts `nodes × ranksPerNode` training
       workers.

The defaults are `nodes: 2` and `ranksPerNode: 4`, which gives 8 ranks.

## Training strategies

`_TRAINING_STRATEGY` selects the parallelism, which sets the checkpoint shape.

| Strategy | Lightning | Ray | TorchTitan | Checkpoint |
| :-- | :-- | :-- | :-- | :-- |
| `ddp` | DDP | DDP | Unsupported (large models require sharding) | One file, written by rank 0 |
| `fsdp_full` | FSDP (`FSDPStrategy`) | FSDP2 | Unsupported (uses sharded DCP) | One file, written by rank 0 |
| `fsdp_sharded` | FSDP (`FSDPStrategy`) | FSDP2 | 1D FSDP2 (GPU) or SimpleFSDP (TPU). Rejects `EP > 1` | One shard per rank |
| `model_parallel_full` | `ModelParallelStrategy` | FSDP2 + tensor parallel | Unsupported (uses sharded DCP) | One file, written by rank 0 |
| `model_parallel_sharded` | `ModelParallelStrategy` | FSDP2 + tensor parallel | Up to 6D Parallelism (`PP`, `dp_replicate`, `dp_shard`, `CP`, `TP`, `EP`). TPU rejects `CP`. TPU Qwen3.5 also rejects `TP` and `PP` | One shard per rank |

On TPU (`accelerator=tpu`), `ray-data-ray-train-pytorch` supports
`fsdp_sharded` only.

## Checkpoints

The following Cloud Build settings apply across the workloads:

- `_CHECKPOINT_INTERVAL` sets how often a checkpoint is saved.
- `_CKPT_TO_KEEP` sets how many checkpoints are kept. Older ones are deleted
  from GCS.
- `_SEED_CHECKPOINT=true` (the default) first runs a 1-step seed job that
  writes a checkpoint, and the measured run then restores from it.
- `_CHECKPOINT_LOAD_PATH`, if set, is restored instead of the seed checkpoint.

The workloads save and restore as follows:

| | Lightning | Ray | TorchTitan |
| :-- | :-- | :-- | :-- |
| Save | Synchronous, through Lightning `ModelCheckpoint`. | Written to a local temp directory, then uploaded asynchronously by Ray Train. At most one upload is in flight at a time. | TorchTitan's `CheckpointManager` (synchronous sharded DCP) to `gs://<ckptWritePath>/<release>-<install timestamp>/step-N` via `fsspec`/`gcsfs` (a per-install folder, so re-installing a release starts fresh instead of auto-resuming); the final save is a full checkpoint (`last_save_model_only=False`). `ckptToKeep` must be 0 (keep all) or ≥ 2. TorchTitan's background purge thread deletes old checkpoints before each save, keeping `ckptToKeep - 1`, so deletes need at least `ckptToKeep + 1` saves (defaults: saves at steps 15/30/45/50; step-15 and step-30 are deleted). |
| Restore | Full resume through `trainer.fit(ckpt_path=...)`. | Warm start: model, optimizer, and scheduler state are restored, but step and epoch restart at 0. | Full resume from `ckptLoadPath` (`initial_load_path`, `initial_load_model_only=False`): model, optimizer, LR scheduler, Grain dataloader, and train state; training continues at the restored step + 1. |
| Compatibility | No explicit check. | These must match the new run: schema version, format, strategy, world size, TP/DP sizes, and SHA-256 hashes of the model `config.json` and tokenizer files. | DCP reshards model and optimizer state across topologies. Upstream `GrainDataLoader` refuses to resume after a DP-degree change, so when the checkpoint's dataloader state was saved at a different DP degree the workload excludes it from loading (with a warning) and the data stream restarts. |

## Metrics

Each run produces one summary row. For column names, see
[`macrobenchmarks_schema.json`](../../../../cloudbuild/macrobenchmarks/macrobenchmarks_schema.json).

| Family | Covers |
| :-- | :-- |
| Step time | Per-step duration, over all steps and over a stable window that skips the first 10 steps. |
| Checkpoint write / restore / delete | Duration statistics for each, checkpoint size, and write and restore throughput. |
| Data loading | Time the trainer waited for input batches. |
| System | The highest per-pod peak and mean CPU, memory, and network, plus peak CPU and memory as a fraction of node allocatable capacity. |
| Read amplification | GCS bytes served ÷ ideal bytes (see below). |

- **Ray checkpoint write time** covers only the upload to GCS, taking the
  slowest rank. It does not include serializing to local staging.
- **Dataset read amplification** = GCS bytes read from the dataset bucket ÷
  (steps × global batch size × dataset bytes per sample).
- **Checkpoint read amplification** = GCS bytes read from the per-run
  checkpoint bucket ÷ size of the restored checkpoint. Reads from an external
  `_CHECKPOINT_LOAD_PATH` bucket are not counted.
- These columns are best effort and can be empty: system,
  read-amplification, and restore-throughput.
- MFU/TFLOPs are not reported.
- `adk-agent` rows (`workload_name` `adk-<scenario>`) use the same table. They
  fill the run-config and system columns plus the `artifact_*` and workload
  validation columns: per-op latency mean/p50/p95/p99, requests per op,
  throughput, artifact-bucket read bytes and requests, and validation counts.
  Training columns stay empty.

## Inputs

- **`_DATASET_PATH`**: a `gs://` directory with `*.parquet` files, each with a
  `text` column.
  - Only top-level `*.parquet` files are read.
  - The whole directory is copied into a per-run bucket.
  - Dataset read amplification estimates bytes per sample from the largest
    object in that bucket, so keep only the Parquet files there.
  - For `torchtitan`, TorchTitan's streaming source calls
    `split_dataset_by_node`, which shards by file when the file count is
    divisible by the DP degree and otherwise falls back to example-level
    interleaving (every rank reads every file). Use a file count divisible by
    the DP degree.
  - GPU `qwen3_5_397b` reads WebDataset `*.tar` shards containing `jpg` and
    `txt` pairs instead of `*.parquet`. TPU `qwen3_5_397b` reads `*.parquet`
    text files.
- **`_MODEL_ID`**: defaults to `gs://huggingface-model-weights/Llama-3.1-8B`.
  - A `gs://` model is copied to the pod with `gcloud storage cp`, not
    `gcsfs` (or staged once per node for tokenizer metadata in `torchtitan`).
  - A Hugging Face repo ID also works, together with `_HF_TOKEN` (not for
    `torchtitan`, which requires a `gs://` tokenizer location).
- **`_REQUIREMENTS`**: the `gcsfs` build under test. This is required. It is
  installed with `--no-cache-dir`.

## Node-local cache

All three charts mount the node directory `workload.hostCachePath` (default
`/var/lib/gcsfs-macrobench`) at `/workload/cache` in each pod. The measured
run on a node can then reuse what the seed run on that node downloaded. It
caches:

- pip wheels,
- the model / tokenizer metadata, when the launcher stages it, and
- the gcloud SDK, when the image lacks `gcloud`.

Cloud Build deletes the cluster at the end of each build (unless
`_SKIP_CLEANUP=true`), and the cache is deleted with it.

To turn the cache off, set the Helm value `workload.hostCachePath=""`. Cloud
Build does not expose this setting as a substitution, and automatically sets
`workload.hostCachePath=""` in shared-cluster mode (`_CLUSTER` set) because
shared clusters may not allow `hostPath` mounts. The TorchTitan chart also
defaults it to `""` for the same reason.

## GPU and TPU

Default Cloud Build runs (`_CLUSTER` empty) provision ephemeral CPU nodes
(`c4-standard-192`). Setting `_CLUSTER=<project>/<location>/<cluster>` runs
`hf-datasets-pytorch-lightning`, `ray-data-ray-train-pytorch` or `torchtitan`
on GPUs (`_ACCELERATOR=gpu`), or `ray-data-ray-train-pytorch` or `torchtitan`
on TPUs (`_ACCELERATOR=tpu`), on an existing shared cluster (see the Cloud
Build README). `torchtitan` runs only in that mode, as a fresh run without a
seed checkpoint.

- **Lightning (`hf-datasets-pytorch-lightning`)**: CPU by default
  (`accelerator=cpu`); set `accelerator=gpu` for real GPU training.
  - Chart GPU and shared-cluster values: `accelerator` (`cpu` or `gpu`),
    `gpu.gpusPerNode` (default `8`), `gpu.rdmaClaimTemplate` (default `""`;
    when set on GPU, attaches a DRA `ResourceClaimTemplate` named `rdma` while
    preserving pod networking and Workload Identity), `kueueQueue` (default
    `""`; sets `kueue.x-k8s.io/queue-name` on the JobSet and
    `kueue.x-k8s.io/podset-preferred-topology: kubernetes.io/hostname` on GPU
    pods), `declaredDurationMinutes` (default `""`; sets the pod label
    `declared-duration-minutes`), `workload.exclusiveNode` (default `false`;
    set to `true` by the pipeline in shared-cluster mode so macrobenchmark pods
    of different runs never share a node, meaning a second run's seed waits for
    free nodes and the seed pool must have at least `_SEED_NODES` free nodes),
    `jobsetLabels` (default `{}`; extra labels on `JobSet.metadata.labels`),
    and `extraTolerations` (default `[]`; list of Kubernetes toleration objects
    appended to pod `spec.tolerations`).
  - With `accelerator=gpu` and `kueueQueue` set, multi-node runs
    (`workload.nodes > 1`) must use full nodes (`workload.ranksPerNode` at
    least `gpu.gpusPerNode`, default `8`); Helm rejects partial-node multi-node
    configurations.
  - `launcher.sh` preserves the container image's CUDA `torch` stack on GPU
    (and when `workload.seedTargetAccelerator` is set on a CPU seed run), and
    `train_pytorch_lightning.py` fails fast if `ACCELERATOR` disagrees with
    `torch.cuda.is_available()`.

- **Ray (`ray-data-ray-train-pytorch`)**: CPU by default (`accelerator=cpu`);
  set `accelerator=gpu` (or the legacy alias `workload.gpu=true`) for real GPU
  training, or `accelerator=tpu` for real TorchTPU training, either through
  Cloud Build shared-cluster mode or by deploying the chart directly with Helm.
  - Chart GPU, TPU, and shared-cluster values: `accelerator` (`cpu`, `gpu`, or
    `tpu`; `workload.gpu=true` is an alias for `gpu` and cannot be combined with
    `accelerator=tpu`), `gpu.gpusPerNode` (default `8`),
    `gpu.rdmaClaimTemplate` (default `""`; when set on GPU, attaches a DRA
    `ResourceClaimTemplate` named `rdma` while preserving pod networking and
    Workload Identity; rejected on CPU and TPU), `tpu.accelerator` (default
    `"tpu7x"`, must be `"tpu7x"`), `tpu.chipsPerNode` (default `4`),
    `tpu.topology` (default `""`; required for `tpu`, 3D `WxHxD` chip
    dimensions whose product must equal `workload.nodes × tpu.chipsPerNode`),
    `tpu.priority` (default `""`; `""`, `medium`, `low`, or `very-low`; when
    set on TPU, sets both JobSet label `kueue.x-k8s.io/priority-class` and pod
    `priorityClassName`), `tpu.rayAcceleratorType` (default `"TPU-V7X"`),
    `kueueQueue` (default
    `""`; sets `kueue.x-k8s.io/queue-name` on the JobSet and
    `kueue.x-k8s.io/podset-preferred-topology: kubernetes.io/hostname` on GPU
    pods), `declaredDurationMinutes` (default `""`; sets the pod label
    `declared-duration-minutes`), `workload.exclusiveNode` (default `false`;
    set to `true` by the pipeline in shared-cluster mode so macrobenchmark pods
    of different runs never share a node), `jobsetLabels` (default `{}`; extra
    labels on `JobSet.metadata.labels`), and `extraTolerations` (default `[]`;
    list of Kubernetes toleration objects appended to pod `spec.tolerations`).
  - With `accelerator=gpu` (or `workload.gpu=true`) and `kueueQueue` set,
    multi-node runs (`workload.nodes > 1`) must use full nodes
    (`workload.ranksPerNode` at least `gpu.gpusPerNode`, default `8`); Helm
    rejects partial-node multi-node configurations.
  - **TPU slice preparation (`accelerator=tpu`):**
    - The chart requires `tpu.accelerator=tpu7x`, `workload.trainingStrategy=fsdp_sharded`,
      3D `WxHxD` `tpu.topology`, `workload.ranksPerNode == 2 × tpu.chipsPerNode`
      (one rank per TensorCore, e.g. `8` ranks per 4-chip host), and a release
      name of at most 20 characters, and requests `tpu.chipsPerNode`
      (`google.com/tpu`, default `4`) per pod.
    - A multi-host slice (`workload.nodes > 1`) is one GKE node pool, so the
      chart keeps every pod in one node pool: with `kueueQueue` set, pods get
      `kueue.x-k8s.io/podset-required-topology: cloud.google.com/gke-nodepool`
      (the queue's TPU `ResourceFlavor` needs a Kueue `Topology` with a
      `cloud.google.com/gke-nodepool` level); otherwise the JobSet gets
      `alpha.jobset.sigs.k8s.io/exclusive-topology: cloud.google.com/gke-nodepool`.
    - Sets the raylet and TorchTPU environment that KubeRay's TPU webhook
      normally injects: the chart sets `TPU_NAME` (release name),
      `TPU_TOPOLOGY`, `TPU_ACCELERATOR_TYPE`
      (`<tpu.accelerator>-<nodes × chipsPerNode × 2>`), `TPU_TOPOLOGY_HINT`
      (comma-separated 3D chip topology plus `,2`, e.g. `2,2,2,2` for `2x2x2` at
      8 ranks/node), `RAY_TPU_RESOURCE_PER_CHIP` (`2`), and
      `RAY_TPU_ACCELERATOR_TYPE` (`tpu.rayAcceleratorType`).
    - Before `ray start`, `launcher.sh` defaults `TPU_WORKER_ID` to
      `JOB_COMPLETION_INDEX`, runs `python3 -m torch.tpu.distributed` (with
      retries, passing `TORCH_TPU_TOPOLOGY=$TPU_TOPOLOGY_HINT`,
      `TORCH_TPU_DEVICES_PER_HOST=$RANKS_PER_NODE`, and
      `NODE_RANK=$JOB_COMPLETION_INDEX`) to derive and export
      `TORCH_TPU_TOPOLOGY`, `TORCH_TPU_SLICEBUILDER_ADDRESSES`, and
      `TORCH_TPU_DEVICES_PER_HOST`, and starts the raylet with
      `--resources '{"train_slot": <ranksPerNode>, "TPU": <ranksPerNode>}'`.
    - `llama_3_1_8b_ray_train.py` passes
      `ScalingConfig(num_workers=<world>, use_tpu=True, topology=<tpu.topology>, accelerator_type=<tpu.rayAcceleratorType>, resources_per_worker={"CPU": 1, "TPU": 1, "train_slot": 1}, placement_strategy="PACK")`
      to `TorchTrainer`. Setup checks and the Ray driver run with
      `TORCH_DEVICE_BACKEND_AUTOLOAD=0` so parent processes do not initialize
      the TPU before Ray Train workers claim devices; workers verify device
      `tpu` and check that each host's ranks are contiguous by Ray Train's
      `node_rank` (`rank // ranks_per_node == node_rank`). Ray numbers nodes in
      placement-group order, so its node 0 is not always the pod with
      `TPU_WORKER_ID=0`; TorchTPU runs in either order, and the
      `Ray Train rank placement` log line shows each rank's `tpu_worker_id`.
    - When uninstalling TPU releases directly, use foreground cascade
      (`helm uninstall <release> --cascade=foreground --wait --timeout 10m`;
      never force-delete TPU pods).
  - `launcher.sh` preserves the container image's CUDA or TorchTPU `torch`
    stack on GPU/TPU runs and on CPU seed runs with
    `workload.seedTargetAccelerator` set (`gpu` or `tpu`), and the seed
    checkpoint a CPU run writes restores into the GPU or TPU run. In Cloud Build
    shared-cluster mode, if the seed CPU node pool is tainted, set
    `_SEED_TOLERATIONS` to a comma-separated list of `key=value` pairs (e.g.
    `example.com/pool=cpu-pool`) to add `Equal` / `NoSchedule` tolerations via
    `extraTolerations` on the seed pods only (never the measured run). For CPU
    seeds under `ddp`, each rank holds the full model and optimizer state
    (about 48 GB for Llama 3.1 8B) and each pod also holds the Ray object store
    (`workload.rayObjectStoreMemoryBytes`, default 50 GB); when the host cache
    is off (`workload.hostCachePath=""`), the model is staged in the pod's
    memory-backed `/dev/shm`, so its size also counts toward pod memory. Size
    `_SEED_RANKS_PER_NODE` (or `workload.ranksPerNode`) to fit the CPU nodes'
    memory.
- **TorchTitan (`torchtitan`)**: supports both GPU (`accelerator=gpu`, default)
  and single-slice TPU (`accelerator=tpu`) for **Llama 3.1 70B** and
  **Qwen3.5-397B-A17B** (multimodal on GPU, text-only on TPU), plus GPU-only
  **DeepSeek-V3 671B**.
  - **GPU:** unprivileged pod networking (preserving Workload Identity) with
    `ranksPerNode` GPUs per pod (default 8 on `a3-ultragpu-8g`) and a DRA RDMA
    claim (`gpu.rdmaClaimTemplate=default-rdma`). For older clusters without
    DRA, clear `gpu.rdmaClaimTemplate=""` and set `network.gibVersion` with
    `network.hostNetwork=true` to use the legacy `nccl-plugin-gib` installer.
    With `kueueQueue`, multi-node runs must use full nodes
    (`workload.ranksPerNode` equal to `gpu.gpusPerNode`, default 8), because
    Kueue topology-aware scheduling packs partial-node pods onto one host.
    The default image (`nvcr.io/nvidia/pytorch:26.08-py3`, digest-pinned)
    provides CUDA and system libraries. `torch` and `torchao` are replaced with
    nightlies from `workload.torchNightlyIndex` (`qwen3_5_397b` also installs
    nightly `torchvision`, `av`, and FA4 or FA3, which its vision encoder needs).
  - **TPU:** requests `tpu.chipsPerNode` (`google.com/tpu`, default 4 chips for
    `tpu7x-standard-4t`) with `workload.ranksPerNode` ranks per host (default 8,
    one TensorCore per rank). Requires `serviceAccount` (Workload Identity) and
    a release name of at most 20 characters. `tpu.priority` (default `low`) sets
    both the Kueue priority label and `priorityClassName`, so the cluster needs
    that PriorityClass. Set `tpu.priority=""` to leave both unset. Uses the
    digest-pinned `torch-tpu:0.3.0-rc1` image by default, with `jax` and
    `jaxlib` from the TorchTitan requirements and `flax>=0.12.10`. Full FP32
    Llama 3.1 70B with
    AdamW requires at least 4 `tpu7x-standard-4t` nodes (`2x2x4`, 32
    TensorCores) because 2 nodes (`2x2x2`, 96 GiB per TensorCore) hits HBM OOM
    even with full activation checkpointing. Full FP32 Qwen3.5-397B uses 16
    nodes (`4x4x4`, 128 TensorCores) by default, or 8 nodes (`2x4x4`) with
    `workload.nodes=8`, `workload.dataParallelSize=64` and
    `workload.precisionDtype=bfloat16`.
  - Chart shared-cluster values (the Cloud Build pipeline sets them in
    shared-cluster mode): `jobsetLabels` (default `{}`; extra JobSet labels),
    `declaredDurationMinutes` (default `""`; sets the pod label
    `declared-duration-minutes` on GPU and TPU, and on TPU falls back to
    `tpu.durationMinutes`), `tpu.topology` (a `WxHxD` string whose chip count
    is `workload.nodes` x `tpu.chipsPerNode`, or the default map keyed by
    `workload.nodes`), `workload.exclusiveNode` (default `false`; when `true`,
    labels pods `gcsfs-macrobench/exclusive-node` and keeps them off nodes that
    run another pod with that label, in any namespace) and
    `workload.overwriteExistingRun` (default `false`; node 0 deletes
    `<gcsfs.ckptWritePath>/<RUN_ID>` before training, so a JobSet re-admitted
    after a Kueue eviction starts fresh. `RUN_ID` must be one non-empty path
    component, and `gcsfs.ckptLoadPath` must not overlap that directory).
    The `declaredDurationMinutes` value must be a positive integer (and at
    most 180 on TPU), whether it is passed with `--set` or `--set-string`.
    The pipeline sets `tpu.torchtitanRef` from `_TORCHTITAN_REF`. Multi-host
    TPU slices stay in one node pool: with `kueueQueue` the pods request
    `kueue.x-k8s.io/podset-required-topology`, otherwise the JobSet sets
    `alpha.jobset.sigs.k8s.io/exclusive-topology`.

## Layout

```text
workloads/
├── hf-datasets-pytorch-lightning/helm_chart/
│   ├── Chart.yaml
│   ├── values_base.yaml
│   ├── train_pytorch_lightning.py
│   ├── launcher.sh
│   ├── requirements.txt
│   └── templates/          # JobSet, headless Service, ConfigMaps
├── ray-data-ray-train-pytorch/
│   ├── helm_chart/
│   │   ├── Chart.yaml
│   │   ├── values_base.yaml
│   │   ├── llama_3_1_8b_ray_train.py
│   │   ├── metric_logging.py
│   │   ├── launcher.sh
│   │   ├── requirements.txt
│   │   ├── requirements-cpu.txt
│   │   └── templates/      # JobSet, headless Service, ConfigMaps
│   └── tests/
└── torchtitan/
│   ├── helm_chart/
│   │   ├── Chart.yaml
│   │   ├── values_base.yaml
│   │   ├── values_qwen3_5_397b_gpu.yaml
│   │   ├── values_qwen3_5_397b_tpu.yaml
│   │   ├── values_deepseek_v3_671b_gpu.yaml
│   │   ├── torchtitan_common.py      # shared validation and metric emitters
│   │   ├── torchtitan_train.py       # GPU recipes (pytorch/torchtitan main)
│   │   ├── torchtitan_tpu_train.py   # TPU recipes (google-pytorch/torchtitan main)
│   │   ├── launcher.sh
│   │   ├── requirements.txt          # GPU upstream TorchTitan requirement
│   │   └── templates/                # JobSet, optional headless Service, ConfigMaps
│   └── tests/
└── adk-agent/
    ├── helm_chart/
    │   ├── Chart.yaml
    │   ├── values_base.yaml
    │   ├── adk_bench.py          # scenario driver and correctness checks
    │   ├── request_counter.py    # symlink to microbenchmarks/request_counter.py
    │   ├── launcher.sh
    │   ├── requirements.txt
    │   └── templates/      # JobSet, ConfigMaps
    └── tests/
```

### Deploying the TorchTitan workload (`torchtitan`)

GPU (`a3-ultragpu-8g` / H200 with DRA RDMA, up to 6D parallelism where `WORLD_SIZE = pipelineParallelSize * dpReplicateSize * dataParallelSize * contextParallelSize * tensorParallelSize` and `dataParallelSize * contextParallelSize * tensorParallelSize` is divisible by `expertParallelSize`):

```bash
helm install torchtitan-llama70b \
  gcsfs/tests/perf/macrobenchmarks/workloads/torchtitan/helm_chart \
  -f gcsfs/tests/perf/macrobenchmarks/workloads/torchtitan/helm_chart/values_base.yaml \
  --set accelerator=gpu \
  --set gcsfs.datasetPath=gs://<bucket>/<parquet-dataset-dir> \
  --set gcsfs.ckptWritePath=gs://<bucket>/checkpoints \
  --set workload.modelFlavor=70B \
  --set workload.nodes=2 \
  --set workload.ranksPerNode=8 \
  --set workload.tensorParallelSize=4 \
  --set workload.dataParallelSize=4
```

TPU (`tpu7x-standard-4t`, 4 chips / 8 TensorCores per node, release name at most 20 characters):

```bash
helm install tt-llama70b-tpu \
  gcsfs/tests/perf/macrobenchmarks/workloads/torchtitan/helm_chart \
  -f gcsfs/tests/perf/macrobenchmarks/workloads/torchtitan/helm_chart/values_base.yaml \
  --set accelerator=tpu \
  --set serviceAccount=<kubernetes-service-account> \
  --set gcsfs.datasetPath=gs://<bucket>/<parquet-dataset-dir> \
  --set gcsfs.ckptWritePath=gs://<bucket>/checkpoints \
  --set workload.modelFlavor=70B \
  --set workload.nodes=4 \
  --set workload.ranksPerNode=8
```

MoE presets layer on top of `values_base.yaml`. The Qwen3.5 presets use FP32
weights and FP32 AdamW. The DeepSeek-V3 preset uses BF16 because FP32 runs out
of memory on 16 B200 nodes. Pass `--set workload.precisionDtype=bfloat16` (or
GPU-only `--set workload.optimMomentDtype=bfloat16`) for smaller clusters:

```bash
# Qwen3.5-397B-A17B multimodal VL on 12x 8-B200 GPUs (WebDataset *.tar input)
helm install tt-qwen397b-gpu \
  gcsfs/tests/perf/macrobenchmarks/workloads/torchtitan/helm_chart \
  -f gcsfs/tests/perf/macrobenchmarks/workloads/torchtitan/helm_chart/values_base.yaml \
  -f gcsfs/tests/perf/macrobenchmarks/workloads/torchtitan/helm_chart/values_qwen3_5_397b_gpu.yaml \
  --set gcsfs.datasetPath=gs://<bucket>/<webdataset-tar-dir> \
  --set gcsfs.ckptWritePath=gs://<bucket>/checkpoints

# Qwen3.5-397B-A17B text-only on 16x tpu7x-4x4x4 hosts (Parquet input)
helm install tt-qwen397b-tpu \
  gcsfs/tests/perf/macrobenchmarks/workloads/torchtitan/helm_chart \
  -f gcsfs/tests/perf/macrobenchmarks/workloads/torchtitan/helm_chart/values_base.yaml \
  -f gcsfs/tests/perf/macrobenchmarks/workloads/torchtitan/helm_chart/values_qwen3_5_397b_tpu.yaml \
  --set serviceAccount=<kubernetes-service-account> \
  --set gcsfs.datasetPath=gs://<bucket>/<parquet-dataset-dir> \
  --set gcsfs.ckptWritePath=gs://<bucket>/checkpoints

# DeepSeek-V3 671B on 16x 8-B200 GPUs (Parquet input, GPU only, BF16)
helm install tt-ds671b-gpu \
  gcsfs/tests/perf/macrobenchmarks/workloads/torchtitan/helm_chart \
  -f gcsfs/tests/perf/macrobenchmarks/workloads/torchtitan/helm_chart/values_base.yaml \
  -f gcsfs/tests/perf/macrobenchmarks/workloads/torchtitan/helm_chart/values_deepseek_v3_671b_gpu.yaml \
  --set gcsfs.datasetPath=gs://<bucket>/<parquet-dataset-dir> \
  --set gcsfs.ckptWritePath=gs://<bucket>/checkpoints
```

Uninstall TPU releases gracefully with foreground cascade (never force-delete TPU pods):

```bash
helm uninstall tt-llama70b-tpu --cascade foreground --wait --timeout 10m
```
