"""Unit tests for declared accelerator and TorchTPU mode in the Ray train script."""

from __future__ import annotations

import ast
import dataclasses
import hashlib
import logging
import os
import types
from pathlib import Path

import pytest

from gcsfs.tests.perf._common.test_imports import import_optional

WORKLOAD_DIR = Path(__file__).resolve().parents[1]
TRAIN_SCRIPT = WORKLOAD_DIR / "helm_chart" / "llama_3_1_8b_ray_train.py"

_PURE_CONSTANTS = (
    "SUPPORTED_STRATEGIES",
    "SUPPORTED_ACCELERATORS",
    "TPU_SUPPORTED_STRATEGIES",
    "CHECKPOINT_SCHEMA_VERSION",
    "MODEL_CONFIG_FILES",
    "TOKENIZER_FILES",
    "TOKENIZER_VOCAB_FILES",
)

_PURE_DEFS = (
    "_optional_path",
    "_optional_int_env",
    "_bool_env",
    "WorkloadConfig",
    "scaling_config_kwargs",
    "validate_tpu_rank_alignment",
    "_hash_named_files",
    "model_artifact_fingerprints",
    "checkpoint_metadata",
)

_TORCH_DEFS = (
    "PrecisionPolicy",
    "select_precision",
    "_materialize_frozen_adamw_state",
    "build_optimizer",
    "_validate_train_batch",
)


def _extract_from_script(
    names: tuple[str, ...],
    *,
    constants: tuple[str, ...] = (),
    extra_ns: dict | None = None,
) -> dict:
    """Extract top-level defs/constants from llama_3_1_8b_ray_train.py via AST
    so tests do not import ray or other runtime-only packages.
    """
    source = TRAIN_SCRIPT.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(TRAIN_SCRIPT))
    wanted_defs = set(names)
    wanted_consts = set(constants)
    selected: list[ast.stmt] = [
        ast.ImportFrom(
            module="__future__",
            names=[ast.alias(name="annotations", asname=None)],
            level=0,
        )
    ]
    found: set[str] = set()
    for node in tree.body:
        if (
            isinstance(node, (ast.FunctionDef, ast.ClassDef))
            and node.name in wanted_defs
        ):
            selected.append(node)
            found.add(node.name)
        elif isinstance(node, ast.Assign):
            targets = [
                t.id
                for t in node.targets
                if isinstance(t, ast.Name) and t.id in wanted_consts
            ]
            if targets:
                selected.append(node)
                found.update(targets)

    missing = (wanted_defs | wanted_consts) - found
    assert not missing, f"symbols not found in {TRAIN_SCRIPT.name}: {sorted(missing)}"

    mod_ast = ast.Module(body=selected, type_ignores=[])
    ast.fix_missing_locations(mod_ast)
    ns: dict = {
        "dataclasses": dataclasses,
        "hashlib": hashlib,
        "os": os,
        "Path": Path,
    }
    if extra_ns:
        ns.update(extra_ns)
    exec(compile(mod_ast, str(TRAIN_SCRIPT), "exec"), ns)
    return ns


def _base_config_kwargs(**overrides) -> dict:
    kwargs = {
        "run_id": "run-1",
        "dataset_path": "gs://example-bucket/dataset",
        "model_id": "meta-llama/Llama-3.1-8B",
        "local_model_path": "/tmp/model",
        "checkpoint_write_path": None,
        "checkpoint_load_path": None,
        "strategy": "ddp",
        "nodes": 2,
        "ranks_per_node": 8,
        "max_steps": 10,
        "epochs": 1,
        "checkpoint_interval": 5,
        "checkpoints_to_keep": 1,
        "per_device_batch_size": 1,
        "gradient_accumulation_steps": 1,
        "dataloader_workers": 4,
        "dataloader_prefetch_factor": 2,
        "shuffle_buffer_size": 0,
        "tensor_parallel_size": 4,
        "data_parallel_size": 4,
        "simulated_step_compute_seconds": 0.0,
    }
    kwargs.update(overrides)
    return kwargs


def test_accelerator_from_env(monkeypatch):
    ns = _extract_from_script(_PURE_DEFS, constants=_PURE_CONSTANTS)
    WorkloadConfig = ns["WorkloadConfig"]

    for var in (
        "ACCELERATOR",
        "USE_GPU",
        "TPU_TOPOLOGY",
        "RAY_TPU_ACCELERATOR_TYPE",
    ):
        monkeypatch.delenv(var, raising=False)

    # Unset ACCELERATOR and USE_GPU -> cpu
    cfg_cpu = WorkloadConfig.from_env()
    assert cfg_cpu.accelerator == "cpu"
    assert cfg_cpu.use_gpu is False
    assert cfg_cpu.tpu_topology is None
    assert cfg_cpu.tpu_accelerator_type == "TPU-V7X"

    # Unset ACCELERATOR with USE_GPU=true -> gpu
    monkeypatch.setenv("USE_GPU", "true")
    cfg_gpu = WorkloadConfig.from_env()
    assert cfg_gpu.accelerator == "gpu"
    assert cfg_gpu.use_gpu is True

    # ACCELERATOR=tpu -> tpu (use_gpu stays False even if USE_GPU=true)
    monkeypatch.setenv("ACCELERATOR", "tpu")
    monkeypatch.setenv("TPU_TOPOLOGY", "2x2x2")
    monkeypatch.setenv("RAY_TPU_ACCELERATOR_TYPE", "TPU-V7X")
    cfg_tpu = WorkloadConfig.from_env()
    assert cfg_tpu.accelerator == "tpu"
    assert cfg_tpu.use_gpu is False
    assert cfg_tpu.tpu_topology == "2x2x2"
    assert cfg_tpu.tpu_accelerator_type == "TPU-V7X"


def test_select_precision_tpu_is_bf16_without_scaler(monkeypatch):
    torch = import_optional("torch")
    ns = _extract_from_script(_TORCH_DEFS, extra_ns={"torch": torch})
    select_precision = ns["select_precision"]

    def _forbid_cuda():
        raise AssertionError("torch.cuda.is_bf16_supported must not be called on tpu")

    monkeypatch.setattr(torch.cuda, "is_bf16_supported", _forbid_cuda)

    policy = select_precision(accelerator="tpu")
    assert policy.model_dtype == torch.bfloat16
    assert policy.compute_dtype == torch.bfloat16
    assert policy.scaler is None

    cpu_policy = select_precision(accelerator="cpu")
    assert cpu_policy.model_dtype == torch.bfloat16
    assert cpu_policy.compute_dtype == torch.float32
    assert cpu_policy.scaler is None


def test_scaling_config_kwargs():
    ns = _extract_from_script(_PURE_DEFS, constants=_PURE_CONSTANTS)
    WorkloadConfig = ns["WorkloadConfig"]
    scaling_config_kwargs = ns["scaling_config_kwargs"]

    tpu_cfg = WorkloadConfig(
        **_base_config_kwargs(
            nodes=2,
            ranks_per_node=8,
            accelerator="tpu",
            tpu_topology="2x2x2",
            tpu_accelerator_type="TPU-V7X",
        )
    )
    assert scaling_config_kwargs(tpu_cfg) == {
        "num_workers": 16,
        "use_tpu": True,
        "topology": "2x2x2",
        "accelerator_type": "TPU-V7X",
        "resources_per_worker": {"CPU": 1, "TPU": 1, "train_slot": 1},
        "placement_strategy": "PACK",
    }

    gpu_cfg = WorkloadConfig(
        **_base_config_kwargs(nodes=1, ranks_per_node=8, accelerator="gpu")
    )
    gpu_kwargs = scaling_config_kwargs(gpu_cfg)
    assert gpu_kwargs == {
        "num_workers": 8,
        "use_gpu": True,
        "resources_per_worker": {"CPU": 1, "train_slot": 1},
        "placement_strategy": "PACK",
    }
    assert "use_tpu" not in gpu_kwargs

    cpu_cfg = WorkloadConfig(
        **_base_config_kwargs(nodes=1, ranks_per_node=2, accelerator="cpu")
    )
    assert scaling_config_kwargs(cpu_cfg) == {
        "num_workers": 2,
        "use_gpu": False,
        "resources_per_worker": {"CPU": 1, "train_slot": 1},
        "placement_strategy": "PACK",
    }


def test_validate_tpu_rank_alignment_rejects_misordered_hosts():
    ns = _extract_from_script(_PURE_DEFS, constants=_PURE_CONSTANTS)
    validate_tpu_rank_alignment = ns["validate_tpu_rank_alignment"]

    validate_tpu_rank_alignment([0] * 8 + [1] * 8, ranks_per_node=8)

    with pytest.raises(ValueError, match="TPU rank"):
        validate_tpu_rank_alignment([1] * 8 + [0] * 8, ranks_per_node=8)

    with pytest.raises(ValueError, match="TPU rank"):
        validate_tpu_rank_alignment([0, 1] * 8, ranks_per_node=8)


@pytest.mark.parametrize(
    ("accelerator", "expected_worker_ids"),
    [
        # Ray orders nodes by placement-group bundle, so its node 0 can be the
        # pod with TPU_WORKER_ID=1. TorchTPU runs correctly in either order.
        ("tpu", ["1"] * 8 + ["0"] * 8),
        ("gpu", None),
    ],
)
def test_rank_placement_log_shows_tpu_pod_index(
    accelerator, expected_worker_ids, monkeypatch, caplog
):
    node_ranks = [0] * 8 + [1] * 8
    worker_ids = expected_worker_ids or [None] * 16
    gathered_by_this_rank = []

    def all_gather_object(output, mine):
        gathered_by_this_rank.append(mine)
        output[:] = list(zip(node_ranks, worker_ids))

    context = types.SimpleNamespace(
        get_world_size=lambda: 16,
        get_world_rank=lambda: 0,
        get_node_rank=lambda: 0,
    )
    ns = _extract_from_script(
        (
            "validate_tpu_rank_alignment",
            "validate_tp_node_ids",
            "gather_and_validate_placement",
        ),
        extra_ns={
            "logging": logging,
            "ray": types.SimpleNamespace(
                train=types.SimpleNamespace(get_context=lambda: context)
            ),
            "torch": types.SimpleNamespace(
                distributed=types.SimpleNamespace(all_gather_object=all_gather_object)
            ),
        },
    )
    config = types.SimpleNamespace(
        accelerator=accelerator,
        ranks_per_node=8,
        is_model_parallel=False,
        tensor_parallel_size=1,
    )
    monkeypatch.setenv("TPU_WORKER_ID", "1")

    with caplog.at_level(logging.INFO):
        assert ns["gather_and_validate_placement"](config) == node_ranks

    assert gathered_by_this_rank == [(0, worker_ids[0])]
    (placements,) = caplog.records[-1].args
    assert [p["node_rank"] for p in placements] == node_ranks
    assert [p.get("tpu_worker_id") for p in placements] == worker_ids
    assert ("tpu_worker_id" in placements[0]) == (accelerator == "tpu")


def test_tpu_rejects_unsupported_strategy():
    ns = _extract_from_script(_PURE_DEFS, constants=_PURE_CONSTANTS)
    WorkloadConfig = ns["WorkloadConfig"]

    cfg = WorkloadConfig(
        **_base_config_kwargs(
            strategy="fsdp_sharded",
            accelerator="tpu",
            tpu_topology="2x2x2",
        )
    )
    cfg.validate()

    for strategy in (
        "ddp",
        "fsdp_full",
        "model_parallel_sharded",
        "model_parallel_full",
    ):
        cfg = WorkloadConfig(
            **_base_config_kwargs(
                strategy=strategy,
                accelerator="tpu",
                tpu_topology="2x2x2",
            )
        )
        with pytest.raises(ValueError, match="unsupported strategy on tpu"):
            cfg.validate()

    missing_topology = WorkloadConfig(
        **_base_config_kwargs(
            strategy="fsdp_sharded",
            accelerator="tpu",
            tpu_topology=None,
        )
    )
    with pytest.raises(ValueError, match="TPU_TOPOLOGY"):
        missing_topology.validate()


def test_build_optimizer_tpu_avoids_fused_and_frozen_materialization(monkeypatch):
    torch = import_optional("torch")
    ns = _extract_from_script(
        _PURE_DEFS + _TORCH_DEFS,
        constants=_PURE_CONSTANTS,
        extra_ns={"torch": torch},
    )
    WorkloadConfig = ns["WorkloadConfig"]
    build_optimizer = ns["build_optimizer"]

    captured: list[dict] = []
    real_adamw = torch.optim.AdamW

    def _spy_adamw(params, **kwargs):
        captured.append(dict(kwargs))
        # Avoid invoking CUDA fused kernels in a CPU-only test environment.
        safe_kwargs = {k: v for k, v in kwargs.items() if k != "fused"}
        return real_adamw(params, **safe_kwargs)

    monkeypatch.setattr(torch.optim, "AdamW", _spy_adamw)
    monkeypatch.setattr(torch.cuda, "is_available", lambda: True)

    model = torch.nn.Sequential(torch.nn.Linear(4, 4), torch.nn.Linear(4, 4))
    model[1].requires_grad_(False)

    tpu_cfg = WorkloadConfig(
        **_base_config_kwargs(accelerator="tpu", tpu_topology="2x2x2")
    )
    tpu_opt = build_optimizer(model, tpu_cfg, accelerator="tpu")
    assert "fused" not in captured[-1]
    assert not any(tpu_opt.state.get(p) for p in model[1].parameters())

    gpu_cfg = WorkloadConfig(**_base_config_kwargs(accelerator="gpu"))
    build_optimizer(model, gpu_cfg, accelerator="gpu")
    assert captured[-1].get("fused") is True

    cpu_cfg = WorkloadConfig(**_base_config_kwargs(accelerator="cpu"))
    cpu_opt = build_optimizer(model, cpu_cfg, accelerator="cpu")
    assert "fused" not in captured[-1]
    assert all("exp_avg" in cpu_opt.state[p] for p in model[1].parameters())


def test_checkpoint_metadata_excludes_accelerator(tmp_path):
    ns = _extract_from_script(_PURE_DEFS, constants=_PURE_CONSTANTS)
    WorkloadConfig = ns["WorkloadConfig"]
    checkpoint_metadata = ns["checkpoint_metadata"]

    (tmp_path / "config.json").write_text('{"hidden_size": 16}', encoding="utf-8")
    (tmp_path / "tokenizer.json").write_text("{}", encoding="utf-8")

    cpu_cfg = WorkloadConfig(
        **_base_config_kwargs(
            local_model_path=str(tmp_path),
            accelerator="cpu",
        )
    )
    tpu_cfg = WorkloadConfig(
        **_base_config_kwargs(
            local_model_path=str(tmp_path),
            accelerator="tpu",
            tpu_topology="2x2x2",
        )
    )
    meta_cpu = checkpoint_metadata(cpu_cfg)
    meta_tpu = checkpoint_metadata(tpu_cfg)
    assert "accelerator" not in meta_cpu
    assert meta_cpu == meta_tpu


def test_validate_train_batch_accepts_indexed_tpu_device():
    torch = import_optional("torch")
    ns = _extract_from_script(
        _PURE_DEFS + _TORCH_DEFS,
        constants=_PURE_CONSTANTS,
        extra_ns={"torch": torch},
    )
    WorkloadConfig = ns["WorkloadConfig"]
    _validate_train_batch = ns["_validate_train_batch"]

    class _FakeDeviceTensor(torch.Tensor):
        @staticmethod
        def __new__(cls, data, fake_device):
            obj = torch.Tensor._make_subclass(cls, data)
            obj._fake_device = fake_device
            return obj

        @property
        def device(self):
            return self._fake_device

    cfg = WorkloadConfig(
        **_base_config_kwargs(
            per_device_batch_size=2,
            sequence_length=4,
            accelerator="tpu",
            tpu_topology="2x2x2",
        )
    )
    tpu_unindexed = types.SimpleNamespace(type="tpu", index=None)
    tpu_indexed = types.SimpleNamespace(type="tpu", index=0)

    def _make_batch(fake_dev):
        return {
            name: _FakeDeviceTensor(torch.zeros((2, 4), dtype=torch.int64), fake_dev)
            for name in ("input_ids", "attention_mask", "labels")
        }

    # TPU: ray.train.torch.get_device() returns unindexed tpu while
    # iter_torch_batches delivers tensors on tpu:0.
    validated = _validate_train_batch(
        _make_batch(tpu_indexed), config=cfg, device=tpu_unindexed
    )
    assert set(validated.keys()) == {"input_ids", "attention_mask", "labels"}

    # Wrong device type must still fail.
    with pytest.raises(ValueError, match="expected"):
        _validate_train_batch(
            _make_batch(torch.device("cpu")), config=cfg, device=tpu_unindexed
        )

    # Indexed expected device (e.g. cuda:1) must still reject mismatched index (cuda:0).
    with pytest.raises(ValueError, match="expected cuda:1"):
        _validate_train_batch(
            _make_batch(torch.device("cuda:0")),
            config=cfg,
            device=torch.device("cuda:1"),
        )

    # CPU exact match still passes.
    cpu_batch = {
        name: torch.zeros((2, 4), dtype=torch.int64)
        for name in ("input_ids", "attention_mask", "labels")
    }
    _validate_train_batch(cpu_batch, config=cfg, device=torch.device("cpu"))


def test_fully_shard_bottom_up_isolates_norms_and_handles_tied_embeddings(monkeypatch):
    import sys

    ns = _extract_from_script(("_fully_shard_bottom_up",))
    _fully_shard_bottom_up = ns["_fully_shard_bottom_up"]

    sharded: list[object] = []

    def _fake_fully_shard(module, **kwargs):
        sharded.append((module, kwargs))
        return module

    fake_fsdp = types.ModuleType("torch.distributed.fsdp")
    fake_fsdp.fully_shard = _fake_fully_shard
    monkeypatch.setitem(sys.modules, "torch.distributed.fsdp", fake_fsdp)

    def _make_model(*, tied: bool):
        layer0 = types.SimpleNamespace(self_attn="attn0", mlp="mlp0")
        layer1 = types.SimpleNamespace(self_attn="attn1", mlp="mlp1")
        embed_weight = object()
        embed = types.SimpleNamespace(name="embed_tokens", weight=embed_weight)
        lm_head = types.SimpleNamespace(
            name="lm_head", weight=embed_weight if tied else object()
        )
        inner = types.SimpleNamespace(layers=[layer0, layer1], embed_tokens=embed)
        payload = types.SimpleNamespace(model=inner, lm_head=lm_head)
        return types.SimpleNamespace(payload=payload, probe="probe")

    untied = _make_model(tied=False)
    _fully_shard_bottom_up(untied, dp_mesh="mesh", mp_policy="mp")
    assert [m for m, _ in sharded] == [
        "attn0",
        "mlp0",
        untied.payload.model.layers[0],
        "attn1",
        "mlp1",
        untied.payload.model.layers[1],
        untied.payload.model.embed_tokens,
        untied.payload.lm_head,
        untied.payload,
        "probe",
    ]
    assert all(
        kw == {"mesh": "mesh", "mp_policy": "mp", "reshard_after_forward": True}
        for _, kw in sharded
    )

    sharded.clear()
    tied = _make_model(tied=True)
    _fully_shard_bottom_up(tied, dp_mesh="mesh", mp_policy="mp")
    assert any(m is tied.payload.model.embed_tokens for m, _ in sharded)
    assert all(m is not tied.payload.lm_head for m, _ in sharded)
