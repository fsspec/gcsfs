"""Contract tests pinning CPU-seed -> GPU-mode restore for Ray."""

from __future__ import annotations

import ast
import contextlib
import dataclasses
import datetime
import os
import pickle
import posixpath
import random
import shutil
import socket
import sys
import tempfile
import types
from pathlib import Path

import pytest

torch = pytest.importorskip("torch")

WORKLOAD_DIR = Path(__file__).resolve().parents[1]
TRAIN_SCRIPT = WORKLOAD_DIR / "helm_chart" / "llama_3_1_8b_ray_train.py"

_EXTRACT_FNS = (
    "_materialize_frozen_adamw_state",
    "_initialize_missing_optimizer_state_for_restore",
    "_frozen_optimizer_state_from_canonical",
    "_load_frozen_optimizer_state",
)

_EXTRACT_SHARDED_NODES = (
    "_directory_size_bytes",
    "PrecisionPolicy",
    "select_precision",
    "_materialize_frozen_adamw_state",
    "_initialize_missing_optimizer_state_for_restore",
    "_clip_grad_norm",
    "validate_checkpoint_metadata",
    "_capture_rng_state",
    "_restore_rng_state",
    "_frozen_optimizer_state_from_canonical",
    "_load_frozen_optimizer_state",
    "CheckpointAppState",
    "_register_checkpoint_app_state",
    "_PreparedCheckpoint",
    "CheckpointManager",
)


def _load_optimizer_restore_fns() -> dict:
    """Extract optimizer-restore helpers from llama_3_1_8b_ray_train.py via AST
    so the test does not import ray.
    """
    source = TRAIN_SCRIPT.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(TRAIN_SCRIPT))
    wanted = set(_EXTRACT_FNS)
    fn_nodes = [
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name in wanted
    ]
    found = {node.name for node in fn_nodes}
    missing = wanted - found
    assert not missing, f"functions not found in {TRAIN_SCRIPT.name}: {sorted(missing)}"

    mod_ast = ast.Module(body=fn_nodes, type_ignores=[])
    ns: dict = {"torch": torch}
    exec(compile(mod_ast, str(TRAIN_SCRIPT), "exec"), ns)
    return ns


class _TinyBenchmarkModel(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.payload = torch.nn.Linear(4, 4)
        self.probe = torch.nn.Linear(4, 4)


def test_cpu_seed_optimizer_state_restores_into_gpu_mode():
    fns = _load_optimizer_restore_fns()
    materialize_frozen = fns["_materialize_frozen_adamw_state"]
    init_missing = fns["_initialize_missing_optimizer_state_for_restore"]
    frozen_from_canonical = fns["_frozen_optimizer_state_from_canonical"]
    load_frozen = fns["_load_frozen_optimizer_state"]

    # CPU seed mode: payload frozen, probe trainable.
    torch.manual_seed(0)
    cpu_model = _TinyBenchmarkModel()
    cpu_model.payload.requires_grad_(False)
    cpu_model.probe.requires_grad_(True)
    cpu_optimizer = torch.optim.AdamW(cpu_model.parameters(), lr=1e-2)
    materialize_frozen(cpu_optimizer)

    loss = cpu_model.probe(torch.ones(2, 4)).sum()
    loss.backward()
    cpu_optimizer.step()
    cpu_optimizer.zero_grad()

    saved = {
        "state": {
            name: {
                k: v.clone() if isinstance(v, torch.Tensor) else v
                for k, v in cpu_optimizer.state[param].items()
            }
            for name, param in cpu_model.named_parameters()
        }
    }

    # GPU mode on a fresh copy: payload trainable, probe frozen.
    torch.manual_seed(1)
    gpu_model = _TinyBenchmarkModel()
    gpu_model.payload.requires_grad_(True)
    gpu_model.probe.requires_grad_(False)
    gpu_optimizer = torch.optim.AdamW(gpu_model.parameters(), lr=1e-2)
    init_missing(gpu_optimizer)

    for name, param in gpu_model.payload.named_parameters():
        state = gpu_optimizer.state[param]
        assert "exp_avg" in state, f"missing pre-restore exp_avg for payload.{name}"
        assert (
            "exp_avg_sq" in state
        ), f"missing pre-restore exp_avg_sq for payload.{name}"
        assert state["exp_avg"].shape == param.shape
        assert state["exp_avg_sq"].shape == param.shape

    for name, param in gpu_model.probe.named_parameters():
        state = gpu_optimizer.state.get(param, {})
        assert (
            "exp_avg" not in state
        ), f"unexpected pre-restore exp_avg for probe.{name}"
        assert (
            "exp_avg_sq" not in state
        ), f"unexpected pre-restore exp_avg_sq for probe.{name}"

    # Load trainable (payload) states by name, matching DCP set_state_dict.
    for name, param in gpu_model.named_parameters():
        if param.requires_grad:
            gpu_optimizer.state[param].clear()
            gpu_optimizer.state[param].update(
                {
                    k: v.clone() if isinstance(v, torch.Tensor) else v
                    for k, v in saved["state"][name].items()
                }
            )

    load_frozen(
        gpu_model,
        gpu_optimizer,
        frozen_from_canonical(gpu_model, saved),
    )

    for name, param in gpu_model.named_parameters():
        state = gpu_optimizer.state[param]
        assert "exp_avg" in state, f"missing exp_avg for {name}"
        assert "exp_avg_sq" in state, f"missing exp_avg_sq for {name}"
        assert state["exp_avg"].shape == param.shape
        assert state["exp_avg_sq"].shape == param.shape

    for name, param in gpu_model.probe.named_parameters():
        full_name = f"probe.{name}"
        torch.testing.assert_close(
            gpu_optimizer.state[param]["exp_avg"],
            saved["state"][full_name]["exp_avg"],
        )

    for name, param in gpu_model.payload.named_parameters():
        expected = torch.ones_like(param) * torch.finfo(param.dtype).eps
        torch.testing.assert_close(
            gpu_optimizer.state[param]["exp_avg"],
            expected,
        )


class _FakeLocalCheckpoint:
    def __init__(self, directory: str):
        self.path = directory

    def as_directory(self):
        return contextlib.nullcontext(self.path)


class _TorchWithFakeCudaRng:
    """Proxy for ``torch`` that fakes only CUDA RNG availability/calls so
    DCP's ``FileSystemWriter`` still sees CPU-only ``torch.cuda.is_available()``.
    """

    def __init__(self):
        self.cuda_available = False
        self.bf16_supported = True
        self.cuda_rng_states: list = []
        self.cuda_restore_calls: list = []
        self.cuda = types.SimpleNamespace(
            is_available=lambda: self.cuda_available,
            is_bf16_supported=lambda: self.bf16_supported,
            get_rng_state_all=lambda: [t.clone() for t in self.cuda_rng_states],
            set_rng_state_all=lambda states: self.cuda_restore_calls.append(
                [t.clone() for t in states]
            ),
        )

    def __getattr__(self, name):
        return getattr(torch, name)


def _load_sharded_checkpoint_ns(monkeypatch, *, mock_distributed: bool = True) -> dict:
    """Extract sharded checkpoint classes and helpers from the training script
    without importing ray.
    """
    source = TRAIN_SCRIPT.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(TRAIN_SCRIPT))
    wanted = set(_EXTRACT_SHARDED_NODES)
    nodes = [
        node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in wanted
    ]
    found = {node.name for node in nodes}
    missing = wanted - found
    assert not missing, f"nodes not found in {TRAIN_SCRIPT.name}: {sorted(missing)}"

    fake_numpy_state = {"value": ("MT19937", 42)}
    fake_numpy = types.SimpleNamespace(
        random=types.SimpleNamespace(
            get_state=lambda: fake_numpy_state["value"],
            set_state=lambda st: fake_numpy_state.__setitem__("value", st),
        )
    )
    fake_ray = types.SimpleNamespace(
        train=types.SimpleNamespace(
            get_context=lambda: types.SimpleNamespace(get_world_rank=lambda: 0),
            Checkpoint=types.SimpleNamespace(
                from_directory=lambda directory: _FakeLocalCheckpoint(directory)
            ),
        )
    )
    torch_proxy = _TorchWithFakeCudaRng()

    if mock_distributed:
        monkeypatch.setattr(
            torch.distributed, "get_world_size", lambda *args, **kwargs: 1
        )
        monkeypatch.setattr(torch.distributed, "get_rank", lambda *args, **kwargs: 0)
        monkeypatch.setattr(
            torch.distributed,
            "all_gather_object",
            lambda output, obj, *args, **kwargs: output.__setitem__(0, obj),
        )
        monkeypatch.setattr(
            torch.distributed,
            "broadcast_object_list",
            lambda object_list, *args, **kwargs: None,
        )
        monkeypatch.setattr(torch.distributed, "barrier", lambda *args, **kwargs: None)

    mod_ast = ast.Module(body=nodes, type_ignores=[])
    ns: dict = {
        "Path": Path,
        "contextlib": contextlib,
        "dataclasses": dataclasses,
        "numpy": fake_numpy,
        "pickle": pickle,
        "random": random,
        "ray": fake_ray,
        "shutil": shutil,
        "tempfile": tempfile,
        "torch": torch_proxy,
        "checkpoint_metadata": lambda cfg: {
            "schema_version": 1,
            "checkpoint_format": cfg.checkpoint_format,
            "strategy": cfg.strategy,
            "world_size": 1,
            "tp_size": 1,
            "dp_size": 1,
            "model_config_sha256": "model-hash",
            "tokenizer_sha256": "tok-hash",
        },
    }
    exec(compile(mod_ast, str(TRAIN_SCRIPT), "exec"), ns)
    ns["_register_checkpoint_app_state"]()
    ns["_fake_numpy_state"] = fake_numpy_state
    ns["_torch_proxy"] = torch_proxy
    return ns


def _build_sharded_components(
    ns,
    *,
    use_gpu: bool,
    seed: int,
    checkpoint_format: str = "sharded",
    strategy: str = "fsdp_sharded",
    optimizer_kwargs: dict | None = None,
):
    torch.manual_seed(seed)
    model = _TinyBenchmarkModel()
    if use_gpu:
        model.payload.requires_grad_(True)
        model.probe.requires_grad_(False)
    else:
        model.payload.requires_grad_(False)
        model.probe.requires_grad_(True)
    optimizer = torch.optim.AdamW(
        model.parameters(), lr=1e-2, **(optimizer_kwargs or {})
    )
    if not use_gpu:
        ns["_materialize_frozen_adamw_state"](optimizer)
    scheduler = torch.optim.lr_scheduler.LambdaLR(optimizer, lambda step: 0.9**step)
    config = types.SimpleNamespace(
        checkpoint_format=checkpoint_format,
        strategy=strategy,
    )
    manager = ns["CheckpointManager"](
        model=model,
        optimizer=optimizer,
        scheduler=scheduler,
        scaler=None,
        config=config,
    )
    return model, optimizer, scheduler, manager


def _save_cpu_seed(
    ns,
    monkeypatch,
    tmp_path,
    *,
    checkpoint_format: str = "sharded",
    strategy: str = "fsdp_sharded",
):
    ns["_torch_proxy"].cuda_available = False
    ns["_torch_proxy"].cuda_rng_states = []
    monkeypatch.setattr(
        tempfile,
        "mkdtemp",
        lambda prefix="": str(
            (tmp_path / f"{prefix}ckpt").mkdir(parents=True, exist_ok=True)
            or (tmp_path / f"{prefix}ckpt")
        ),
    )
    model, optimizer, scheduler, manager = _build_sharded_components(
        ns,
        use_gpu=False,
        seed=0,
        checkpoint_format=checkpoint_format,
        strategy=strategy,
    )
    loss = model.probe(torch.ones(2, 4)).sum()
    loss.backward()
    optimizer.step()
    scheduler.step()
    optimizer.zero_grad()
    prepared = manager.save_local(step=1)
    return model, optimizer, scheduler, prepared


def test_cpu_seed_sharded_checkpoint_restores_on_gpu(monkeypatch, tmp_path):
    ns = _load_sharded_checkpoint_ns(monkeypatch)
    cpu_model, _, cpu_scheduler, prepared = _save_cpu_seed(ns, monkeypatch, tmp_path)

    torch_proxy = ns["_torch_proxy"]
    torch_proxy.cuda_available = True
    torch_proxy.cuda_rng_states = [torch.tensor([1, 2, 3], dtype=torch.uint8)]
    torch_proxy.cuda_restore_calls.clear()

    gpu_model, gpu_optimizer, gpu_scheduler, gpu_manager = _build_sharded_components(
        ns, use_gpu=True, seed=99
    )
    gpu_manager.restore(prepared.checkpoint)

    assert torch_proxy.cuda_restore_calls == []
    assert gpu_scheduler.last_epoch == cpu_scheduler.last_epoch
    for name, cpu_param in cpu_model.named_parameters():
        torch.testing.assert_close(dict(gpu_model.named_parameters())[name], cpu_param)
    for _, param in gpu_model.payload.named_parameters():
        expected = torch.ones_like(param) * torch.finfo(param.dtype).eps
        torch.testing.assert_close(gpu_optimizer.state[param]["exp_avg"], expected)


@contextlib.contextmanager
def _single_rank_gloo_group():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    torch.distributed.init_process_group(
        "gloo",
        init_method=f"tcp://127.0.0.1:{port}",
        rank=0,
        world_size=1,
    )
    try:
        yield
    finally:
        torch.distributed.destroy_process_group()


@pytest.mark.parametrize(
    ("checkpoint_format", "strategy"),
    [
        ("sharded", "fsdp_sharded"),
        ("full", "ddp"),
    ],
)
def test_cpu_seed_restore_preserves_optimizer_runtime_flags(
    monkeypatch, tmp_path, checkpoint_format, strategy
):
    use_real_dist = checkpoint_format == "full"
    ns = _load_sharded_checkpoint_ns(monkeypatch, mock_distributed=not use_real_dist)
    dist_ctx = _single_rank_gloo_group() if use_real_dist else contextlib.nullcontext()
    with dist_ctx:
        _, _, _, prepared = _save_cpu_seed(
            ns,
            monkeypatch,
            tmp_path,
            checkpoint_format=checkpoint_format,
            strategy=strategy,
        )

        torch_proxy = ns["_torch_proxy"]
        torch_proxy.cuda_available = True
        torch_proxy.cuda_rng_states = [torch.tensor([1, 2, 3], dtype=torch.uint8)]

        _, gpu_optimizer, _, gpu_manager = _build_sharded_components(
            ns,
            use_gpu=True,
            seed=99,
            checkpoint_format=checkpoint_format,
            strategy=strategy,
            optimizer_kwargs={"foreach": False, "capturable": True},
        )
        # Simulate a GPU optimizer built with fused=True (PyTorch forbids fused=True
        # on CPU tensors in __init__, so set the flag directly on the param group to
        # verify load_state_dict preserves it rather than overwriting with None).
        gpu_optimizer.param_groups[0]["fused"] = True

        gpu_manager.restore(prepared.checkpoint)

        assert gpu_optimizer.param_groups[0]["fused"] is True
        assert gpu_optimizer.param_groups[0]["foreach"] is False
        assert gpu_optimizer.param_groups[0]["capturable"] is True


def test_select_precision_rejects_non_bf16_gpu(monkeypatch):
    ns = _load_sharded_checkpoint_ns(monkeypatch)
    torch_proxy = ns["_torch_proxy"]

    torch_proxy.bf16_supported = True
    policy = ns["select_precision"](use_gpu=True)
    assert policy.model_dtype == torch.bfloat16
    assert policy.compute_dtype == torch.bfloat16
    assert policy.scaler is None

    torch_proxy.bf16_supported = False
    with pytest.raises(RuntimeError, match="bfloat16"):
        ns["select_precision"](use_gpu=True)


def test_gpu_sharded_checkpoint_round_trip_preserves_cuda_rng(monkeypatch, tmp_path):
    ns = _load_sharded_checkpoint_ns(monkeypatch)
    saved_cuda_rng = [torch.tensor([11, 22, 33], dtype=torch.uint8)]
    live_cuda_rng = [torch.tensor([99, 88, 77], dtype=torch.uint8)]

    torch_proxy = ns["_torch_proxy"]
    torch_proxy.cuda_available = True
    torch_proxy.cuda_rng_states = saved_cuda_rng
    torch_proxy.cuda_restore_calls.clear()
    monkeypatch.setattr(
        tempfile,
        "mkdtemp",
        lambda prefix="": str(
            (tmp_path / f"{prefix}ckpt").mkdir(parents=True, exist_ok=True)
            or (tmp_path / f"{prefix}ckpt")
        ),
    )

    save_model, save_optimizer, save_scheduler, save_manager = (
        _build_sharded_components(ns, use_gpu=True, seed=7)
    )
    loss = save_model.payload(torch.ones(2, 4)).sum()
    loss.backward()
    save_optimizer.step()
    save_scheduler.step()
    save_optimizer.zero_grad()
    prepared = save_manager.save_local(step=2)

    torch_proxy.cuda_rng_states = live_cuda_rng
    restore_model, _, restore_scheduler, restore_manager = _build_sharded_components(
        ns, use_gpu=True, seed=42
    )
    restore_manager.restore(prepared.checkpoint)

    assert len(torch_proxy.cuda_restore_calls) == 1
    assert len(torch_proxy.cuda_restore_calls[0]) == 1
    torch.testing.assert_close(torch_proxy.cuda_restore_calls[0][0], saved_cuda_rng[0])
    assert restore_scheduler.last_epoch == save_scheduler.last_epoch
    for name, param in save_model.named_parameters():
        torch.testing.assert_close(dict(restore_model.named_parameters())[name], param)


def test_cpu_sharded_checkpoint_round_trip_unchanged(monkeypatch, tmp_path):
    import torch.distributed.checkpoint as dcp

    ns = _load_sharded_checkpoint_ns(monkeypatch)
    cpu_model, _, cpu_scheduler, prepared = _save_cpu_seed(ns, monkeypatch, tmp_path)

    metadata = dcp.FileSystemReader(prepared.local_path).read_metadata()
    assert "app.rng_by_rank.0.cuda" in metadata.state_dict_metadata
    assert "app.rng_by_rank.0.cuda.0" not in metadata.state_dict_metadata
    assert "app.scaler" in metadata.state_dict_metadata

    restored_model, restored_optimizer, restored_scheduler, restored_manager = (
        _build_sharded_components(ns, use_gpu=False, seed=99)
    )
    restored_manager.restore(prepared.checkpoint)

    assert restored_scheduler.last_epoch == cpu_scheduler.last_epoch
    for name, cpu_param in cpu_model.named_parameters():
        torch.testing.assert_close(
            dict(restored_model.named_parameters())[name], cpu_param
        )
    for _, param in restored_model.payload.named_parameters():
        expected = torch.ones_like(param) * torch.finfo(param.dtype).eps
        torch.testing.assert_close(restored_optimizer.state[param]["exp_avg"], expected)


def _load_clip_grad_norm():
    source = TRAIN_SCRIPT.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(TRAIN_SCRIPT))
    nodes = [
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "_clip_grad_norm"
    ]
    assert len(nodes) == 1, "_clip_grad_norm not found"
    ns: dict = {"torch": torch}
    exec(
        compile(ast.Module(body=nodes, type_ignores=[]), str(TRAIN_SCRIPT), "exec"), ns
    )
    return ns["_clip_grad_norm"]


def _load_prepare_checkpoint_ns() -> dict:
    source = TRAIN_SCRIPT.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(TRAIN_SCRIPT))
    wanted_defs = {
        "_checkpoint_run_path",
        "_normalize_checkpoint_uri",
        "_checkpoint_load_overlaps_run_target",
        "prepare_checkpoint_run",
        "WorkloadConfig",
    }
    nodes = []
    for node in tree.body:
        if (
            isinstance(node, (ast.FunctionDef, ast.ClassDef))
            and node.name in wanted_defs
        ):
            nodes.append(node)
        elif (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id == "SUPPORTED_STRATEGIES"
        ):
            nodes.append(node)
    found = {
        node.name for node in nodes if isinstance(node, (ast.FunctionDef, ast.ClassDef))
    }
    missing = wanted_defs - found
    assert not missing, f"nodes not found in {TRAIN_SCRIPT.name}: {sorted(missing)}"

    ns: dict = {
        "dataclasses": dataclasses,
        "os": os,
        "posixpath": posixpath,
    }
    exec(
        compile(ast.Module(body=nodes, type_ignores=[]), str(TRAIN_SCRIPT), "exec"), ns
    )
    return ns


def test_restore_optimizer_runtime_flags_moves_step_to_parameter_device(monkeypatch):
    ns = _load_sharded_checkpoint_ns(monkeypatch)
    target_device = torch.device("meta")
    moved_devices: list[torch.device] = []

    class _FakeParam:
        device = target_device

    class _FakeStepTensor(torch.Tensor):
        @staticmethod
        def __new__(cls):
            return torch.tensor(1.0).as_subclass(cls)

        def to(self, device, *args, **kwargs):
            moved_devices.append(device)
            return torch.tensor(1.0, device=device)

    param = _FakeParam()
    step_tensor = _FakeStepTensor()
    optimizer = types.SimpleNamespace(
        param_groups=[
            {"fused": None, "foreach": None, "capturable": False, "params": [param]}
        ],
        state={param: {"step": step_tensor}},
    )
    app_state = ns["CheckpointAppState"](
        model=None,
        optimizer=optimizer,
        scheduler=None,
        scaler=None,
        metadata={},
        state_dict_options=None,
    )

    # fused=False must restore flags without moving step.
    app_state._restore_optimizer_runtime_flags(
        [{"fused": False, "foreach": False, "capturable": True}]
    )
    assert optimizer.param_groups[0]["fused"] is False
    assert optimizer.param_groups[0]["foreach"] is False
    assert optimizer.param_groups[0]["capturable"] is True
    assert moved_devices == []
    assert optimizer.state[param]["step"] is step_tensor

    # fused=True must restore flags and move step onto parameter.device.
    app_state._restore_optimizer_runtime_flags(
        [{"fused": True, "foreach": False, "capturable": False}]
    )
    assert optimizer.param_groups[0]["fused"] is True
    assert moved_devices == [target_device]
    assert optimizer.state[param]["step"].device == target_device


def _make_workload_config(ns, **overrides):
    defaults = dict(
        run_id="buildid-1234",
        dataset_path="gs://bucket/dataset",
        model_id="gs://bucket/model",
        local_model_path="/dev/shm/models/model",
        checkpoint_write_path="gs://bucket/checkpoints",
        checkpoint_load_path=None,
        strategy="ddp",
        nodes=1,
        ranks_per_node=1,
        max_steps=10,
        epochs=1,
        checkpoint_interval=5,
        checkpoints_to_keep=1,
        per_device_batch_size=2,
        gradient_accumulation_steps=1,
        dataloader_workers=1,
        dataloader_prefetch_factor=1,
        shuffle_buffer_size=0,
        tensor_parallel_size=1,
        data_parallel_size=1,
        simulated_step_compute_seconds=0.0,
        overwrite_existing_run=False,
    )
    defaults.update(overrides)
    return ns["WorkloadConfig"](**defaults)


def test_prepare_checkpoint_run_overwrites_stale_run_dir_with_external_seed():
    ns = _load_prepare_checkpoint_ns()
    existing = {
        "bucket/checkpoints/buildid-1234",
        "bucket/seed/buildid-1234-s/step-1.ckpt",
    }
    removed: list[tuple[str, bool]] = []

    class _FakeFS:
        def exists(self, path):
            return path in existing

        def rm(self, path, recursive=False):
            removed.append((path, recursive))
            existing.discard(path)

    ns["_checkpoint_storage"] = lambda uri: (
        _FakeFS(),
        None,
        uri.removeprefix("gs://").removeprefix("gcs://").rstrip("/"),
    )

    cfg = _make_workload_config(
        ns,
        checkpoint_write_path="gs://bucket/checkpoints",
        checkpoint_load_path="gs://bucket/seed/buildid-1234-s/step-1.ckpt",
        overwrite_existing_run=True,
    )
    cfg.validate()
    ns["prepare_checkpoint_run"](cfg)

    assert removed == [("bucket/checkpoints/buildid-1234", True)]
    assert "bucket/seed/buildid-1234-s/step-1.ckpt" in existing


@pytest.mark.parametrize(
    "load_path",
    [
        "gs://bucket/checkpoints/buildid-1234/step-25.ckpt",
        "gcs://bucket/checkpoints/buildid-1234/step-25.ckpt",
        "gs://bucket/checkpoints/buildid-1234",
        "gs://bucket/checkpoints",
    ],
)
def test_overwrite_existing_run_rejects_overlapping_checkpoint_load_path(load_path):
    ns = _load_prepare_checkpoint_ns()
    removed: list[str] = []

    class _FakeFS:
        def exists(self, path):
            return True

        def rm(self, path, recursive=False):
            removed.append(path)

    ns["_checkpoint_storage"] = lambda uri: (_FakeFS(), None, "bucket/checkpoints")

    cfg = _make_workload_config(
        ns,
        checkpoint_write_path="gs://bucket/checkpoints",
        checkpoint_load_path=load_path,
        overwrite_existing_run=True,
    )
    with pytest.raises(ValueError, match="OVERWRITE_EXISTING_RUN"):
        cfg.validate()
    with pytest.raises(ValueError, match="OVERWRITE_EXISTING_RUN"):
        ns["prepare_checkpoint_run"](cfg)
    assert removed == []


def test_prepare_checkpoint_run_preserves_default_no_overwrite_semantics():
    ns = _load_prepare_checkpoint_ns()
    existing = {"bucket/checkpoints/buildid-1234"}

    class _FakeFS:
        def exists(self, path):
            return path in existing

        def rm(self, path, recursive=False):
            existing.discard(path)

    ns["_checkpoint_storage"] = lambda uri: (_FakeFS(), None, "bucket/checkpoints")

    fresh_cfg = _make_workload_config(
        ns,
        checkpoint_load_path=None,
        overwrite_existing_run=False,
    )
    with pytest.raises(FileExistsError, match="checkpoint run already exists"):
        ns["prepare_checkpoint_run"](fresh_cfg)

    resume_cfg = _make_workload_config(
        ns,
        checkpoint_load_path="gs://bucket/seed/buildid-1234-s/step-1.ckpt",
        overwrite_existing_run=False,
    )
    ns["prepare_checkpoint_run"](resume_cfg)
    assert "bucket/checkpoints/buildid-1234" in existing


def _mixed_mesh_clip_worker(rank: int, world_size: int, store_path: str) -> None:
    import torch.distributed as dist
    from torch.distributed.device_mesh import init_device_mesh
    from torch.distributed.tensor import Shard, distribute_tensor

    if sys.platform == "linux":
        os.environ.setdefault("GLOO_SOCKET_IFNAME", "lo")
    dist.init_process_group(
        "gloo",
        init_method=f"file://{store_path}",
        rank=rank,
        world_size=world_size,
        timeout=datetime.timedelta(seconds=60),
    )
    try:
        mesh = init_device_mesh("cpu", (2, 2), mesh_dim_names=("dp", "tp"))
        dp_mesh = mesh["dp"]

        # Deterministic full gradients: one 2D (dp, tp)-sharded weight (like
        # q_proj under apply_llama_tp + fully_shard) and one 1D (dp,)-sharded
        # weight (like RMSNorm under fully_shard).
        full_proj_grad = torch.arange(1, 17, dtype=torch.float32).reshape(4, 4)
        full_norm_grad = torch.tensor([3.0, 4.0, 5.0, 6.0], dtype=torch.float32)
        expected_norm = torch.sqrt(
            full_proj_grad.square().sum() + full_norm_grad.square().sum()
        )

        proj_param = torch.nn.Parameter(
            distribute_tensor(torch.zeros(4, 4), mesh, [Shard(0), Shard(1)])
        )
        proj_param.grad = distribute_tensor(full_proj_grad, mesh, [Shard(0), Shard(1)])

        norm_param = torch.nn.Parameter(
            distribute_tensor(torch.zeros(4), dp_mesh, [Shard(0)])
        )
        norm_param.grad = distribute_tensor(full_norm_grad, dp_mesh, [Shard(0)])

        clip_grad_norm = _load_clip_grad_norm()
        max_norm = 2.0
        returned_norm = clip_grad_norm((proj_param, norm_param), max_norm)
        torch.testing.assert_close(returned_norm, expected_norm, atol=1e-4, rtol=1e-4)

        clipped_proj = proj_param.grad.full_tensor()
        clipped_norm = norm_param.grad.full_tensor()
        post_clip_norm = torch.sqrt(
            clipped_proj.square().sum() + clipped_norm.square().sum()
        )
        torch.testing.assert_close(
            post_clip_norm,
            torch.tensor(max_norm),
            atol=1e-4,
            rtol=1e-4,
        )
        # Synchronize all ranks before tearing down Gloo subgroups so no rank
        # destroys ProcessGroupGloo while another is finishing full_tensor().
        dist.barrier()
    finally:
        dist.destroy_process_group()


def test_clip_grad_norm_handles_mixed_2d_and_1d_dtensor_meshes(tmp_path):
    store_path = str(tmp_path / "dist_store")
    torch.multiprocessing.spawn(
        _mixed_mesh_clip_worker,
        args=(4, store_path),
        nprocs=4,
        join=True,
    )
