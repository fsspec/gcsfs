"""Contract tests pinning CPU-seed -> GPU-mode restore for Ray."""

from __future__ import annotations

import ast
import contextlib
import dataclasses
import pickle
import random
import shutil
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
    "_materialize_frozen_adamw_state",
    "_initialize_missing_optimizer_state_for_restore",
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


class _FakeGradScaler:
    """Minimal stand-in matching ``torch.amp.GradScaler('cuda')`` state_dict."""

    def __init__(self, scale: float = 65536.0):
        self.state = {
            "scale": scale,
            "growth_factor": 2.0,
            "backoff_factor": 0.5,
            "growth_interval": 2000,
            "_growth_tracker": 0,
        }
        self.loaded_states: list[dict] = []

    def state_dict(self) -> dict:
        return dict(self.state)

    def load_state_dict(self, state_dict: dict) -> None:
        self.loaded_states.append(dict(state_dict))
        self.state = dict(state_dict)


class _TorchWithFakeCudaRng:
    """Proxy for ``torch`` that fakes only CUDA RNG availability/calls so
    DCP's ``FileSystemWriter`` still sees CPU-only ``torch.cuda.is_available()``.
    """

    def __init__(self):
        self.cuda_available = False
        self.cuda_rng_states: list = []
        self.cuda_restore_calls: list = []
        self.cuda = types.SimpleNamespace(
            is_available=lambda: self.cuda_available,
            get_rng_state_all=lambda: [t.clone() for t in self.cuda_rng_states],
            set_rng_state_all=lambda states: self.cuda_restore_calls.append(
                [t.clone() for t in states]
            ),
        )

    def __getattr__(self, name):
        return getattr(torch, name)


def _load_sharded_checkpoint_ns(monkeypatch) -> dict:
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

    monkeypatch.setattr(torch.distributed, "get_world_size", lambda: 1)
    monkeypatch.setattr(torch.distributed, "get_rank", lambda: 0)
    monkeypatch.setattr(
        torch.distributed,
        "all_gather_object",
        lambda output, obj: output.__setitem__(0, obj),
    )
    monkeypatch.setattr(torch.distributed, "barrier", lambda: None)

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


def _build_sharded_components(ns, *, use_gpu: bool, seed: int, scaler=None):
    torch.manual_seed(seed)
    model = _TinyBenchmarkModel()
    if use_gpu:
        model.payload.requires_grad_(True)
        model.probe.requires_grad_(False)
    else:
        model.payload.requires_grad_(False)
        model.probe.requires_grad_(True)
    optimizer = torch.optim.AdamW(model.parameters(), lr=1e-2)
    if not use_gpu:
        ns["_materialize_frozen_adamw_state"](optimizer)
    scheduler = torch.optim.lr_scheduler.LambdaLR(optimizer, lambda step: 0.9**step)
    config = types.SimpleNamespace(
        checkpoint_format="sharded",
        strategy="fsdp_sharded",
    )
    manager = ns["CheckpointManager"](
        model=model,
        optimizer=optimizer,
        scheduler=scheduler,
        scaler=scaler,
        config=config,
    )
    return model, optimizer, scheduler, manager


def _save_cpu_seed_sharded(ns, monkeypatch, tmp_path):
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
        ns, use_gpu=False, seed=0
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
    cpu_model, _, cpu_scheduler, prepared = _save_cpu_seed_sharded(
        ns, monkeypatch, tmp_path
    )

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


def test_cpu_seed_sharded_checkpoint_restores_on_gpu_with_grad_scaler(
    monkeypatch, tmp_path
):
    ns = _load_sharded_checkpoint_ns(monkeypatch)
    cpu_model, _, _, prepared = _save_cpu_seed_sharded(ns, monkeypatch, tmp_path)

    torch_proxy = ns["_torch_proxy"]
    torch_proxy.cuda_available = True
    torch_proxy.cuda_rng_states = [torch.tensor([1, 2, 3], dtype=torch.uint8)]
    torch_proxy.cuda_restore_calls.clear()

    scaler = _FakeGradScaler(scale=65536.0)
    gpu_model, _, _, gpu_manager = _build_sharded_components(
        ns, use_gpu=True, seed=99, scaler=scaler
    )
    gpu_manager.restore(prepared.checkpoint)

    assert scaler.loaded_states == []
    assert scaler.state["scale"] == 65536.0
    for name, cpu_param in cpu_model.named_parameters():
        torch.testing.assert_close(dict(gpu_model.named_parameters())[name], cpu_param)


def test_gpu_sharded_checkpoint_round_trip_preserves_cuda_rng_and_scaler(
    monkeypatch, tmp_path
):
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

    save_scaler = _FakeGradScaler(scale=32768.0)
    save_model, save_optimizer, save_scheduler, save_manager = (
        _build_sharded_components(ns, use_gpu=True, seed=7, scaler=save_scaler)
    )
    loss = save_model.payload(torch.ones(2, 4)).sum()
    loss.backward()
    save_optimizer.step()
    save_scheduler.step()
    save_optimizer.zero_grad()
    prepared = save_manager.save_local(step=2)

    torch_proxy.cuda_rng_states = live_cuda_rng
    restore_scaler = _FakeGradScaler(scale=65536.0)
    restore_model, _, restore_scheduler, restore_manager = _build_sharded_components(
        ns, use_gpu=True, seed=42, scaler=restore_scaler
    )
    restore_manager.restore(prepared.checkpoint)

    assert len(torch_proxy.cuda_restore_calls) == 1
    assert len(torch_proxy.cuda_restore_calls[0]) == 1
    torch.testing.assert_close(torch_proxy.cuda_restore_calls[0][0], saved_cuda_rng[0])
    assert len(restore_scaler.loaded_states) == 1
    assert restore_scaler.state["scale"] == 32768.0
    assert restore_scheduler.last_epoch == save_scheduler.last_epoch
    for name, param in save_model.named_parameters():
        torch.testing.assert_close(dict(restore_model.named_parameters())[name], param)


def test_cpu_sharded_checkpoint_round_trip_unchanged(monkeypatch, tmp_path):
    import torch.distributed.checkpoint as dcp

    ns = _load_sharded_checkpoint_ns(monkeypatch)
    cpu_model, _, cpu_scheduler, prepared = _save_cpu_seed_sharded(
        ns, monkeypatch, tmp_path
    )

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
