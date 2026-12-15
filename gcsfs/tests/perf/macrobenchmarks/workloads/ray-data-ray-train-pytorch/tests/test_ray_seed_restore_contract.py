"""Contract test pinning CPU-seed -> GPU-mode optimizer state restore for Ray."""

from __future__ import annotations

import ast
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
