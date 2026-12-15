"""Tests for tensor-parallel dataset sharding in train_pytorch_lightning.py."""

from __future__ import annotations

import ast
import os
import socket
from pathlib import Path

import pytest

WORKLOAD_DIR = Path(__file__).resolve().parents[1]
TRAIN_SCRIPT = WORKLOAD_DIR / "helm_chart" / "train_pytorch_lightning.py"

ALL_STRATEGIES = (
    "ddp",
    "fsdp_sharded",
    "fsdp_full",
    "model_parallel_sharded",
    "model_parallel_full",
)
MODEL_PARALLEL_STRATEGIES = (
    "model_parallel_sharded",
    "model_parallel_full",
)
NON_MP_STRATEGIES = ("ddp", "fsdp_sharded", "fsdp_full")


def _load_shard_coords_fn():
    """Extract ``MODEL_PARALLEL_STRATEGIES`` and ``dataset_shard_coords`` from
    train_pytorch_lightning.py via AST without running top-level imports.
    """
    source = TRAIN_SCRIPT.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(TRAIN_SCRIPT))

    nodes = []
    found_const = False
    found_fn = False
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(t, ast.Name) and t.id == "MODEL_PARALLEL_STRATEGIES"
            for t in node.targets
        ):
            nodes.append(node)
            found_const = True
        elif isinstance(node, ast.FunctionDef) and node.name == "dataset_shard_coords":
            nodes.append(node)
            found_fn = True

    assert found_const, f"MODEL_PARALLEL_STRATEGIES not found in {TRAIN_SCRIPT.name}"
    assert found_fn, f"dataset_shard_coords not found in {TRAIN_SCRIPT.name}"

    mod_ast = ast.Module(body=nodes, type_ignores=[])
    ns: dict = {}
    exec(compile(mod_ast, str(TRAIN_SCRIPT), "exec"), ns)
    return ns["dataset_shard_coords"], tree


@pytest.mark.parametrize("strategy", MODEL_PARALLEL_STRATEGIES)
def test_dataset_shard_coords_gpu_model_parallel_tp2_dp8(strategy):
    dataset_shard_coords, _ = _load_shard_coords_fn()
    world_size, tp_size, dp_size = 16, 2, 8

    coords = [
        dataset_shard_coords(
            use_gpu=True,
            training_strategy=strategy,
            rank=rank,
            world_size=world_size,
            tensor_parallel_size=tp_size,
            data_parallel_size=dp_size,
        )
        for rank in range(world_size)
    ]

    # Every TP pair (2k, 2k+1) maps to the same DP shard (k, dp_size).
    for dp_rank in range(dp_size):
        partner_coords = {coords[dp_rank * tp_size + tp] for tp in range(tp_size)}
        assert partner_coords == {(dp_rank, dp_size)}

    # Distinct DP groups map to distinct shard indices 0..dp_size-1.
    assert {c[0] for c in coords} == set(range(dp_size))
    assert {c[1] for c in coords} == {dp_size}


@pytest.mark.parametrize("strategy", MODEL_PARALLEL_STRATEGIES)
def test_dataset_shard_coords_gpu_model_parallel_tp4_dp2(strategy):
    dataset_shard_coords, _ = _load_shard_coords_fn()
    world_size, tp_size, dp_size = 8, 4, 2

    coords = [
        dataset_shard_coords(
            use_gpu=True,
            training_strategy=strategy,
            rank=rank,
            world_size=world_size,
            tensor_parallel_size=tp_size,
            data_parallel_size=dp_size,
        )
        for rank in range(world_size)
    ]

    assert coords[:4] == [(0, 2)] * 4
    assert coords[4:] == [(1, 2)] * 4


@pytest.mark.parametrize("strategy", NON_MP_STRATEGIES)
def test_dataset_shard_coords_gpu_non_mp_strategies_unchanged(strategy):
    dataset_shard_coords, _ = _load_shard_coords_fn()
    for rank in range(16):
        assert dataset_shard_coords(
            use_gpu=True,
            training_strategy=strategy,
            rank=rank,
            world_size=16,
            tensor_parallel_size=2,
            data_parallel_size=8,
        ) == (rank, 16)


@pytest.mark.parametrize("strategy", MODEL_PARALLEL_STRATEGIES)
def test_dataset_shard_coords_gpu_tp1_unchanged(strategy):
    dataset_shard_coords, _ = _load_shard_coords_fn()
    for rank in range(8):
        assert dataset_shard_coords(
            use_gpu=True,
            training_strategy=strategy,
            rank=rank,
            world_size=8,
            tensor_parallel_size=1,
            data_parallel_size=8,
        ) == (rank, 8)


@pytest.mark.parametrize("strategy", ALL_STRATEGIES)
@pytest.mark.parametrize(
    ("world_size", "tp_size", "dp_size"),
    [(16, 2, 8), (8, 4, 2), (8, 1, 8)],
)
def test_dataset_shard_coords_cpu_unchanged_for_every_strategy(
    strategy, world_size, tp_size, dp_size
):
    dataset_shard_coords, _ = _load_shard_coords_fn()
    for rank in range(world_size):
        assert dataset_shard_coords(
            use_gpu=False,
            training_strategy=strategy,
            rank=rank,
            world_size=world_size,
            tensor_parallel_size=tp_size,
            data_parallel_size=dp_size,
        ) == (rank, world_size)


def test_dataset_shard_coords_gpu_rejects_mismatched_mesh():
    dataset_shard_coords, _ = _load_shard_coords_fn()
    with pytest.raises(ValueError, match="must equal world_size"):
        dataset_shard_coords(
            use_gpu=True,
            training_strategy="model_parallel_sharded",
            rank=0,
            world_size=16,
            tensor_parallel_size=4,
            data_parallel_size=2,
        )


def test_main_wires_dataset_shard_coords_into_build_train_dataset():
    _, tree = _load_shard_coords_fn()

    main_if = next(
        (
            node
            for node in tree.body
            if isinstance(node, ast.If)
            and isinstance(node.test, ast.Compare)
            and isinstance(node.test.left, ast.Name)
            and node.test.left.id == "__name__"
        ),
        None,
    )
    assert main_if is not None, "__main__ block not found"

    shard_call = None
    build_call = None
    for node in ast.walk(main_if):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            if node.func.id == "dataset_shard_coords":
                shard_call = node
            elif node.func.id == "build_train_dataset":
                build_call = node

    assert shard_call is not None, "dataset_shard_coords must be called in __main__"
    assert build_call is not None, "build_train_dataset must be called in __main__"

    shard_kw = {kw.arg: kw.value for kw in shard_call.keywords}
    assert isinstance(shard_kw.get("use_gpu"), ast.Name)
    assert shard_kw["use_gpu"].id == "use_gpu"

    build_kw = {kw.arg: kw.value for kw in build_call.keywords}
    assert isinstance(build_kw.get("rank"), ast.Name)
    assert build_kw["rank"].id == "ds_rank"
    assert isinstance(build_kw.get("world_size"), ast.Name)
    assert build_kw["world_size"].id == "ds_world_size"


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _tp_gloo_worker(rank, world_size, port, use_dp_coords, losses_path):
    """Multi-process CPU (gloo) worker mirroring LlamaLitModel's 2D TP+FSDP2 mesh."""
    import json

    import torch
    import torch.distributed as dist
    import torch.nn as nn
    from torch.distributed.device_mesh import init_device_mesh
    from torch.distributed.fsdp import fully_shard
    from torch.distributed.tensor import Replicate
    from torch.distributed.tensor.parallel import (
        ColwiseParallel,
        RowwiseParallel,
        parallelize_module,
    )

    class _TinyBlock(nn.Module):
        def __init__(self, hidden=32, inter=64):
            super().__init__()
            self.gate_proj = nn.Linear(hidden, inter, bias=False)
            self.down_proj = nn.Linear(inter, hidden, bias=False)

        def forward(self, x):
            return x + self.down_proj(torch.relu(self.gate_proj(x)))

    class _TinyLlama(nn.Module):
        def __init__(self, vocab=64, hidden=32, inter=64, n_layers=2):
            super().__init__()
            self.embed_tokens = nn.Embedding(vocab, hidden)
            self.layers = nn.ModuleList(
                [_TinyBlock(hidden, inter) for _ in range(n_layers)]
            )
            self.lm_head = nn.Linear(hidden, vocab, bias=False)

        def forward(self, input_ids, labels):
            x = self.embed_tokens(input_ids)
            for layer in self.layers:
                x = layer(x)
            logits = self.lm_head(x)
            return nn.functional.cross_entropy(
                logits.view(-1, logits.size(-1)), labels.view(-1)
            )

    dp_size, tp_size = 2, 2

    os.environ["MASTER_ADDR"] = "127.0.0.1"
    os.environ["MASTER_PORT"] = str(port)
    dist.init_process_group(backend="gloo", rank=rank, world_size=world_size)
    try:
        mesh = init_device_mesh(
            "cpu",
            (dp_size, tp_size),
            mesh_dim_names=("data_parallel", "tensor_parallel"),
        )
        tp_mesh = mesh["tensor_parallel"]
        dp_mesh = mesh["data_parallel"]

        torch.manual_seed(0)
        model = _TinyLlama()
        parallelize_module(
            model,
            tp_mesh,
            {
                "embed_tokens": RowwiseParallel(
                    input_layouts=Replicate(), output_layouts=Replicate()
                ),
                "lm_head": ColwiseParallel(output_layouts=Replicate()),
            },
        )
        for layer in model.layers:
            parallelize_module(
                layer,
                tp_mesh,
                {
                    "gate_proj": ColwiseParallel(),
                    "down_proj": RowwiseParallel(),
                },
            )
            fully_shard(layer, mesh=dp_mesh)
        fully_shard(model, mesh=dp_mesh)

        if use_dp_coords:
            dataset_shard_coords, _ = _load_shard_coords_fn()
            ds_rank, _ = dataset_shard_coords(
                use_gpu=True,
                training_strategy="model_parallel_sharded",
                rank=rank,
                world_size=world_size,
                tensor_parallel_size=tp_size,
                data_parallel_size=dp_size,
            )
        else:
            ds_rank = rank

        step_losses = []
        # Step 1: equal seq_len=16; Step 2: shard 2 (global-rank mode) or DP
        # shard 1 (DP-sharded mode) gets seq_len=8 while other shards get 16.
        for step in (1, 2):
            if step == 2 and (
                (not use_dp_coords and ds_rank == 2) or (use_dp_coords and ds_rank == 1)
            ):
                seq_len = 8
            else:
                seq_len = 16
            torch.manual_seed(100 * step + ds_rank)
            ids = torch.randint(0, 32, (2, seq_len))
            loss = model(ids, ids.clone())
            loss.backward()
            step_losses.append(float(loss.item()))
            model.zero_grad()

        if losses_path is not None:
            Path(f"{losses_path}.{rank}.json").write_text(
                json.dumps(step_losses), encoding="utf-8"
            )
    finally:
        dist.destroy_process_group()


def test_tp_partners_match_losses_and_survive_variable_seqlen_gloo(tmp_path):
    """Multi-process CPU (gloo) regression test for 2D TP+FSDP2 variable seq_len."""
    import json

    pytest.importorskip("torch")
    import torch.multiprocessing as mp

    # 1. Control: global-rank sharding with mismatched seq_len across TP
    # partners must fail in the TP collective (gloo aborts process 2 via
    # EnforceNotMet -> SIGABRT).
    bad_port = _find_free_port()
    with pytest.raises(
        (mp.ProcessExitedException, mp.ProcessRaisedException),
        match="SIGABRT|Received data size doesn't match|EnforceNotMet",
    ):
        mp.spawn(
            _tp_gloo_worker,
            args=(4, bad_port, False, None),
            nprocs=4,
            join=True,
        )

    # 2. Fix: DP-coordinate sharding via dataset_shard_coords gives TP partners
    # identical batches even when distinct DP groups have different seq_len.
    good_port = _find_free_port()
    losses_prefix = str(tmp_path / "losses")
    mp.spawn(
        _tp_gloo_worker,
        args=(4, good_port, True, losses_prefix),
        nprocs=4,
        join=True,
    )

    losses = {
        rank: json.loads(
            Path(f"{losses_prefix}.{rank}.json").read_text(encoding="utf-8")
        )
        for rank in range(4)
    }
    # TP partners (0, 1) and (2, 3) must see identical losses on both steps.
    assert losses[0] == pytest.approx(losses[1], rel=1e-5, abs=1e-5)
    assert losses[2] == pytest.approx(losses[3], rel=1e-5, abs=1e-5)
