"""Tests for tensor-parallel dataset sharding in train_pytorch_lightning.py."""

from __future__ import annotations

import ast
import datetime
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


def _load_global_batch_fn():
    """Extract ``effective_global_batch_size`` and its dependencies via AST."""
    source = TRAIN_SCRIPT.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(TRAIN_SCRIPT))

    nodes = []
    found_const = False
    found_fns = set()
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(t, ast.Name) and t.id == "MODEL_PARALLEL_STRATEGIES"
            for t in node.targets
        ):
            nodes.append(node)
            found_const = True
        elif isinstance(node, ast.FunctionDef) and node.name in (
            "dataset_shard_coords",
            "effective_global_batch_size",
        ):
            nodes.append(node)
            found_fns.add(node.name)

    assert found_const, f"MODEL_PARALLEL_STRATEGIES not found in {TRAIN_SCRIPT.name}"
    assert found_fns == {
        "dataset_shard_coords",
        "effective_global_batch_size",
    }, f"missing helper(s) in {TRAIN_SCRIPT.name}: {found_fns}"

    mod_ast = ast.Module(body=nodes, type_ignores=[])
    ns: dict = {}
    exec(compile(mod_ast, str(TRAIN_SCRIPT), "exec"), ns)
    return ns["effective_global_batch_size"], tree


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
@pytest.mark.parametrize("seed_target", ["", "cpu", "CPU"])
def test_dataset_shard_coords_cpu_unchanged_for_every_strategy(
    strategy, world_size, tp_size, dp_size, seed_target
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
            seed_target_accelerator=seed_target,
        ) == (rank, world_size)


@pytest.mark.parametrize("strategy", MODEL_PARALLEL_STRATEGIES)
@pytest.mark.parametrize("seed_target", ["gpu", "GPU"])
@pytest.mark.parametrize(
    ("world_size", "tp_size", "dp_size"),
    [(16, 2, 8), (8, 4, 2)],
)
def test_dataset_shard_coords_cpu_seed_for_gpu_matches_gpu_coords(
    strategy, seed_target, world_size, tp_size, dp_size
):
    dataset_shard_coords, _ = _load_shard_coords_fn()
    for rank in range(world_size):
        seed_coords = dataset_shard_coords(
            use_gpu=False,
            training_strategy=strategy,
            rank=rank,
            world_size=world_size,
            tensor_parallel_size=tp_size,
            data_parallel_size=dp_size,
            seed_target_accelerator=seed_target,
        )
        gpu_coords = dataset_shard_coords(
            use_gpu=True,
            training_strategy=strategy,
            rank=rank,
            world_size=world_size,
            tensor_parallel_size=tp_size,
            data_parallel_size=dp_size,
        )
        assert seed_coords == gpu_coords == (rank // tp_size, dp_size)


@pytest.mark.parametrize("strategy", NON_MP_STRATEGIES)
def test_dataset_shard_coords_cpu_seed_for_gpu_non_mp_unchanged(strategy):
    dataset_shard_coords, _ = _load_shard_coords_fn()
    for rank in range(16):
        assert dataset_shard_coords(
            use_gpu=False,
            training_strategy=strategy,
            rank=rank,
            world_size=16,
            tensor_parallel_size=2,
            data_parallel_size=8,
            seed_target_accelerator="gpu",
        ) == (rank, 16)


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
    assert isinstance(shard_kw.get("seed_target_accelerator"), ast.Name)
    assert shard_kw["seed_target_accelerator"].id == "seed_target_accelerator"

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
    dist.init_process_group(
        backend="gloo",
        rank=rank,
        world_size=world_size,
        timeout=datetime.timedelta(seconds=30),
    )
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
    pytest.importorskip("torch.distributed.tensor")
    fsdp_mod = pytest.importorskip("torch.distributed.fsdp")
    if not hasattr(fsdp_mod, "fully_shard"):
        pytest.skip("torch.distributed.fsdp.fully_shard not available")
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
    # TP partners (0, 1) and (2, 3) must see identical losses on both steps,
    # while distinct DP groups (0 vs 2) train on distinct batches.
    assert losses[0] == pytest.approx(losses[1], rel=1e-5, abs=1e-5)
    assert losses[2] == pytest.approx(losses[3], rel=1e-5, abs=1e-5)
    assert losses[0] != pytest.approx(losses[2], rel=1e-5, abs=1e-5)


def _collate_texts(examples):
    return [ex["text"] for ex in examples]


@pytest.mark.parametrize(
    ("num_shards", "world_size", "tp_size", "dp_size"),
    [
        (20, 8, 4, 2),
        (64, 16, 2, 8),
    ],
)
def test_cpu_seed_for_gpu_dataloader_state_roundtrip(
    tmp_path, monkeypatch, num_shards, world_size, tp_size, dp_size
):
    """Saving StatefulDataLoader state on a CPU seed targeting GPU and loading
    it on the resuming GPU run must succeed and align TP partners.
    """
    datasets = pytest.importorskip("datasets")
    pytest.importorskip("datasets.distributed")
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    torch = pytest.importorskip("torch")
    StatefulDataLoader = pytest.importorskip(
        "torchdata.stateful_dataloader"
    ).StatefulDataLoader

    dataset_shard_coords, tree = _load_shard_coords_fn()
    patch_node = next(
        n
        for n in tree.body
        if isinstance(n, ast.FunctionDef) and n.name == "_patch_datasets_worker_restore"
    )
    orig_prepare = datasets.IterableDataset._prepare_ex_iterable_for_iteration
    monkeypatch.setattr(
        datasets.IterableDataset, "_prepare_ex_iterable_for_iteration", orig_prepare
    )
    ns = {"datasets": datasets, "torch": torch}
    exec(
        compile(
            ast.Module(body=[patch_node], type_ignores=[]), str(TRAIN_SCRIPT), "exec"
        ),
        ns,
    )
    ns["_patch_datasets_worker_restore"]()

    for i in range(num_shards):
        table = pa.table({"text": [f"s{i:02d}-r{j:03d}" for j in range(20)]})
        pq.write_table(table, tmp_path / f"part-{i:05d}.parquet")

    def _build_ds(ds_rank: int, ds_world_size: int):
        ds = datasets.load_dataset(
            "parquet",
            data_files=f"{tmp_path}/*.parquet",
            split="train",
            streaming=True,
            columns=["text"],
        )
        ds = ds.shuffle(seed=42, buffer_size=40, max_buffer_input_shards=10)
        if ds_world_size > 1:
            ds = datasets.distributed.split_dataset_by_node(
                ds, rank=ds_rank, world_size=ds_world_size
            )
        return ds

    # Rank 0 CPU seed targeting GPU saves meta.pt dataloader state after 1 step.
    seed_rank, seed_ws = dataset_shard_coords(
        use_gpu=False,
        training_strategy="model_parallel_sharded",
        rank=0,
        world_size=world_size,
        tensor_parallel_size=tp_size,
        data_parallel_size=dp_size,
        seed_target_accelerator="gpu",
    )
    seed_loader = StatefulDataLoader(
        _build_ds(seed_rank, seed_ws),
        batch_size=4,
        collate_fn=_collate_texts,
        num_workers=2,
        persistent_workers=True,
        prefetch_factor=2,
        multiprocessing_context="fork",
    )
    seed_it = iter(seed_loader)
    next(seed_it)
    saved_state = seed_loader.state_dict()
    del seed_it, seed_loader

    # TP partners (rank 0 and rank 1) on GPU restore rank 0's saved state and
    # must receive identical resumed batches without KeyError/IndexError.
    partner_batches = []
    for gpu_rank in (0, 1):
        ds_rank, ds_ws = dataset_shard_coords(
            use_gpu=True,
            training_strategy="model_parallel_sharded",
            rank=gpu_rank,
            world_size=world_size,
            tensor_parallel_size=tp_size,
            data_parallel_size=dp_size,
        )
        gpu_loader = StatefulDataLoader(
            _build_ds(ds_rank, ds_ws),
            batch_size=4,
            collate_fn=_collate_texts,
            num_workers=2,
            persistent_workers=True,
            prefetch_factor=2,
            multiprocessing_context="fork",
        )
        gpu_loader.load_state_dict(saved_state)
        gpu_it = iter(gpu_loader)
        partner_batches.append([next(gpu_it) for _ in range(2)])
        del gpu_it, gpu_loader

    assert partner_batches[0] == partner_batches[1]


@pytest.mark.parametrize("strategy", MODEL_PARALLEL_STRATEGIES)
def test_effective_global_batch_size_gpu_model_parallel_scales_by_dp(strategy):
    effective_global_batch_size, _ = _load_global_batch_fn()
    assert (
        effective_global_batch_size(
            per_device_batch_size=2,
            gradient_accumulation_steps=1,
            use_gpu=True,
            training_strategy=strategy,
            world_size=8,
            tensor_parallel_size=2,
            data_parallel_size=4,
        )
        == 8
    )
    assert (
        effective_global_batch_size(
            per_device_batch_size=2,
            gradient_accumulation_steps=3,
            use_gpu=True,
            training_strategy=strategy,
            world_size=16,
            tensor_parallel_size=4,
            data_parallel_size=4,
        )
        == 24
    )
    # CPU seed targeting GPU uses the same DP batch size.
    assert (
        effective_global_batch_size(
            per_device_batch_size=2,
            gradient_accumulation_steps=1,
            use_gpu=False,
            training_strategy=strategy,
            world_size=8,
            tensor_parallel_size=2,
            data_parallel_size=4,
            seed_target_accelerator="gpu",
        )
        == 8
    )


@pytest.mark.parametrize("strategy", NON_MP_STRATEGIES)
def test_effective_global_batch_size_non_mp_and_cpu_unchanged(strategy):
    effective_global_batch_size, _ = _load_global_batch_fn()
    # Non-MP on GPU scales by world_size.
    assert (
        effective_global_batch_size(
            per_device_batch_size=2,
            gradient_accumulation_steps=1,
            use_gpu=True,
            training_strategy=strategy,
            world_size=8,
            tensor_parallel_size=2,
            data_parallel_size=4,
        )
        == 16
    )
    # CPU benchmarks (without seed_target_accelerator=gpu) keep world_size scaling.
    for cpu_strategy in ALL_STRATEGIES:
        assert (
            effective_global_batch_size(
                per_device_batch_size=2,
                gradient_accumulation_steps=1,
                use_gpu=False,
                training_strategy=cpu_strategy,
                world_size=8,
                tensor_parallel_size=2,
                data_parallel_size=4,
            )
            == 16
        )


def test_top_level_global_batch_size_uses_effective_helper_after_use_gpu():
    _, tree = _load_global_batch_fn()
    use_gpu_line = None
    gbs_line = None
    gbs_calls_helper = False
    for node in tree.body:
        if isinstance(node, ast.Assign):
            targets = [t.id for t in node.targets if isinstance(t, ast.Name)]
            if "use_gpu" in targets:
                use_gpu_line = node.lineno
            if "global_batch_size" in targets:
                gbs_line = node.lineno
                gbs_calls_helper = (
                    isinstance(node.value, ast.Call)
                    and isinstance(node.value.func, ast.Name)
                    and node.value.func.id == "effective_global_batch_size"
                )
    assert use_gpu_line is not None
    assert gbs_line is not None and gbs_calls_helper
    assert gbs_line > use_gpu_line
