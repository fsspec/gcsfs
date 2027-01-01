"""Tests for tensor-parallel sharding and seed-compatible checkpoints in train_pytorch_lightning.py."""

from __future__ import annotations

import ast
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from gcsfs.tests.perf._common.test_imports import import_optional

WORKLOAD_DIR = Path(__file__).resolve().parents[1]
TRAIN_SCRIPT = WORKLOAD_DIR / "helm_chart" / "train_pytorch_lightning.py"


def _load_sharding_helpers():
    """Extract ``dataset_shard_coords`` and ``effective_global_batch_size``
    from train_pytorch_lightning.py via AST without running top-level imports.
    """
    source = TRAIN_SCRIPT.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(TRAIN_SCRIPT))

    nodes = [
        node
        for node in tree.body
        if (
            isinstance(node, ast.Assign)
            and any(
                isinstance(t, ast.Name) and t.id == "MODEL_PARALLEL_STRATEGIES"
                for t in node.targets
            )
        )
        or (
            isinstance(node, ast.FunctionDef)
            and node.name in ("dataset_shard_coords", "effective_global_batch_size")
        )
    ]
    ns: dict = {}
    exec(
        compile(ast.Module(body=nodes, type_ignores=[]), str(TRAIN_SCRIPT), "exec"), ns
    )
    return ns["dataset_shard_coords"], ns["effective_global_batch_size"], tree


@pytest.mark.parametrize(
    ("use_gpu", "strategy", "seed_target", "world_size", "tp", "dp", "expected"),
    [
        # GPU model_parallel_* with TP > 1 groups TP partners onto DP shards.
        (True, "model_parallel_sharded", "", 8, 4, 2, [(0, 2)] * 4 + [(1, 2)] * 4),
        (
            True,
            "model_parallel_full",
            "",
            8,
            2,
            4,
            [(0, 4), (0, 4), (1, 4), (1, 4), (2, 4), (2, 4), (3, 4), (3, 4)],
        ),
        # CPU seed targeting GPU uses the same DP coordinates.
        (False, "model_parallel_sharded", "gpu", 8, 4, 2, [(0, 2)] * 4 + [(1, 2)] * 4),
        # GPU non-MP, TP=1, and CPU benchmarks keep per-global-rank sharding.
        (True, "fsdp_sharded", "", 8, 2, 4, [(r, 8) for r in range(8)]),
        (True, "model_parallel_full", "", 8, 1, 8, [(r, 8) for r in range(8)]),
        (False, "model_parallel_sharded", "", 8, 4, 2, [(r, 8) for r in range(8)]),
        (False, "ddp", "gpu", 8, 2, 4, [(r, 8) for r in range(8)]),
    ],
    ids=[
        "gpu-mp-sharded-tp4",
        "gpu-mp-full-tp2",
        "cpu-seed-for-gpu-mp",
        "gpu-fsdp",
        "gpu-mp-tp1",
        "cpu-mp-unchanged",
        "cpu-seed-for-gpu-ddp",
    ],
)
def test_dataset_shard_coords_and_effective_global_batch_size(
    use_gpu, strategy, seed_target, world_size, tp, dp, expected
):
    dataset_shard_coords, effective_global_batch_size, _ = _load_sharding_helpers()
    coords = [
        dataset_shard_coords(
            use_gpu=use_gpu,
            training_strategy=strategy,
            rank=rank,
            world_size=world_size,
            tensor_parallel_size=tp,
            data_parallel_size=dp,
            seed_target_accelerator=seed_target,
        )
        for rank in range(world_size)
    ]
    assert coords == expected

    data_replicas = expected[0][1]
    assert (
        effective_global_batch_size(
            per_device_batch_size=2,
            gradient_accumulation_steps=3,
            use_gpu=use_gpu,
            training_strategy=strategy,
            world_size=world_size,
            tensor_parallel_size=tp,
            data_parallel_size=dp,
            seed_target_accelerator=seed_target,
        )
        == 2 * 3 * data_replicas
    )


def _load_lit_model_methods(
    *, use_gpu: bool, seed_target_accelerator: str
) -> tuple[type, list[list[object]]]:
    """Extract LlamaLitModel.on_save_checkpoint and configure_optimizers via AST."""
    tree = ast.parse(
        TRAIN_SCRIPT.read_text(encoding="utf-8"), filename=str(TRAIN_SCRIPT)
    )
    seed_fn = next(
        n
        for n in tree.body
        if isinstance(n, ast.FunctionDef) and n.name == "seed_compatible_state_dict"
    )
    cls_node = next(
        n
        for n in tree.body
        if isinstance(n, ast.ClassDef) and n.name == "LlamaLitModel"
    )
    method_nodes = [
        n
        for n in cls_node.body
        if isinstance(n, ast.FunctionDef)
        and n.name in ("on_save_checkpoint", "configure_optimizers")
    ]
    recorded_params: list[list[object]] = []

    class _FakeAdamW:
        def __init__(self, params, **_kwargs):
            recorded_params.append(list(params))

    mini_cls = ast.ClassDef(
        name="MiniLlamaLitModel",
        bases=[],
        keywords=[],
        body=method_nodes,
        decorator_list=[],
    )
    mod_ast = ast.fix_missing_locations(
        ast.Module(body=[seed_fn, mini_cls], type_ignores=[])
    )
    ns = {
        "os": os,
        "torch": SimpleNamespace(optim=SimpleNamespace(AdamW=_FakeAdamW)),
        "use_gpu": use_gpu,
        "seed_target_accelerator": seed_target_accelerator,
    }
    exec(compile(mod_ast, str(TRAIN_SCRIPT), "exec"), ns)
    cls = ns["MiniLlamaLitModel"]
    cls._materialize_adamw_state = staticmethod(lambda _opt: None)
    return cls, recorded_params


@pytest.mark.parametrize(
    ("seed_target", "expected_params", "expected_keys"),
    [
        ("", ["model_p", "trainable_p"], {"model.a", "trainable.weight"}),
        ("gpu", ["model_p"], {"model.a"}),
    ],
)
def test_seed_mode_controls_checkpoint_and_optimizer_params(
    seed_target, expected_params, expected_keys
):
    cls, recorded = _load_lit_model_methods(
        use_gpu=False, seed_target_accelerator=seed_target
    )
    inst = cls()
    inst._fsdp = True
    inst._model_parallel = False
    inst.model = SimpleNamespace(parameters=lambda: ["model_p"])
    inst.parameters = lambda: ["model_p", "trainable_p"]

    inst.configure_optimizers()
    assert recorded == [expected_params]

    ckpt = {"state_dict": {"model.a": 1, "trainable.weight": 2}}
    inst.on_save_checkpoint(ckpt)
    assert set(ckpt["state_dict"].keys()) == expected_keys


def _collate_texts(examples):
    return [ex["text"] for ex in examples]


def test_cpu_seed_for_gpu_dataloader_state_roundtrip(tmp_path, monkeypatch):
    """Saving StatefulDataLoader state on a CPU seed targeting GPU and loading
    it on the resuming GPU run must succeed and align TP partners.
    """
    num_shards, world_size, tp_size, dp_size = 20, 8, 4, 2
    datasets = import_optional("datasets")
    import_optional("datasets.distributed")
    pa = import_optional("pyarrow")
    pq = import_optional("pyarrow.parquet")
    torch = import_optional("torch")
    StatefulDataLoader = import_optional(
        "torchdata.stateful_dataloader"
    ).StatefulDataLoader

    dataset_shard_coords, _, tree = _load_sharding_helpers()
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
