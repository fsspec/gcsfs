"""Tests for declared accelerator guard and seed-compatible checkpoints in train_pytorch_lightning.py."""

from __future__ import annotations

import ast
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

WORKLOAD_DIR = Path(__file__).resolve().parents[1]
TRAIN_SCRIPT = WORKLOAD_DIR / "helm_chart" / "train_pytorch_lightning.py"


def _load_top_level_fns(*names: str) -> tuple[dict, ast.Module]:
    """Extract top-level functions from train_pytorch_lightning.py via AST
    without executing its top-level env/tokenizer initialization.
    """
    source = TRAIN_SCRIPT.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(TRAIN_SCRIPT))
    wanted = set(names)
    fn_nodes = [
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name in wanted
    ]
    found = {node.name for node in fn_nodes}
    missing = wanted - found
    assert not missing, f"functions not found in {TRAIN_SCRIPT.name}: {sorted(missing)}"

    mod_ast = ast.Module(body=fn_nodes, type_ignores=[])
    ns: dict = {}
    exec(compile(mod_ast, str(TRAIN_SCRIPT), "exec"), ns)
    return ns, tree


def _load_lit_model_methods(
    *, use_gpu: bool, seed_target_accelerator: str
) -> tuple[type, list[list[object]]]:
    """Extract LlamaLitModel.on_save_checkpoint and configure_optimizers via AST
    with lightweight fakes so tests run without torch/lightning installed.
    """
    source = TRAIN_SCRIPT.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(TRAIN_SCRIPT))

    seed_fn = next(
        (
            node
            for node in tree.body
            if isinstance(node, ast.FunctionDef)
            and node.name == "seed_compatible_state_dict"
        ),
        None,
    )
    assert seed_fn is not None, "seed_compatible_state_dict not found"

    cls_node = next(
        (
            node
            for node in tree.body
            if isinstance(node, ast.ClassDef) and node.name == "LlamaLitModel"
        ),
        None,
    )
    assert cls_node is not None, "LlamaLitModel not found"

    method_nodes = [
        node
        for node in cls_node.body
        if isinstance(node, ast.FunctionDef)
        and node.name in ("on_save_checkpoint", "configure_optimizers")
    ]
    found_methods = {node.name for node in method_nodes}
    assert found_methods == {"on_save_checkpoint", "configure_optimizers"}, (
        f"expected on_save_checkpoint and configure_optimizers on LlamaLitModel, "
        f"got {sorted(found_methods)}"
    )

    recorded_params: list[list[object]] = []

    class _FakeAdamW:
        def __init__(self, params, **_kwargs):
            recorded_params.append(list(params))

    fake_torch = SimpleNamespace(optim=SimpleNamespace(AdamW=_FakeAdamW))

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
        "torch": fake_torch,
        "use_gpu": use_gpu,
        "seed_target_accelerator": seed_target_accelerator,
    }
    exec(compile(mod_ast, str(TRAIN_SCRIPT), "exec"), ns)
    cls = ns["MiniLlamaLitModel"]
    cls._materialize_adamw_state = staticmethod(lambda _opt: None)
    return cls, recorded_params


def test_require_declared_accelerator_mismatch():
    ns, _ = _load_top_level_fns("require_declared_accelerator")
    require_declared_accelerator = ns["require_declared_accelerator"]

    with pytest.raises(
        SystemExit, match="ACCELERATOR=gpu but torch.cuda.is_available\\(\\)=False"
    ):
        require_declared_accelerator("gpu", False)

    with pytest.raises(
        SystemExit, match="ACCELERATOR=cpu but torch.cuda.is_available\\(\\)=True"
    ):
        require_declared_accelerator("cpu", True)

    assert require_declared_accelerator("gpu", True) is None
    assert require_declared_accelerator("cpu", False) is None


def test_seed_compatible_state_dict_drops_stand_in_only_when_seeding():
    ns, _ = _load_top_level_fns("seed_compatible_state_dict")
    seed_compatible_state_dict = ns["seed_compatible_state_dict"]

    sd = {"model.a": 1, "trainable.weight": 2}
    assert seed_compatible_state_dict(sd, "") == {"model.a": 1, "trainable.weight": 2}
    assert seed_compatible_state_dict(sd, "gpu") == {"model.a": 1}


def test_require_declared_accelerator_called_before_tokenizer_load():
    _, tree = _load_top_level_fns("require_declared_accelerator")

    guard_line = None
    tokenizer_line = None
    for node in tree.body:
        if (
            isinstance(node, ast.Expr)
            and isinstance(node.value, ast.Call)
            and isinstance(node.value.func, ast.Name)
            and node.value.func.id == "require_declared_accelerator"
        ):
            guard_line = node.lineno
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "tokenizer":
                    tokenizer_line = node.lineno

    assert (
        guard_line is not None
    ), "require_declared_accelerator must be called at top level"
    assert tokenizer_line is not None, "tokenizer assignment not found"
    assert guard_line < tokenizer_line, (
        f"require_declared_accelerator (line {guard_line}) must run before "
        f"tokenizer load (line {tokenizer_line})"
    )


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
