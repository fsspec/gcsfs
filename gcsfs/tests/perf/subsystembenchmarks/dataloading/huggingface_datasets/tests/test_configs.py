import pytest

from gcsfs.tests.perf.subsystembenchmarks.dataloading.huggingface_datasets import (
    configs,
)
from gcsfs.tests.perf.subsystembenchmarks.dataloading.huggingface_datasets.configs import (
    HuggingFaceReadConfigurator,
)

CONFIG = configs.__file__  # the configurator resolves configs.yaml next to it


def _cases():
    return HuggingFaceReadConfigurator(CONFIG).generate_cases()


_YAML_WITH_BASELINE_CLASH = """
common:
  rounds: 3
  seq_len: 2048
  batch_size: 64
  baseline:
    fmt: "pretok_parquet"
    file_count: 8
    rows_per_file: 4096
    row_group_size: 1024
    access: "sequential"
    num_workers: 8
    prefetch_factor: 2
    split_by_node: false
    world_size: 1
    rounds: 5
scenarios:
  - name: "read"
    scenario: "read"
    variants: []
"""


def test_baseline_key_colliding_with_common_is_rejected(tmp_path):
    """Ensure baseline keys colliding with common parameters raise an error."""
    (tmp_path / "configs.yaml").write_text(_YAML_WITH_BASELINE_CLASH)
    configurator = HuggingFaceReadConfigurator(str(tmp_path / "configs.py"))
    with pytest.raises(ValueError, match="rounds"):
        configurator.generate_cases()


def test_case_ids_unique_and_named():
    cases = _cases()
    assert len(cases) == len({c.name for c in cases})
    assert all(c.name.startswith("read-hf-") for c in cases)
    assert all(c.scenario == "read" for c in cases)


def test_macrobenchmark_baseline_present():
    baseline = next(c for c in _cases() if c.sweep_axis == "baseline")
    assert baseline.name == (
        "read-hf-txpq-shuf-nw4-rg1800-fc256x10920-" "splitws8div-mbis10-reg"
    )
    assert baseline.fmt == "text_parquet"
    assert baseline.file_count == 256
    assert baseline.rows_per_file == 10920
    assert baseline.row_group_size == 1800
    assert baseline.access == "shuffled"
    assert baseline.batch_size == 8
    assert baseline.num_workers == 4
    assert baseline.prefetch_factor == 2
    assert baseline.split_by_node
    assert baseline.world_size == 8
    assert baseline.shuffle_buffer_size == 10000
    assert baseline.max_buffer_input_shards == 10


def test_shuffle_buffer_size_is_published_with_webdataset_semantics():
    """Verify shuffle columns reflect sequential vs shuffled access."""
    shuffled = next(c for c in _cases() if c.sweep_axis == "baseline")
    sequential = next(c for c in _cases() if c.access == "sequential")

    assert shuffled.extra_columns()["shuffle_buffer_size"] == 10000
    assert shuffled.extra_columns()["shuffle_max_buffer_input_shards"] == 10
    assert sequential.extra_columns()["shuffle_buffer_size"] == 0
    assert sequential.extra_columns()["shuffle_max_buffer_input_shards"] is None


def test_parquet_row_group_size_is_none_for_non_parquet_formats():
    cases = _cases()
    jsonl_cases = [c for c in cases if c.fmt == "pretok_jsonl"]
    parquet_cases = [c for c in cases if c.fmt.endswith("_parquet")]

    assert jsonl_cases and parquet_cases
    assert all(
        c.extra_columns()["parquet_row_group_size_rows"] is None for c in jsonl_cases
    )
    assert all(
        c.extra_columns()["parquet_row_group_size_rows"] == c.row_group_size
        for c in parquet_cases
    )


@pytest.mark.parametrize(
    ("field", "value", "match"),
    [
        # Smoke check that OneFactorReadConfigurator.validate_case runs.
        ("bucket_type", "bogus", "bucket_type must be one of"),
        ("seq_len", 0, "seq_len must be >= 1"),
        ("row_group_size", 0, "row_group_size must be >= 1"),
        ("shuffle_buffer_size", 0, "shuffle_buffer_size must be >= 1"),
        ("max_buffer_input_shards", -1, "max_buffer_input_shards must be >= 0"),
        ("seq_len", True, "seq_len must be an int"),
        ("row_group_size", True, "row_group_size must be an int"),
        ("shuffle_buffer_size", True, "shuffle_buffer_size must be an int"),
        ("max_buffer_input_shards", False, "max_buffer_input_shards must be an int"),
    ],
)
def test_validate_case_rejects_invalid_values(field, value, match):
    configurator = HuggingFaceReadConfigurator(CONFIG)
    case = next(c for c in configurator.generate_cases() if c.sweep_axis == "baseline")
    setattr(case, field, value)
    with pytest.raises(ValueError, match=match):
        configurator.validate_case(case)


def test_bucket_type_uniform_from_run_env(monkeypatch):
    monkeypatch.delenv("GCSFS_SUBSYSTEM_BUCKET_TYPE", raising=False)
    assert {c.bucket_type for c in _cases()} == {"regional"}
    monkeypatch.setenv("GCSFS_SUBSYSTEM_BUCKET_TYPE", "hns")
    assert {c.bucket_type for c in _cases()} == {"hns"}


def test_non_split_axes_inherit_default_shuffle_grouping():
    cases = _cases()
    non_split_axes = {"workers", "format", "climbmix", "scale", "prefetch"}
    selected = [c for c in cases if c.sweep_axis in non_split_axes]

    assert selected
    assert all(c.max_buffer_input_shards == 10 for c in selected)
    assert not [c for c in cases if c.sweep_axis.endswith("_split_fallback")]


def test_scale_axis_present():
    """Verify scale axis sweeps shard count holding total rows fixed."""
    cases = _cases()
    scale = [c for c in cases if c.sweep_axis == "scale"]
    assert {c.file_count for c in scale} == {2048}
    base = next(c for c in cases if c.sweep_axis == "baseline")
    base_rows = base.file_count * base.rows_per_file
    for c in scale:
        assert c.file_count * c.rows_per_file == base_rows
        assert f"-fc{c.file_count}x{c.rows_per_file}-" in c.name
