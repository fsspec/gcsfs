from dataclasses import dataclass, field
from typing import List

from metrics import raw_store, schema


@dataclass
class _FakeParsed:
    step_metrics: List = field(default_factory=list)
    write_metrics: dict = field(default_factory=dict)
    restore_metrics: dict = field(default_factory=dict)
    delete_metrics: dict = field(default_factory=dict)
    data_loading_metrics: List = field(default_factory=list)
    checkpoint_sizes: List = field(default_factory=list)
    ray_data_iteration_metrics: List = field(default_factory=list)


def test_checkpoint_sizes_roundtrip(tmp_path):
    parsed = _FakeParsed(
        checkpoint_sizes=[
            schema.CheckpointSizeMetrics(
                checkpoint_step=25,
                checkpoint_location="gs://b/ckpt/r/llama-00-25.ckpt",
                size_bytes=1000,
                global_rank=0,
            )
        ],
    )
    raw_store.write_raw_metrics(parsed, str(tmp_path))
    tables = raw_store.read_raw_metrics(str(tmp_path))
    assert tables.size_rows == [
        {
            "checkpoint_step": 25,
            "checkpoint_location": "gs://b/ckpt/r/llama-00-25.ckpt",
            "size_bytes": 1000,
            "global_rank": 0,
        }
    ]


def test_ray_data_iteration_roundtrip(tmp_path):
    parsed = _FakeParsed(
        ray_data_iteration_metrics=[
            schema.RayDataIterationMetrics(
                run_id="run-1",
                global_rank=0,
                split_index=0,
                total_blocked_s=10.0,
                total_s=20.0,
                time_to_first_batch_s=3.0,
                blocked_calls=5,
            )
        ]
    )
    raw_store.write_raw_metrics(parsed, str(tmp_path))
    tables = raw_store.read_raw_metrics(str(tmp_path))
    assert tables.ray_data_iteration_rows == [
        {
            "run_id": "run-1",
            "global_rank": 0,
            "split_index": 0,
            "total_blocked_s": 10.0,
            "total_s": 20.0,
            "time_to_first_batch_s": 3.0,
            "blocked_calls": 5,
        }
    ]


def test_delete_metrics_flat_layout_and_schema_typed_csv_parsing(tmp_path):
    import math

    parsed = _FakeParsed(
        delete_metrics={
            0: [
                schema.DeleteDurationMetrics(
                    checkpoint_step=25,
                    checkpoint_location="12345",
                    start_time=10.0,
                    end_time=12.5,
                    global_rank=0,
                )
            ]
        },
        ray_data_iteration_metrics=[
            schema.RayDataIterationMetrics(
                run_id="987654321",
                global_rank=0,
                split_index=0,
                total_blocked_s=float("nan"),
                total_s=float("inf"),
                time_to_first_batch_s=1.0,
                blocked_calls=2,
            )
        ],
    )
    raw_store.write_raw_metrics(parsed, str(tmp_path))
    assert (tmp_path / schema.DELETE_DURATION_DIRECTORY / "0.csv").exists()
    assert not (tmp_path / "perf_optimization").exists()

    tables = raw_store.read_raw_metrics(str(tmp_path))
    assert len(tables.delete_rows) == 1
    assert tables.delete_rows[0]["checkpoint_step"] == 25
    assert isinstance(tables.delete_rows[0]["checkpoint_step"], int)
    assert tables.delete_rows[0]["checkpoint_location"] == "12345"
    assert isinstance(tables.delete_rows[0]["checkpoint_location"], str)

    (ray_row,) = tables.ray_data_iteration_rows
    assert ray_row["run_id"] == "987654321"
    assert isinstance(ray_row["run_id"], str)
    assert math.isnan(ray_row["total_blocked_s"])
    assert math.isinf(ray_row["total_s"])
