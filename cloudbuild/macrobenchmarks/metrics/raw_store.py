"""On-disk raw-metric store: the single owner of the CSV directory layout.

The parser (``parsers/hf.py``) emits in-memory metrics and the calculator
(``calculate.py``) consumes flat row dicts; both used to assemble the
directory tree themselves from the path constants in ``schema.py``. That
layout is now a concept with a home: ``write_raw_metrics``
lays the tree down, ``read_raw_metrics`` reads it back, and nothing else needs
to know where a metric's CSV lives. Change the layout here and both sides
follow.
"""

import csv
import inspect
import os
from dataclasses import asdict, dataclass, field
from typing import List

from metrics import schema


@dataclass
class RawMetricTables:
    """Flat row dicts read back from the raw-metric tree, by metric kind."""

    step_rows: List[dict] = field(default_factory=list)
    write_rows: List[dict] = field(default_factory=list)
    restore_rows: List[dict] = field(default_factory=list)
    delete_rows: List[dict] = field(default_factory=list)
    dl_rows: List[dict] = field(default_factory=list)
    size_rows: List[dict] = field(default_factory=list)
    system_rows: List[dict] = field(default_factory=list)
    data_wait_rows: List[dict] = field(default_factory=list)
    dataset_build_rows: List[dict] = field(default_factory=list)
    ray_data_iteration_rows: List[dict] = field(default_factory=list)
    artifact_op_rows: List[dict] = field(default_factory=list)
    artifact_probe_rows: List[dict] = field(default_factory=list)
    artifact_workload_rows: List[dict] = field(default_factory=list)


@dataclass(frozen=True)
class _TableSpec:
    field_name: str
    dataclass_type: type
    path: tuple[str, ...]
    attr: str | None = None
    group: str = "raw"
    per_rank: bool = False
    optional: bool = False


_SYSTEM_TABLE = _TableSpec(
    "system_rows",
    schema.SystemMetric,
    (schema.SYSTEM_METRICS_DIRECTORY, schema.SYSTEM_METRICS_FILE),
    group="system",
)

_TABLES = (
    _TableSpec(
        "step_rows",
        schema.StepMetrics,
        (schema.STEP_METRICS_DIRECTORY, schema.STEP_METRICS_FILE),
        attr="step_metrics",
    ),
    _TableSpec(
        "write_rows",
        schema.WriteDurationMetrics,
        (
            schema.WRITE_DURATION_DIRECTORY,
            schema.PERSISTENT_STORAGE_DIRECTORY,
            schema.PER_ACCELERATOR_DIRECTORY,
        ),
        attr="write_metrics",
        per_rank=True,
    ),
    _TableSpec(
        "restore_rows",
        schema.RestoreDurationMetrics,
        (
            schema.RESTORE_DURATION_DIRECTORY,
            schema.PERSISTENT_STORAGE_DIRECTORY,
            schema.PER_ACCELERATOR_DIRECTORY,
        ),
        attr="restore_metrics",
        per_rank=True,
    ),
    _TableSpec(
        "delete_rows",
        schema.DeleteDurationMetrics,
        (schema.DELETE_DURATION_DIRECTORY,),
        attr="delete_metrics",
        per_rank=True,
    ),
    _TableSpec(
        "dl_rows",
        schema.DataLoadingMetrics,
        (schema.CALCULATED_METRICS_DIRECTORY, schema.DATA_LOADING_METRICS_FILE),
        attr="data_loading_metrics",
    ),
    _TableSpec(
        "size_rows",
        schema.CheckpointSizeMetrics,
        (schema.CHECKPOINT_SIZE_DIRECTORY, schema.CHECKPOINT_SIZE_FILE),
        attr="checkpoint_sizes",
        optional=True,
    ),
    _SYSTEM_TABLE,
    _TableSpec(
        "data_wait_rows",
        schema.DataWaitMetrics,
        (schema.DATA_WAIT_DIRECTORY, schema.DATA_WAIT_METRICS_FILE),
        attr="data_wait_metrics",
        optional=True,
    ),
    _TableSpec(
        "dataset_build_rows",
        schema.DatasetBuildMetrics,
        (schema.DATASET_BUILD_DIRECTORY, schema.DATASET_BUILD_METRICS_FILE),
        attr="dataset_build_metrics",
        optional=True,
    ),
    _TableSpec(
        "ray_data_iteration_rows",
        schema.RayDataIterationMetrics,
        (schema.RAY_DATA_ITERATION_DIRECTORY, schema.RAY_DATA_ITERATION_METRICS_FILE),
        attr="ray_data_iteration_metrics",
        optional=True,
    ),
    _TableSpec(
        "artifact_op_rows",
        schema.ArtifactOpMetrics,
        (schema.ARTIFACT_DIRECTORY, schema.ARTIFACT_OP_METRICS_FILE),
        attr="artifact_op_metrics",
        group="artifact",
        optional=True,
    ),
    _TableSpec(
        "artifact_probe_rows",
        schema.ArtifactProbeMetrics,
        (schema.ARTIFACT_DIRECTORY, schema.ARTIFACT_PROBE_METRICS_FILE),
        attr="artifact_probe_metrics",
        group="artifact",
        optional=True,
    ),
    _TableSpec(
        "artifact_workload_rows",
        schema.ArtifactWorkloadMetrics,
        (schema.ARTIFACT_DIRECTORY, schema.ARTIFACT_WORKLOAD_METRICS_FILE),
        attr="artifact_workload_metrics",
        group="artifact",
        optional=True,
    ),
)


def _write_group(parsed, out_dir: str, group: str) -> None:
    for spec in _TABLES:
        if spec.group != group:
            continue
        value = (
            getattr(parsed, spec.attr, None)
            if spec.optional
            else getattr(parsed, spec.attr)
        )
        if spec.per_rank:
            for rank, rows in value.items():
                _write_csv(
                    os.path.join(out_dir, *spec.path, f"{rank}.csv"),
                    spec.dataclass_type,
                    rows,
                )
        elif value:
            _write_csv(os.path.join(out_dir, *spec.path), spec.dataclass_type, value)


def write_raw_metrics(parsed, out_dir: str) -> None:
    """Write parsed metrics to the on-disk relative layout.

    ``parsed`` is any object exposing the ``ParsedRawMetrics`` attributes
    (``step_metrics``, ``write_metrics`` and so on); it is duck-typed so this
    module carries no dependency on the parser.
    """
    _write_group(parsed, out_dir, "raw")


def write_system_metrics(system_rows, out_dir: str) -> None:
    """Write SystemMetric rows to the system-metrics CSV (owned here like the rest)."""
    if system_rows:
        _write_csv(
            os.path.join(out_dir, *_SYSTEM_TABLE.path),
            _SYSTEM_TABLE.dataclass_type,
            system_rows,
        )


def write_artifact_metrics(parsed, out_dir: str) -> None:
    """Write parsed artifact metrics (``parsers/adk.py``) under ``artifact/``."""
    _write_group(parsed, out_dir, "artifact")


def read_raw_metrics(in_dir: str) -> RawMetricTables:
    """Read the raw-metric tree under ``in_dir`` into flat row dicts."""
    return RawMetricTables(
        **{
            spec.field_name: (_read_all_csvs_in if spec.per_rank else _read_csv)(
                os.path.join(in_dir, *spec.path), spec.dataclass_type
            )
            for spec in _TABLES
        }
    )


def _write_csv(path: str, dataclass_type, rows) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=schema.fieldnames(dataclass_type))
        writer.writeheader()
        for row in rows:
            writer.writerow(asdict(row))


def _coerce_field(raw_value, target_type):
    if raw_value is None or raw_value == "" or raw_value == "N/A":
        return None
    if target_type is int:
        return int(raw_value)
    if target_type is float:
        return float(raw_value)
    return raw_value


def _read_csv(path: str, dataclass_type) -> List[dict]:
    if not os.path.exists(path):
        return []
    field_types = inspect.get_annotations(dataclass_type, eval_str=True)
    out = []
    with open(path, newline="") as fh:
        for raw in csv.DictReader(fh):
            out.append(
                {k: _coerce_field(v, field_types.get(k)) for k, v in raw.items()}
            )
    return out


def _read_all_csvs_in(dir_path: str, dataclass_type) -> List[dict]:
    rows = []
    if os.path.isdir(dir_path):
        for name in sorted(os.listdir(dir_path)):
            if name.endswith(".csv"):
                rows.extend(_read_csv(os.path.join(dir_path, name), dataclass_type))
    return rows
