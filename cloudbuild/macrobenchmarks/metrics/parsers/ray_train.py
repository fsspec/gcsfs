"""Strict regex parser for Ray macrobenchmark metric log records."""

from __future__ import annotations

import functools
import re
from dataclasses import dataclass, field
from typing import Iterable, List

from metrics import raw_store, schema, sizes
from metrics.parsers import common, hf
from metrics.parsers.common import (
    LogEntry,
    MetricEventError,
    require_finite_nonnegative,
    run_parser_cli,
)
from metrics.parsers.hf import (
    CHECKPOINT_DELETE_PATTERN,
    CHECKPOINT_END_PATTERN,
    CHECKPOINT_RESTORE_END_PATTERN,
    CHECKPOINT_RESTORE_START_PATTERN,
    CHECKPOINT_SIZE_PATTERN,
    CHECKPOINT_START_PATTERN,
    DATASET_BUILD_PATTERN,
    STEP_METRICS_PATTERN,
)

RAY_DATA_ITERATION_PATTERN = (
    r"Ray Data Iteration : Rank : ([0-9]+) : Split : ([0-9]+) : "
    r"Blocked : ([0-9.]+) seconds : Total : ([0-9.]+) seconds : "
    r"First Batch : ([0-9.]+) seconds : Blocked Calls : ([0-9]+)"
)

# Cloud Logging must select candidate records, not pre-validate them. Stable
# literal prefixes let malformed or truncated candidates reach the strict
# parser and fail the scrape instead of disappearing silently.
METRIC_PREFIXES = (
    "Global Rank:",
    "Dataset Build :",
    "Checkpoint Save :",
    "Finished saving checkpoint to ",
    "Checkpoint Size :",
    "Checkpoint Restore Start :",
    "Finished restoring checkpoint :",
    "Finished deleting checkpoint ",
    "Ray Data Iteration :",
)

# Events whose checkpoint_location must sit under the run's checkpoint root.
# Restores are excluded: a warm start reads a seed or external checkpoint that
# was deliberately written outside the run's own root.
_ROOTED_EVENTS = frozenset(
    {"checkpoint_committed", "checkpoint_size", "checkpoint_deleted"}
)


@dataclass
class ParsedRawMetrics(hf.ParsedRawMetrics):
    ray_data_iteration_metrics: List[schema.RayDataIterationMetrics] = field(
        default_factory=list
    )


def _require_nonempty_path(raw: str, field_name: str) -> str:
    value = raw.strip()
    if not value:
        raise MetricEventError(f"Ray metric field {field_name} must be nonempty")
    return value


def _location_root(uri: str) -> str:
    """The scheme-less prefix that checkpoint locations are expected under.

    Ray keeps the URI scheme in the filesystem object and carries bare
    ``bucket/path`` strings, while the pipeline supplies a ``gs://`` URI.
    """
    return sizes.strip_gs_scheme(uri).rstrip("/")


def _require_location_under(location: str, root: str, event: str) -> None:
    # Normalized on both sides: Ray carries scheme-less paths, but a location is
    # allowed to spell out the scheme the pipeline's root argument uses.
    normalized = _location_root(location)
    if normalized != root and not normalized.startswith(f"{root}/"):
        raise MetricEventError(
            f"{event} checkpoint_location {location!r} is not under the run's "
            f"checkpoint root {root!r}"
        )


def _base_payload(event, event_id, **fields):
    return {
        "event": event,
        "event_id": event_id,
        **fields,
    }


def _record_checkpoint_half(store, key, value, half):
    existing = store.get(key)
    if existing is None:
        store[key] = value
    elif existing != value:
        raise MetricEventError(f"conflicting checkpoint save {half} {key!r}")


def _event_payloads(entries: Iterable[LogEntry]):
    checkpoint_starts = {}
    checkpoint_completions = {}
    for entry in entries:
        if not isinstance(entry.message, str):
            raise MetricEventError(f"unrecognized Ray metric record: {entry.message!r}")
        message = entry.message.rstrip("\r\n")
        # Cloud Logging's textPayload:"..." filter is case-insensitive, so skip
        # entries lacking an exact-case metric prefix while still rejecting
        # malformed prefixed records below.
        if not any(prefix in message for prefix in METRIC_PREFIXES):
            continue
        match = re.fullmatch(STEP_METRICS_PATTERN, message)
        if match:
            step = int(match.group(1))
            yield entry, _base_payload(
                "step",
                f"step:{step}",
                step=step,
                duration_s=require_finite_nonnegative(match.group(2), "duration_s"),
                samples_per_second=require_finite_nonnegative(
                    match.group(3), "samples_per_second"
                ),
            )
            continue

        match = re.fullmatch(DATASET_BUILD_PATTERN, message)
        if match:
            rank = int(match.group(1))
            yield entry, _base_payload(
                "dataset_build",
                f"dataset-build:{rank}",
                global_rank=rank,
                duration_s=require_finite_nonnegative(match.group(2), "duration_s"),
                dataset_path=_require_nonempty_path(match.group(3), "dataset_path"),
            )
            continue

        match = re.fullmatch(CHECKPOINT_START_PATTERN, message)
        if match:
            rank = int(match.group(1))
            step = int(match.group(2))
            _record_checkpoint_half(
                checkpoint_starts,
                (step, rank),
                {
                    "start_time": require_finite_nonnegative(
                        match.group(3), "start_time"
                    ),
                    "path": _require_nonempty_path(
                        match.group(4), "checkpoint_location"
                    ),
                },
                "start",
            )
            continue

        match = re.fullmatch(CHECKPOINT_END_PATTERN, message)
        if match:
            location = _require_nonempty_path(match.group(1), "checkpoint_location")
            duration = require_finite_nonnegative(match.group(2), "duration_s")
            step = int(match.group(3))
            rank = int(match.group(4))
            _record_checkpoint_half(
                checkpoint_completions,
                (step, rank),
                {"path": location, "duration_s": duration},
                "completion",
            )
            continue

        match = re.fullmatch(CHECKPOINT_SIZE_PATTERN, message)
        if match:
            rank = int(match.group(1))
            if rank != 0:
                raise MetricEventError("checkpoint size must be emitted by rank 0")
            step = int(match.group(2))
            yield entry, _base_payload(
                "checkpoint_size",
                f"size:{step}",
                checkpoint_step=step,
                size_bytes=int(match.group(3)),
                checkpoint_location=_require_nonempty_path(
                    match.group(4), "checkpoint_location"
                ),
            )
            continue

        match = re.fullmatch(CHECKPOINT_RESTORE_START_PATTERN, message)
        if match:
            rank = int(match.group(1))
            location = _require_nonempty_path(match.group(3), "checkpoint_location")
            restore_id = f"restore:{rank}:{location}"
            yield entry, _base_payload(
                "checkpoint_restore_started",
                f"{restore_id}:started",
                restore_id=restore_id,
                global_rank=rank,
                checkpoint_location=location,
                time_s=require_finite_nonnegative(match.group(2), "time_s"),
            )
            continue

        match = re.fullmatch(CHECKPOINT_RESTORE_END_PATTERN, message)
        if match:
            rank = int(match.group(1))
            require_finite_nonnegative(match.group(2), "duration_s")
            location = _require_nonempty_path(match.group(4), "checkpoint_location")
            restore_id = f"restore:{rank}:{location}"
            yield entry, _base_payload(
                "checkpoint_restore_completed",
                f"{restore_id}:completed",
                restore_id=restore_id,
                global_rank=rank,
                checkpoint_location=location,
                time_s=require_finite_nonnegative(match.group(3), "time_s"),
            )
            continue

        match = re.fullmatch(CHECKPOINT_DELETE_PATTERN, message)
        if match:
            rank = int(match.group(4))
            if rank != 0:
                raise MetricEventError("checkpoint delete must be emitted by rank 0")
            step = int(match.group(3))
            yield entry, _base_payload(
                "checkpoint_deleted",
                f"delete:{step}",
                checkpoint_step=step,
                checkpoint_location=_require_nonempty_path(
                    match.group(1), "checkpoint_location"
                ),
                duration_s=require_finite_nonnegative(match.group(2), "duration_s"),
            )
            continue

        match = re.fullmatch(RAY_DATA_ITERATION_PATTERN, message)
        if match:
            rank = int(match.group(1))
            yield entry, _base_payload(
                "ray_data_iteration",
                f"ray-data:{rank}",
                global_rank=rank,
                split_index=int(match.group(2)),
                total_blocked_s=require_finite_nonnegative(
                    match.group(3), "total_blocked_s"
                ),
                total_s=require_finite_nonnegative(match.group(4), "total_s"),
                time_to_first_batch_s=require_finite_nonnegative(
                    match.group(5), "time_to_first_batch_s"
                ),
                blocked_calls=int(match.group(6)),
            )
            continue

        raise MetricEventError(f"unrecognized Ray metric record: {message}")

    missing_completions = checkpoint_starts.keys() - checkpoint_completions.keys()
    if missing_completions:
        key = sorted(missing_completions)[0]
        raise MetricEventError(f"unmatched checkpoint save start {key!r}")
    missing_starts = checkpoint_completions.keys() - checkpoint_starts.keys()
    if missing_starts:
        key = sorted(missing_starts)[0]
        raise MetricEventError(f"unmatched checkpoint save completion {key!r}")

    for (step, rank), start in sorted(checkpoint_starts.items()):
        completion = checkpoint_completions[(step, rank)]
        if start["path"] != completion["path"]:
            raise MetricEventError(
                f"checkpoint save {(step, rank)!r} has mismatched path"
            )
        duration = completion["duration_s"]
        yield LogEntry(
            timestamp=start["start_time"] + duration,
            message="",
        ), _base_payload(
            "checkpoint_committed",
            f"commit:{step}:{rank}",
            global_rank=rank,
            checkpoint_step=step,
            checkpoint_location=completion["path"],
            duration_s=duration,
        )


def _unique_events(entries: Iterable[LogEntry]):
    seen = {}
    events = []
    for entry, payload in _event_payloads(entries):
        event_id = payload["event_id"]
        if event_id in seen:
            if seen[event_id] != payload:
                raise MetricEventError(f"conflicting duplicate event_id {event_id!r}")
            continue
        seen[event_id] = payload
        events.append((entry, payload))
    return events


def parse_entries(
    entries: Iterable[LogEntry], *, run_id: str, checkpoint_location: str
) -> ParsedRawMetrics:
    """Decode complete, valid Ray benchmark observations into raw records."""
    if not isinstance(checkpoint_location, str) or not checkpoint_location:
        raise MetricEventError("checkpoint_location must be a nonempty string")
    checkpoint_root = _location_root(checkpoint_location)

    out = ParsedRawMetrics()
    restore_starts = {}
    restore_completions = {}

    for entry, payload in _unique_events(entries):
        event = payload["event"]
        if event in _ROOTED_EVENTS:
            _require_location_under(
                payload["checkpoint_location"], checkpoint_root, event
            )
        if event == "step":
            out.step_metrics.append(
                schema.StepMetrics(
                    step=payload["step"],
                    step_duration=payload["duration_s"],
                    step_end_time=float(entry.timestamp),
                    samples_per_second=payload["samples_per_second"],
                )
            )
        elif event == "dataset_build":
            out.dataset_build_metrics.append(
                schema.DatasetBuildMetrics(
                    global_rank=payload["global_rank"],
                    duration=payload["duration_s"],
                    dataset_path=payload["dataset_path"],
                )
            )
        elif event == "checkpoint_committed":
            rank = payload["global_rank"]
            duration = payload["duration_s"]
            out.write_metrics[rank].append(
                schema.WriteDurationMetrics(
                    global_rank=rank,
                    checkpoint_step=payload["checkpoint_step"],
                    checkpoint_location=payload["checkpoint_location"],
                    start_time=entry.timestamp - duration,
                    end_time=entry.timestamp,
                )
            )
        elif event == "checkpoint_size":
            out.checkpoint_sizes.append(
                schema.CheckpointSizeMetrics(
                    global_rank=0,
                    checkpoint_step=payload["checkpoint_step"],
                    checkpoint_location=payload["checkpoint_location"],
                    size_bytes=payload["size_bytes"],
                )
            )
        elif event == "checkpoint_restore_started":
            restore_starts[payload["restore_id"]] = payload
        elif event == "checkpoint_restore_completed":
            restore_completions[payload["restore_id"]] = payload
        elif event == "checkpoint_deleted":
            end_time = entry.timestamp
            duration = payload["duration_s"]
            out.delete_metrics[0].append(
                schema.DeleteDurationMetrics(
                    global_rank=0,
                    checkpoint_step=payload["checkpoint_step"],
                    checkpoint_location=payload["checkpoint_location"],
                    start_time=end_time - duration,
                    end_time=end_time,
                )
            )
        elif event == "ray_data_iteration":
            out.ray_data_iteration_metrics.append(
                schema.RayDataIterationMetrics(
                    run_id=run_id,
                    global_rank=payload["global_rank"],
                    split_index=payload["split_index"],
                    total_blocked_s=payload["total_blocked_s"],
                    total_s=payload["total_s"],
                    time_to_first_batch_s=payload["time_to_first_batch_s"],
                    blocked_calls=payload["blocked_calls"],
                )
            )

    missing_completions = restore_starts.keys() - restore_completions.keys()
    if missing_completions:
        raise MetricEventError(
            f"unmatched restore start {sorted(missing_completions)[0]!r}"
        )
    missing_starts = restore_completions.keys() - restore_starts.keys()
    if missing_starts:
        raise MetricEventError(
            f"unmatched restore completion {sorted(missing_starts)[0]!r}"
        )

    for restore_id, start in restore_starts.items():
        completion = restore_completions[restore_id]
        if completion["time_s"] < start["time_s"]:
            raise MetricEventError(
                f"restore {restore_id!r} completed before it started"
            )
        rank = start["global_rank"]
        out.restore_metrics[rank].append(
            schema.RestoreDurationMetrics(
                global_rank=rank,
                checkpoint_step=None,
                checkpoint_location=start["checkpoint_location"],
                start_time=start["time_s"],
                end_time=completion["time_s"],
            )
        )

    return out


build_filter = functools.partial(
    common.build_filter,
    pod_suffix="-workload-0-",
    payload_clause=" OR ".join(f'textPayload:"{prefix}"' for prefix in METRIC_PREFIXES),
)


def main(argv=None) -> None:
    run_parser_cli(
        description="Scrape Ray benchmark metrics from Cloud Logging into raw CSVs.",
        build_filter_fn=build_filter,
        parse_fn=lambda entries, args: parse_entries(
            entries, run_id=args.run_id, checkpoint_location=args.checkpoint_location
        ),
        write_fn=raw_store.write_raw_metrics,
        argv=argv,
    )


if __name__ == "__main__":
    main()
