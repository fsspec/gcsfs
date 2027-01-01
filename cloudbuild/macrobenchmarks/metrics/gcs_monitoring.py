"""Shared low-level Cloud Monitoring helpers for GCS bucket DELTA series.

Symlinked from ``gcsfs/tests/perf/_common/gcs_monitoring.py`` for subsystem
benchmarks; update that symlink if this module is moved or renamed.
"""

from __future__ import annotations

SENT_BYTES_METRIC = "storage.googleapis.com/network/sent_bytes_count"
REQUEST_COUNT_METRIC = "storage.googleapis.com/api/request_count"
READ_METHODS = ("ReadObject", "BidiReadObject")


def point_value(point) -> float:
    """Read numeric value from a Cloud Monitoring point."""
    v = point.value
    if getattr(v, "double_value", 0.0):
        return float(v.double_value)
    return float(getattr(v, "int64_value", 0))


def _quote_filter_value(value: str) -> str:
    """Escape backslashes and double quotes for Cloud Monitoring string literals."""
    return value.replace("\\", "\\\\").replace('"', '\\"')


def bucket_filter(metric_type: str, bucket: str, methods=READ_METHODS) -> str:
    """Build a Cloud Monitoring filter for one GCS bucket metric."""
    filter_ = (
        f'metric.type = "{_quote_filter_value(metric_type)}" '
        'AND resource.type = "gcs_bucket" '
        f'AND resource.labels.bucket_name = "{_quote_filter_value(bucket)}"'
    )
    if methods:
        method_clause = " OR ".join(
            f'metric.labels.method = "{_quote_filter_value(m)}"' for m in methods
        )
        filter_ += f" AND ({method_clause})"
    return filter_


def padded_delta_interval(
    start_epoch: int, end_epoch: int, period: int = 60, *, end_pad: int | None = None
) -> tuple[int, int]:
    """Align a bucket DELTA query window, padding end for trailing GCS flushes.

    GCS 60s DELTA counters and BidiReadObject stream-close counts flush 1-2
    minutes after window end, and end timestamps are truncated to whole seconds
    so an exact minute boundary still had reads in the minute after it. Rounding
    strictly up after adding ``end_pad`` (default ``2 * period``) captures
    trailing flushes.
    """
    if end_pad is None:
        end_pad = 2 * period
    start = (int(start_epoch) // period) * period
    end = ((int(end_epoch) + end_pad) // period + 1) * period
    return start, end


def delta_request(
    project: str, filter_: str, start_epoch: int, end_epoch: int, period: int = 60
) -> dict:
    """Build a ``list_time_series`` request with ``ALIGN_DELTA``."""
    return {
        "name": f"projects/{project}",
        "filter": filter_,
        "interval": {
            "start_time": {"seconds": int(start_epoch)},
            "end_time": {"seconds": int(end_epoch)},
        },
        "aggregation": {
            "alignment_period": {"seconds": period},
            "per_series_aligner": "ALIGN_DELTA",
        },
    }


def minute_series(client, request: dict) -> dict[int, float]:
    """Sum ``list_time_series`` points by end-time epoch second."""
    minutes: dict[int, float] = {}
    for ts in client.list_time_series(request):
        for point in ts.points:
            minute = int(point.interval.end_time.timestamp())
            minutes[minute] = minutes.get(minute, 0.0) + point_value(point)
    return minutes


def minutes_consistent(egress_minutes: dict, req_minutes: dict, period: int = 60):
    """False if per-minute points show that a Cloud Monitoring DELTA point dropped.

    Cloud Monitoring omits a dropped point entirely, while a quiet minute
    reports an explicit 0 in at least one of the two metrics. A total is
    truncated when a minute with reads in one metric has no point in the other,
    or when an active minute is followed by a minute absent from both metrics
    before later points.
    """
    for minutes, other in (
        (egress_minutes, req_minutes),
        (req_minutes, egress_minutes),
    ):
        if any(value > 0 and minute not in other for minute, value in minutes.items()):
            return False
    present = set(egress_minutes) | set(req_minutes)
    last_minute = max(present, default=None)
    active = {m for m, v in egress_minutes.items() if v > 0}
    active |= {m for m, v in req_minutes.items() if v > 0}
    return not (
        last_minute is not None
        and any(m < last_minute and (m + period) not in present for m in active)
    )
