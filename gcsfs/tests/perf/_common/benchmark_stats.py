"""Shared round-stat publishing and pytest-benchmark JSON finalization helpers."""

from __future__ import annotations

import statistics

_TRANSIENT_KEYS = (
    "runs",
    "min_run",
    "max_run",
    "mean_run",
    "median_run",
    "stddev_run",
)


def publish_round_stats(benchmark, values, *, rounds_key: str | None = None) -> None:
    """Store summary statistics for per-round ``values`` in ``benchmark.extra_info``."""
    if not values:
        return
    benchmark.extra_info.update(
        {
            "runs": values,
            "min_run": min(values),
            "max_run": max(values),
            "mean_run": statistics.mean(values),
            "median_run": statistics.median(values),
            "stddev_run": statistics.stdev(values) if len(values) > 1 else 0.0,
        }
    )
    if rounds_key is not None:
        benchmark.extra_info[rounds_key] = len(values)


def finalize_benchmark_json(benchmarks, *, rounds_key: str) -> None:
    """Move transient round stats onto ``bench.stats``."""
    for bench in benchmarks:
        if "runs" in bench.get("extra_info", {}):
            bench.stats.data = bench.extra_info["runs"]
            bench.stats.min = bench.extra_info["min_run"]
            bench.stats.max = bench.extra_info["max_run"]
            bench.stats.mean = bench.extra_info["mean_run"]
            bench.stats.median = bench.extra_info["median_run"]
            bench.stats.stddev = bench.extra_info["stddev_run"]
            bench.stats.rounds = bench.extra_info[rounds_key]
            for key in _TRANSIENT_KEYS:
                del bench.extra_info[key]
