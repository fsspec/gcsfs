import statistics
from types import SimpleNamespace

import pytest

from gcsfs.tests.perf._common import benchmark_stats


class _Bench(SimpleNamespace):
    def get(self, key, default=None):
        return getattr(self, key, default)


def test_publish_round_stats_empty_and_single_and_multi():
    empty = _Bench(extra_info={"keep": 1})
    benchmark_stats.publish_round_stats(empty, [], rounds_key="rounds")
    assert empty.extra_info == {"keep": 1}

    single = _Bench(extra_info={})
    benchmark_stats.publish_round_stats(single, [2.5])
    assert single.extra_info == {
        "runs": [2.5],
        "min_run": 2.5,
        "max_run": 2.5,
        "mean_run": 2.5,
        "median_run": 2.5,
        "stddev_run": 0.0,
    }

    multi = _Bench(extra_info={})
    values = [1.0, 2.0, 6.0]
    benchmark_stats.publish_round_stats(
        multi, values, rounds_key="measurement_round_count"
    )
    assert multi.extra_info == {
        "runs": values,
        "min_run": 1.0,
        "max_run": 6.0,
        "mean_run": 3.0,
        "median_run": 2.0,
        "stddev_run": statistics.stdev(values),
        "measurement_round_count": 3,
    }


def test_finalize_benchmark_json_moves_stats_and_requires_rounds_key():
    explicit = _Bench(extra_info={"rounds": 5, "keep": "yes"}, stats=SimpleNamespace())
    benchmark_stats.publish_round_stats(explicit, [1.0, 3.0])

    untouched = _Bench(extra_info={"rounds": 3}, stats=SimpleNamespace(data=[1.0]))

    benchmarks = [explicit, untouched]
    benchmark_stats.finalize_benchmark_json(benchmarks, rounds_key="rounds")

    assert explicit.stats.rounds == 5
    assert explicit.stats.data == [1.0, 3.0]
    assert explicit.stats.min == 1.0
    assert explicit.stats.max == 3.0
    assert explicit.stats.mean == 2.0
    assert explicit.stats.median == 2.0
    assert explicit.stats.stddev == statistics.stdev([1.0, 3.0])
    assert explicit.extra_info == {"rounds": 5, "keep": "yes"}

    assert benchmarks == [explicit, untouched]
    assert untouched.stats.data == [1.0]

    missing_rounds = _Bench(extra_info={}, stats=SimpleNamespace())
    benchmark_stats.publish_round_stats(missing_rounds, [4.0, 6.0])
    with pytest.raises(KeyError, match="rounds"):
        benchmark_stats.finalize_benchmark_json([missing_rounds], rounds_key="rounds")
