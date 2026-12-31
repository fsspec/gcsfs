"""Lightweight synchronous fake monotonic clock for RCU and Rapid Cache tests."""

from __future__ import annotations


class FakeClock:
    """Synchronous fake monotonic clock whose ``sleep()`` records and advances ``now``.

    Distinct from the async ``FakeClock`` in ``gcsfs/tests/conftest.py``.
    """

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds
