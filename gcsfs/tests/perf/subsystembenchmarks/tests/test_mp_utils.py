"""Tests for gcsfs.tests.perf.subsystembenchmarks._common.mp_utils."""

from __future__ import annotations

import contextlib
import types
from unittest.mock import MagicMock

import pytest

from gcsfs.tests.perf.subsystembenchmarks._common import mp_utils
from gcsfs.tests.perf.subsystembenchmarks._common.mp_utils import (
    shutdown_spawned,
    terminate_context,
)


def test_terminate_context_delegates_with_grace(monkeypatch):
    seen = []
    monkeypatch.setattr(
        mp_utils,
        "terminate_processes",
        lambda procs, grace_s: seen.append((procs, grace_s)),
    )
    terminate_context(None)
    terminate_context(types.SimpleNamespace())
    proc = object()
    terminate_context(types.SimpleNamespace(processes=[proc]), grace_s=2.5)
    assert seen == [((), 10.0), ((), 10.0), ([proc], 2.5)]


def test_shutdown_spawned_defers_signals_and_always_shuts_down_manager(monkeypatch):
    events = []

    @contextlib.contextmanager
    def _spy_defer(**kwargs):
        events.append(("enter", kwargs))
        try:
            yield
        finally:
            events.append(("exit",))

    monkeypatch.setattr(mp_utils, "defer_interrupt_signals", _spy_defer)
    monkeypatch.setattr(
        mp_utils,
        "terminate_processes",
        lambda procs, grace_s=10.0: events.append(("term", list(procs))),
    )

    mgr = MagicMock()
    mgr.shutdown.side_effect = lambda: events.append(("shutdown",))
    proc = object()
    shutdown_spawned(types.SimpleNamespace(processes=[proc]), mgr)
    assert events == [
        ("enter", {"as_keyboard_interrupt": False}),
        ("term", [proc]),
        ("shutdown",),
        ("exit",),
    ]

    events.clear()
    shutdown_spawned(None, mgr)
    assert events == [
        ("enter", {"as_keyboard_interrupt": False}),
        ("shutdown",),
        ("exit",),
    ]

    events.clear()

    def _boom(_ctx):
        events.append(("terminate_boom",))
        raise RuntimeError("terminate failed")

    monkeypatch.setattr(mp_utils, "terminate_context", _boom)
    with pytest.raises(RuntimeError, match="terminate failed"):
        shutdown_spawned(types.SimpleNamespace(), mgr)
    assert events == [
        ("enter", {"as_keyboard_interrupt": False}),
        ("terminate_boom",),
        ("shutdown",),
        ("exit",),
    ]
