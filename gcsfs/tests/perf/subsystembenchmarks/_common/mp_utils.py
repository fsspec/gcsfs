"""Multiprocessing spawn-context teardown helpers for subsystem benchmarks."""

from __future__ import annotations

from gcsfs.tests.perf._common.subprocess_utils import (
    defer_interrupt_signals,
    terminate_processes,
)


def terminate_context(context, grace_s: float = 10.0) -> None:
    """Terminates live worker processes on ``context``, escalating to SIGKILL."""
    terminate_processes(getattr(context, "processes", None) or (), grace_s=grace_s)


def shutdown_spawned(context, manager) -> None:
    """Terminate live ranks (if any) and shut down ``manager`` with interrupts deferred."""
    with defer_interrupt_signals(as_keyboard_interrupt=False):
        try:
            if context is not None:
                terminate_context(context)
        finally:
            manager.shutdown()
