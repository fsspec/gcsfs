"""Subprocess execution helpers shared across benchmark runners."""

from __future__ import annotations

import contextlib
import signal
import subprocess
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Mapping
from typing import Any

_INTERRUPT_SIGNALS = frozenset({signal.SIGINT, signal.SIGTERM})


@contextlib.contextmanager
def defer_interrupt_signals(
    restore: Mapping[signal.Signals, object] | None = None,
    *,
    as_keyboard_interrupt: bool = True,
) -> Iterator[None]:
    """Defer ``SIGINT`` and ``SIGTERM`` across a teardown block.

    Blocks both signals on the calling thread and, on the main thread, replaces
    non-ignored handlers with a non-raising recorder so signals routed to
    another thread cannot abort teardown. On exit, flushes queued main-thread
    signals into the recorder, restores ``SIGTERM`` before ``SIGINT`` (applying
    non-``None`` entries from ``restore``), restores the caller's signal mask,
    and replays the first deferred signal.
    """
    is_main = threading.current_thread() is threading.main_thread()
    deferred: list[int] = []
    to_restore: dict[signal.Signals, object] = {}
    installed = False
    old_mask = signal.pthread_sigmask(signal.SIG_BLOCK, _INTERRUPT_SIGNALS)
    try:
        if is_main:
            if restore:
                for sig in (signal.SIGINT, signal.SIGTERM):
                    handler = restore.get(sig)
                    if handler is not None:
                        to_restore[sig] = handler

            def _defer(signum: int, _frame: object) -> None:
                deferred.append(signum)

            for sig in (signal.SIGINT, signal.SIGTERM):
                prev = signal.getsignal(sig)
                if prev not in (None, signal.SIG_IGN):
                    signal.signal(sig, _defer)
                    installed = True
                    to_restore.setdefault(sig, prev)
        yield
    finally:
        if is_main:
            if installed:
                # Flush queued main-thread signals while the recorder stays
                # installed so CPython clears their trip flags without raising
                # before the prior handlers are restored.
                signal.pthread_sigmask(signal.SIG_SETMASK, old_mask)
                signal.pthread_sigmask(signal.SIG_BLOCK, _INTERRUPT_SIGNALS)
            try:
                if signal.SIGTERM in to_restore:
                    signal.signal(signal.SIGTERM, to_restore[signal.SIGTERM])
            finally:
                try:
                    if signal.SIGINT in to_restore:
                        signal.signal(signal.SIGINT, to_restore[signal.SIGINT])
                finally:
                    signal.pthread_sigmask(signal.SIG_SETMASK, old_mask)
        else:
            signal.pthread_sigmask(signal.SIG_SETMASK, old_mask)
        if deferred:
            if as_keyboard_interrupt and deferred[0] not in old_mask:
                raise KeyboardInterrupt
            signal.raise_signal(deferred[0])


def terminate_processes(processes: Iterable[Any], grace_s: float = 10.0) -> None:
    """Terminate live worker processes, escalating survivors to ``SIGKILL``.

    Defers ``SIGINT`` and ``SIGTERM`` across the full ``SIGTERM`` -> grace ->
    ``SIGKILL`` -> grace sequence so a second interrupt cannot abort teardown,
    including while daemon threads are active.
    """
    candidates = list(processes)
    if not candidates:
        return
    with defer_interrupt_signals(as_keyboard_interrupt=False):
        procs = []
        for proc in candidates:
            try:
                if not proc.is_alive():
                    continue
                proc.terminate()
            except (OSError, ValueError):
                continue
            procs.append(proc)
        if not procs:
            return

        deadline = time.monotonic() + grace_s
        for proc in procs:
            try:
                proc.join(max(0.0, deadline - time.monotonic()))
            except (OSError, ValueError):
                continue

        survivors = []
        for proc in procs:
            try:
                if not proc.is_alive():
                    continue
                proc.kill()
            except (OSError, ValueError):
                continue
            survivors.append(proc)
        if survivors:
            kill_deadline = time.monotonic() + grace_s
            for proc in survivors:
                try:
                    proc.join(max(0.0, kill_deadline - time.monotonic()))
                except (OSError, ValueError):
                    continue


def run_interruptible_subprocess(
    cmd: list[str],
    *,
    env: dict[str, str],
    grace_seconds: float,
    kill_tree: Callable[[int], None],
) -> int:
    """Run ``cmd`` and forward ``SIGTERM`` interrupts gracefully.

    On the main thread, non-ignored ``SIGTERM`` is temporarily mapped to
    ``KeyboardInterrupt`` and restored in ``finally``. ``cmd`` stays in the
    caller's process group so Ctrl-C reaches it directly without triggering
    ``SIGTTOU`` stops when a child imports libedit ``readline`` on a TTY. When
    the interrupt came from ``SIGTERM``, ``SIGINT`` is forwarded to the child;
    single-PID ``SIGINT`` sent directly to the caller is not forwarded.
    In either case, waits up to ``grace_seconds`` so it can tear down resources
    cleanly. A grace timeout or second ``KeyboardInterrupt`` defers ``SIGINT``
    and ``SIGTERM`` while escalating via ``kill_tree`` and ``proc.kill()``,
    then re-raises ``KeyboardInterrupt``.
    """
    is_main = threading.current_thread() is threading.main_thread()
    prev_sigterm = None
    sigterm_received = False
    proc = None
    try:
        if is_main:
            current_sigterm = signal.getsignal(signal.SIGTERM)
            if current_sigterm not in (None, signal.SIG_IGN):
                prev_sigterm = current_sigterm

                def _handle_sigterm(_signum, _frame):
                    nonlocal sigterm_received
                    sigterm_received = True
                    raise KeyboardInterrupt

                signal.signal(signal.SIGTERM, _handle_sigterm)

        # Keep the child in the caller's process group so Ctrl-C reaches it
        # directly; a background process group causes SIGTTOU when a child
        # imports libedit readline on a controlling TTY. If SIGINT is currently
        # ignored (e.g. a backgrounded shell), install a no-op handler across
        # spawn so exec resets SIGINT to SIG_DFL in the child instead of
        # inheriting SIG_IGN.
        restore_sigint = False
        try:
            if is_main and signal.getsignal(signal.SIGINT) == signal.SIG_IGN:
                signal.signal(signal.SIGINT, lambda _signum, _frame: None)
                restore_sigint = True
            proc = subprocess.Popen(cmd, env=env, text=True)
        finally:
            if restore_sigint:
                signal.signal(signal.SIGINT, signal.SIG_IGN)
        return proc.wait()
    except KeyboardInterrupt:
        if proc is not None:
            try:
                if sigterm_received:
                    with contextlib.suppress(ProcessLookupError):
                        proc.send_signal(signal.SIGINT)
                proc.wait(timeout=grace_seconds)
            except (subprocess.TimeoutExpired, KeyboardInterrupt):
                restore = (
                    {signal.SIGTERM: prev_sigterm}
                    if is_main and prev_sigterm is not None
                    else None
                )
                with defer_interrupt_signals(restore=restore):
                    prev_sigterm = None
                    pid = getattr(proc, "pid", None)
                    try:
                        if (
                            isinstance(pid, int)
                            and not isinstance(pid, bool)
                            and pid > 0
                        ):
                            kill_tree(pid)
                    finally:
                        try:
                            with contextlib.suppress(ProcessLookupError):
                                proc.kill()
                        finally:
                            proc.wait()
        raise
    finally:
        if prev_sigterm is not None:
            signal.signal(signal.SIGTERM, prev_sigterm)
