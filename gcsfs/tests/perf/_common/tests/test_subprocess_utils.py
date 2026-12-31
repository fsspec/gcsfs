"""Tests for gcsfs.tests.perf._common.subprocess_utils."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import threading
import time
from unittest.mock import MagicMock

import pytest

from gcsfs.tests.perf._common import subprocess_utils
from gcsfs.tests.perf._common.subprocess_utils import (
    defer_interrupt_signals,
    run_interruptible_subprocess,
    terminate_processes,
)


def _noop_kill_tree(_pid: int) -> None:
    pass


def _restore_handlers(prev_int, prev_term) -> None:
    signal.signal(signal.SIGTERM, prev_term)
    signal.signal(signal.SIGINT, prev_int)


@pytest.mark.parametrize("as_ki", [True, False])
def test_defer_interrupt_signals_defers_and_replays(as_ki):
    prev_int = signal.getsignal(signal.SIGINT)
    prev_term = signal.getsignal(signal.SIGTERM)
    seen: list[int] = []
    signal.signal(signal.SIGTERM, lambda signum, _frame: seen.append(signum))
    try:
        if as_ki:
            with pytest.raises(KeyboardInterrupt):
                with defer_interrupt_signals():
                    signal.raise_signal(signal.SIGTERM)
                    assert seen == []
            assert seen == []
        else:
            with defer_interrupt_signals(as_keyboard_interrupt=False):
                signal.raise_signal(signal.SIGTERM)
                assert seen == []
            assert seen == [signal.SIGTERM]
        assert signal.SIGTERM not in signal.pthread_sigmask(signal.SIG_BLOCK, set())
    finally:
        _restore_handlers(prev_int, prev_term)


def test_defer_interrupt_signals_preserves_sig_ign_and_applies_restore():
    prev_int = signal.getsignal(signal.SIGINT)
    prev_term = signal.getsignal(signal.SIGTERM)
    sentinel = lambda _sig, _frame: None  # noqa: E731
    try:
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        with defer_interrupt_signals():
            assert signal.getsignal(signal.SIGINT) == signal.SIG_IGN
            assert signal.getsignal(signal.SIGTERM) == signal.SIG_IGN
        assert signal.getsignal(signal.SIGINT) == signal.SIG_IGN
        assert signal.getsignal(signal.SIGTERM) == signal.SIG_IGN

        signal.signal(signal.SIGTERM, lambda _sig, _frame: None)
        with defer_interrupt_signals(restore={signal.SIGTERM: sentinel}):
            pass
        assert signal.getsignal(signal.SIGTERM) is sentinel
    finally:
        _restore_handlers(prev_int, prev_term)


def test_defer_interrupt_signals_nested_requeues_blocked_signal(monkeypatch):
    """Nested defer re-queues a daemon-delivered signal instead of raising early."""
    prev_int = signal.getsignal(signal.SIGINT)
    prev_term = signal.getsignal(signal.SIGTERM)
    orig_signal = signal.signal
    ready = threading.Event()
    stop = threading.Event()
    seen_inner = threading.Event()
    capturing_inner = [False]

    def _spy_signal(sig, handler):
        if sig == signal.SIGTERM and capturing_inner[0] and callable(handler):

            def _wrapped(signum, frame):
                handler(signum, frame)
                seen_inner.set()

            return orig_signal(sig, _wrapped)
        return orig_signal(sig, handler)

    def _daemon():
        ready.set()
        stop.wait(timeout=10.0)

    # Start daemon before blocking SIGTERM so it keeps SIGTERM unblocked.
    daemon = threading.Thread(target=_daemon, daemon=True)
    daemon.start()
    assert ready.wait(timeout=5.0)
    assert daemon.ident is not None

    monkeypatch.setattr(signal, "signal", _spy_signal)
    outer_continued = False
    pending_after_inner = False
    try:
        orig_signal(signal.SIGTERM, lambda _sig, _frame: None)
        with pytest.raises(KeyboardInterrupt):
            with defer_interrupt_signals():
                capturing_inner[0] = True
                with defer_interrupt_signals():
                    capturing_inner[0] = False
                    signal.pthread_kill(daemon.ident, signal.SIGTERM)
                    deadline = time.monotonic() + 5.0
                    while not seen_inner.is_set():
                        assert time.monotonic() < deadline, "inner did not see SIGTERM"
                        time.sleep(0.01)
                outer_continued = True
                pending_after_inner = signal.SIGTERM in signal.sigpending()
        assert outer_continued is True
        assert pending_after_inner is True
        assert signal.SIGTERM not in signal.pthread_sigmask(signal.SIG_BLOCK, set())
        assert signal.SIGTERM not in signal.sigpending()
    finally:
        stop.set()
        daemon.join(timeout=5.0)
        orig_signal(signal.SIGTERM, prev_term)
        orig_signal(signal.SIGINT, prev_int)


def test_defer_interrupt_signals_on_worker_thread_skips_signal_install(monkeypatch):
    calls = []
    monkeypatch.setattr(signal, "signal", lambda *a, **kw: calls.append((a, kw)))
    errors: list[BaseException] = []

    def _worker():
        try:
            with defer_interrupt_signals():
                masked = signal.pthread_sigmask(signal.SIG_BLOCK, set())
                assert {signal.SIGINT, signal.SIGTERM}.issubset(masked)
        except BaseException as exc:
            errors.append(exc)

    t = threading.Thread(target=_worker)
    t.start()
    t.join(timeout=10.0)
    assert not t.is_alive()
    assert errors == []
    assert calls == []


def test_terminate_processes_escalates_and_skips_inactive():
    terminate_processes(())

    stubborn = MagicMock()
    stubborn.is_alive.return_value = True
    clean = MagicMock()
    clean.is_alive.side_effect = [True, False]
    exited = MagicMock()
    exited.is_alive.return_value = False
    closed = MagicMock()
    closed.is_alive.side_effect = ValueError("closed")

    terminate_processes([stubborn, clean, exited, closed], grace_s=0.1)

    stubborn.terminate.assert_called_once_with()
    stubborn.kill.assert_called_once_with()
    clean.terminate.assert_called_once_with()
    clean.kill.assert_not_called()
    exited.terminate.assert_not_called()
    closed.terminate.assert_not_called()


def test_run_interruptible_subprocess_preserves_sig_ign_on_sigterm(monkeypatch):
    prev_term = signal.getsignal(signal.SIGTERM)
    seen_during: list[object] = []
    killpg_calls: list[tuple[int, int]] = []
    monkeypatch.setattr(
        subprocess_utils.os, "killpg", lambda pid, sig: killpg_calls.append((pid, sig))
    )

    class _FakeProc:
        pid = 12345

        def __init__(self, *, interrupt: bool = False):
            self._interrupt = interrupt
            self.sent: list[int] = []
            self.killed = False

        def send_signal(self, sig):
            self.sent.append(sig)

        def wait(self, timeout=None):
            seen_during.append(signal.getsignal(signal.SIGTERM))
            if self._interrupt and timeout is None:
                raise KeyboardInterrupt
            if timeout is not None:
                raise subprocess.TimeoutExpired(cmd="x", timeout=timeout)
            return 0

        def kill(self):
            self.killed = True

    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    try:
        monkeypatch.setattr(subprocess, "Popen", lambda *a, **kw: _FakeProc())
        rc = run_interruptible_subprocess(
            ["true"],
            env={},
            grace_seconds=1.0,
            kill_tree=_noop_kill_tree,
        )
        assert rc == 0
        assert seen_during == [signal.SIG_IGN]
        assert signal.getsignal(signal.SIGTERM) == signal.SIG_IGN

        proc = _FakeProc(interrupt=True)
        monkeypatch.setattr(subprocess, "Popen", lambda *a, **kw: proc)
        with pytest.raises(KeyboardInterrupt):
            run_interruptible_subprocess(
                ["true"],
                env={},
                grace_seconds=0.1,
                kill_tree=_noop_kill_tree,
            )
        assert proc.sent == [signal.SIGINT]
        assert killpg_calls == [(12345, signal.SIGKILL)]
        assert proc.killed is True
        assert signal.getsignal(signal.SIGTERM) == signal.SIG_IGN
    finally:
        signal.signal(signal.SIGTERM, prev_term)


@pytest.mark.parametrize("fail_stage", ["kill_tree", "killpg", "kill"])
def test_run_interruptible_subprocess_escalation_always_kills_and_waits(
    monkeypatch, fail_stage
):
    events: list[tuple] = []

    class _FakeProc:
        pid = 424242

        def send_signal(self, sig):
            events.append(("send_signal", sig))

        def wait(self, timeout=None):
            events.append(("wait", timeout))
            if len([e for e in events if e[0] == "wait"]) == 1:
                raise KeyboardInterrupt
            if timeout is not None:
                raise subprocess.TimeoutExpired(cmd="x", timeout=timeout)
            return -9

        def kill(self):
            events.append(("kill",))
            if fail_stage == "kill":
                raise PermissionError("kill denied")

    def fake_kill_tree(pid):
        events.append(("kill_tree", pid))
        if fail_stage == "kill_tree":
            raise RuntimeError("kill_tree boom")

    def fake_killpg(pid, sig):
        events.append(("killpg", pid, sig))
        if fail_stage == "killpg":
            raise PermissionError("killpg denied")

    monkeypatch.setattr(subprocess_utils.os, "killpg", fake_killpg)
    monkeypatch.setattr(subprocess, "Popen", lambda *a, **kw: _FakeProc())
    expected_exc = RuntimeError if fail_stage == "kill_tree" else PermissionError
    with pytest.raises(expected_exc):
        run_interruptible_subprocess(
            ["sleep", "60"],
            env={},
            grace_seconds=0.5,
            kill_tree=fake_kill_tree,
        )
    assert ("kill_tree", 424242) in events
    assert ("killpg", 424242, signal.SIGKILL) in events
    assert ("kill",) in events
    assert events[-1] == ("wait", None)


def test_run_interruptible_subprocess_resets_ignored_sigint_for_child(tmp_path):
    """When the parent ignores SIGINT, the child still receives SIGINT on SIGTERM."""
    ready_file = tmp_path / "child.pid"
    child_outcome = tmp_path / "child.outcome"
    parent_outcome = tmp_path / "parent.outcome"
    child_code = (
        "import os, pathlib, sys, time\n"
        "ready, out = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])\n"
        "tmp = ready.with_suffix('.tmp')\n"
        "tmp.write_text(str(os.getpid()), encoding='utf-8')\n"
        "tmp.replace(ready)\n"
        "try:\n"
        "    time.sleep(60)\n"
        "except KeyboardInterrupt:\n"
        "    out.write_text('KeyboardInterrupt', encoding='utf-8')\n"
        "    raise\n"
    )
    parent_code = (
        "import json, os, pathlib, signal, sys\n"
        f"from {run_interruptible_subprocess.__module__} import "
        "run_interruptible_subprocess\n"
        "signal.signal(signal.SIGTERM, signal.SIG_DFL)\n"
        "signal.signal(signal.SIGINT, signal.SIG_IGN)\n"
        "child_cmd = [sys.executable, '-B', '-c', sys.argv[1], sys.argv[2], sys.argv[3]]\n"
        "outcome = 'ok'\n"
        "try:\n"
        "    run_interruptible_subprocess(\n"
        "        child_cmd,\n"
        "        env=os.environ.copy(),\n"
        "        grace_seconds=30.0,\n"
        "        kill_tree=lambda _pid: None,\n"
        "    )\n"
        "except BaseException as exc:\n"
        "    outcome = type(exc).__name__\n"
        "pathlib.Path(sys.argv[4]).write_text(\n"
        "    json.dumps({\n"
        "        'outcome': outcome,\n"
        "        'sigint_ignored': signal.getsignal(signal.SIGINT) == signal.SIG_IGN,\n"
        "    }),\n"
        "    encoding='utf-8',\n"
        ")\n"
    )
    parent = subprocess.Popen(
        [
            sys.executable,
            "-B",
            "-c",
            parent_code,
            child_code,
            str(ready_file),
            str(child_outcome),
            str(parent_outcome),
        ],
        env=os.environ.copy(),
    )
    child_pid = None
    try:
        deadline = time.monotonic() + 15.0
        while not ready_file.exists():
            assert (
                parent.poll() is None
            ), f"parent exited early with {parent.returncode}"
            assert time.monotonic() < deadline, "child never became ready"
            time.sleep(0.02)
        child_pid = int(ready_file.read_text(encoding="utf-8"))
        parent.send_signal(signal.SIGTERM)
        assert parent.wait(timeout=15.0) == 0
    finally:
        if parent.poll() is None:
            parent.kill()
            parent.wait(timeout=5.0)
        if child_pid is None and ready_file.exists():
            try:
                child_pid = int(ready_file.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                child_pid = None
        if child_pid is not None:
            try:
                os.kill(child_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    assert child_outcome.read_text(encoding="utf-8") == "KeyboardInterrupt"
    assert json.loads(parent_outcome.read_text(encoding="utf-8")) == {
        "outcome": "KeyboardInterrupt",
        "sigint_ignored": True,
    }


def test_run_interruptible_subprocess_on_worker_thread_skips_signal(monkeypatch):
    signal_calls = []
    monkeypatch.setattr(signal, "signal", lambda *a, **kw: signal_calls.append(a))
    results: list[object] = []

    class _FakeProc:
        def wait(self, timeout=None):
            return 7

    monkeypatch.setattr(subprocess, "Popen", lambda *a, **kw: _FakeProc())

    def _worker():
        results.append(
            run_interruptible_subprocess(
                ["true"],
                env={},
                grace_seconds=1.0,
                kill_tree=_noop_kill_tree,
            )
        )

    t = threading.Thread(target=_worker)
    t.start()
    t.join(timeout=10.0)
    assert not t.is_alive()
    assert results == [7]
    assert signal_calls == []
