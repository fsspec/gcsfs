import itertools
import multiprocessing
import os
import threading
import time
from types import SimpleNamespace
from unittest import mock

import psutil
import pytest

from gcsfs.tests.perf._common import resource_monitor as rm_mod
from gcsfs.tests.perf._common.resource_monitor import ResourceMonitor


def _burn_cpu(stop_event, max_duration: float) -> None:
    deadline = time.perf_counter() + max_duration
    value = 1
    while not stop_event.is_set() and time.perf_counter() < deadline:
        value = (value * 3 + 1) % 1_000_003


def test_resource_monitor_tracks_explicit_pid_tree(monkeypatch):
    seen_pids = []
    sampled = threading.Event()
    real_process = psutil.Process

    class _SpyProcess(real_process):
        def __init__(self, pid=None):
            seen_pids.append(pid)
            super().__init__(pid)

        def memory_info(self):
            info = super().memory_info()
            sampled.set()
            return info

    monkeypatch.setattr(psutil, "Process", _SpyProcess)

    my_pid = os.getpid()
    with ResourceMonitor(interval=0.02, pid=my_pid) as monitor:
        assert sampled.wait(timeout=2.0), "monitor did not collect a sample"
        deadline = time.monotonic() + 2.0
        while monitor.max_mem <= 0 and time.monotonic() < deadline:
            time.sleep(0.005)

    assert seen_pids and seen_pids[0] == my_pid
    assert monitor.max_mem > 0


def test_resource_monitor_observes_child_only_cpu():
    """Monitoring an explicit spawned child measures child CPU, excluding pytest."""
    ctx = multiprocessing.get_context("spawn")
    stop_event = ctx.Event()
    child = ctx.Process(target=_burn_cpu, args=(stop_event, 5.0))
    child.start()
    try:
        with ResourceMonitor(interval=0.05, pid=child.pid) as monitor:
            deadline = time.perf_counter() + 5.0
            while time.perf_counter() < deadline:
                if monitor.max_cpu > 0.0 and any(
                    pid == child.pid for pid, _created in monitor._procs
                ):
                    break
                time.sleep(0.05)
            else:
                raise AssertionError(
                    "Child process CPU was not observed by ResourceMonitor within timeout"
                )
            assert all(pid != os.getpid() for pid, _created in monitor._procs)
        stop_event.set()
        child.join(timeout=5.0)
        assert child.exitcode == 0
        assert monitor.max_cpu > 0.0
    finally:
        stop_event.set()
        if child.is_alive():
            child.kill()
        child.join(timeout=5.0)


def test_resource_monitor_duration_excludes_stop_latency(monkeypatch):
    """duration measures the monitored block and excludes slow stop() teardown."""
    stop_called = threading.Event()
    stop_entered = {}
    real_stop = ResourceMonitor.stop

    def slow_stop(self):
        stop_entered["t"] = time.perf_counter()
        stop_called.set()
        time.sleep(0.25)
        real_stop(self)

    monkeypatch.setattr(ResourceMonitor, "stop", slow_stop)
    t0 = time.perf_counter()
    with ResourceMonitor(interval=1.0) as monitor:
        time.sleep(0.05)
    total_elapsed = time.perf_counter() - t0

    assert stop_called.is_set()
    assert 0.05 <= monitor.duration <= stop_entered["t"] - t0
    assert total_elapsed - monitor.duration >= 0.2


def _make_proc(
    pid, *, create_time=1.0, is_running=True, children=(), rss=0, cpu_percent=0.0
):
    proc = mock.MagicMock()
    proc.pid = pid
    proc.create_time.return_value = create_time
    if isinstance(is_running, list):
        proc.is_running.side_effect = is_running
    else:
        proc.is_running.return_value = is_running
    if callable(children) or isinstance(children, BaseException):
        proc.children.side_effect = children
    else:
        proc.children.return_value = list(children)
    if isinstance(rss, list):
        proc.memory_info.side_effect = rss
    else:
        proc.memory_info.return_value = SimpleNamespace(rss=rss)
    if isinstance(cpu_percent, list):
        proc.cpu_percent.side_effect = cpu_percent
    else:
        proc.cpu_percent.return_value = cpu_percent
    return proc


def _patch_clock(monkeypatch, times):
    """Patch only resource_monitor's monotonic clock so threading timeouts stay real."""
    values = iter(times)
    monkeypatch.setattr(
        rm_mod,
        "time",
        SimpleNamespace(
            monotonic=lambda: next(values),
            perf_counter=time.perf_counter,
        ),
    )


def _run_until_exit(
    monkeypatch, pid, process, *, vcpus=None, wait_event=None, clock=None
):
    factory = (
        process
        if callable(process) and not isinstance(process, mock.MagicMock)
        else lambda _pid=None: process
    )
    monkeypatch.setattr(psutil, "Process", factory)
    if clock is not None:
        _patch_clock(monkeypatch, clock)
    monitor = ResourceMonitor(interval=0.01, pid=pid)
    if vcpus is not None:
        monitor.vcpus = vcpus
    monitor.start()
    try:
        if wait_event is not None:
            assert wait_event.wait(timeout=2.0), "monitor did not reach root exit"
        monitor._thread.join(timeout=2.0)
        assert not monitor._thread.is_alive()
    finally:
        monitor.stop()
    return monitor


def test_resource_monitor_handles_exited_children_and_missing_root_pid(monkeypatch):
    target_pid, child_pid = 42424, 42425
    sample_count = 0
    done = threading.Event()
    child_proc = _make_proc(
        child_pid,
        create_time=2.0,
        rss=[
            SimpleNamespace(rss=2000),
            SimpleNamespace(rss=2000),
            psutil.NoSuchProcess(child_pid),
        ],
        cpu_percent=[0.0, 40.0],
    )

    def root_children(recursive=True):
        nonlocal sample_count
        sample_count += 1
        if sample_count <= 3:
            return [child_proc]
        done.set()
        raise psutil.NoSuchProcess(target_pid)

    root_proc = _make_proc(
        target_pid, children=root_children, rss=1000, cpu_percent=[None, 20.0, 20.0]
    )
    # Prime at 0.0; sample 1 at 0.0 primes child (RSS only); samples 2+ at 0.25/0.5 read CPU.
    clock = itertools.chain([0.0, 0.0, 0.25, 0.5], itertools.repeat(0.75))
    monitor = _run_until_exit(
        monkeypatch, target_pid, root_proc, vcpus=2, wait_event=done, clock=clock
    )

    # Root (1000) + child (2000) = 3000 bytes; sample 2 recorded (20 + 40) / 2 = 30% CPU.
    assert monitor.max_mem == 3000
    assert monitor.max_cpu == 30.0
    assert child_proc.cpu_percent.call_count == 2


def test_resource_monitor_handles_missing_root_on_start(monkeypatch):
    def missing_process(pid=None):
        raise psutil.NoSuchProcess(pid)

    monitor = _run_until_exit(monkeypatch, 999999, missing_process)
    assert monitor.max_mem == 0.0
    assert monitor.max_cpu == 0.0


def test_resource_monitor_handles_access_denied_on_root_and_children(monkeypatch):
    root_proc = _make_proc(
        111,
        children=psutil.AccessDenied(111),
        rss=500,
        cpu_percent=[None, 10.0, psutil.AccessDenied(111)],
    )
    clock = itertools.chain([0.0, 0.0, 0.25], itertools.repeat(0.5))
    monitor = _run_until_exit(monkeypatch, 111, root_proc, vcpus=1, clock=clock)

    assert monitor.max_mem == 500
    assert monitor.max_cpu == 10.0


def test_resource_monitor_stops_when_root_is_no_longer_running(monkeypatch):
    root_proc = _make_proc(
        222, is_running=[True, False], rss=1500, cpu_percent=[None, 50.0]
    )
    monitor = _run_until_exit(
        monkeypatch,
        222,
        root_proc,
        vcpus=2,
        clock=itertools.chain([0.0, 0.25], itertools.repeat(0.5)),
    )

    assert root_proc.is_running.call_count == 2
    assert monitor.max_mem == 1500
    assert monitor.max_cpu == 25.0


def test_self_monitor_keeps_sampling_after_transient_access_denied(monkeypatch):
    """pid=None (the benchmark's own process tree) keeps main's skip-and-continue."""
    root_proc = _make_proc(
        333,
        rss=[psutil.AccessDenied(333)] + [SimpleNamespace(rss=700)] * 1003,
        cpu_percent=5.0,
    )
    monkeypatch.setattr(psutil, "Process", lambda pid=None: root_proc)

    with ResourceMonitor(interval=0.01) as monitor:
        deadline = time.monotonic() + 2.0
        while monitor.max_mem == 0.0 and time.monotonic() < deadline:
            time.sleep(0.01)

    assert monitor.max_mem == 700


def test_resource_monitor_takes_final_sample_on_stop(monkeypatch):
    """stop() triggers one final sample so work shorter than interval is captured."""
    first_sampled = threading.Event()
    rss_values = iter([SimpleNamespace(rss=1000), SimpleNamespace(rss=4000)])

    def next_rss():
        first_sampled.set()
        return next(rss_values)

    root_proc = _make_proc(444, cpu_percent=[None, 80.0])
    root_proc.memory_info.side_effect = next_rss
    monkeypatch.setattr(psutil, "Process", lambda pid=None: root_proc)
    # Prime at 0.0, initial sample at 0.0 (RSS only), stop() sample at 0.25 (RSS + CPU).
    _patch_clock(monkeypatch, [0.0, 0.0, 0.25])

    monitor = ResourceMonitor(interval=60.0, pid=444)
    monitor.vcpus = 2
    monitor.start()
    try:
        assert first_sampled.wait(timeout=2.0), "monitor did not collect initial sample"
    finally:
        monitor.stop()

    assert monitor.max_mem == 4000
    assert monitor.max_cpu == 40.0
    assert root_proc.cpu_percent.call_count == 2


def test_resource_monitor_skips_sub_threshold_cpu_while_updating_rss(monkeypatch):
    """Sub-threshold initial/final windows update RSS and prime children without CPU spikes."""
    child_proc = _make_proc(
        556,
        create_time=2.0,
        rss=[SimpleNamespace(rss=500), SimpleNamespace(rss=1000)],
        cpu_percent=[999.0],
    )
    root_proc = _make_proc(
        555,
        children=[child_proc],
        rss=[SimpleNamespace(rss=1000), SimpleNamespace(rss=3000)],
        cpu_percent=[None, 999.0],
    )
    monkeypatch.setattr(psutil, "Process", lambda pid=None: root_proc)

    first_sampled = threading.Event()
    orig_mem = root_proc.memory_info.side_effect

    def next_rss():
        first_sampled.set()
        return next(orig_mem)

    root_proc.memory_info.side_effect = next_rss
    # Both samples stay below _MIN_CPU_SAMPLE_INTERVAL (0.1s).
    _patch_clock(monkeypatch, [0.0, 0.001, 0.05])

    monitor = ResourceMonitor(interval=60.0, pid=555)
    monitor.vcpus = 1
    monitor.start()
    try:
        assert first_sampled.wait(timeout=2.0), "monitor did not collect initial sample"
    finally:
        monitor.stop()

    assert monitor.max_mem == 4000
    assert monitor.max_cpu == 0.0
    # Root was only primed; child was primed once on first sight and never read for CPU.
    assert root_proc.cpu_percent.call_count == 1
    assert child_proc.cpu_percent.call_count == 1


def test_resource_monitor_advances_cpu_clock_only_when_sampled(monkeypatch):
    """Skipped sub-threshold samples must not postpone the next CPU reading."""
    root_proc = _make_proc(
        666,
        is_running=[True, True, True, True, False],
        rss=1000,
        cpu_percent=[None, 30.0, 50.0],
    )
    # 0.05 is skipped (must not reset last_cpu_time), so 0.125 samples CPU (30.0);
    # 0.1875 is skipped relative to 0.125; 0.25 samples CPU (50.0).
    monitor = _run_until_exit(
        monkeypatch,
        666,
        root_proc,
        vcpus=1,
        clock=[0.0, 0.05, 0.125, 0.1875, 0.25, 0.375],
    )

    assert root_proc.cpu_percent.call_count == 3
    assert monitor.max_cpu == 50.0


def test_default_interval_captures_short_lived_workers():
    assert ResourceMonitor().interval == 0.1


def test_resource_monitor_stops_thread_when_exit_net_counters_raises(monkeypatch):
    """__exit__ still stops and joins the sampler thread if net_io_counters() fails."""
    root_proc = _make_proc(777, rss=1000, cpu_percent=0.0)
    monkeypatch.setattr(psutil, "Process", lambda pid=None: root_proc)
    monkeypatch.setattr(
        psutil,
        "net_io_counters",
        mock.Mock(
            side_effect=[
                SimpleNamespace(bytes_sent=10, bytes_recv=20),
                OSError("net_io_counters unavailable"),
            ]
        ),
    )

    with pytest.raises(OSError, match="net_io_counters unavailable"):
        with ResourceMonitor(interval=60.0, pid=777) as monitor:
            assert monitor._thread is not None
            assert monitor._thread.is_alive()

    try:
        assert not monitor._thread.is_alive()
        assert monitor._stop_event.is_set()
        assert monitor.duration >= 0.0
    finally:
        monitor.stop()


def test_resource_monitor_skips_recently_primed_child_on_cpu_sample(monkeypatch):
    """When sample_cpu=True, a child primed < _MIN_CPU_SAMPLE_INTERVAL ago is skipped."""
    child_proc = _make_proc(
        889,
        create_time=2.0,
        rss=500,
        cpu_percent=[None, 60.0, 999.0],
    )
    root_proc = _make_proc(
        888,
        is_running=[True, True, True, False],
        children=[child_proc],
        rss=1000,
        cpu_percent=[None, 40.0, 20.0],
    )
    # 0.0 primes root; 0.05 primes child (sample_cpu=False); 0.125 samples root only
    # (child delta 0.075 < 0.1); 0.25 samples root (20) + child (60) = 80.
    monitor = _run_until_exit(
        monkeypatch,
        888,
        root_proc,
        vcpus=1,
        clock=[0.0, 0.05, 0.125, 0.25, 0.375],
    )

    assert root_proc.cpu_percent.call_count == 3
    assert child_proc.cpu_percent.call_count == 2
    assert monitor.max_cpu == 80.0
