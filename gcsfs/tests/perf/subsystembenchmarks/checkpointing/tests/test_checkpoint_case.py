import contextlib
import multiprocessing as mp
import os
import signal
import time
import types

import fsspec
import psutil
import pytest
from fsspec.implementations.memory import MemoryFileSystem

from gcsfs.tests.perf.subsystembenchmarks.checkpointing import checkpoint_case
from gcsfs.tests.perf.subsystembenchmarks.checkpointing.configurator import (
    CheckpointParameters,
)
from gcsfs.tests.perf.subsystembenchmarks.checkpointing.driver import CheckpointDriver


@pytest.fixture(autouse=True)
def _bucket_env(monkeypatch):
    monkeypatch.setenv("GCSFS_SUBSYSTEM_BUCKET_PREFIX", "test-prefix")
    monkeypatch.setenv("GCSFS_SUBSYSTEM_PROJECT", "test-project")
    monkeypatch.setenv("GCSFS_SUBSYSTEM_LOCATION", "us-central1")


@pytest.fixture(autouse=True)
def _clean_memory_fs():
    before_store = set(MemoryFileSystem.store)
    before_dirs = list(MemoryFileSystem.pseudo_dirs)
    yield
    for key in set(MemoryFileSystem.store) - before_store:
        MemoryFileSystem.store.pop(key, None)
    MemoryFileSystem.pseudo_dirs[:] = before_dirs


class _FakeWriteResult:
    def __init__(self, durations, extra_columns=None):
        self.durations = durations
        self.extra_columns = extra_columns or {}


class _FakeWriteDriver(CheckpointDriver):
    def __init__(self, durations=None):
        self._durations = durations or [1.0, 1.5]
        self.setup_prefix = None
        self.run_prefix = None

    def setup(self, prefix, params):
        self.setup_prefix = prefix

    def run(self, prefix, params):
        self.run_prefix = prefix
        return _FakeWriteResult(durations=self._durations)


class _Bench:
    def __init__(self):
        self.extra_info = {}
        self.group = None

    def pedantic(self, fn, rounds, iterations, warmup_rounds):
        fn()


class _Monitor:
    max_cpu = 1.0
    max_mem = 2.0
    net_recv = 100.0
    net_sent = 50.0
    duration = 2.0
    vcpus = 4

    def __call__(self):
        return contextlib.nullcontext(self)


def _params(**over):
    kw = dict(
        name="c",
        bucket_name="",
        bucket_type="regional",
        rounds=2,
        scenario="checkpoint_write",
        framework="fake",
        model_id="fake-model",
        strategy="single",
    )
    kw.update(over)
    return CheckpointParameters(**kw)


def _local_bucket_ctx(tmp_path):
    @contextlib.contextmanager
    def ctx(spec, case_id, **kw):
        yield str(tmp_path)

    return ctx


class _FakeReadDriver(CheckpointDriver):
    def setup(self, prefix, params):
        pass

    def __init__(self, durations=None, read_count=1):
        self._durations = durations or [0.8, 1.2]
        self._read_count = read_count

    def run(self, prefix, params):
        return _FakeWriteResult(durations=self._durations)

    def read_count(self, params):
        return self._read_count


def test_run_checkpoint_write_case(tmp_path, monkeypatch):
    monkeypatch.setattr(checkpoint_case, "assert_fsspec_gcsfs", lambda p: None)

    original_url_to_fs = fsspec.core.url_to_fs

    def mock_url_to_fs(url, **kwargs):
        if url.startswith("gs://"):
            mem_url = url.replace("gs://", "memory://")
            fs, path = original_url_to_fs(mem_url)
            # Create a mock checkpoint file
            model_file = os.path.join(path, "model.ckpt")
            fs.makedirs(os.path.dirname(model_file), exist_ok=True)
            with fs.open(model_file, "wb") as f:
                f.write(b"0" * 500)  # 500 bytes
            return fs, path
        return original_url_to_fs(url, **kwargs)

    monkeypatch.setattr(fsspec.core, "url_to_fs", mock_url_to_fs)

    bench = _Bench()
    params = _params()
    driver = _FakeWriteDriver()

    checkpoint_case.run_checkpoint_case(
        bench,
        _Monitor(),
        params,
        driver,
        bucket_ctx=_local_bucket_ctx(tmp_path),
    )

    assert bench.group == "checkpoint_write"
    assert bench.extra_info["workload_implementation"] == "fake"
    assert bench.extra_info["checkpoint_physical_size_bytes"] == 500
    assert bench.extra_info["checkpoint_write_throughput_mean_bytes_per_second"] > 0
    assert bench.extra_info["world_size"] == 1
    assert bench.extra_info["tensor_parallel_size"] == 1
    assert bench.extra_info["data_parallel_size"] == 1


@pytest.mark.parametrize("read_count", [1, 8])
def test_run_checkpoint_read_case(tmp_path, monkeypatch, read_count):
    monkeypatch.setattr(checkpoint_case, "assert_fsspec_gcsfs", lambda p: None)

    original_url_to_fs = fsspec.core.url_to_fs

    def mock_url_to_fs(url, **kwargs):
        if url.startswith("gs://"):
            mem_url = url.replace("gs://", "memory://")
            fs, path = original_url_to_fs(mem_url)
            # Create a mock checkpoint file
            model_file = os.path.join(path, "model.ckpt")
            fs.makedirs(os.path.dirname(model_file), exist_ok=True)
            with fs.open(model_file, "wb") as f:
                f.write(b"0" * 500)  # 500 bytes
            return fs, path
        return original_url_to_fs(url, **kwargs)

    monkeypatch.setattr(fsspec.core, "url_to_fs", mock_url_to_fs)

    bench = _Bench()
    params = _params(scenario="checkpoint_read", rounds=1)
    driver = _FakeReadDriver(durations=[1.0], read_count=read_count)

    checkpoint_case.run_checkpoint_case(
        bench,
        _Monitor(),
        params,
        driver,
        bucket_ctx=_local_bucket_ctx(tmp_path),
    )

    assert bench.group == "checkpoint_read"
    assert bench.extra_info["workload_implementation"] == "fake"
    assert bench.extra_info["checkpoint_physical_size_bytes"] == 500
    assert (
        bench.extra_info["checkpoint_read_throughput_mean_bytes_per_second"]
        == 500 * read_count
    )
    assert "dcp_read_amplification_planned" not in bench.extra_info


def test_run_checkpoint_case_rejects_round_count_mismatch(tmp_path, monkeypatch):
    with pytest.raises(ValueError, match="round count mismatch"):
        _run_case_with_500_byte_checkpoint(
            tmp_path,
            monkeypatch,
            _params(rounds=2),
            _FakeWriteDriver(durations=[1.0]),
        )


def test_checkpoint_case_prefix_generation(monkeypatch):
    monkeypatch.setattr(checkpoint_case, "assert_fsspec_gcsfs", lambda p: None)

    original_url_to_fs = fsspec.core.url_to_fs

    def mock_url_to_fs(url, **kwargs):
        if url.startswith("gs://"):
            mem_url = url.replace("gs://", "memory://")
            fs, path = original_url_to_fs(mem_url)
            # Create a mock checkpoint file
            model_file = os.path.join(path, "model.ckpt")
            fs.makedirs(os.path.dirname(model_file), exist_ok=True)
            with fs.open(model_file, "wb") as f:
                f.write(b"0" * 500)  # 500 bytes
            return fs, path
        return original_url_to_fs(url, **kwargs)

    monkeypatch.setattr(fsspec.core, "url_to_fs", mock_url_to_fs)

    bench = _Bench()
    params = _params()

    # Test with full URI returned by bucket_ctx
    driver_uri = _FakeWriteDriver()

    bucket_kwargs = []

    @contextlib.contextmanager
    def uri_bucket_ctx(spec, case_id, **kw):
        bucket_kwargs.append(kw)
        yield "gs://my-bucket/data/"

    checkpoint_case.run_checkpoint_case(
        bench,
        _Monitor(),
        params,
        driver_uri,
        bucket_ctx=uri_bucket_ctx,
    )

    assert driver_uri.run_prefix == "gs://my-bucket/checkpoint/"
    # Single-node (CPU) cases keep main's random bucket names.
    assert bucket_kwargs == [{}]

    # Test with plain bucket name returned by bucket_ctx
    driver_name = _FakeWriteDriver()

    @contextlib.contextmanager
    def name_bucket_ctx(spec, case_id, **kw):
        yield "my-bucket-name"

    checkpoint_case.run_checkpoint_case(
        bench,
        _Monitor(),
        params,
        driver_name,
        bucket_ctx=name_bucket_ctx,
    )

    assert driver_name.run_prefix == "gs://my-bucket-name/checkpoint/"


class _FakeDcpDriver(_FakeWriteDriver):
    def is_checkpoint_file(self, path: str) -> bool:
        return path.endswith(".distcp") or path.endswith(".metadata")


def test_physical_size_uses_driver_filter(tmp_path, monkeypatch):
    monkeypatch.setattr(checkpoint_case, "assert_fsspec_gcsfs", lambda p: None)

    original_url_to_fs = fsspec.core.url_to_fs

    def mock_url_to_fs(url, **kwargs):
        if url.startswith("gs://"):
            mem_url = url.replace("gs://", "memory://")
            fs, path = original_url_to_fs(mem_url)
            # Create files: .distcp (300 B), .metadata (100 B), and a model.ckpt decoy (999 B)
            fs.makedirs(path, exist_ok=True)
            for fname, size in [
                ("shard_0.distcp", 300),
                (".metadata", 100),
                ("model.ckpt", 999),
            ]:
                with fs.open(os.path.join(path, fname), "wb") as f:
                    f.write(b"x" * size)
            return fs, path
        return original_url_to_fs(url, **kwargs)

    monkeypatch.setattr(fsspec.core, "url_to_fs", mock_url_to_fs)

    bench = _Bench()
    params = _params()
    driver = _FakeDcpDriver()

    checkpoint_case.run_checkpoint_case(
        bench,
        _Monitor(),
        params,
        driver,
        bucket_ctx=_local_bucket_ctx(tmp_path),
    )

    assert bench.extra_info["checkpoint_physical_size_bytes"] == 400


_EVENTS = []


class _VerifyingDriver(_FakeWriteDriver):
    def run(self, prefix, params):
        from gcsfs.tests.perf.subsystembenchmarks.checkpointing.driver import (
            CheckpointResult,
        )

        _EVENTS.append("run")
        return CheckpointResult(
            durations=[1.0],
            verify=lambda: _EVENTS.append("verify"),
            close=lambda: _EVENTS.append("close"),
        )


def test_result_verify_runs_after_monitor_window(tmp_path, monkeypatch):
    monkeypatch.setattr(checkpoint_case, "assert_fsspec_gcsfs", lambda p: None)
    original_url_to_fs = fsspec.core.url_to_fs

    def mock_url_to_fs(url, **kwargs):
        if url.startswith("gs://"):
            fs, path = original_url_to_fs(url.replace("gs://", "memory://"))
            fs.makedirs(path, exist_ok=True)
            fs.pipe_file(os.path.join(path, "model.ckpt"), b"0" * 500)
            return fs, path
        return original_url_to_fs(url, **kwargs)

    monkeypatch.setattr(fsspec.core, "url_to_fs", mock_url_to_fs)
    _EVENTS.clear()

    class _RecordingMonitor(_Monitor):
        @contextlib.contextmanager
        def __call__(self):
            _EVENTS.append("monitor_enter")
            yield self
            _EVENTS.append("monitor_exit")

    checkpoint_case.run_checkpoint_case(
        _Bench(),
        _RecordingMonitor(),
        _params(rounds=1),
        _VerifyingDriver(),
        bucket_ctx=_local_bucket_ctx(tmp_path),
    )
    assert _EVENTS == ["monitor_enter", "run", "monitor_exit", "verify", "close"]


def test_result_close_runs_when_monitor_exit_fails_and_skips_verify(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(checkpoint_case, "assert_fsspec_gcsfs", lambda p: None)
    _EVENTS.clear()

    class _FailingExitMonitor(_Monitor):
        @contextlib.contextmanager
        def __call__(self):
            _EVENTS.append("monitor_enter")
            yield self
            _EVENTS.append("monitor_exit_raise")
            raise RuntimeError("monitor boom")

    with pytest.raises(RuntimeError, match="monitor boom"):
        checkpoint_case.run_checkpoint_case(
            _Bench(),
            _FailingExitMonitor(),
            _params(rounds=1),
            _VerifyingDriver(),
            bucket_ctx=_local_bucket_ctx(tmp_path),
        )
    assert _EVENTS == ["monitor_enter", "run", "monitor_exit_raise", "close"]


def test_run_checkpoint_case_warms_rapid_cache_for_read_only(tmp_path, monkeypatch):
    from gcsfs.tests.perf.subsystembenchmarks.dataloading import rapid_cache

    monkeypatch.setattr(checkpoint_case, "assert_fsspec_gcsfs", lambda p: None)
    # Even when GCSFS_SUBSYSTEM_BUCKET_TYPE=rapid_cache_warm is set without GCSFS_SUBSYSTEM_ZONE,
    # a custom bucket_ctx should not fail BucketSpec.from_env() validation, and run_checkpoint_case
    # delegates to warm_if_needed(prefix, bucket_type) (fs=None), which resolves a fresh fs.
    monkeypatch.setenv("GCSFS_SUBSYSTEM_BUCKET_TYPE", "rapid_cache_warm")
    monkeypatch.delenv("GCSFS_SUBSYSTEM_ZONE", raising=False)

    warm_calls = []
    orig_warm = rapid_cache.warm_if_needed

    def spy_warm(prefix, bucket_type, *, fs=None):
        warm_calls.append((prefix, bucket_type, fs))
        return orig_warm(prefix, bucket_type, fs=fs, sleep=lambda _: None)

    monkeypatch.setattr(rapid_cache, "warm_if_needed", spy_warm)

    url_to_fs_kwargs = []
    original_url_to_fs = fsspec.core.url_to_fs

    def mock_url_to_fs(url, **kwargs):
        url_to_fs_kwargs.append(kwargs)
        if url.startswith("gs://"):
            mem_url = url.replace("gs://", "memory://")
            fs, path = original_url_to_fs(mem_url)
            model_file = os.path.join(path, "model.ckpt")
            fs.makedirs(os.path.dirname(model_file), exist_ok=True)
            with fs.open(model_file, "wb") as f:
                f.write(b"0" * 500)
            return fs, path
        return original_url_to_fs(url, **kwargs)

    monkeypatch.setattr(fsspec.core, "url_to_fs", mock_url_to_fs)

    # Read case on rapid_cache_warm must delegate to warm_if_needed (with fs=None),
    # which calls url_to_fs(skip_instance_cache=True).
    checkpoint_case.run_checkpoint_case(
        _Bench(),
        _Monitor(),
        _params(scenario="checkpoint_read", bucket_type="rapid_cache_warm", rounds=1),
        _FakeReadDriver(durations=[1.0]),
        bucket_ctx=_local_bucket_ctx(tmp_path),
    )
    assert len(warm_calls) == 1
    assert warm_calls[0][1] == "rapid_cache_warm"
    assert warm_calls[0][2] is None
    assert url_to_fs_kwargs[0] == {"skip_instance_cache": True}

    # Read case on rapid_cache_cold must call warm_if_needed (which is a no-op) without pre-run url_to_fs
    warm_calls.clear()
    url_to_fs_kwargs.clear()
    checkpoint_case.run_checkpoint_case(
        _Bench(),
        _Monitor(),
        _params(scenario="checkpoint_read", bucket_type="rapid_cache_cold", rounds=1),
        _FakeReadDriver(durations=[1.0]),
        bucket_ctx=_local_bucket_ctx(tmp_path),
    )
    assert len(warm_calls) == 1
    assert warm_calls[0][1] == "rapid_cache_cold"
    assert warm_calls[0][2] is None
    assert len(url_to_fs_kwargs) == 1  # Only the post-run physical size check

    # Write case must not call warm_if_needed
    warm_calls.clear()
    checkpoint_case.run_checkpoint_case(
        _Bench(),
        _Monitor(),
        _params(scenario="checkpoint_write", bucket_type="rapid_cache_warm", rounds=1),
        _FakeWriteDriver(durations=[1.0]),
        bucket_ctx=_local_bucket_ctx(tmp_path),
    )
    assert warm_calls == []


@contextlib.contextmanager
def _rcu_case_ctx(spec, case_id, **kw):
    yield "gs://rcu-bkt/data/"


_RCU_PREFIX = "gs://rcu-bkt/checkpoint/"


@pytest.fixture
def rcu_case(monkeypatch):
    """Serves gs:// from memory and records the RCU storage-class check and warm-up."""
    monkeypatch.setattr(checkpoint_case, "assert_fsspec_gcsfs", lambda p: None)
    original_url_to_fs = fsspec.core.url_to_fs

    def mock_url_to_fs(url, **kwargs):
        if url.startswith("gs://"):
            fs, path = original_url_to_fs(url.replace("gs://", "memory://"))
            fs.pipe_file(os.path.join(path, "model.ckpt"), b"0" * 500)
            return fs, path
        return original_url_to_fs(url, **kwargs)

    monkeypatch.setattr(fsspec.core, "url_to_fs", mock_url_to_fs)
    events = []
    monkeypatch.setattr(
        checkpoint_case.rcu,
        "assert_storage_class",
        lambda prefix, bt, **kw: events.append(
            ("check", prefix, bt, bool(kw.get("allow_transitioned", False)))
        ),
    )
    monkeypatch.setattr(
        checkpoint_case.rcu,
        "warm_if_needed",
        lambda prefix, bt: events.append(("warm", prefix, bt)),
    )
    return events


class _EventMonitor(_Monitor):
    def __init__(self, events):
        self.events = events

    @contextlib.contextmanager
    def __call__(self):
        self.events.append("monitor_enter")
        yield self
        self.events.append("monitor_exit")


def test_rcu_checkpoint_loads_are_checked_and_warmed_before_the_window(rcu_case):
    params = _params(
        scenario="checkpoint_read", bucket_type="standard_rcu_warm", rounds=1
    )

    checkpoint_case.run_checkpoint_case(
        _Bench(),
        _EventMonitor(rcu_case),
        params,
        _FakeReadDriver(durations=[1.0]),
        bucket_ctx=_rcu_case_ctx,
    )

    assert rcu_case == [
        ("check", _RCU_PREFIX, "standard_rcu_warm", False),
        ("warm", _RCU_PREFIX, "standard_rcu_warm"),
        "monitor_enter",
        "monitor_exit",
    ]


def test_rcu_z_checkpoint_saves_are_checked_after_the_window(rcu_case):
    params = _params(
        scenario="checkpoint_write", bucket_type="standard_rcu_z", rounds=1
    )

    checkpoint_case.run_checkpoint_case(
        _Bench(),
        _EventMonitor(rcu_case),
        params,
        _FakeWriteDriver(durations=[1.0]),
        bucket_ctx=_rcu_case_ctx,
    )

    assert rcu_case == [
        "monitor_enter",
        "monitor_exit",
        ("check", _RCU_PREFIX, "standard_rcu_z", True),
    ]


class _BytesTransferredReadDriver(CheckpointDriver):
    def __init__(
        self, durations, bytes_transferred=None, extra_columns=None, read_count=8
    ):
        self._durations = durations
        self._bytes_transferred = bytes_transferred
        self._extra_columns = extra_columns or {}
        self._read_count = read_count

    def setup(self, prefix, params):
        pass

    def run(self, prefix, params):
        from gcsfs.tests.perf.subsystembenchmarks.checkpointing.driver import (
            CheckpointResult,
        )

        return CheckpointResult(
            durations=self._durations,
            bytes_transferred=self._bytes_transferred,
            extra_columns=dict(self._extra_columns),
        )

    def read_count(self, params):
        return self._read_count


def _memory_checkpoint(monkeypatch, size):
    """Serves gs:// prefixes from memory:// with a size-byte model.ckpt."""
    monkeypatch.setattr(checkpoint_case, "assert_fsspec_gcsfs", lambda p: None)
    original_url_to_fs = fsspec.core.url_to_fs

    def mock_url_to_fs(url, **kwargs):
        if url.startswith("gs://"):
            fs, path = original_url_to_fs(url.replace("gs://", "memory://"))
            fs.makedirs(path, exist_ok=True)
            if size > 0:
                fs.pipe_file(os.path.join(path, "model.ckpt"), b"0" * size)
            return fs, path
        return original_url_to_fs(url, **kwargs)

    monkeypatch.setattr(fsspec.core, "url_to_fs", mock_url_to_fs)


def test_throughput_uses_bytes_transferred(tmp_path, monkeypatch):
    size = 500
    d = 2.0
    _memory_checkpoint(monkeypatch, size)

    bench = _Bench()
    params = _params(scenario="checkpoint_read", rounds=1)
    driver = _BytesTransferredReadDriver(
        durations=[d],
        bytes_transferred=10 * size,
        read_count=3,
    )

    checkpoint_case.run_checkpoint_case(
        bench,
        _Monitor(),
        params,
        driver,
        bucket_ctx=_local_bucket_ctx(tmp_path),
    )

    assert driver.read_count(params) == 3
    assert bench.extra_info["checkpoint_physical_size_bytes"] == size
    assert bench.extra_info[
        "checkpoint_read_throughput_mean_bytes_per_second"
    ] == pytest.approx(10 * size / d)


def test_amplification_planned_published(tmp_path, monkeypatch):
    _memory_checkpoint(monkeypatch, 500)

    bench = _Bench()
    params = _params(scenario="checkpoint_read", rounds=1)
    driver = _BytesTransferredReadDriver(
        durations=[1.0],
        bytes_transferred=1250,
        extra_columns={"dcp_read_bytes_fetched_total": 1250},
    )

    checkpoint_case.run_checkpoint_case(
        bench,
        _Monitor(),
        params,
        driver,
        bucket_ctx=_local_bucket_ctx(tmp_path),
    )

    assert bench.extra_info["checkpoint_physical_size_bytes"] == 500
    assert bench.extra_info["dcp_read_amplification_planned"] == pytest.approx(2.5)


def test_run_checkpoint_case_rejects_zero_physical_size(tmp_path, monkeypatch):
    _memory_checkpoint(monkeypatch, 0)
    params = _params(scenario="checkpoint_read", rounds=1)
    driver = _BytesTransferredReadDriver(
        durations=[1.0],
        bytes_transferred=1250,
        extra_columns={"dcp_read_bytes_fetched_total": 1250},
    )
    with pytest.raises(RuntimeError, match="No non-empty checkpoint files"):
        checkpoint_case.run_checkpoint_case(
            _Bench(),
            _Monitor(),
            params,
            driver,
            bucket_ctx=_local_bucket_ctx(tmp_path),
        )


class _RecordingRoundsDriver(CheckpointDriver):
    def __init__(self, seen_rounds):
        self._seen_rounds = seen_rounds

    def setup(self, prefix, params):
        pass

    def run(self, prefix, params):
        self._seen_rounds.append(params.rounds)
        return _FakeWriteResult(durations=[1.0] * params.rounds)


@pytest.mark.parametrize(
    "bucket_type, scenario, expected_rounds",
    [
        ("rapid_cache_cold", "checkpoint_read", 1),
        ("standard_rcu_cold", "checkpoint_read", 3),
        ("hns_rcu_cold", "checkpoint_read", 3),
        ("rapid_cache_warm", "checkpoint_read", 3),
        ("standard_rcu_warm", "checkpoint_read", 3),
        ("regional", "checkpoint_read", 3),
        ("rapid_cache_cold", "checkpoint_write", 3),
    ],
)
def test_cold_read_clamps_rounds_to_one(
    monkeypatch, rcu_case, bucket_type, scenario, expected_rounds
):
    from gcsfs.tests.perf.subsystembenchmarks.dataloading import rapid_cache

    monkeypatch.setattr(rapid_cache, "warm_if_needed", lambda *a, **kw: None)
    seen_rounds = []
    bench = _Bench()
    params = _params(scenario=scenario, bucket_type=bucket_type, rounds=3)
    checkpoint_case.run_checkpoint_case(
        bench,
        _Monitor(),
        params,
        _RecordingRoundsDriver(seen_rounds),
        bucket_ctx=_rcu_case_ctx,
    )
    assert seen_rounds == [expected_rounds]
    assert bench.extra_info["measurement_round_count"] == expected_rounds
    assert params.rounds == 3


def test_cold_read_clamps_rounds_for_multinode_follower(monkeypatch):
    from gcsfs.tests.perf.subsystembenchmarks._common import nodes

    monkeypatch.setattr(checkpoint_case, "assert_fsspec_gcsfs", lambda p: None)
    monkeypatch.setattr(
        nodes.NodeGroup,
        "from_env",
        classmethod(lambda cls: nodes.NodeGroup(1, 2, "leader", 29400)),
    )
    seen_rounds = []

    class _FollowerDriver(CheckpointDriver):
        def setup(self, prefix, params):
            pass

        def run(self, prefix, params):
            seen_rounds.append(params.rounds)
            return _FakeWriteResult(durations=[])

    checkpoint_case.run_checkpoint_case(
        _Bench(),
        _Monitor(),
        _params(scenario="checkpoint_read", bucket_type="rapid_cache_cold", rounds=3),
        _FollowerDriver(),
    )
    assert seen_rounds == [1]


def _write_pid_atomic(pid_file):
    tmp = f"{pid_file}.tmp"
    with open(tmp, "w") as f:
        f.write(str(os.getpid()))
    os.replace(tmp, pid_file)


def _sleep_and_record(pid_file):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    _write_pid_atomic(pid_file)
    time.sleep(600)


class _HangingSetupDriver(_FakeReadDriver):
    def __init__(self, pid_dir):
        super().__init__()
        self._pid_dir = str(pid_dir)

    def setup(self, prefix, params):
        _write_pid_atomic(os.path.join(self._pid_dir, "setup"))
        child = mp.get_context("spawn").Process(
            target=_sleep_and_record,
            args=(os.path.join(self._pid_dir, "child"),),
        )
        child.start()
        child.join()


class _Timeout(BaseException):
    pass


def test_setup_process_tree_is_reaped_when_interrupted(tmp_path, monkeypatch):
    import threading

    monkeypatch.setattr(checkpoint_case, "assert_fsspec_gcsfs", lambda p: None)
    orig_terminate = checkpoint_case._terminate_process_tree
    monkeypatch.setattr(
        checkpoint_case,
        "_terminate_process_tree",
        lambda pid, grace_s=0.3, **kw: orig_terminate(pid, grace_s=grace_s, **kw),
    )
    pid_dir = tmp_path / "pids"
    pid_dir.mkdir()
    params = _params(scenario="checkpoint_read")

    def on_usr1(signum, frame):
        if not stop_event.is_set():
            raise _Timeout()

    main_tid = threading.main_thread().ident
    assert main_tid is not None
    stop_event = threading.Event()
    ready_before_deadline = [False]
    tracked: dict[str, psutil.Process] = {}

    def watcher():
        deadline = time.monotonic() + 30.0
        while not stop_event.is_set() and time.monotonic() < deadline:
            for name in ("setup", "child"):
                if name in tracked:
                    continue
                pfile = pid_dir / name
                if pfile.exists():
                    with contextlib.suppress(psutil.NoSuchProcess, ValueError):
                        tracked[name] = psutil.Process(int(pfile.read_text()))
            if len(tracked) == 2:
                ready_before_deadline[0] = True
                signal.pthread_kill(main_tid, signal.SIGUSR1)
                return
            stop_event.wait(0.05)
        if not stop_event.is_set():
            signal.pthread_kill(main_tid, signal.SIGUSR1)

    def _is_alive(proc: psutil.Process) -> bool:
        try:
            return proc.is_running() and proc.status() != psutil.STATUS_ZOMBIE
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            return False

    old = signal.signal(signal.SIGUSR1, on_usr1)
    thread = threading.Thread(target=watcher, daemon=True)
    started = False
    try:
        try:
            thread.start()
            started = True
            with pytest.raises(_Timeout):
                checkpoint_case.run_checkpoint_case(
                    _Bench(),
                    _Monitor(),
                    params,
                    _HangingSetupDriver(pid_dir),
                    bucket_ctx=_local_bucket_ctx(tmp_path / "bucket"),
                )
        finally:
            try:
                stop_event.set()
                signal.signal(signal.SIGUSR1, signal.SIG_IGN)
                if started:
                    thread.join(timeout=5.0)
            finally:
                signal.signal(signal.SIGUSR1, old)

        assert ready_before_deadline[
            0
        ], "timed out waiting for setup and child processes to write PID files"

        assert not any(_is_alive(proc) for proc in tracked.values())
        assert mp.active_children() == []
    finally:
        for name in ("child", "setup"):
            proc = tracked.get(name)
            if proc is None:
                with contextlib.suppress(
                    OSError, ValueError, psutil.NoSuchProcess, psutil.AccessDenied
                ):
                    proc = psutil.Process(int((pid_dir / name).read_text().strip()))
            if proc is not None:
                with contextlib.suppress(psutil.NoSuchProcess, psutil.AccessDenied):
                    if proc.is_running():
                        proc.kill()


def _child_wait_and_cleanup(ready_path: str, cleaned_path: str) -> None:
    try:
        with open(ready_path, "w", encoding="utf-8") as fh:
            fh.write("ready")
        time.sleep(60)
    finally:
        with open(cleaned_path, "w", encoding="utf-8") as fh:
            fh.write("cleaned")


def _parent_run_in_child(ready_path: str, cleaned_path: str, done_path: str) -> None:
    # Restore Python's default SIGINT handler in case pytest started under a
    # background shell where SIGINT is ignored (matching test_launcher).
    signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        checkpoint_case.run_in_child(_child_wait_and_cleanup, ready_path, cleaned_path)
    except KeyboardInterrupt:
        with open(done_path, "w", encoding="utf-8") as fh:
            fh.write("KeyboardInterrupt")


@pytest.mark.timeout(60)
def test_run_in_child_runs_child_cleanup_on_parent_interrupt(tmp_path):
    ready = tmp_path / "ready"
    cleaned = tmp_path / "cleaned"
    done = tmp_path / "done"
    ctx = mp.get_context("spawn")
    parent = ctx.Process(
        target=_parent_run_in_child, args=(str(ready), str(cleaned), str(done))
    )
    parent.start()
    try:
        deadline = time.monotonic() + 30.0
        while not ready.exists():
            assert parent.is_alive(), f"parent exited early with {parent.exitcode}"
            assert time.monotonic() < deadline, "child never became ready"
            time.sleep(0.02)
        assert parent.pid is not None
        os.kill(parent.pid, signal.SIGINT)
        parent.join(timeout=30.0)
        assert not parent.is_alive()
    finally:
        if parent.is_alive():
            try:
                proc = psutil.Process(parent.pid)
                for target in proc.children(recursive=True) + [proc]:
                    with contextlib.suppress(psutil.NoSuchProcess, psutil.AccessDenied):
                        if target.is_running():
                            target.kill()
            except psutil.NoSuchProcess:
                pass
            parent.join(timeout=10.0)
    assert done.read_text(encoding="utf-8") == "KeyboardInterrupt"
    assert cleaned.exists()


def test_multinode_leader_creates_deterministic_bucket_and_publishes(monkeypatch):
    from gcsfs.tests.perf.subsystembenchmarks._common import nodes
    from gcsfs.tests.perf.subsystembenchmarks.checkpointing.driver import (
        CheckpointResult,
        ResourceSnapshot,
    )
    from gcsfs.tests.perf.subsystembenchmarks.dataloading import bucket as bucket_mod

    monkeypatch.setattr(checkpoint_case, "assert_fsspec_gcsfs", lambda p: None)
    monkeypatch.setattr(
        nodes.NodeGroup,
        "from_env",
        classmethod(lambda cls: nodes.NodeGroup(0, 2, "leader", 29400)),
    )
    _memory_checkpoint(monkeypatch, 500)

    events = []
    bucket_calls = []

    @contextlib.contextmanager
    def fake_case_bucket(spec, case_id, *, fs=None, deterministic=False):
        bucket_calls.append((spec, case_id, deterministic))
        name = bucket_mod.case_bucket_name(
            spec.prefix, case_id, deterministic=deterministic
        )
        events.append("bucket_enter")
        try:
            yield f"gs://{name}/data/"
        finally:
            events.append("bucket_exit")

    monkeypatch.setattr(bucket_mod, "case_bucket", fake_case_bucket)

    parent_pid = os.getpid()

    class _LeaderDriver(CheckpointDriver):
        def __init__(self, window=None, resource_metrics=None):
            self.setup_pids = []
            self.prefixes = []
            self._window = window
            self._resource_metrics = resource_metrics

        def setup(self, prefix, params):
            self.setup_pids.append(os.getpid())
            self.prefixes.append(("setup", prefix))
            events.append("setup")

        def run(self, prefix, params):
            self.prefixes.append(("run", prefix))
            events.append("run")
            return CheckpointResult(
                durations=[2.0],
                window=self._window,
                resource_metrics=self._resource_metrics,
                verify=lambda: events.append("verify"),
                close=lambda: events.append("close"),
            )

    # Case 1: result.window and result.resource_metrics take precedence over outer monitor
    snap = ResourceSnapshot(
        max_cpu=50.0,
        max_mem=4096.0,
        net_recv=2000.0,
        net_sent=1000.0,
        duration=50.0,
        vcpus=8,
    )
    bench1 = _Bench()
    driver1 = _LeaderDriver(window=(1000.0, 1050.0), resource_metrics=snap)
    checkpoint_case.run_checkpoint_case(
        bench1, _Monitor(), _params(name="mn-case", rounds=1), driver1
    )

    assert len(bucket_calls) == 1
    assert bucket_calls[0][2] is True
    assert driver1.setup_pids == [parent_pid]
    assert events == ["bucket_enter", "setup", "run", "verify", "close", "bucket_exit"]
    assert bench1.extra_info["measurement_window_start_unix_seconds"] == 1000
    assert bench1.extra_info["measurement_window_end_unix_seconds"] == 1050
    assert bench1.extra_info["cpu_usage_peak_cores"] == pytest.approx(4.0)
    assert bench1.extra_info["memory_usage_peak_bytes"] == 4096
    assert bench1.extra_info["network_received_bytes"] == 2000
    assert bench1.extra_info["network_sent_bytes"] == 1000
    assert bench1.extra_info["host_vcpu_count"] == 8

    # Case 2: None falls back to outer monitor() and outer window
    events.clear()
    bench2 = _Bench()
    driver2 = _LeaderDriver(window=None, resource_metrics=None)
    checkpoint_case.run_checkpoint_case(
        bench2, _Monitor(), _params(name="mn-case", rounds=1), driver2
    )

    assert bench2.extra_info["memory_usage_peak_bytes"] == int(_Monitor.max_mem)
    assert bench2.extra_info["network_received_bytes"] == int(_Monitor.net_recv)
    assert bench2.extra_info["host_vcpu_count"] == _Monitor.vcpus
    assert bench2.extra_info["measurement_window_start_unix_seconds"] > 1050


def test_multinode_follower_derives_identical_bucket_and_publishes_nothing(monkeypatch):
    from gcsfs.tests.perf.subsystembenchmarks._common import nodes
    from gcsfs.tests.perf.subsystembenchmarks.checkpointing.driver import (
        CheckpointResult,
    )
    from gcsfs.tests.perf.subsystembenchmarks.dataloading import bucket as bucket_mod
    from gcsfs.tests.perf.subsystembenchmarks.dataloading import rapid_cache

    monkeypatch.setattr(checkpoint_case, "assert_fsspec_gcsfs", lambda p: None)
    monkeypatch.setattr(
        nodes.NodeGroup,
        "from_env",
        classmethod(lambda cls: nodes.NodeGroup(1, 2, "leader", 29400)),
    )

    def _fail_case_bucket(*args, **kwargs):
        raise AssertionError("follower must not call case_bucket")

    monkeypatch.setattr(bucket_mod, "case_bucket", _fail_case_bucket)
    monkeypatch.setattr(
        checkpoint_case.rcu,
        "assert_storage_class",
        lambda *a, **kw: (_ for _ in ()).throw(
            AssertionError("follower must not check rcu")
        ),
    )
    monkeypatch.setattr(
        checkpoint_case.rcu,
        "warm_if_needed",
        lambda *a, **kw: (_ for _ in ()).throw(
            AssertionError("follower must not warm rcu")
        ),
    )
    monkeypatch.setattr(
        rapid_cache,
        "warm_if_needed",
        lambda *a, **kw: (_ for _ in ()).throw(
            AssertionError("follower must not warm rapid_cache")
        ),
    )
    monkeypatch.setattr(
        fsspec.core,
        "url_to_fs",
        lambda *a, **kw: (_ for _ in ()).throw(
            AssertionError("follower must not list GCS files")
        ),
    )

    events = []
    parent_pid = os.getpid()

    class _FollowerDriver(CheckpointDriver):
        def __init__(self):
            self.setup_prefix = None
            self.setup_pid = None
            self.run_prefix = None

        def setup(self, prefix, params):
            self.setup_prefix = prefix
            self.setup_pid = os.getpid()
            events.append("setup")

        def run(self, prefix, params):
            self.run_prefix = prefix
            events.append("run")
            return CheckpointResult(
                durations=[],
                verify=lambda: events.append("verify"),
                close=lambda: events.append("close"),
            )

    class _ForbiddenMonitor:
        def __call__(self):
            raise AssertionError("follower must not enter monitor")

    class _ForbiddenBench(_Bench):
        def pedantic(self, *args, **kwargs):
            raise AssertionError("follower must not call benchmark.pedantic")

    params = _params(name="mn-case", scenario="checkpoint_read")
    expected_bucket = bucket_mod.case_bucket_name(
        "test-prefix", params.name, deterministic=True
    )
    expected_prefix = f"gs://{expected_bucket}/checkpoint/"

    bench = _ForbiddenBench()
    driver = _FollowerDriver()
    checkpoint_case.run_checkpoint_case(bench, _ForbiddenMonitor(), params, driver)

    assert driver.setup_pid == parent_pid
    assert driver.setup_prefix == expected_prefix
    assert driver.run_prefix == expected_prefix
    assert events == ["setup", "run", "verify", "close"]
    assert bench.extra_info == {}
    assert bench.group is None


def _run_case_with_500_byte_checkpoint(tmp_path, monkeypatch, params, driver):
    _memory_checkpoint(monkeypatch, 500)
    bench = _Bench()
    checkpoint_case.run_checkpoint_case(
        bench, _Monitor(), params, driver, bucket_ctx=_local_bucket_ctx(tmp_path)
    )
    return bench


@pytest.mark.parametrize("switch, recorded", [("true", True), ("false", False)])
def test_save_rows_record_the_parallel_upload_switch(
    tmp_path, monkeypatch, switch, recorded
):
    monkeypatch.setenv("GCSFS_SUBSYSTEM_PARALLEL_UPLOAD", switch)
    # run.py exports the same switch for gcsfs.
    monkeypatch.setattr(
        MemoryFileSystem, "parallel_upload", switch == "true", raising=False
    )
    bench = _run_case_with_500_byte_checkpoint(
        tmp_path, monkeypatch, _params(), _FakeWriteDriver()
    )
    assert bench.extra_info["parallel_upload"] is recorded


def test_save_rows_omit_parallel_upload_when_unset(tmp_path, monkeypatch):
    monkeypatch.delenv("GCSFS_SUBSYSTEM_PARALLEL_UPLOAD", raising=False)
    bench = _run_case_with_500_byte_checkpoint(
        tmp_path, monkeypatch, _params(), _FakeWriteDriver()
    )
    assert "parallel_upload" not in bench.extra_info


def test_load_rows_omit_parallel_upload(tmp_path, monkeypatch):
    monkeypatch.setenv("GCSFS_SUBSYSTEM_PARALLEL_UPLOAD", "true")
    bench = _run_case_with_500_byte_checkpoint(
        tmp_path,
        monkeypatch,
        _params(scenario="checkpoint_read", rounds=1),
        _FakeReadDriver(durations=[1.0]),
    )
    assert "parallel_upload" not in bench.extra_info


@pytest.mark.parametrize("threshold, recorded", [(500, True), (501, False)])
def test_save_rows_respect_the_parallel_upload_threshold(
    tmp_path, monkeypatch, threshold, recorded
):
    """gcsfs uploads a checkpoint smaller than parallel_upload_threshold as before."""
    monkeypatch.setenv("GCSFS_SUBSYSTEM_PARALLEL_UPLOAD", "true")
    monkeypatch.setattr(MemoryFileSystem, "parallel_upload", True, raising=False)
    monkeypatch.setattr(
        MemoryFileSystem, "parallel_upload_threshold", threshold, raising=False
    )
    bench = _run_case_with_500_byte_checkpoint(
        tmp_path, monkeypatch, _params(), _FakeWriteDriver()
    )
    assert bench.extra_info["parallel_upload"] is recorded


@pytest.mark.parametrize(
    "bucket_type, fs_options, used",
    [
        ("regional", {"parallel_upload": True}, True),
        # A gcsfs release without parallel upload.
        ("regional", {}, False),
        # Zonal writes stay unfinalized unless finalize_on_close is True.
        ("zonal", {"parallel_upload": True}, False),
        ("zonal", {"parallel_upload": True, "finalize_on_close": True}, True),
        # RCU writes finalize unless finalize_on_close is False.
        ("standard_rcu_z", {"parallel_upload": True}, True),
        ("hns_rcu_z", {"parallel_upload": True, "finalize_on_close": False}, False),
    ],
)
def test_parallel_upload_used_follows_gcsfs_routing(bucket_type, fs_options, used):
    fs = types.SimpleNamespace(**fs_options)
    assert checkpoint_case._parallel_upload_used(fs, bucket_type, 500) is used
