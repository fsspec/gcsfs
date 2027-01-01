import logging

import fsspec
import pytest

import gcsfs.core
from gcsfs.extended_gcsfs import ExtendedGcsFileSystem
from gcsfs.retry import HttpError
from gcsfs.tests import layouts
from gcsfs.tests.perf._common.rcu_test_fakes import FakeClock
from gcsfs.tests.perf.subsystembenchmarks.dataloading import rcu


@pytest.mark.parametrize(
    "bucket_type, state",
    [
        ("standard_rcu_z", "z"),
        ("standard_rcu_warm", "warm"),
        ("standard_rcu_cold", "cold"),
        ("hns_rcu_z", "z"),
        ("hns_rcu_warm", "warm"),
        ("hns_rcu_cold", "cold"),
        ("regional", None),
        ("zonal", None),
        ("rapid_cache_warm", None),
        ("rapid_cache_cold", None),
    ],
)
def test_rcu_state(bucket_type, state):
    assert rcu.rcu_state(bucket_type) == state


class _ApiFS:
    """Records fs.call requests and raises ``error`` from each call if set."""

    def __init__(self, error=None):
        self.calls = []
        self.error = error

    def call(self, method, path, *args, json=None, json_out=False):
        self.calls.append((method, path, args, json))
        if self.error is not None:
            raise self.error
        return {}


def test_create_asks_for_a_rapid_cache_ultra_cache_in_the_zone():
    fs = _ApiFS()
    rcu.create(fs, "bkt", "us-central1-c")
    assert fs.calls == [
        (
            "POST",
            "b/{}/rapidCaches",
            ("bkt",),
            {
                "zone": "us-central1-c",
                "cacheType": "rapid-cache-ultra",
                "admissionPolicy": "admit-on-first-miss",
            },
        )
    ]


def test_create_accepts_a_cache_that_already_exists():
    # gcsfs retries transient errors, and a retried create whose first attempt went
    # through gets this 409.
    error = HttpError(
        {"code": 409, "message": "Rapid Cache Ultra instance already exists."}
    )
    rcu.create(_ApiFS(error), "bkt", "us-central1-c")


def test_create_raises_other_errors():
    with pytest.raises(HttpError):
        rcu.create(_ApiFS(HttpError({"code": 403, "message": "denied"})), "bkt", "zone")


def test_disable_posts_the_disable_and_never_raises():
    fs = _ApiFS()
    rcu.disable(fs, "bkt", "us-central1-c")
    assert fs.calls == [
        ("POST", "b/{}/rapidCaches/{}/disable", ("bkt", "us-central1-c"), None)
    ]
    rcu.disable(_ApiFS(HttpError({"code": 503, "message": "x"})), "bkt", "zone")


@pytest.fixture
def storage_layout_rpc(monkeypatch):
    """Fakes GetStorageLayout on real ExtendedGcsFileSystem instances.

    Set ``rpc.responses``; the last one repeats. ``rpc.calls`` records the bucket of
    each RPC and ``rpc.closed`` counts instances whose gRPC resources were closed.
    """

    class _Rpc:
        responses = ()
        calls = []
        closed = 0
        probes = []

    rpc = _Rpc()

    async def get_bucket_layout(self, bucket):
        rpc.calls.append(bucket)
        return rpc.responses[min(len(rpc.calls), len(rpc.responses)) - 1]

    async def close_resources(self):
        rpc.closed += 1

    def probe_rapid_write(fs, bucket):
        rpc.probes.append((bucket, fs.rcu_rapid_write))

    monkeypatch.setattr(ExtendedGcsFileSystem, "_get_bucket_layout", get_bucket_layout)
    monkeypatch.setattr(ExtendedGcsFileSystem, "_close_resources", close_resources)
    monkeypatch.setattr(rcu, "_probe_rapid_write", probe_rapid_write)
    return rpc


@pytest.mark.parametrize(
    "bucket_type, before, after",
    [
        ("standard_rcu_z", layouts.STANDARD, layouts.STANDARD_RCU),
        ("hns_rcu_warm", layouts.STANDARD_HIERARCHICAL, layouts.HIERARCHICAL_RCU),
    ],
)
def test_wait_for_rcu_layout_polls_until_the_cache_is_reported(
    storage_layout_rpc, bucket_type, before, after
):
    storage_layout_rpc.responses = (before, before, after)
    clock = FakeClock()

    rcu.wait_for_rcu_layout(
        "rcu-bkt", bucket_type, "proj", sleep=clock.sleep, clock=clock
    )

    # A non-RCU layout stays cached on the instance, so every poll must drop it.
    assert storage_layout_rpc.calls == ["rcu-bkt"] * 3
    assert clock.sleeps == [10, 10]
    assert storage_layout_rpc.closed == 1
    expected_probes = [("rcu-bkt", True)] if bucket_type == "standard_rcu_z" else []
    assert storage_layout_rpc.probes == expected_probes


def test_wait_for_rcu_layout_times_out_after_ten_minutes(storage_layout_rpc):
    storage_layout_rpc.responses = (layouts.STANDARD,)
    clock = FakeClock()

    with pytest.raises(TimeoutError, match="rcu-bkt"):
        rcu.wait_for_rcu_layout(
            "rcu-bkt", "standard_rcu_z", "proj", sleep=clock.sleep, clock=clock
        )

    assert clock.sleeps == [10] * 60
    assert storage_layout_rpc.closed == 1


@pytest.mark.parametrize(
    "bucket_type, layout",
    [
        ("hns_rcu_z", layouts.STANDARD_RCU),
        ("standard_rcu_z", layouts.HIERARCHICAL_RCU),
    ],
)
def test_wait_for_rcu_layout_rejects_a_bucket_with_the_wrong_namespace(
    storage_layout_rpc, bucket_type, layout
):
    storage_layout_rpc.responses = (layout,)
    clock = FakeClock()

    with pytest.raises(ValueError, match="rcu-bkt"):
        rcu.wait_for_rcu_layout(
            "rcu-bkt", bucket_type, "proj", sleep=clock.sleep, clock=clock
        )

    assert clock.sleeps == []
    assert storage_layout_rpc.probes == []


def test_wait_for_rcu_layout_probes_rapid_write_and_retries_501(
    storage_layout_rpc, monkeypatch
):
    from google.api_core.exceptions import MethodNotImplemented

    from gcsfs.extended_gcsfs import RapidCacheUltraDisabledError

    storage_layout_rpc.responses = (layouts.STANDARD_RCU,)
    attempts = 0
    invalidated = []

    def flaky_probe(fs, bucket):
        nonlocal attempts
        attempts += 1
        assert fs.rcu_rapid_write is True
        if attempts == 1:
            raise MethodNotImplemented("501 GRPC_APPENDABLE_OBJECT_NOT_SUPPORTED")
        if attempts == 2:
            raise RapidCacheUltraDisabledError("rcu disabled transient")

    orig_invalidate = ExtendedGcsFileSystem.invalidate_storage_layout_cache

    def track_invalidate(self, bucket=None):
        invalidated.append(bucket)
        return orig_invalidate(self, bucket)

    monkeypatch.setattr(rcu, "_probe_rapid_write", flaky_probe)
    monkeypatch.setattr(
        ExtendedGcsFileSystem, "invalidate_storage_layout_cache", track_invalidate
    )
    clock = _Clock()

    rcu.wait_for_rcu_layout(
        "rcu-bkt", "standard_rcu_z", "proj", sleep=clock.sleep, clock=clock
    )

    assert attempts == 3
    assert clock.sleeps == [10, 10]
    assert storage_layout_rpc.closed == 1
    assert storage_layout_rpc.calls == ["rcu-bkt"] * 3
    assert invalidated.count("rcu-bkt") == 3


def test_wait_for_rcu_layout_probe_times_out_on_persistent_501(
    storage_layout_rpc, monkeypatch
):
    from google.api_core.exceptions import MethodNotImplemented

    storage_layout_rpc.responses = (layouts.STANDARD_RCU,)
    monkeypatch.setattr(
        rcu,
        "_probe_rapid_write",
        lambda _fs, _b: (_ for _ in ()).throw(
            MethodNotImplemented("501 GRPC_APPENDABLE_OBJECT_NOT_SUPPORTED")
        ),
    )
    clock = _Clock()

    with pytest.raises(TimeoutError, match="RAPID writes not ready"):
        rcu.wait_for_rcu_layout(
            "rcu-bkt", "standard_rcu_z", "proj", sleep=clock.sleep, clock=clock
        )

    assert clock.sleeps == [10] * 60
    assert storage_layout_rpc.closed == 1


@pytest.mark.parametrize(
    "bucket_type, layout",
    [
        ("standard_rcu_warm", layouts.STANDARD_RCU),
        ("standard_rcu_cold", layouts.STANDARD_RCU),
        ("hns_rcu_warm", layouts.HIERARCHICAL_RCU),
        ("hns_rcu_cold", layouts.HIERARCHICAL_RCU),
    ],
)
def test_wait_for_rcu_layout_skips_probe_for_warm_and_cold(
    storage_layout_rpc, bucket_type, layout
):
    storage_layout_rpc.responses = (layout,)
    clock = _Clock()

    rcu.wait_for_rcu_layout(
        "rcu-bkt", bucket_type, "proj", sleep=clock.sleep, clock=clock
    )
    assert storage_layout_rpc.probes == []


def test_probe_rapid_write_opens_finalized_root_object_and_cleans_up(caplog):
    events = []

    class _FakeFile:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def write(self, data):
            events.append(("write", data))

    class _FakeFS:
        def __init__(self, *, open_err=None, rm_err=None):
            self.open_err = open_err
            self.rm_err = rm_err

        def open(self, path, mode, *, finalize_on_close=False):
            events.append(("open", path, mode, finalize_on_close))
            if self.open_err is not None:
                raise self.open_err
            return _FakeFile()

        def rm(self, path):
            events.append(("rm", path))
            if self.rm_err is not None:
                raise self.rm_err

    rcu._probe_rapid_write(_FakeFS(), "rcu-bkt")
    assert events[0][0] == "open"
    assert events[0][1].startswith("rcu-bkt/.rcu-ready-probe-")
    assert "/data/" not in events[0][1]
    assert events[0][2:] == ("wb", True)
    assert events[1] == ("write", b"x")
    assert events[2] == ("rm", events[0][1])

    # FileNotFoundError during cleanup after failed open is suppressed quietly.
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        with pytest.raises(RuntimeError, match="write boom"):
            rcu._probe_rapid_write(
                _FakeFS(
                    open_err=RuntimeError("write boom"),
                    rm_err=FileNotFoundError("not created"),
                ),
                "rcu-bkt",
            )
    assert caplog.records == []

    # Other cleanup errors log a warning and never mask the primary write error.
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        with pytest.raises(RuntimeError, match="write boom"):
            rcu._probe_rapid_write(
                _FakeFS(
                    open_err=RuntimeError("write boom"),
                    rm_err=OSError("rm failed"),
                ),
                "rcu-bkt",
            )
    assert any("rm failed" in rec.message for rec in caplog.records)

    # A cleanup failure after a successful probe logs a warning and still succeeds.
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        rcu._probe_rapid_write(_FakeFS(rm_err=OSError("rm transient")), "rcu-bkt")
    assert any("rm transient" in rec.message for rec in caplog.records)


def test_wait_for_rcu_layout_real_open_never_falls_back_to_http_after_rcu_flap(
    monkeypatch,
):
    from google.api_core.exceptions import MethodNotImplemented

    from gcsfs import extended_gcsfs, zb_hns_utils

    # Sequence of GetStorageLayout responses:
    # 1. Initial poll -> STANDARD_RCU (enters probe)
    # 2. _rcu_disabled_after_error re-check after 501 -> STANDARD (raises RapidCacheUltraDisabledError)
    # 3. Re-poll after RapidCacheUltraDisabledError -> STANDARD (still flapping; must NOT probe via HTTP)
    # 4. Re-poll -> STANDARD_RCU (enters probe again and succeeds via ZonalFile)
    layout_responses = iter(
        (
            layouts.STANDARD_RCU,
            layouts.STANDARD,
            layouts.STANDARD,
            layouts.STANDARD_RCU,
        )
    )
    layout_calls = []
    aaow_calls = []
    written = []
    finalized = []
    removed = []
    closed = 0

    async def fake_get_bucket_layout(self, bucket):
        layout_calls.append(bucket)
        return next(layout_responses)

    async def fake_get_grpc_client(self):
        self._grpc_client = object()
        return self._grpc_client

    async def fake_close_resources(self):
        nonlocal closed
        closed += 1

    async def fake_rm(self, path, recursive=False, maxdepth=None):
        removed.append(path)

    class _FakeAAOW:
        def __init__(self, bucket, key):
            self.bucket_name = bucket
            self.object_name = key
            self._is_stream_open = True

        async def append(self, data):
            written.append(bytes(data))

        async def flush(self):
            pass

        async def close(self, *, finalize_on_close=False):
            self._is_stream_open = False
            finalized.append(finalize_on_close)

    async def fake_init_aaow(
        grpc_client, bucket, key, generation, flush_interval_bytes, **kwargs
    ):
        aaow_calls.append((bucket, key, kwargs.get("storage_class")))
        if len(aaow_calls) == 1:
            raise MethodNotImplemented("501 GRPC_APPENDABLE_OBJECT_NOT_SUPPORTED")
        return _FakeAAOW(bucket, key)

    monkeypatch.setattr(
        ExtendedGcsFileSystem, "_get_bucket_layout", fake_get_bucket_layout
    )
    monkeypatch.setattr(ExtendedGcsFileSystem, "_get_grpc_client", fake_get_grpc_client)
    monkeypatch.setattr(ExtendedGcsFileSystem, "_close_resources", fake_close_resources)
    monkeypatch.setattr(ExtendedGcsFileSystem, "_rm", fake_rm)
    monkeypatch.setattr(zb_hns_utils, "init_aaow", fake_init_aaow)
    monkeypatch.setattr(
        extended_gcsfs,
        "GCSFile",
        lambda *_args, **_kwargs: pytest.fail(
            "RCU probe must never fall back to HTTP GCSFile"
        ),
    )

    clock = _Clock()
    rcu.wait_for_rcu_layout(
        "rcu-bkt", "standard_rcu_z", "proj", sleep=clock.sleep, clock=clock
    )

    assert layout_calls == ["rcu-bkt"] * 4
    assert len(aaow_calls) == 2
    assert all(
        bkt == "rcu-bkt" and storage_class == "RAPID"
        for bkt, _key, storage_class in aaow_calls
    )
    assert written == [b"x"]
    assert finalized == [True]
    assert len(removed) == 2
    assert all(p.startswith("rcu-bkt/.rcu-ready-probe-") for p in removed)
    assert clock.sleeps == [10, 10]
    assert closed == 1


def test_wait_for_rcu_layout_notfound_recheck_and_rm_standard_cache_recovers_without_extra_sleep(
    monkeypatch,
):
    from google.api_core.exceptions import MethodNotImplemented, NotFound

    from gcsfs import extended_gcsfs, zb_hns_utils

    # Sequence of GetStorageLayout responses:
    # 1. Initial poll -> STANDARD_RCU (enters probe)
    # 2. _rcu_disabled_after_error re-check after 501 -> NotFound (pops layout cache,
    #    re-raises MethodNotImplemented)
    # 3. Cleanup fs.rm runs real ExtendedGcsFileSystem._rm -> _is_bucket_hns_enabled
    #    looks up layout and caches non-RCU STANDARD
    # 4. Next loop iteration invalidates the stale STANDARD cache -> STANDARD_RCU
    #    (recovers on the first retry with zero extra 10 s delay and no HTTP fallback)
    layout_responses = iter(
        (
            layouts.STANDARD_RCU,
            NotFound("bucket gone"),
            layouts.STANDARD,
            layouts.STANDARD_RCU,
        )
    )
    layout_calls = []
    aaow_calls = []
    http_rm_calls = []
    closed = 0

    async def fake_get_bucket_layout(self, bucket):
        layout_calls.append(bucket)
        resp = next(layout_responses)
        if isinstance(resp, Exception):
            raise resp
        return resp

    async def fake_get_grpc_client(self):
        self._grpc_client = object()
        return self._grpc_client

    async def fake_close_resources(self):
        nonlocal closed
        closed += 1

    async def fake_parent_rm(self, path, **kwargs):
        http_rm_calls.append(path)

    class _FakeAAOW:
        def __init__(self, bucket, key):
            self.bucket_name = bucket
            self.object_name = key
            self._is_stream_open = True

        async def append(self, data):
            pass

        async def flush(self):
            pass

        async def close(self, *, finalize_on_close=False):
            self._is_stream_open = False

    async def fake_init_aaow(
        grpc_client, bucket, key, generation, flush_interval_bytes, **kwargs
    ):
        aaow_calls.append((bucket, key, kwargs.get("storage_class")))
        if len(aaow_calls) == 1:
            raise MethodNotImplemented("501 GRPC_APPENDABLE_OBJECT_NOT_SUPPORTED")
        return _FakeAAOW(bucket, key)

    monkeypatch.setattr(
        ExtendedGcsFileSystem, "_get_bucket_layout", fake_get_bucket_layout
    )
    monkeypatch.setattr(ExtendedGcsFileSystem, "_get_grpc_client", fake_get_grpc_client)
    monkeypatch.setattr(ExtendedGcsFileSystem, "_close_resources", fake_close_resources)
    # Keep ExtendedGcsFileSystem._rm real so it triggers _is_bucket_hns_enabled;
    # fake only the parent HTTP _rm.
    monkeypatch.setattr(gcsfs.core.GCSFileSystem, "_rm", fake_parent_rm)
    monkeypatch.setattr(zb_hns_utils, "init_aaow", fake_init_aaow)
    monkeypatch.setattr(
        extended_gcsfs,
        "GCSFile",
        lambda *_args, **_kwargs: pytest.fail(
            "RCU probe must never fall back to HTTP GCSFile"
        ),
    )

    clock = _Clock()
    rcu.wait_for_rcu_layout(
        "rcu-bkt", "standard_rcu_z", "proj", sleep=clock.sleep, clock=clock
    )

    assert layout_calls == ["rcu-bkt"] * 4
    assert len(aaow_calls) == 2
    assert all(
        bkt == "rcu-bkt" and storage_class == "RAPID"
        for bkt, _key, storage_class in aaow_calls
    )
    assert len(http_rm_calls) == 2
    assert clock.sleeps == [10]
    assert closed == 1


class _FakeGCS:
    """A fresh gcsfs.core.GCSFileSystem over objects {path: (size, storage class)}."""

    def __init__(self, objects, fail_reads=False):
        self.objects = objects
        self.fail_reads = fail_reads
        self.reads = []
        self.closed = []
        self.loop = fsspec.asyn.get_loop()
        self._session = object()

    def find(self, path, detail=False):
        root = path.removeprefix("gs://").rstrip("/") + "/"
        return {
            name: {"name": name, "size": size, "storageClass": cls, "type": "file"}
            for name, (size, cls) in self.objects.items()
            if name.startswith(root)
        }

    def cat_file(self, path, start=None, end=None):
        if self.fail_reads:
            raise OSError(f"read of {path} failed")
        self.reads.append((path, start, end))
        return b"\0" * (end - start)

    def close_session(self, loop, session):
        assert (loop, session) == (self.loop, self._session)
        self.closed.append("session")


class _FakeExtendedGCS(_FakeGCS):
    """A fresh ExtendedGcsFileSystem, which also holds gRPC clients."""

    async def _close_resources(self):
        self.closed.append("grpc")


def test_close_logs_a_failed_grpc_close_and_still_closes_the_session(caplog):
    fs = _FakeExtendedGCS({})

    async def fail():
        raise RuntimeError("grpc close failed")

    fs._close_resources = fail

    with caplog.at_level(logging.WARNING):
        rcu._close(fs)

    assert fs.closed == ["session"]
    assert any("grpc close failed" in rec.message for rec in caplog.records)


@pytest.fixture
def core_fs(monkeypatch):
    """Serves _FakeGCS instances as gcsfs.core.GCSFileSystem; records their kwargs."""

    class _Factory:
        fake = None
        kwargs = []

        def __call__(self, **kwargs):
            self.kwargs.append(kwargs)
            return self.fake

    factory = _Factory()
    monkeypatch.setattr(gcsfs.core, "GCSFileSystem", factory)
    return factory


_PREFIX = "gs://b/case/data/"


@pytest.mark.parametrize(
    "bucket_type, staged",
    [
        ("standard_rcu_z", "RAPID"),
        ("hns_rcu_warm", "STANDARD"),
        ("standard_rcu_cold", "STANDARD"),
    ],
)
def test_assert_storage_class_accepts_the_class_the_state_stages(
    core_fs, bucket_type, staged
):
    core_fs.fake = _FakeGCS(
        {
            "b/case/data/a": (10, staged),
            "b/case/data/b": (20, staged),
            # Directory placeholders carry no data and are skipped.
            "b/case/data/": (0, "MULTI_REGIONAL"),
            "b/other-case/data/c": (10, "MULTI_REGIONAL"),
        }
    )

    rcu.assert_storage_class(_PREFIX, bucket_type)

    assert core_fs.kwargs == [{"skip_instance_cache": True}]
    assert core_fs.fake.closed == ["session"]
    assert core_fs.fake.reads == []


def test_assert_storage_class_names_objects_with_another_class(core_fs):
    core_fs.fake = _FakeGCS(
        {"b/case/data/a": (10, "RAPID"), "b/case/data/b": (10, "STANDARD")}
    )

    with pytest.raises(AssertionError, match=r"b/case/data/b \(STANDARD\)"):
        rcu.assert_storage_class(_PREFIX, "standard_rcu_z")

    assert core_fs.fake.closed == ["session"]


def test_assert_storage_class_fails_on_an_empty_prefix(core_fs):
    core_fs.fake = _FakeGCS({})

    with pytest.raises(AssertionError, match="no objects"):
        rcu.assert_storage_class(_PREFIX, "standard_rcu_z")


@pytest.mark.parametrize(
    "prefix, bucket_type",
    [
        (_PREFIX, "regional"),
        (_PREFIX, "rapid_cache_warm"),
        ("/tmp/case/data/", "standard_rcu_z"),
    ],
)
def test_assert_storage_class_skips_other_types_and_local_runs(
    core_fs, prefix, bucket_type
):
    rcu.assert_storage_class(prefix, bucket_type)

    assert core_fs.kwargs == []


@pytest.fixture
def url_to_fs(monkeypatch):
    """Serves a _FakeExtendedGCS from fsspec.core.url_to_fs; records the calls."""

    class _UrlToFs:
        fake = None
        calls = []

        def __call__(self, url, **kwargs):
            self.calls.append((url, kwargs))
            return self.fake, url.removeprefix("gs://").rstrip("/")

    resolver = _UrlToFs()
    monkeypatch.setattr(fsspec.core, "url_to_fs", resolver)
    return resolver


def test_warm_if_needed_reads_one_mib_of_each_object_then_settles(
    url_to_fs, monkeypatch, caplog
):
    monkeypatch.delenv("GCSFS_SUBSYSTEM_RCU_WARM_SETTLE_SECONDS", raising=False)
    url_to_fs.fake = _FakeExtendedGCS(
        {
            "b/case/data/big": (3 * 2**30, "STANDARD"),
            "b/case/data/small": (100, "STANDARD"),
            "b/case/data/empty": (0, "STANDARD"),
            "b/case/data/": (0, "STANDARD"),
        }
    )
    sleeps = []

    with caplog.at_level(logging.INFO):
        rcu.warm_if_needed(_PREFIX, "standard_rcu_warm", sleep=sleeps.append)

    # A fresh instance: a handle opened before admission keeps reading regional
    # storage, so the timed reads must not reuse it.
    assert url_to_fs.calls == [(_PREFIX, {"skip_instance_cache": True})]
    assert sorted(url_to_fs.fake.reads) == [
        ("b/case/data/big", 0, 2**20),
        ("b/case/data/small", 0, 100),
    ]
    assert url_to_fs.fake.closed == ["grpc", "session"]
    # 120 s + 1.5 s per staged GiB.
    assert sleeps == [pytest.approx(124.5)]
    assert any(f"read 2 objects under {_PREFIX}" in r.message for r in caplog.records)


@pytest.mark.parametrize(
    "override, expected",
    [("5", [5.0]), ("0", []), ("-5", []), ("", [pytest.approx(121.5)])],
)
def test_warm_if_needed_settle_can_be_overridden(
    url_to_fs, monkeypatch, caplog, override, expected
):
    monkeypatch.setenv("GCSFS_SUBSYSTEM_RCU_WARM_SETTLE_SECONDS", override)
    url_to_fs.fake = _FakeExtendedGCS({"b/case/data/a": (2**30, "STANDARD")})
    sleeps = []

    with caplog.at_level(logging.INFO):
        rcu.warm_if_needed(_PREFIX, "hns_rcu_warm", sleep=sleeps.append)

    assert sleeps == expected
    assert any("settling" in r.message for r in caplog.records) is bool(expected)


def test_warm_if_needed_skips_reads_when_all_objects_are_empty(
    url_to_fs, monkeypatch, caplog
):
    monkeypatch.delenv("GCSFS_SUBSYSTEM_RCU_WARM_SETTLE_SECONDS", raising=False)
    url_to_fs.fake = _FakeExtendedGCS({"b/case/data/empty": (0, "STANDARD")})
    sleeps = []

    with caplog.at_level(logging.INFO):
        rcu.warm_if_needed(_PREFIX, "standard_rcu_warm", sleep=sleeps.append)

    assert url_to_fs.fake.reads == []
    assert url_to_fs.fake.closed == ["grpc", "session"]
    assert sleeps == []
    assert not any("settling" in r.message for r in caplog.records)


def test_warm_if_needed_closes_its_instance_when_a_read_fails(url_to_fs):
    url_to_fs.fake = _FakeExtendedGCS(
        {"b/case/data/a": (10, "STANDARD")}, fail_reads=True
    )
    sleeps = []

    with pytest.raises(OSError, match="read of b/case/data/a failed"):
        rcu.warm_if_needed(_PREFIX, "standard_rcu_warm", sleep=sleeps.append)

    assert url_to_fs.fake.closed == ["grpc", "session"]
    assert sleeps == []


def test_warm_if_needed_fails_on_an_empty_prefix(url_to_fs):
    url_to_fs.fake = _FakeExtendedGCS({})

    with pytest.raises(RuntimeError, match="no objects"):
        rcu.warm_if_needed(_PREFIX, "standard_rcu_warm", sleep=lambda s: None)


@pytest.mark.parametrize(
    "bucket_type", ["standard_rcu_z", "hns_rcu_cold", "rapid_cache_warm"]
)
def test_warm_if_needed_leaves_other_types_unread(url_to_fs, bucket_type):
    sleeps = []

    rcu.warm_if_needed(_PREFIX, bucket_type, sleep=sleeps.append)

    assert (url_to_fs.calls, sleeps) == ([], [])
