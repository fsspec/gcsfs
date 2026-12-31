import asyncio
import collections
import logging
import threading
from types import SimpleNamespace

import fsspec
import pytest

import gcsfs
from gcsfs.extended_gcsfs import ExtendedGcsFileSystem
from gcsfs.tests.perf._common import gcs_helpers


class _FakeSession:
    def __init__(self, events, *, closed=False, fail=None):
        self._events = events
        self.closed = closed
        self._fail = fail

    async def close(self):
        if self._fail is not None:
            raise self._fail
        self.closed = True
        self._events.append("session")


class _FakeMRD:
    async def close(self):
        pass


@pytest.mark.parametrize(
    "fs_attrs, bucket_type, size_bytes, expected",
    [
        (
            {"parallel_upload": True, "parallel_upload_threshold": True},
            "regional",
            0,
            True,
        ),
        (
            {"parallel_upload": True, "parallel_upload_threshold": False},
            "regional",
            0,
            True,
        ),
        (
            {"parallel_upload": True, "parallel_upload_threshold": 10},
            "regional",
            True,
            True,
        ),
        (
            {"parallel_upload": True, "parallel_upload_threshold": 10},
            "regional",
            False,
            True,
        ),
        (
            {"parallel_upload": True, "parallel_upload_threshold": 10},
            "regional",
            None,
            True,
        ),
        ({"parallel_upload": True}, None, 100, True),
        # Only exact standard_rcu_z / hns_rcu_z bucket types follow RCU-Z routing.
        (
            {"parallel_upload": True, "finalize_on_close": False},
            "regional_rcu_z",
            100,
            True,
        ),
    ],
)
def test_parallel_upload_used_edge_cases(fs_attrs, bucket_type, size_bytes, expected):
    assert (
        gcs_helpers.parallel_upload_used(
            SimpleNamespace(**fs_attrs), bucket_type, size_bytes
        )
        is expected
    )


def test_close_fs_logs_grpc_and_session_errors_and_skips_inactive_sessions(caplog):
    events = []
    loop = fsspec.asyn.get_loop()

    async def fail_grpc():
        raise RuntimeError("grpc close failed")

    fs = SimpleNamespace(
        loop=loop,
        _close_resources=fail_grpc,
        _session=_FakeSession(events),
    )
    with caplog.at_level(logging.WARNING):
        gcs_helpers.close_fs(fs)

    assert events == ["session"]
    assert fs._session.closed is True
    assert any("grpc close failed" in rec.message for rec in caplog.records)

    caplog.clear()
    fs_err = SimpleNamespace(
        loop=loop,
        _session=_FakeSession(events, fail=RuntimeError("session close failed")),
    )
    with caplog.at_level(logging.WARNING):
        gcs_helpers.close_fs(fs_err)
    assert any("session close failed" in rec.message for rec in caplog.records)

    events.clear()
    gcs_helpers.close_fs(SimpleNamespace(loop=loop, _session=None))
    gcs_helpers.close_fs(
        SimpleNamespace(loop=loop, _session=_FakeSession(events, closed=True))
    )
    assert events == []

    # Unconnected async GCSFileSystem raises on .session, so close_fs must read _session.
    async_fs = gcsfs.GCSFileSystem(
        token="anon", asynchronous=True, skip_instance_cache=True
    )
    with pytest.raises(RuntimeError):
        _ = async_fs.session
    gcs_helpers.close_fs(async_fs)


def test_close_fs_stopped_loop_does_not_hang_and_falls_back():
    events = []
    stopped_calls = []
    errors = []

    async def close_resources():
        events.append("grpc")

    stopped_loop = asyncio.new_event_loop()
    try:
        session = _FakeSession(events)
        fs = SimpleNamespace(
            loop=stopped_loop,
            _close_resources=close_resources,
            _session=session,
            close_session=lambda lp, sess: stopped_calls.append((lp, sess)),
        )

        def _run():
            try:
                gcs_helpers.close_fs(fs)
            except BaseException as exc:
                errors.append(exc)

        thread = threading.Thread(target=_run, daemon=True)
        thread.start()
        thread.join(timeout=2.0)
        if thread.is_alive():
            stopped_loop.run_until_complete(asyncio.sleep(0))
            thread.join(timeout=2.0)
            pytest.fail("close_fs hung on a stopped, unclosed event loop")
    finally:
        stopped_loop.close()

    assert errors == []
    assert events == []
    assert stopped_calls == [(stopped_loop, session)]


@pytest.mark.parametrize("attr", gcs_helpers._GRPC_CLIENT_ATTRS)
def test_close_fs_warns_on_stopped_loop_with_open_grpc_client(caplog, attr):
    async def close_resources():
        pass

    stopped_loop = asyncio.new_event_loop()
    try:
        fs = SimpleNamespace(
            loop=stopped_loop,
            _close_resources=close_resources,
            _session=None,
            **{attr: object()},
        )
        with caplog.at_level(logging.WARNING):
            gcs_helpers.close_fs(fs)
    finally:
        stopped_loop.close()

    assert any("event loop is not running" in rec.message for rec in caplog.records)


def test_close_fs_stopped_loop_mrd_pool_cache_states(caplog):
    stopped_loop = asyncio.new_event_loop()
    fs = ExtendedGcsFileSystem(
        token="anon", skip_instance_cache=True, loop=stopped_loop
    )
    try:
        assert fs.loop is stopped_loop
        # Fresh ExtendedGcsFileSystem has an empty, open MRDPoolCache -> no warning.
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            gcs_helpers.close_fs(fs)
        assert caplog.records == []

        # Non-empty MRDPoolCache on a stopped loop -> warns.
        fs._mrd_pool_cache._mrd_queues[("b", "o", "1", None)] = collections.deque(
            [_FakeMRD()]
        )
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            gcs_helpers.close_fs(fs)
        assert any("event loop is not running" in rec.message for rec in caplog.records)

        # Already-closed MRDPoolCache (with _mrd_pool_cache still set) -> no warning.
        stopped_loop.run_until_complete(fs._mrd_pool_cache.close())
        assert fs._mrd_pool_cache is not None and fs._mrd_pool_cache._closed is True
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            gcs_helpers.close_fs(fs)
        assert caplog.records == []
    finally:
        if not fs._mrd_pool_cache._closed:
            stopped_loop.run_until_complete(fs._mrd_pool_cache.close())
        stopped_loop.close()


def test_close_fs_passes_timeout_and_warns_on_non_coroutine_session_close(
    monkeypatch, caplog
):
    real_sync = fsspec.asyn.sync
    sync_calls = []

    def tracking_sync(loop, func, *args, timeout=None, **kwargs):
        sync_calls.append((func.__name__, timeout))
        return real_sync(loop, func, *args, timeout=timeout, **kwargs)

    async def _close_resources():
        pass

    monkeypatch.setattr(fsspec.asyn, "sync", tracking_sync)
    events = []
    fallback_calls = []
    fs = SimpleNamespace(
        loop=fsspec.asyn.get_loop(),
        _close_resources=_close_resources,
        _session=_FakeSession(events),
        close_session=lambda lp, sess: fallback_calls.append((lp, sess)),
    )
    gcs_helpers.close_fs(fs)
    assert sync_calls == [("_close_resources", 5.0), ("close", 5.0)]
    assert fallback_calls == []

    # Running loop with non-coroutine session.close warns and skips close_session.
    sync_calls.clear()
    fs_sync_close = SimpleNamespace(
        loop=fsspec.asyn.get_loop(),
        _session=SimpleNamespace(closed=False, close=lambda: None),
        close_session=lambda lp, sess: fallback_calls.append((lp, sess)),
    )
    with caplog.at_level(logging.WARNING):
        gcs_helpers.close_fs(fs_sync_close)
    assert sync_calls == []
    assert fallback_calls == []
    assert any(
        "session.close is not a coroutine function on a running loop" in rec.message
        for rec in caplog.records
    )
