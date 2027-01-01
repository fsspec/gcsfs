"""Offline HTTP-session lifecycle regressions (no connections opened)."""

import asyncio
import contextlib
import gc
import queue
import threading
import time
import weakref
from unittest import mock

import aiohttp
import fsspec.asyn
import pytest

import gcsfs
from gcsfs.core import GCSFileSystem


@contextlib.contextmanager
def running_loop():
    loop = asyncio.new_event_loop()
    ready = threading.Event()
    loop.call_soon(ready.set)
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()
    assert ready.wait(2)
    try:
        yield loop
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join(2)
        assert not thread.is_alive()
        loop.close()


def on(loop, fn):
    async def invoke():
        return await fn()

    return asyncio.run_coroutine_threadsafe(invoke(), loop).result(2)


@pytest.fixture(autouse=True)
def _guard_offline(monkeypatch):
    monkeypatch.setenv("GCSFS_NO_TELEMETRY", "1")

    async def unexpected_request(*args, **kwargs):
        pytest.fail("HTTP requests are not allowed in these tests")

    monkeypatch.setattr(aiohttp.ClientSession, "_request", unexpected_request)


def test_aclose_without_an_http_session_is_a_noop():
    fs = GCSFileSystem(asynchronous=True, token="anon", skip_instance_cache=True)
    asyncio.run(fs.aclose())
    assert fs._session is None


def test_aclose_after_cancelled_certificate_load_allows_reuse(monkeypatch):
    fs = gcsfs.GCSFileSystem(
        asynchronous=True,
        token="anon",
        endpoint_url="https://unused.invalid",
        skip_instance_cache=True,
    )
    monkeypatch.setattr(fs, "_use_client_cert", True)
    started = asyncio.Event()
    to_thread = asyncio.to_thread

    async def load(func, *args, **kwargs):
        if func is not gcsfs.core._client_cert_ssl_context:
            return await to_thread(func, *args, **kwargs)
        if not started.is_set():
            started.set()
            await asyncio.Future()
        return True

    monkeypatch.setattr(asyncio, "to_thread", load)

    async def cancel_opener():
        opener = asyncio.create_task(fs._set_session())
        await started.wait()
        opener.cancel()
        with pytest.raises(asyncio.CancelledError):
            await opener
        await fs.aclose()

    async def reopen():
        try:
            session = await fs._set_session()
            assert not session.closed
        finally:
            await fs.aclose()

    asyncio.run(cancel_opener())
    asyncio.run(reopen())


def test_aclose_rejects_foreign_certificate_load():
    fs = gcsfs.GCSFileSystem(asynchronous=True, token="anon", skip_instance_cache=True)

    async def start():
        fs._ssl_context_task = asyncio.create_task(asyncio.Event().wait())
        return fs._ssl_context_task

    with asyncio.Runner() as owner:
        task = owner.run(start())
        with pytest.raises(RuntimeError, match="event loop"):
            asyncio.run(fs.aclose())
        assert not task.done()
        owner.run(fs.aclose())
        assert task.cancelled()
        assert fs._ssl_context_task is None


@pytest.mark.parametrize("new_loop", [False, True])
def test_aclose_allows_cached_http_reuse(monkeypatch, new_loop):
    monkeypatch.setattr(gcsfs.GCSFileSystem, "_cache", {})
    monkeypatch.setattr(gcsfs.GCSFileSystem, "_latest", None)

    async def use_session():
        fs = gcsfs.GCSFileSystem(asynchronous=True, token="anon")
        session = await fs._set_session()
        try:
            assert not session.closed
            assert session._loop is asyncio.get_running_loop()
            assert await fs._set_session() is session
        finally:
            await fs.aclose()
        assert session.closed
        return fs, weakref.ref(session)

    with asyncio.Runner() as runner:
        fs, previous = runner.run(use_session())
        if not new_loop:
            cached, _ = runner.run(use_session())
    if new_loop:
        cached, _ = asyncio.run(use_session())

    assert cached is fs
    gc.collect()
    assert previous() is None  # No stale finalizer keeping the session alive.


@pytest.mark.parametrize("borrowed", [False, True])
def test_finalizer_during_last_owner_turn_preserves_shutdown_fallback(borrowed):
    """The owner is running, but it won't execute another queued callback."""
    assert fsspec.asyn.get_loop().is_running()
    owner = asyncio.new_event_loop()

    async def start():
        connector = aiohttp.TCPConnector()
        fs = GCSFileSystem(
            asynchronous=True,
            token="anon",
            skip_instance_cache=True,
            session_kwargs={"connector": connector, "connector_owner": not borrowed},
        )
        return fs, await fs._set_session(), connector

    fs, session, connector = owner.run_until_complete(start())
    fs_ref = weakref.ref(fs)
    stopping = threading.Event()
    release = threading.Event()

    def stop_now():
        owner.stop()
        stopping.set()
        release.wait(10)

    owner.call_soon(stop_now)
    thread = threading.Thread(target=owner.run_forever, daemon=True)
    thread.start()
    try:
        try:
            assert stopping.wait(2) and owner.is_running()
            del fs
            gc.collect()
            assert fs_ref() is None
        finally:
            release.set()
            thread.join(2)
            assert not thread.is_alive()
            owner.close()
        assert session.closed
        assert connector.closed == (not borrowed)
    finally:
        session.detach()
        connector._close()


def test_already_closed_is_noop_and_default_sync_close_stays_synchronous(monkeypatch):
    seen = []
    original = aiohttp.ClientSession.close

    async def close(session):
        seen.append(asyncio.get_running_loop())
        await original(session)

    monkeypatch.setattr(aiohttp.ClientSession, "close", close)
    shared = fsspec.asyn.get_loop()

    fs = GCSFileSystem(token="anon", skip_instance_cache=True)
    assert fs.loop is shared
    session = on(shared, fs._set_session)
    fs_ref = weakref.ref(fs)
    debug = shared.get_debug()
    try:
        shared.set_debug(True)
        del fs
        gc.collect()
        assert fs_ref() is None
        assert session.closed
        GCSFileSystem.close_session(shared, session, asynchronous=False)
        assert seen == [shared]
    finally:
        shared.set_debug(debug)
        if not session.closed:
            on(shared, lambda: original(session))


def test_busy_owner_does_not_force_close_on_the_calling_thread(monkeypatch):
    entered = threading.Event()
    release = threading.Event()
    closed = threading.Event()
    calls = []
    original = aiohttp.TCPConnector._close

    def record_close(self, *args, **kwargs):
        calls.append(threading.get_ident())
        try:
            return original(self, *args, **kwargs)
        finally:
            closed.set()

    def block():
        entered.set()
        release.wait(3)

    async def create():
        return aiohttp.ClientSession(), threading.get_ident()

    with running_loop() as owner:
        session, tid = on(owner, create)
        monkeypatch.setattr(aiohttp.TCPConnector, "_close", record_close)
        try:
            owner.call_soon_threadsafe(block)
            assert entered.wait(1)
            GCSFileSystem.close_session(None, session, asynchronous=True)
            assert not calls
        finally:
            release.set()
        assert closed.wait(2)
        assert calls == [tid]


def test_stop_before_queued_close_creates_no_stranded_task():
    # A stop already in this callback batch makes the next batch unreachable.
    owner = asyncio.new_event_loop()

    async def create():
        return aiohttp.ClientSession()

    session = owner.run_until_complete(create())
    owner.call_soon(owner.stop)
    owner.call_soon(GCSFileSystem.close_session, None, session, True)
    try:
        owner.run_forever()
        assert session.closed
        assert not asyncio.all_tasks(owner)
    finally:
        owner.run_until_complete(session.close())
        owner.close()


@pytest.mark.parametrize("explicit_foreign", [False, True])
def test_dead_owner_uses_shutdown_fallback(monkeypatch, explicit_foreign):
    original = aiohttp.ClientSession.close
    seen = queue.Queue()

    async def close(session):
        seen.put(asyncio.get_running_loop())
        await original(session)

    monkeypatch.setattr(aiohttp.ClientSession, "close", close)

    async def create():
        return aiohttp.ClientSession()

    with running_loop() as dead_owner:
        session = on(dead_owner, create)
    try:
        with running_loop() as foreign:

            async def trigger():
                GCSFileSystem.close_session(
                    foreign if explicit_foreign else None, session, asynchronous=True
                )
                # Give any mistakenly-scheduled task a turn.
                await asyncio.sleep(0)

            on(foreign, trigger)
        assert (
            session.closed and seen.empty()
        ), "should not schedule close on a foreign loop"
    finally:
        if not session.closed:
            session._connector._close()


def test_stopped_owner_preserves_a_borrowed_connector():
    async def create():
        connector = aiohttp.TCPConnector()
        borrower = aiohttp.ClientSession(connector=connector, connector_owner=False)
        owner = aiohttp.ClientSession(connector=connector)
        return borrower, owner, connector

    loop = asyncio.new_event_loop()
    borrower, owner, connector = loop.run_until_complete(create())
    try:
        GCSFileSystem.close_session(None, borrower, asynchronous=True)
        assert borrower.closed
        assert not connector.closed
        assert not owner.closed
    finally:
        loop.run_until_complete(borrower.close())
        loop.run_until_complete(owner.close())
        loop.close()


@pytest.mark.parametrize("borrowed", [False, True])
def test_aclose_finishes_before_owner_loop_stops(borrowed):
    async def create():
        connector = aiohttp.TCPConnector()
        fs = GCSFileSystem(
            asynchronous=True,
            token="anon",
            skip_instance_cache=True,
            session_kwargs={"connector": connector, "connector_owner": not borrowed},
        )
        session = await fs._set_session()
        try:
            await fs.aclose()
            await fs.aclose()
            assert session.closed
            assert connector.closed == (not borrowed)
        finally:
            if not session.closed:
                await session.close()
            if not connector.closed:
                await connector.close()
        return fs, session

    fs, session = asyncio.run(create())
    assert session.closed
    del fs


def test_aclose_rejects_foreign_loop_and_cleans_up_on_owner():
    async def create():
        fs = GCSFileSystem(asynchronous=True, token="anon", skip_instance_cache=True)
        return fs, await fs._set_session()

    with running_loop() as owner:
        fs, session = on(owner, create)
        try:
            with pytest.raises(RuntimeError, match="session's event loop"):
                asyncio.run(fs.aclose())
            assert not session.closed
        finally:
            on(owner, fs.aclose)
        assert session.closed


def test_finalizer_closes_session_on_running_owner_when_fsspec_loop_is_running(
    monkeypatch,
):
    """Exact zarr-python#3487 scenario: fsspec IO loop and caller loop both run."""
    seen = queue.Queue()
    original = aiohttp.ClientSession.close

    async def close(session):
        seen.put(asyncio.get_running_loop())
        await original(session)

    monkeypatch.setattr(aiohttp.ClientSession, "close", close)
    shared = fsspec.asyn.get_loop()

    async def create():
        fs = GCSFileSystem(asynchronous=True, token="anon", skip_instance_cache=True)
        return fs, await fs._set_session()

    with running_loop() as owner:
        assert owner is not shared
        fs, session = on(owner, create)
        fs_ref = weakref.ref(fs)
        try:
            del fs
            gc.collect()
            assert fs_ref() is None
            assert session.closed
            recorded = []
            while not seen.empty():
                recorded.append(seen.get_nowait())
            assert recorded == [owner]
        finally:
            if not session.closed:
                on(owner, lambda: original(session))


@pytest.mark.parametrize("explicit_foreign", [False, True])
def test_close_session_from_running_foreign_loop_targets_running_owner(
    monkeypatch, explicit_foreign
):
    seen = queue.Queue()
    original = aiohttp.ClientSession.close

    async def close(session):
        seen.put(asyncio.get_running_loop())
        # A live transport has a close waiter owned by the original loop.
        waiter = owner.create_future()
        owner.call_soon(waiter.set_result, None)
        await waiter
        await original(session)

    monkeypatch.setattr(aiohttp.ClientSession, "close", close)

    async def create():
        return aiohttp.ClientSession()

    with running_loop() as owner:
        session = on(owner, create)
        try:
            with running_loop() as foreign:

                async def trigger():
                    GCSFileSystem.close_session(
                        foreign if explicit_foreign else None,
                        session,
                        asynchronous=True,
                    )
                    await asyncio.sleep(0)

                on(foreign, trigger)
            assert session.closed
            recorded = []
            while not seen.empty():
                recorded.append(seen.get_nowait())
            assert recorded == [owner]
        finally:
            if not session.closed:
                on(owner, lambda: original(session))


def test_close_session_on_owner_thread_closes_connector_immediately(monkeypatch):
    seen = []
    original = aiohttp.TCPConnector._close

    def close(connector, *args, **kwargs):
        seen.append(asyncio.get_running_loop())
        return original(connector, *args, **kwargs)

    monkeypatch.setattr(aiohttp.TCPConnector, "_close", close)

    async def run():
        owner = asyncio.get_running_loop()
        session = aiohttp.ClientSession()
        try:
            GCSFileSystem.close_session(None, session, asynchronous=True)
            assert session.closed
            assert seen == [owner]
        finally:
            await session.close()

    asyncio.run(run())


def test_aclose_clears_session_so_cached_instance_can_reopen():
    async def run():
        GCSFileSystem.clear_instance_cache()
        try:
            fs1 = GCSFileSystem(asynchronous=True, token="anon")
            s1 = await fs1._set_session()
            await fs1.aclose()
            assert s1.closed
            assert fs1._session is None

            fs2 = GCSFileSystem(asynchronous=True, token="anon")
            assert fs2 is fs1
            s2 = await fs2._set_session()
            assert s2 is not s1
            assert not s2.closed
            await fs2.aclose()
            assert s2.closed
            assert fs2._session is None
        finally:
            GCSFileSystem.clear_instance_cache()

    asyncio.run(run())


def test_aclose_handles_missing_private_loop_attr_and_already_closed():
    class MinimalSession:
        def __init__(self, closed=False):
            self.closed = closed
            self.close_calls = 0

        async def close(self):
            self.close_calls += 1
            self.closed = True

    async def run():
        fs = GCSFileSystem(asynchronous=True, token="anon", skip_instance_cache=True)
        minimal = MinimalSession(closed=False)
        fs._session = minimal
        await fs.aclose()
        assert minimal.closed
        assert minimal.close_calls == 1
        assert fs._session is None

        already_closed = MinimalSession(closed=True)
        fs._session = already_closed
        await fs.aclose()
        assert already_closed.close_calls == 0
        assert fs._session is None

    asyncio.run(run())


def test_slow_owner_close_past_timeout_does_not_force_close_off_loop(monkeypatch):
    original_close = aiohttp.ClientSession.close
    original_connector_close = aiohttp.TCPConnector._close
    close_started = threading.Event()
    release_close = threading.Event()
    connector_close_tids = []

    async def slow_close(session):
        close_started.set()
        while not release_close.is_set():
            await asyncio.sleep(0.01)
        await original_close(session)

    def tracked_connector_close(self, *args, **kwargs):
        connector_close_tids.append(threading.current_thread().ident)
        return original_connector_close(self, *args, **kwargs)

    monkeypatch.setattr(aiohttp.ClientSession, "close", slow_close)
    monkeypatch.setattr(aiohttp.TCPConnector, "_close", tracked_connector_close)

    async def create():
        return aiohttp.ClientSession(), threading.current_thread().ident

    with running_loop() as owner:
        session, owner_tid = on(owner, create)
        try:
            caller_tid = threading.current_thread().ident
            assert caller_tid != owner_tid
            GCSFileSystem.close_session(None, session, asynchronous=True)
            assert close_started.wait(1)
            assert connector_close_tids == []
            release_close.set()
            for _ in range(100):
                if session.closed:
                    break
                time.sleep(0.01)
            assert session.closed
            assert connector_close_tids == [owner_tid]
        finally:
            release_close.set()
            if not session.closed:
                on(owner, lambda: original_close(session))


def test_close_session_falls_back_without_raising_when_owner_close_fails(monkeypatch):
    async def failing_close(_self):
        raise RuntimeError("boom")

    monkeypatch.setattr(aiohttp.ClientSession, "close", failing_close)

    async def create():
        return aiohttp.ClientSession()

    with running_loop() as owner:
        session = on(owner, create)
        connector = session._connector
        try:
            GCSFileSystem.close_session(None, session, asynchronous=True)
            assert session.closed
            assert connector.closed
        finally:
            connector._close()


def test_running_owner_preserves_borrowed_connector():
    async def create():
        connector = aiohttp.TCPConnector()
        borrower = aiohttp.ClientSession(connector=connector, connector_owner=False)
        owner_sess = aiohttp.ClientSession(connector=connector)
        return borrower, owner_sess, connector

    with running_loop() as owner:
        borrower, owner_sess, connector = on(owner, create)
        try:
            GCSFileSystem.close_session(None, borrower, asynchronous=True)
            assert borrower.closed
            assert not connector.closed
            assert not owner_sess.closed
        finally:
            on(owner, owner_sess.close)


def test_aclose_clears_session_before_suspend_for_concurrent_set_session(
    monkeypatch,
):
    original_close = aiohttp.ClientSession.close

    async def run():
        fs = GCSFileSystem(asynchronous=True, token="anon", skip_instance_cache=True)
        s1 = await fs._set_session()
        entered = asyncio.Event()
        release = asyncio.Event()

        async def slow_close(self):
            if self is s1:
                entered.set()
                await release.wait()
            await original_close(self)

        monkeypatch.setattr(aiohttp.ClientSession, "close", slow_close)
        close_task = asyncio.create_task(fs.aclose())
        await entered.wait()
        s2 = await fs._set_session()
        assert s2 is not s1
        assert not s2.closed
        release.set()
        await close_task
        assert s1.closed
        assert fs._session is s2
        await fs.aclose()
        assert s2.closed

    asyncio.run(run())


def test_aclose_cross_loop_cache_reuse_and_error_cleanup(monkeypatch):
    GCSFileSystem.clear_instance_cache()
    try:

        async def first_use():
            fs = GCSFileSystem(asynchronous=True, token="anon")
            s1 = await fs._set_session()
            await fs.aclose()
            assert fs._session is None
            assert fs._session_finalizer is None
            with pytest.raises(RuntimeError, match="Please await _connect"):
                _ = fs.session
            return fs, s1

        fs1, s1 = asyncio.run(first_use())
        assert s1.closed

        async def second_use():
            fs = GCSFileSystem(asynchronous=True, token="anon")
            assert fs is fs1
            s2 = await fs._set_session()
            assert s2 is not s1
            assert not s2.closed

            async def boom(_self):
                raise RuntimeError("close failure")

            with monkeypatch.context() as patch:
                patch.setattr(aiohttp.ClientSession, "close", boom)
                with pytest.raises(RuntimeError, match="close failure"):
                    await fs.aclose()
            assert fs._session is None
            assert fs._session_finalizer is None
            assert s2.closed

        asyncio.run(second_use())
    finally:
        GCSFileSystem.clear_instance_cache()


@pytest.mark.parametrize("borrowed", [False, True])
def test_cancelled_close_does_not_orphan_session(monkeypatch, borrowed):
    async def run():
        connector = aiohttp.TCPConnector()
        fs = GCSFileSystem(
            asynchronous=True,
            token="anon",
            skip_instance_cache=True,
            session_kwargs={"connector": connector, "connector_owner": not borrowed},
        )
        session = await fs._set_session()
        started = asyncio.Event()

        async def pause(_session):
            started.set()
            await asyncio.Future()

        try:
            with monkeypatch.context() as patch:
                patch.setattr(aiohttp.ClientSession, "close", pause)
                task = asyncio.create_task(fs.aclose())
                await started.wait()
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            assert session.closed
            assert connector.closed == (not borrowed)
        finally:
            await session.close()
            await connector.close()

    asyncio.run(run())


def test_close_just_before_stop_leaves_no_pending_task():
    owner = asyncio.new_event_loop()

    async def create():
        return aiohttp.ClientSession()

    session = owner.run_until_complete(create())
    owner.call_soon(GCSFileSystem.close_session, None, session, True)
    owner.call_soon(owner.stop)
    try:
        owner.run_forever()
        assert not asyncio.all_tasks(owner)
        owner.run_until_complete(asyncio.sleep(0))
        assert session.closed
    finally:
        owner.run_until_complete(session.close())
        owner.close()


def test_completed_session_cleanup_does_not_retain_closed_loop(caplog):
    class ImmediateSession:
        closed = False

        async def close(self):
            self.closed = True

    async def trigger():
        session = ImmediateSession()
        session._loop = asyncio.get_running_loop()
        GCSFileSystem.close_session(None, session, asynchronous=True)
        await asyncio.sleep(0)
        return session

    def run():
        owner = asyncio.new_event_loop()
        try:
            session = owner.run_until_complete(trigger())
            assert session.closed
            assert not asyncio.all_tasks(owner)
            return weakref.ref(owner)
        finally:
            owner.close()

    # asyncio's debug "Close %r" record would itself keep the loop alive.
    with caplog.at_level("INFO", logger="asyncio"):
        owner_ref = run()
    gc.collect()
    assert owner_ref() is None


def test_close_session_fallback_branches_when_owner_is_none():
    class MinimalSession:
        def __init__(self):
            self.closed = False
            self.close_loops = []

        async def close(self):
            self.close_loops.append(asyncio.get_running_loop())
            self.closed = True

    with running_loop() as explicit:
        s_explicit = MinimalSession()
        GCSFileSystem.close_session(explicit, s_explicit, asynchronous=True)
        assert s_explicit.closed
        assert s_explicit.close_loops == [explicit]

    async def current_ctx():
        s_cur = MinimalSession()
        GCSFileSystem.close_session(None, s_cur, asynchronous=True)
        await asyncio.sleep(0)  # scheduling callback
        await asyncio.sleep(0)  # close task
        assert s_cur.closed
        assert s_cur.close_loops == [asyncio.get_running_loop()]

    asyncio.run(current_ctx())

    s_shared = MinimalSession()
    shared = fsspec.asyn.get_loop()
    GCSFileSystem.close_session(None, s_shared, asynchronous=False)
    assert s_shared.closed
    assert s_shared.close_loops == [shared]

    s_force = MinimalSession()
    stopped = asyncio.new_event_loop()
    stopped.close()
    GCSFileSystem.close_session(stopped, s_force, asynchronous=True)
    assert not s_force.closed


@pytest.mark.parametrize("previously_closed", [False, True])
def test_aclose_closes_both_grpc_channels_and_http_without_an_rpc(previously_closed):
    import grpc

    from gcsfs.extended_gcsfs import ExtendedGcsFileSystem

    fs = ExtendedGcsFileSystem(
        asynchronous=True,
        token="anon",
        endpoint_url="http://127.0.0.1:1",
        skip_instance_cache=True,
    )

    async def close_http_only():
        session = await fs._set_session()
        await session.close()

    async def run():
        try:
            control = await fs._get_control_plane_client()
            data = await fs._get_grpc_client()
            session = fs.session if previously_closed else await fs._set_session()
            channels = (
                control.transport.grpc_channel,
                data.grpc_client.transport.grpc_channel,
            )
            assert session.closed is previously_closed
            for channel in channels:
                assert channel.get_state(False) != grpc.ChannelConnectivity.SHUTDOWN
        finally:
            await fs.aclose()
        assert session.closed
        assert fs._session is None
        for channel in channels:
            assert channel.get_state(False) == grpc.ChannelConnectivity.SHUTDOWN

    if previously_closed:
        # The closed session still points at the previous event loop.
        asyncio.run(close_http_only())
    asyncio.run(run())


def test_aclose_releases_downloaders_before_grpc_and_allows_reuse(monkeypatch):
    from gcsfs.extended_gcsfs import ExtendedGcsFileSystem

    fs = ExtendedGcsFileSystem(
        asynchronous=True,
        token="anon",
        endpoint_url="http://127.0.0.1:1",
        skip_instance_cache=True,
        mrd_pool_cache_size=2,
    )
    cache = fs._mrd_pool_cache
    events = []

    async def use():
        loop = asyncio.get_running_loop()

        def record(name):
            async def close():
                assert asyncio.get_running_loop() is loop
                events.append(name)

            return close

        data = mock.Mock()
        data.grpc_client.transport.close = record("data")
        control = mock.Mock()
        control.transport.close = record("control")
        mrd = mock.Mock(persisted_size=1, close=record("mrd"))
        info = {"generation": "1", "size": 1, "timeFinalized": "now"}
        monkeypatch.setattr(fs, "_info", mock.AsyncMock(return_value=info))
        monkeypatch.setattr(
            "gcsfs.zb_hns_utils.init_mrd", mock.AsyncMock(return_value=mrd)
        )
        monkeypatch.setattr(
            "gcsfs.extended_gcsfs.AsyncGrpcClient", mock.Mock(return_value=data)
        )
        monkeypatch.setattr(
            "gcsfs.extended_gcsfs.storage_control_v2.StorageControlAsyncClient",
            mock.Mock(return_value=control),
        )
        assert await fs._get_control_plane_client() is control
        pool = await cache.get("bucket", "object", "1", pool_size=1)
        with pytest.raises(RuntimeError, match="open downloaders"):
            await fs.aclose()
        assert fs._storage_control_client is control
        await pool.close()
        assert fs.grpc_client is data
        session = await fs._set_session()
        await fs.aclose()
        await fs.aclose()
        assert session.closed
        assert fs._grpc_client is fs._storage_control_client is None
        assert fs._mrd_pool_cache is cache

    asyncio.run(use())
    asyncio.run(use())
    assert events == ["mrd", "control", "data"] * 2


@pytest.mark.parametrize("control_only", [False, True])
def test_aclose_rejects_foreign_grpc_loop_before_closing_anything(
    monkeypatch, control_only
):
    from gcsfs.extended_gcsfs import ExtendedGcsFileSystem

    fs = ExtendedGcsFileSystem(
        asynchronous=True,
        token="anon",
        endpoint_url="http://127.0.0.1:1",
        skip_instance_cache=True,
    )
    client = mock.Mock()
    close = mock.AsyncMock()
    if control_only:
        client.transport.close = close
        monkeypatch.setattr(
            "gcsfs.extended_gcsfs.storage_control_v2.StorageControlAsyncClient",
            mock.Mock(return_value=client),
        )
        create = fs._get_control_plane_client
    else:
        client.grpc_client.transport.close = close
        monkeypatch.setattr(
            "gcsfs.extended_gcsfs.AsyncGrpcClient", mock.Mock(return_value=client)
        )
        create = fs._get_grpc_client

    with running_loop() as owner:
        assert on(owner, create) is client
        with pytest.raises(RuntimeError, match="event loop"):
            asyncio.run(fs.aclose())
        close.assert_not_awaited()
        on(owner, fs.aclose)
        close.assert_awaited_once()


def test_aclose_attempts_other_resources_on_failure_and_can_retry(monkeypatch):
    from gcsfs.extended_gcsfs import ExtendedGcsFileSystem

    async def run():
        fs = ExtendedGcsFileSystem(
            asynchronous=True,
            token="anon",
            endpoint_url="http://127.0.0.1:1",
            skip_instance_cache=True,
        )
        session = await fs._set_session()
        client = mock.Mock()
        client.grpc_client.transport.close = mock.AsyncMock(
            side_effect=[RuntimeError("busy"), None]
        )
        monkeypatch.setattr(
            "gcsfs.extended_gcsfs.AsyncGrpcClient", mock.Mock(return_value=client)
        )
        await fs._get_grpc_client()
        with pytest.raises(RuntimeError, match="busy"):
            await fs.aclose()
        assert session.closed
        assert fs._grpc_client is client
        await fs.aclose()
        assert fs._grpc_client is None

    asyncio.run(run())


@pytest.mark.parametrize("borrowed", [False, True])
def test_runner_shutdown_closes_session_even_if_task_never_starts(borrowed):
    async def last_turn():
        connector = aiohttp.TCPConnector()
        session = aiohttp.ClientSession(
            connector=connector, connector_owner=not borrowed
        )
        GCSFileSystem.close_session(None, session, asynchronous=True)
        # Return without yielding. The runner cancels pending tasks at exit.
        return session, connector

    session, connector = asyncio.run(last_turn())
    try:
        assert session.closed
        assert connector.closed == (not borrowed)
    finally:
        session.detach()
        connector._close()


def test_no_empty_cache_close_queued_after_explicit_shutdown(monkeypatch):
    from gcsfs.extended_gcsfs import ExtendedGcsFileSystem

    async def run():
        fs = ExtendedGcsFileSystem(
            asynchronous=True, token="anon", skip_instance_cache=True
        )
        await fs.aclose()
        cache = fs._mrd_pool_cache
        close = mock.AsyncMock(wraps=cache.close)
        monkeypatch.setattr(cache, "close", close)
        ref = weakref.ref(fs)
        del fs
        gc.collect()
        assert ref() is None
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        close.assert_not_called()

    asyncio.run(run())


@pytest.mark.parametrize("stage", ["mrd", "control", "data", "http"])
def test_cancelled_aclose_finishes_in_order_once(monkeypatch, stage):
    from gcsfs.extended_gcsfs import ExtendedGcsFileSystem

    async def run():
        fs = ExtendedGcsFileSystem(
            asynchronous=True,
            token="anon",
            skip_instance_cache=True,
            mrd_pool_cache_size=1,
        )
        entered = asyncio.Event()
        release = asyncio.Event()
        events = []

        async def record(name):
            if name == stage:
                entered.set()
                await release.wait()
            events.append(name)

        control = mock.Mock()
        control.transport.close = lambda: record("control")
        data = mock.Mock()
        data.grpc_client.transport.close = lambda: record("data")
        mrd = mock.Mock(persisted_size=1, close=lambda: record("mrd"))
        fs._storage_control_client = control
        fs._grpc_client = data
        fs._control_loop = fs._grpc_loop = asyncio.get_running_loop()
        info = {"generation": "1", "size": 1, "timeFinalized": "now"}
        monkeypatch.setattr(fs, "_info", mock.AsyncMock(return_value=info))
        monkeypatch.setattr(
            "gcsfs.zb_hns_utils.init_mrd", mock.AsyncMock(return_value=mrd)
        )
        pool = await fs._mrd_pool_cache.get("bucket", "object", "1", pool_size=1)
        await pool.close()
        session = await fs._set_session()
        original = aiohttp.ClientSession.close

        async def close_http(self):
            if self is session:
                await record("http")
            await original(self)

        monkeypatch.setattr(aiohttp.ClientSession, "close", close_http)
        first = asyncio.create_task(fs.aclose())
        await entered.wait()
        first.cancel("first")
        await asyncio.sleep(0)
        first.cancel("second")
        other = asyncio.create_task(fs.aclose())
        await asyncio.sleep(0)
        waiting = not first.done() and not other.done()
        release.set()
        try:
            with pytest.raises(asyncio.CancelledError, match="first"):
                await first
        finally:
            await other
        assert waiting
        assert events == ["mrd", "control", "data", "http"]
        assert session.closed
        assert fs._grpc_client is fs._storage_control_client is None
        await fs.aclose()
        assert (await fs._set_session()) is not session
        await fs.aclose()

    asyncio.run(run())


def test_cancelled_aclose_reports_late_failure_and_can_retry():
    from gcsfs.extended_gcsfs import ExtendedGcsFileSystem

    async def run():
        fs = ExtendedGcsFileSystem(
            asynchronous=True, token="anon", skip_instance_cache=True
        )
        session = await fs._set_session()
        entered = asyncio.Event()
        release = asyncio.Event()

        async def fail():
            entered.set()
            await release.wait()
            raise RuntimeError("late close error")

        client = mock.Mock()
        client.grpc_client.transport.close = fail
        fs._grpc_client = client
        fs._grpc_loop = asyncio.get_running_loop()
        task = asyncio.create_task(fs.aclose())
        await entered.wait()
        task.cancel()
        await asyncio.sleep(0)
        release.set()
        with pytest.raises(asyncio.CancelledError) as caught:
            await task
        assert isinstance(caught.value.__cause__, RuntimeError)
        assert session.closed and fs._grpc_client is client
        client.grpc_client.transport.close = mock.AsyncMock()
        await fs.aclose()
        client.grpc_client.transport.close.assert_awaited_once()
        assert fs._grpc_client is None

    asyncio.run(run())


def test_cancelled_downloader_is_reported_after_other_clients_close():
    from gcsfs.extended_gcsfs import ExtendedGcsFileSystem

    async def run():
        fs = ExtendedGcsFileSystem(
            asynchronous=True, token="anon", skip_instance_cache=True
        )
        session = await fs._set_session()
        client = mock.Mock()
        client.grpc_client.transport.close = mock.AsyncMock()
        fs._grpc_client = client
        fs._grpc_loop = asyncio.get_running_loop()
        cache = fs._mrd_pool_cache
        key = ("bucket", "object", "1", None)
        cache._incref(key)
        mrd = mock.Mock(close=mock.AsyncMock(side_effect=asyncio.CancelledError))
        await cache.release(key, [mrd])
        with pytest.raises(asyncio.CancelledError):
            await fs.aclose()
        client.grpc_client.transport.close.assert_awaited_once()
        assert session.closed

    asyncio.run(run())


def test_aclose_cannot_join_http_teardown_from_a_foreign_loop(monkeypatch):
    from gcsfs.extended_gcsfs import ExtendedGcsFileSystem

    fs = ExtendedGcsFileSystem(
        asynchronous=True, token="anon", skip_instance_cache=True
    )
    entered = threading.Event()
    release = asyncio.Event()
    original = aiohttp.ClientSession.close

    async def pause(session):
        entered.set()
        await release.wait()
        await original(session)

    with running_loop() as owner:
        session = on(owner, fs._set_session)
        monkeypatch.setattr(aiohttp.ClientSession, "close", pause)
        closing = asyncio.run_coroutine_threadsafe(fs.aclose(), owner)
        try:
            assert entered.wait(2)
            assert fs._session is None
            with pytest.raises(RuntimeError, match="event loop"):
                asyncio.run(fs.aclose())
        finally:
            owner.call_soon_threadsafe(release.set)
            closing.result(2)
        assert session.closed


def test_stopping_owner_keeps_queued_connector_available_for_cleanup():
    owner = asyncio.new_event_loop()
    owner.set_debug(True)
    stopped = threading.Event()
    release = threading.Event()

    async def create():
        session = aiohttp.ClientSession()
        waiter = owner.create_future()
        waiter.add_done_callback(lambda _: None)
        # Simulate a connector with a loop-bound waiter without opening a socket.
        session.connector._waiters[None] = {waiter: None}
        return session, waiter

    def stop():
        owner.stop()
        stopped.set()
        release.wait(5)

    session, waiter = owner.run_until_complete(create())
    connector = session.connector
    owner.call_soon(stop)
    thread = threading.Thread(target=owner.run_forever, daemon=True)
    thread.start()
    try:
        try:
            assert stopped.wait(2)
            GCSFileSystem.close_session(None, session, asynchronous=True)
            assert not session.closed and session.connector is connector
        finally:
            release.set()
            thread.join(2)
            assert not thread.is_alive()
            owner.run_until_complete(asyncio.sleep(0))
        assert session.closed and connector.closed
    finally:
        connector._close()
        owner.close()


@pytest.mark.parametrize("kind", ["connection", "resolver"])
def test_closed_owner_with_pending_waiter_callbacks(kind):
    owner = asyncio.new_event_loop()

    async def create():
        session = aiohttp.ClientSession()
        waiters = [owner.create_future(), owner.create_future()]
        for waiter in waiters:
            waiter.add_done_callback(lambda _: None)
        connector = session.connector
        if kind == "connection":
            connector._waiters[None] = dict.fromkeys(waiters)
        elif hasattr(connector, "_throttle_dns_futures"):
            connector._throttle_dns_futures[("unused.invalid", 443)] = set(waiters)
        else:
            await session.close()
            pytest.skip("aiohttp does not use DNS throttle futures")
        return session, waiters

    try:
        session, waiters = owner.run_until_complete(create())
    finally:
        owner.close()
    try:
        GCSFileSystem.close_session(None, session, asynchronous=True)
        assert session.closed and all(waiter.cancelled() for waiter in waiters)
    finally:
        session.detach()


@pytest.mark.parametrize("borrowed", [True, False])
def test_owner_stops_in_the_batch_that_would_start_cleanup(borrowed):
    owner = asyncio.new_event_loop()

    async def create():
        connector = aiohttp.TCPConnector()
        session = aiohttp.ClientSession(
            connector=connector, connector_owner=not borrowed
        )
        return session, connector

    session, connector = owner.run_until_complete(create())
    owner.call_soon(GCSFileSystem.close_session, None, session, True)
    owner.call_soon(owner.call_soon, owner.stop)
    try:
        owner.run_forever()
        # Inspect before restarting the owner. Even one extra turn hides the race.
        assert not asyncio.all_tasks(owner)
        assert session.closed and connector.closed == (not borrowed)
    finally:
        owner.run_until_complete(session.close())
        owner.run_until_complete(connector.close())
        owner.close()


def _advance_loop_time(monkeypatch, seconds):
    # Advance deadlines only after the caller has reached the intended state.
    # Keep the clock ticking so a broken shutdown still hits the test timeout.
    loop = asyncio.get_running_loop()
    now = loop.time
    monkeypatch.setattr(loop, "time", lambda: now() + seconds)


@pytest.mark.parametrize("stage", ["downloaders", "control", "data", "http"])
def test_stalled_close_allows_other_resources_to_finish(monkeypatch, stage):
    from gcsfs.extended_gcsfs import ExtendedGcsFileSystem

    async def run():
        fs = ExtendedGcsFileSystem(
            asynchronous=True, token="anon", skip_instance_cache=True, timeout=10
        )
        session = await fs._set_session()
        entered = asyncio.Event()
        release = asyncio.Event()
        attempts = []

        async def close(name):
            attempts.append(name)
            if name == stage and not release.is_set():
                entered.set()
                await release.wait()

        control, data = mock.Mock(), mock.Mock()
        control.transport.close = lambda: close("control")
        data.grpc_client.transport.close = lambda: close("data")
        fs._storage_control_client = control
        fs._grpc_client = data
        fs._grpc_loop = fs._control_loop = asyncio.get_running_loop()
        cache = fs._mrd_pool_cache
        key = ("bucket", "object", "1", None)
        cache._incref(key)
        await cache.release(key, [mock.Mock(close=lambda: close("downloaders"))])
        original = aiohttp.ClientSession.close

        async def close_http(current):
            if current is session:
                await close("http")
            await original(current)

        monkeypatch.setattr(aiohttp.ClientSession, "close", close_http)
        first = asyncio.create_task(fs.aclose())
        second = asyncio.create_task(fs.aclose())
        try:
            await asyncio.wait_for(entered.wait(), 2)
            first.cancel("first")
            await asyncio.sleep(0)
            first.cancel("second")
            _advance_loop_time(monkeypatch, fs.timeout)
            _, pending = await asyncio.wait({first, second}, timeout=1)
            assert not pending, "shutdown still waiting for stalled transport"
            with pytest.raises(asyncio.CancelledError, match="first") as caught:
                await first
            assert isinstance(caught.value.__cause__, TimeoutError)
            with pytest.raises(TimeoutError):
                await second
            assert attempts == ["downloaders", "control", "data", "http"]
            assert (fs._storage_control_client is control) == (stage == "control")
            assert (fs._grpc_client is data) == (stage == "data")
            assert session.closed
        finally:
            release.set()
            await asyncio.gather(first, second, return_exceptions=True)
            await fs.aclose()
        assert fs._storage_control_client is fs._grpc_client is None
        assert attempts[4:] == ([stage] if stage in ("control", "data") else [])

    asyncio.run(run())


@pytest.mark.parametrize("cancel_repeatedly", [False, True])
def test_stalled_transport_that_suppresses_cancel_keeps_single_close(
    monkeypatch, cancel_repeatedly
):
    from gcsfs.extended_gcsfs import ExtendedGcsFileSystem

    async def run():
        fs = ExtendedGcsFileSystem(
            asynchronous=True, token="anon", skip_instance_cache=True, timeout=10
        )
        entered = asyncio.Event()
        release = asyncio.Event()
        suppressed = asyncio.Event()

        async def stall():
            entered.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                suppressed.set()
                await release.wait()

        client = mock.Mock()
        client.transport.close = mock.AsyncMock(side_effect=stall)
        fs._storage_control_client = client
        fs._control_loop = asyncio.get_running_loop()
        first = asyncio.create_task(fs.aclose())
        try:
            await asyncio.wait_for(entered.wait(), 2)
            if cancel_repeatedly:
                first.cancel("first")
            _advance_loop_time(monkeypatch, fs.timeout)
            await asyncio.wait_for(suppressed.wait(), 2)
            # Another cancellation three stages in must not restart the
            # four-stage deadline or release the caller early.
            _advance_loop_time(monkeypatch, 2 * fs.timeout)
            if cancel_repeatedly:
                first.cancel("again")
            await asyncio.sleep(0)
            assert not first.done()
            _advance_loop_time(monkeypatch, fs.timeout)
            if cancel_repeatedly:
                loop = asyncio.get_running_loop()
                deadline = loop.time() + 1
                while not first.done() and loop.time() < deadline:
                    await asyncio.sleep(0)
                    first.cancel("again")
                assert first.done(), "repeated cancellation defeated the deadline"
                with pytest.raises(asyncio.CancelledError, match="first") as caught:
                    await first
                assert isinstance(caught.value.__cause__, TimeoutError)
            else:
                _, pending = await asyncio.wait({first}, timeout=1)
                assert not pending, "uncooperative close blocked its caller"
                with pytest.raises(TimeoutError):
                    await first
            retry = asyncio.create_task(fs.aclose())
            await asyncio.sleep(0)
            assert not retry.done()
            client.transport.close.assert_awaited_once()
        finally:
            release.set()
            await asyncio.gather(first, return_exceptions=True)
        await retry
        client.transport.close.assert_awaited_once()
        assert fs._storage_control_client is None

    asyncio.run(run())


def test_cached_session_closed_externally_can_reopen():
    async def run():
        fs = GCSFileSystem(asynchronous=True, token="anon", skip_instance_cache=True)
        old = await fs._set_session()
        finalizer = fs._session_finalizer
        await old.close()
        try:
            new = await fs._set_session()
            assert not finalizer.alive
            assert new is not old and not new.closed
        finally:
            await fs.aclose()

    asyncio.run(run())
