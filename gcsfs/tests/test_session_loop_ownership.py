"""Offline HTTP-session lifecycle regressions (no connections opened)."""

import asyncio
import contextlib
import gc
import queue
import threading
import time
import weakref

import aiohttp
import fsspec.asyn
import pytest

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


def test_aclose_session_without_an_http_session_is_a_noop():
    fs = GCSFileSystem(asynchronous=True, token="anon", skip_instance_cache=True)
    asyncio.run(fs.aclose_session())
    assert fs._session is None


@pytest.mark.parametrize("borrowed", [False, True])
def test_finalizer_during_last_owner_turn_preserves_shutdown_fallback(
    monkeypatch, borrowed
):
    """The owner is running, but it won't execute another queued callback."""
    monkeypatch.setattr(fsspec.asyn, "loop", [None])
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

    async def create():
        return aiohttp.ClientSession()

    session = on(shared, create)
    GCSFileSystem.close_session(None, session, asynchronous=False)
    assert session.closed
    GCSFileSystem.close_session(None, session, asynchronous=False)
    assert seen == [shared]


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
def test_aclose_session_finishes_before_owner_loop_stops(borrowed):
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
            await fs.aclose_session()
            await fs.aclose_session()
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


def test_aclose_session_rejects_foreign_loop_and_cleans_up_on_owner():
    async def create():
        fs = GCSFileSystem(asynchronous=True, token="anon", skip_instance_cache=True)
        return fs, await fs._set_session()

    with running_loop() as owner:
        fs, session = on(owner, create)
        try:
            with pytest.raises(RuntimeError, match="session's event loop"):
                asyncio.run(fs.aclose_session())
            assert not session.closed
        finally:
            on(owner, fs.aclose_session)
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


def test_close_session_on_owner_thread_schedules_task_without_deadlock(monkeypatch):
    seen = []
    original = aiohttp.ClientSession.close

    async def close(session):
        seen.append(asyncio.get_running_loop())
        await original(session)

    monkeypatch.setattr(aiohttp.ClientSession, "close", close)

    async def run():
        owner = asyncio.get_running_loop()
        session = aiohttp.ClientSession()
        try:
            GCSFileSystem.close_session(None, session, asynchronous=True)
            for _ in range(20):
                if session.closed:
                    break
                await asyncio.sleep(0.01)
            assert session.closed
            assert seen == [owner]
        finally:
            if not session.closed:
                await original(session)

    asyncio.run(run())


def test_aclose_session_clears_session_so_cached_instance_can_reopen():
    async def run():
        GCSFileSystem.clear_instance_cache()
        try:
            fs1 = GCSFileSystem(asynchronous=True, token="anon")
            s1 = await fs1._set_session()
            await fs1.aclose_session()
            assert s1.closed
            assert fs1._session is None

            fs2 = GCSFileSystem(asynchronous=True, token="anon")
            assert fs2 is fs1
            s2 = await fs2._set_session()
            assert s2 is not s1
            assert not s2.closed
            await fs2.aclose_session()
            assert s2.closed
            assert fs2._session is None
        finally:
            GCSFileSystem.clear_instance_cache()

    asyncio.run(run())


def test_aclose_session_handles_missing_private_loop_attr_and_already_closed():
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
        await fs.aclose_session()
        assert minimal.closed
        assert minimal.close_calls == 1
        assert fs._session is None

        already_closed = MinimalSession(closed=True)
        fs._session = already_closed
        await fs.aclose_session()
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


def test_aclose_session_clears_session_before_suspend_for_concurrent_set_session(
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
        close_task = asyncio.create_task(fs.aclose_session())
        await entered.wait()
        s2 = await fs._set_session()
        assert s2 is not s1
        assert not s2.closed
        release.set()
        await close_task
        assert s1.closed
        assert fs._session is s2
        await fs.aclose_session()
        assert s2.closed

    asyncio.run(run())


def test_aclose_session_cross_loop_cache_reuse_and_error_cleanup(monkeypatch):
    GCSFileSystem.clear_instance_cache()
    try:

        async def first_use():
            fs = GCSFileSystem(asynchronous=True, token="anon")
            s1 = await fs._set_session()
            await fs.aclose_session()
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

            monkeypatch.setattr(s2, "close", boom.__get__(s2, type(s2)))
            with pytest.raises(RuntimeError, match="close failure"):
                await fs.aclose_session()
            assert fs._session is None
            assert fs._session_finalizer is None
            await aiohttp.ClientSession.close(s2)

        asyncio.run(second_use())
    finally:
        GCSFileSystem.clear_instance_cache()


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
        await asyncio.sleep(0)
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
