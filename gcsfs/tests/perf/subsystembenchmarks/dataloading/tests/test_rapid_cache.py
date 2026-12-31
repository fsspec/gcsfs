import io

import pytest

from gcsfs.retry import HttpError
from gcsfs.tests.perf._common.rcu_test_fakes import FakeClock
from gcsfs.tests.perf.subsystembenchmarks.dataloading import rapid_cache


class _FakeCacheFS:
    def __init__(
        self,
        states=("CREATING", "RUNNING"),
        files=None,
        fail_disable=False,
        create_error=None,
        operations=None,
    ):
        self.calls = []
        self._states = list(states)
        self._files = dict(files or {})
        self._fail_disable = fail_disable
        self._create_error = create_error
        self._operations = dict(operations or {})
        self.opened = []

    def call(self, method, path, *args, json=None, json_out=False):
        self.calls.append((method, path, args, json, json_out))
        if method == "POST" and path == "b/{}/anywhereCaches":
            if self._create_error is not None:
                raise self._create_error
            return {"state": "CREATING", "zone": json["zone"]}
        if method == "GET" and path == "b/{}/anywhereCaches/{}":
            state = self._states.pop(0) if len(self._states) > 1 else self._states[0]
            if isinstance(state, Exception):
                raise state
            if isinstance(state, dict):
                return state
            return {"state": state}
        if method == "GET" and path == "b/{}/operations/{}":
            op_id = args[1]
            outcome = self._operations[op_id]
            if isinstance(outcome, Exception):
                raise outcome
            return outcome
        if method == "POST" and path == "b/{}/anywhereCaches/{}/disable":
            if self._fail_disable:
                raise RuntimeError("disable failed")
            return {"state": "DISABLED"}
        raise AssertionError(f"unexpected call: {method} {path} {args}")

    def find(self, prefix):
        return sorted(self._files.keys())

    def open(self, path, mode="rb"):
        self.opened.append((path, mode))
        return io.BytesIO(self._files[path])


def test_is_rapid_cache_and_ingest_on_write():
    assert rapid_cache.is_rapid_cache_bucket_type("rapid_cache_cold") is True
    assert rapid_cache.is_rapid_cache_bucket_type("rapid_cache_warm") is True
    assert rapid_cache.is_rapid_cache_bucket_type("regional") is False
    assert rapid_cache.ingest_on_write_for("rapid_cache_cold") is False
    assert rapid_cache.ingest_on_write_for("rapid_cache_warm") is True


def test_create_posts_anywhere_cache_body():
    fs = _FakeCacheFS()
    rapid_cache.create(fs, "my-bucket", "us-central1-a", ingest_on_write=True)
    assert fs.calls == [
        (
            "POST",
            "b/{}/anywhereCaches",
            ("my-bucket",),
            {"zone": "us-central1-a", "ingestOnWrite": True},
            True,
        )
    ]


def test_create_tolerates_409_and_reraises_other_http_errors():
    fs_409 = _FakeCacheFS(
        create_error=HttpError({"code": 409, "message": "already exists"})
    )
    assert (
        rapid_cache.create(fs_409, "my-bucket", "us-central1-a", ingest_on_write=True)
        is None
    )

    fs_500 = _FakeCacheFS(
        create_error=HttpError({"code": 500, "message": "internal error"})
    )
    with pytest.raises(HttpError):
        rapid_cache.create(fs_500, "my-bucket", "us-central1-a", ingest_on_write=True)


def _wait(fs, *, clock=None, **kw):
    clock = FakeClock() if clock is None else clock
    defaults = {"timeout": 60, "poll": 5, "sleep": clock.sleep, "clock": clock}
    defaults.update(kw)
    return rapid_cache.wait_running(fs, "my-bucket", "us-central1-a", **defaults)


@pytest.mark.parametrize(
    "states, op_outcome, expected_sleeps, expected_op_polls",
    [
        pytest.param(
            ["CREATING", "CREATING", "RUNNING"], None, [5, 5], 0, id="creating"
        ),
        pytest.param(
            [FileNotFoundError("404 Not Found"), "CREATING", "RUNNING"],
            None,
            [5, 5],
            0,
            id="initial-404",
        ),
        pytest.param(
            [
                {"state": None},
                {},
                {"state": "PENDING"},
                {"state": "RUNNING", "zone": "us-central1-a"},
            ],
            None,
            [5, 5, 5],
            0,
            id="none-and-pending",
        ),
        pytest.param(
            [FileNotFoundError("404 Not Found"), "RUNNING"],
            {"done": False},
            [5],
            1,
            id="404-polls-lro-once",
        ),
        pytest.param(
            [FileNotFoundError("404 Not Found"), "CREATING", "RUNNING"],
            {"done": False},
            [5, 5],
            2,
            id="404-and-creating-pending-lro",
        ),
        pytest.param(
            [FileNotFoundError("404 Not Found"), "CREATING", "RUNNING"],
            HttpError({"code": 503, "message": "transient"}),
            [5, 5],
            2,
            id="404-transient-lro-503",
        ),
    ],
)
def test_wait_running_polls_until_running(
    states, op_outcome, expected_sleeps, expected_op_polls
):
    fs = _FakeCacheFS(
        states=states,
        operations={"op-9": op_outcome} if op_outcome is not None else None,
    )
    clock = FakeClock()
    operation = (
        {"name": "projects/_/buckets/my-bucket/operations/op-9"}
        if op_outcome is not None
        else None
    )
    resp = _wait(fs, clock=clock, operation=operation)
    assert resp["state"] == "RUNNING"
    assert clock.sleeps == expected_sleeps
    op_polls = sum(1 for c in fs.calls if c[1] == "b/{}/operations/{}")
    assert op_polls == expected_op_polls


def test_wait_running_fails_fast_on_terminal_state():
    fs = _FakeCacheFS(states=["DISABLED"])
    with pytest.raises(RuntimeError, match="DISABLED"):
        _wait(fs)


@pytest.mark.parametrize(
    "states, match",
    [
        pytest.param(["CREATING"], "my-bucket.*us-central1-a", id="creating"),
        pytest.param(
            [FileNotFoundError("404 Not Found")],
            "my-bucket.*us-central1-a.*last state: 'NOT_FOUND'",
            id="not-found",
        ),
    ],
)
def test_wait_running_times_out_with_bucket_and_zone(states, match):
    fs = _FakeCacheFS(states=states)
    with pytest.raises(TimeoutError, match=match):
        _wait(fs, timeout=20, poll=10)


def test_disable_suppresses_errors():
    fs = _FakeCacheFS(fail_disable=True)
    rapid_cache.disable(fs, "my-bucket", "us-central1-a")
    assert fs.calls == [
        (
            "POST",
            "b/{}/anywhereCaches/{}/disable",
            ("my-bucket", "us-central1-a"),
            None,
            True,
        )
    ]


def test_warm_if_needed_reads_all_objects_only_for_warm_gcs_prefix():
    fs = _FakeCacheFS(
        files={
            "my-bucket/data/": b"",
            "my-bucket/data/shard_00000.tar": b"abc",
            "my-bucket/data/shard_00001.tar": b"defg",
        }
    )
    sleeps = []
    assert (
        rapid_cache.warm_if_needed(
            "gs://my-bucket/data/", "rapid_cache_cold", fs=fs, sleep=sleeps.append
        )
        == 0
    )
    assert fs.opened == []
    assert sleeps == []

    assert (
        rapid_cache.warm_if_needed(
            "/tmp/local/data/", "rapid_cache_warm", fs=fs, sleep=sleeps.append
        )
        == 0
    )
    assert fs.opened == []
    assert sleeps == []

    total = rapid_cache.warm_if_needed(
        "gs://my-bucket/data/", "rapid_cache_warm", fs=fs, sleep=sleeps.append
    )
    assert total == 7
    assert sorted(fs.opened) == [
        ("my-bucket/data/shard_00000.tar", "rb"),
        ("my-bucket/data/shard_00000.tar", "rb"),
        ("my-bucket/data/shard_00001.tar", "rb"),
        ("my-bucket/data/shard_00001.tar", "rb"),
    ]
    assert sleeps == [
        rapid_cache.DEFAULT_WARMUP_SETTLE_SECONDS,
        rapid_cache.DEFAULT_WARMUP_SETTLE_SECONDS,
    ]


def test_warm_if_needed_raises_when_warm_prefix_has_no_objects():
    fs = _FakeCacheFS(files={})
    with pytest.raises(RuntimeError, match="no objects found to warm"):
        rapid_cache.warm_if_needed(
            "gs://my-bucket/data/", "rapid_cache_warm", fs=fs, sleep=lambda _: None
        )


@pytest.mark.parametrize("timeout,poll", [(0, 5), (-1, 5), (60, 0), (60, -2)])
def test_wait_running_rejects_nonpositive_timeout_or_poll(timeout, poll):
    with pytest.raises(ValueError, match="must be > 0"):
        _wait(_FakeCacheFS(), timeout=timeout, poll=poll)


def test_warm_if_needed_lists_through_a_fresh_url_to_fs_instance(monkeypatch):
    import fsspec

    calls = []
    fs = _FakeCacheFS(files={"my-bucket/data/shard_00000.tar": b"abc"})

    def fake_url_to_fs(url, **kwargs):
        calls.append((url, kwargs))
        return fs, url

    monkeypatch.setattr(fsspec.core, "url_to_fs", fake_url_to_fs)
    total = rapid_cache.warm_if_needed(
        "gs://my-bucket/data/", "rapid_cache_warm", sleep=lambda _: None
    )
    assert total == 3
    assert calls == [("gs://my-bucket/data/", {"skip_instance_cache": True})]


@pytest.mark.parametrize(
    "state",
    [
        pytest.param(FileNotFoundError("404 Not Found"), id="404"),
        pytest.param("CREATING", id="creating-200"),
    ],
)
@pytest.mark.parametrize(
    "error",
    [
        {"code": 1, "message": "cancelled"},
        {"code": 8, "message": "quota exceeded"},
    ],
)
def test_wait_running_fails_fast_when_create_operation_fails(state, error):
    fs = _FakeCacheFS(
        states=[state],
        operations={"op-123": {"done": True, "error": error}},
    )
    clock = FakeClock()
    with pytest.raises(RuntimeError, match=f"op-123.*my-bucket.*{error['message']}"):
        _wait(
            fs,
            clock=clock,
            operation={"name": "projects/_/buckets/my-bucket/operations/op-123"},
        )
    assert clock.sleeps == []
    op_calls = [c for c in fs.calls if c[1] == "b/{}/operations/{}"]
    assert op_calls == [
        ("GET", "b/{}/operations/{}", ("my-bucket", "op-123"), None, True)
    ]


def test_wait_running_raises_on_404_after_non_404():
    fs = _FakeCacheFS(states=["CREATING", FileNotFoundError("404 Not Found")])
    with pytest.raises(RuntimeError, match="disappeared"):
        _wait(fs)
