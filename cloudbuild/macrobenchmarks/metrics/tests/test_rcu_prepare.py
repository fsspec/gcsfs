"""Tests for rcu/prepare.py, the Rapid Cache Ultra staging, check and warm-up
commands that the rcu-stage and rcu-prepare-reads steps run in an in-cluster
Job. A dict-backed fake stands in for gcsfs.GCSFileSystem.
"""

import io
import logging
from types import SimpleNamespace

import pytest
from google.api_core.exceptions import MethodNotImplemented
from rcu import prepare

from gcsfs.extended_gcsfs import RapidCacheUltraDisabledError
from gcsfs.zonal_file import ZonalFile

MiB = 1 << 20
RCU = SimpleNamespace(is_rcu=True)
NOT_RCU = SimpleNamespace(is_rcu=False)


class FakeHttpFallbackFile:
    """Non-ZonalFile stand-in for an HTTP GCSFile fallback."""

    def __init__(self):
        self.writes = []
        self.discarded = False
        self.closed = False

    def write(self, data):
        self.writes.append(data)
        return len(data)

    def discard(self):
        self.discarded = True

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        self.closed = True
        return False


class FakeClock:
    """Fake monotonic clock whose ``sleep()`` records and advances ``now``."""

    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


class _FakeZonalWriter(ZonalFile):
    """Lightweight ZonalFile subclass for testing RAPID writes without gRPC."""

    def __init__(self, objects, name, *, write_error=None, commit_partial=False):
        self._objects = objects
        self._name = name
        self._buf = io.BytesIO()
        self._write_error = write_error
        self._commit_partial = commit_partial
        self.closed = False

    def write(self, data):
        self._buf.write(data)
        if self._commit_partial:
            self._objects[self._name] = self._buf.getvalue()
        if self._write_error is not None:
            raise self._write_error
        return len(data)

    def close(self):
        if not self.closed:
            self._objects[self._name] = self._buf.getvalue()
            self.closed = True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is None:
            self.close()
        else:
            self.closed = True
        return False


class FakeGCS:
    """Objects are named "bucket/key", as gcsfs names them, and paths may
    carry the gs:// scheme. find() matches the path itself or anything below
    it, like gcsfs. layouts maps a bucket name to its bucket layout."""

    def __init__(
        self,
        objects,
        layouts=None,
        *,
        fail_writes=(),
        open_results=(),
        rm_errors=(),
    ):
        self.objects = dict(objects)
        self.layouts = {
            k: list(v) if isinstance(v, list) else v for k, v in (layouts or {}).items()
        }
        self.reads = []
        self.removed = []
        self.rm_attempts = []
        self.checked = []
        self.open_calls = []
        self.invalidated_buckets = []
        self._fail_writes = list(fail_writes)
        self._open_results = list(open_results)
        self._rm_errors = list(rm_errors)

    @staticmethod
    def _name(path):
        return path.removeprefix("gs://").rstrip("/")

    def find(self, path, detail=False):
        root = self._name(path)
        infos = {
            name: {
                "name": name,
                "size": len(data),
                "type": "file",
                "storageClass": "STANDARD",
            }
            for name, data in self.objects.items()
            if name == root or name.startswith(root + "/")
        }
        return infos if detail else sorted(infos)

    def cat_file(self, path, start=None, end=None):
        self.reads.append((self._name(path), start, end))
        return self.objects[self._name(path)][start:end]

    def open(self, path, mode="rb", **kwargs):
        name = self._name(path)
        self.open_calls.append((path, mode, dict(kwargs)))
        if mode == "rb":
            return io.BytesIO(self.objects[name])
        if self._open_results:
            item = self._open_results.pop(0)
            if item is not None:
                return item(self.objects, name) if callable(item) else item
        if self._fail_writes:
            exc = self._fail_writes.pop(0)
            if exc is not None:
                raise exc
        return _FakeZonalWriter(self.objects, name)

    def rm(self, path):
        name = self._name(path)
        self.rm_attempts.append(name)
        if self._rm_errors:
            exc = self._rm_errors.pop(0)
            if exc is not None:
                raise exc
        if name not in self.objects:
            raise FileNotFoundError(name)
        self.removed.append(name)
        del self.objects[name]

    def split_path(self, path):
        bucket, _, key = self._name(path).partition("/")
        return bucket, key, None

    def invalidate_storage_layout_cache(self, bucket=None):
        self.invalidated_buckets.append(bucket)

    def _sync_lookup_bucket_layout(self, bucket):
        self.checked.append(bucket)
        layout = self.layouts[bucket]
        if isinstance(layout, list):
            return layout.pop(0) if len(layout) > 1 else layout[0]
        return layout


def _disable_check_retry(monkeypatch):
    real_check = prepare.check
    monkeypatch.setattr(
        prepare,
        "check",
        lambda fs, paths, **kw: real_check(fs, paths, **{**kw, "timeout_s": 0}),
    )


@pytest.fixture
def fake_gcs(monkeypatch):
    def install(objects, layouts=None, **kwargs):
        fs = FakeGCS(objects, layouts, **kwargs)

        def make_fs(**init_kwargs):
            fs.init_kwargs = init_kwargs
            return fs

        monkeypatch.setattr(prepare.gcsfs, "GCSFileSystem", make_fs)
        return fs

    return install


def _under(fs, bucket):
    return {k: v for k, v in fs.objects.items() if k.startswith(bucket + "/")}


def test_stage_rapid_copies_a_bucket_root_dataset(fake_gcs):
    fs = fake_gcs(
        {"src/a.parquet": b"a" * 10, "src/sub/b.parquet": b"b" * 20},
        layouts={"dst": RCU},
    )

    prepare.main(["stage-rapid", "gs://src", "gs://dst/"])

    assert fs.init_kwargs == {"rcu_rapid_write": True}
    assert fs.checked == ["dst"]
    assert len(fs.removed) == 1 and fs.removed[0].startswith("dst/.rcu-rapid-probe-")
    assert _under(fs, "dst") == {
        "dst/a.parquet": b"a" * 10,
        "dst/sub/b.parquet": b"b" * 20,
    }


def test_stage_rapid_copies_only_the_dataset_prefix_and_checks_extra_buckets(fake_gcs):
    fs = fake_gcs(
        {
            # Folder placeholders (zero-byte, name ends in /) are not copied.
            "src/data/": b"",
            "src/data/a.parquet": b"a",
            "src/data/sub/": b"",
            "src/data/sub/b.parquet": b"bb",
            "src/data2/c.parquet": b"c",
        },
        layouts={"dst": RCU, "ckpt": RCU},
    )

    prepare.main(
        [
            "stage-rapid",
            "gs://src/data",
            "gs://dst/data",
            "--check-buckets",
            "gs://ckpt",
        ]
    )

    assert fs.init_kwargs == {"rcu_rapid_write": True}
    assert fs.checked == ["dst", "ckpt"]
    # Readiness probes always run at each unique bucket root and finalize on close.
    assert len(fs.removed) == 2
    assert fs.removed[0].startswith("dst/.rcu-rapid-probe-")
    assert fs.removed[1].startswith("ckpt/.rcu-rapid-probe-")
    probe_opens = [call for call in fs.open_calls if ".rcu-rapid-probe-" in call[0]]
    assert len(probe_opens) == 2
    assert probe_opens[0][0].startswith("gs://dst/.rcu-rapid-probe-")
    assert probe_opens[1][0].startswith("gs://ckpt/.rcu-rapid-probe-")
    for probe_open in probe_opens:
        assert probe_open[1] == "wb"
        assert probe_open[2] == {"finalize_on_close": True}
    assert _under(fs, "dst") == {
        "dst/data/a.parquet": b"a",
        "dst/data/sub/b.parquet": b"bb",
    }


def test_stage_rapid_fails_when_dst_or_check_bucket_is_not_rcu(fake_gcs, monkeypatch):
    _disable_check_retry(monkeypatch)
    fs = fake_gcs({"src/a.parquet": b"a"}, layouts={"dst": RCU, "ckpt": NOT_RCU})

    with pytest.raises(SystemExit, match="ckpt"):
        prepare.main(
            [
                "stage-rapid",
                "gs://src",
                "gs://dst/",
                "--check-buckets",
                "gs://ckpt",
            ]
        )

    assert _under(fs, "dst") == {}


def test_stage_rapid_raises_when_source_is_empty(fake_gcs):
    fake_gcs({}, layouts={"dst": RCU})

    with pytest.raises(RuntimeError, match="no objects found to stage"):
        prepare.main(["stage-rapid", "gs://src/empty", "gs://dst/empty"])


def test_stage_rapid_copies_a_single_object(fake_gcs):
    fs = fake_gcs({"src/only.parquet": b"hello"}, layouts={"dst": RCU})

    prepare.main(["stage-rapid", "gs://src/only.parquet", "gs://dst/only.parquet"])

    assert _under(fs, "dst") == {"dst/only.parquet": b"hello"}


def test_stage_rapid_rejects_object_outside_source_prefix(fake_gcs, monkeypatch):
    fs = fake_gcs({"other/leak.parquet": b"x"}, layouts={"dst": RCU})
    monkeypatch.setattr(
        fs,
        "find",
        lambda path, detail=False: {"other/leak.parquet": {"size": 1}},
    )

    with pytest.raises(ValueError, match="outside 'src/data'"):
        prepare.main(["stage-rapid", "gs://src/data", "gs://dst/data"])
    assert _under(fs, "dst") == {}


@pytest.mark.parametrize(
    ("errors", "interval"),
    [
        pytest.param(
            [
                RuntimeError("501 GRPC_APPENDABLE_OBJECT_NOT_SUPPORTED"),
                RuntimeError("501 GRPC_APPENDABLE_OBJECT_NOT_SUPPORTED"),
            ],
            5,
            id="501-not-supported",
        ),
        pytest.param(
            [
                RapidCacheUltraDisabledError("layout flapped"),
                MethodNotImplemented("aaow not ready"),
            ],
            10,
            id="rcu-disabled-and-method-not-implemented",
        ),
    ],
)
def test_stage_rapid_retries_probe_on_transient_not_ready_errors(errors, interval):
    fs = FakeGCS(
        {"src/a.parquet": b"a"}, layouts={"dst": RCU}, fail_writes=[*errors, None]
    )
    clock = FakeClock()

    prepare.stage_rapid(
        fs,
        "gs://src",
        "gs://dst",
        probe_timeout_s=60,
        probe_interval_s=interval,
        sleep=clock.sleep,
        clock=clock,
    )

    assert clock.sleeps == [interval, interval]
    assert fs.invalidated_buckets == ["dst", "dst"]
    assert len(fs.removed) == 1
    assert _under(fs, "dst") == {"dst/a.parquet": b"a"}


def test_stage_rapid_probe_rejects_http_fallback_and_retries_with_cache_invalidation():
    fallback_file = FakeHttpFallbackFile()
    fs = FakeGCS(
        {"src/a.parquet": b"a"},
        layouts={"dst": RCU},
        open_results=[fallback_file, None],
    )
    clock = FakeClock()

    prepare.stage_rapid(
        fs,
        "gs://src",
        "gs://dst/prefix",
        probe_timeout_s=60,
        probe_interval_s=5,
        sleep=clock.sleep,
        clock=clock,
    )

    assert fallback_file.discarded is True
    assert fallback_file.closed is True
    assert fallback_file.writes == []
    assert clock.sleeps == [5]
    assert fs.invalidated_buckets == ["dst"]
    # The rejected HTTP fallback was never removed; only the succeeding ZonalFile probe was.
    assert len(fs.rm_attempts) == 1
    assert len(fs.removed) == 1 and fs.removed[0].startswith("dst/.rcu-rapid-probe-")
    assert _under(fs, "dst") == {"dst/prefix/a.parquet": b"a"}

    # Deadline expiry raises RapidCacheUltraDisabledError rather than silently passing.
    fallback2 = FakeHttpFallbackFile()
    fs_timeout = FakeGCS(
        {"src/a.parquet": b"a"},
        layouts={"dst": RCU},
        open_results=[fallback2],
    )
    with pytest.raises(RapidCacheUltraDisabledError, match="refusing HTTP fallback"):
        prepare.stage_rapid(
            fs_timeout,
            "gs://src",
            "gs://dst",
            probe_timeout_s=0,
            probe_interval_s=5,
            sleep=lambda _: None,
            clock=lambda: 0.0,
        )
    assert fallback2.discarded is True
    assert fallback2.closed is True
    assert fs_timeout.rm_attempts == []


def test_stage_rapid_probe_cleans_up_partial_writes_and_surfaces_post_success_rm_error(
    caplog,
):
    # Partial probe written before write() raises 501 is deleted in finally before retry.
    fs = FakeGCS(
        {"src/a.parquet": b"a"},
        layouts={"dst": RCU},
        open_results=[
            lambda objects, name: _FakeZonalWriter(
                objects,
                name,
                write_error=MethodNotImplemented("partial 501"),
                commit_partial=True,
            ),
            None,
        ],
    )
    prepare.stage_rapid(
        fs,
        "gs://src",
        "gs://dst",
        probe_timeout_s=60,
        probe_interval_s=5,
        sleep=lambda _: None,
        clock=lambda: 0.0,
    )
    assert len(fs.removed) == 2
    assert all(name.startswith("dst/.rcu-rapid-probe-") for name in fs.removed)
    assert _under(fs, "dst") == {"dst/a.parquet": b"a"}

    # Cleanup failure while an original probe error is propagating logs a warning
    # and never masks the original exception.
    fs_mask = FakeGCS(
        {"src/a.parquet": b"a"},
        layouts={"dst": RCU},
        fail_writes=[PermissionError("403 write denied")],
        rm_errors=[RuntimeError("transient rm error")],
    )
    with caplog.at_level(logging.WARNING):
        with pytest.raises(PermissionError, match="403 write denied"):
            prepare.stage_rapid(fs_mask, "gs://src", "gs://dst", sleep=lambda _: None)
    assert "could not delete RCU readiness probe" in caplog.text

    # Cleanup failure after a successful bucket-root probe surfaces instead of
    # silently leaving a stray probe object in a bucket-root dataset.
    fs_stray = FakeGCS(
        {"src/a.parquet": b"a"},
        layouts={"dst": RCU},
        rm_errors=[PermissionError("403 delete denied")],
    )
    with pytest.raises(PermissionError, match="403 delete denied"):
        prepare.stage_rapid(fs_stray, "gs://src", "gs://dst", sleep=lambda _: None)


def test_stage_rapid_probe_sweeps_stale_probes_after_later_success():
    # A failed rm on a retryable partial probe is retried after a later probe succeeds.
    fs = FakeGCS(
        {"src/a.parquet": b"a"},
        layouts={"dst": RCU},
        open_results=[
            lambda objects, name: _FakeZonalWriter(
                objects,
                name,
                write_error=MethodNotImplemented("partial 501"),
                commit_partial=True,
            ),
            None,
        ],
        rm_errors=[RuntimeError("transient rm error"), None],
    )
    prepare.stage_rapid(
        fs,
        "gs://src",
        "gs://dst",
        probe_timeout_s=60,
        probe_interval_s=5,
        sleep=lambda _: None,
        clock=lambda: 0.0,
    )
    assert len(fs.removed) == 2
    assert len(fs.rm_attempts) == 3
    assert _under(fs, "dst") == {"dst/a.parquet": b"a"}

    # Missing stale probe (never committed) is ignored on sweep.
    fs_missing = FakeGCS(
        {"src/a.parquet": b"a"},
        layouts={"dst": RCU},
        fail_writes=[MethodNotImplemented("not ready"), None],
        rm_errors=[RuntimeError("transient rm error"), None],
    )
    prepare.stage_rapid(
        fs_missing,
        "gs://src",
        "gs://dst",
        probe_timeout_s=60,
        probe_interval_s=5,
        sleep=lambda _: None,
        clock=lambda: 0.0,
    )
    assert len(fs_missing.removed) == 1
    assert len(fs_missing.rm_attempts) == 3

    # Non-FileNotFoundError during post-success stale-probe sweep propagates immediately.
    fs_err = FakeGCS(
        {"src/a.parquet": b"a"},
        layouts={"dst": RCU},
        open_results=[
            lambda objects, name: _FakeZonalWriter(
                objects,
                name,
                write_error=MethodNotImplemented("partial 501"),
                commit_partial=True,
            ),
            None,
        ],
        rm_errors=[
            RuntimeError("transient rm error"),
            None,
            PermissionError("403 stale delete denied"),
        ],
    )
    with pytest.raises(PermissionError, match="403 stale delete denied"):
        prepare.stage_rapid(
            fs_err,
            "gs://src",
            "gs://dst",
            probe_timeout_s=60,
            probe_interval_s=5,
            sleep=lambda _: None,
            clock=lambda: 0.0,
        )
    assert len(fs_err.open_calls) == 2
    assert "dst/a.parquet" not in fs_err.objects


def test_stage_rapid_probe_gives_up_after_deadline_or_non_501_error():
    err_501 = RuntimeError("501 GRPC_APPENDABLE_OBJECT_NOT_SUPPORTED")
    fs = FakeGCS(
        {"src/a.parquet": b"a"},
        layouts={"dst": RCU},
        fail_writes=[err_501, err_501, err_501],
    )
    clock = FakeClock()

    with pytest.raises(RuntimeError, match="501"):
        prepare.stage_rapid(
            fs,
            "gs://src",
            "gs://dst",
            probe_timeout_s=10,
            probe_interval_s=10,
            sleep=clock.sleep,
            clock=clock,
        )
    assert clock.sleeps == [10]
    assert len(fs.open_calls) == 2

    fs2 = FakeGCS(
        {"src/a.parquet": b"a"},
        layouts={"dst": RCU},
        fail_writes=[PermissionError("403 forbidden")],
    )
    with pytest.raises(PermissionError, match="403"):
        prepare.stage_rapid(fs2, "gs://src", "gs://dst", sleep=lambda _: None)

    assert prepare._is_rapid_not_ready_error(RuntimeError("bucket-501-foo")) is False


def test_warm_reads_at_most_one_mib_of_every_object(fake_gcs):
    fs = fake_gcs(
        {
            "data/a.parquet": b"x" * 10,
            "data/sub/b.parquet": b"y" * (3 * MiB),
            "data/empty": b"",
            "ckpt/seed/run/model.ckpt": b"z" * (MiB + 1),
            "ckpt/other/unrelated": b"w" * 5,
        },
        layouts={"data": RCU, "ckpt": RCU},
    )

    prepare.main(["warm", "gs://data/", "gs://ckpt/seed/run/model.ckpt"])

    assert fs.init_kwargs == {}
    assert sorted(fs.reads) == [
        ("ckpt/seed/run/model.ckpt", 0, MiB),
        ("data/a.parquet", 0, 10),
        ("data/sub/b.parquet", 0, MiB),
    ]


def test_warm_raises_when_no_objects_found(fake_gcs):
    fake_gcs({}, layouts={"data": RCU})

    with pytest.raises(RuntimeError, match="no objects found to warm"):
        prepare.main(["warm", "gs://data/"])


def test_warm_fails_before_reading_when_a_bucket_is_not_rcu(fake_gcs, monkeypatch):
    _disable_check_retry(monkeypatch)
    fs = fake_gcs({"data/a.parquet": b"x"}, layouts={"data": NOT_RCU})

    with pytest.raises(SystemExit, match="data"):
        prepare.main(["warm", "gs://data/"])

    assert fs.reads == []


def test_check_passes_when_every_bucket_is_rcu(fake_gcs):
    # The fake raises KeyError for any other bucket name.
    fs = fake_gcs({}, layouts={"data": RCU, "ckpt": RCU})

    prepare.main(["check", "gs://data/parquet/", "gs://ckpt"])

    assert fs.init_kwargs == {}


def test_check_fails_when_a_bucket_is_not_rcu(fake_gcs, monkeypatch):
    _disable_check_retry(monkeypatch)
    fake_gcs({}, layouts={"data": RCU, "ckpt": NOT_RCU})

    with pytest.raises(SystemExit, match="ckpt"):
        prepare.main(["check", "gs://data/parquet/", "gs://ckpt"])


def test_check_fails_when_gcsfs_has_no_bucket_layout_lookup(fake_gcs, monkeypatch):
    fake_gcs({})
    monkeypatch.delattr(FakeGCS, "_sync_lookup_bucket_layout")

    with pytest.raises(SystemExit, match="no Rapid Cache Ultra support"):
        prepare.main(["check", "gs://data/parquet/", "gs://ckpt"])


def test_check_retries_with_cache_invalidation_until_rcu():
    fs = FakeGCS({}, layouts={"dst": [NOT_RCU, NOT_RCU, RCU]})
    clock = FakeClock()

    prepare.check(
        fs,
        ["gs://dst/parquet/"],
        timeout_s=60,
        interval_s=5,
        sleep=clock.sleep,
        clock=clock,
    )

    assert clock.sleeps == [5, 5]
    assert fs.invalidated_buckets == ["dst", "dst"]
    assert fs.checked == ["dst", "dst", "dst"]


def test_check_fails_when_still_not_rcu_after_timeout():
    fs = FakeGCS({}, layouts={"dst": NOT_RCU})
    clock = FakeClock()

    with pytest.raises(SystemExit, match="dst"):
        prepare.check(
            fs,
            ["gs://dst"],
            timeout_s=10,
            interval_s=10,
            sleep=clock.sleep,
            clock=clock,
        )

    assert clock.sleeps == [10]
    assert fs.invalidated_buckets == ["dst"]


@pytest.mark.parametrize("path", ["", "gs://"])
def test_check_rejects_empty_bucket_without_polling(path):
    fs = FakeGCS({})
    clock = FakeClock()

    with pytest.raises(SystemExit, match="no bucket name"):
        prepare.check(fs, [path], sleep=clock.sleep, clock=clock)

    assert fs.checked == []
    assert clock.sleeps == []


def test_retries_clamp_sleep_to_remaining_deadline(capsys):
    check_fs = FakeGCS({}, layouts={"dst": NOT_RCU})
    check_clock = FakeClock()
    with pytest.raises(SystemExit, match="dst"):
        prepare.check(
            check_fs,
            ["gs://dst"],
            timeout_s=12,
            interval_s=10,
            sleep=check_clock.sleep,
            clock=check_clock,
        )
    assert check_clock.sleeps == [10, 2]
    assert "retrying in 2.0s..." in capsys.readouterr().out

    err = MethodNotImplemented("not ready")
    probe_fs = FakeGCS(
        {"src/a.parquet": b"a"},
        layouts={"dst": RCU},
        fail_writes=[err, err, err],
    )
    probe_clock = FakeClock()
    with pytest.raises(MethodNotImplemented):
        prepare.stage_rapid(
            probe_fs,
            "gs://src",
            "gs://dst",
            probe_timeout_s=12,
            probe_interval_s=10,
            sleep=probe_clock.sleep,
            clock=probe_clock,
        )
    assert probe_clock.sleeps == [10, 2]
    assert len(probe_fs.open_calls) == 3
    assert "retrying in 2.0s..." in capsys.readouterr().out


def test_stage_rapid_forwards_probe_retry_settings_to_check():
    fs = FakeGCS({"src/a.parquet": b"a"}, layouts={"dst": [NOT_RCU, RCU]})
    clock = FakeClock()

    prepare.stage_rapid(
        fs,
        "gs://src",
        "gs://dst",
        probe_timeout_s=30,
        probe_interval_s=7,
        sleep=clock.sleep,
        clock=clock,
    )

    assert clock.sleeps == [7]
    assert fs.invalidated_buckets == ["dst"]
    assert _under(fs, "dst") == {"dst/a.parquet": b"a"}
