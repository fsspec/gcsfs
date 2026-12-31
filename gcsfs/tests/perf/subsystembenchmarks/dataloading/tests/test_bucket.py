import re
from unittest.mock import create_autospec

import pytest

import gcsfs
from gcsfs.retry import HttpError
from gcsfs.tests.perf.subsystembenchmarks.dataloading import bucket


def _spec(**over):
    kw = dict(
        prefix="pfx-regional-abcd1234",
        bucket_type="regional",
        project="proj",
        location="us-central1",
    )
    kw.update(over)
    return bucket.BucketSpec(**kw)


class _FakeFS:
    def __init__(self, fail_rm=False, entries=None, fail_ls=None):
        self.made, self.removed, self.rmdirs = [], [], []
        self.api_calls = []
        self.fail_rm = fail_rm
        self.entries = list(entries) if entries is not None else []
        self.fail_ls = fail_ls

    def mkdir(self, name, **kwargs):
        self.made.append((name, kwargs))

    def ls(self, name, detail=False, refresh=False, **kwargs):
        if self.fail_ls is not None:
            raise self.fail_ls
        return list(self.entries)

    def rm(self, path, recursive=False):
        if self.fail_rm:
            raise FileNotFoundError(path)
        self.removed.append(path)
        if (
            recursive
            and isinstance(path, str)
            and path.endswith("/")
            and "/" not in path.rstrip("/")
        ):
            self.rmdir(path.rstrip("/"))

    def rmdir(self, name):
        self.rmdirs.append(name)

    def call(self, method, path, *args, json=None, json_out=False):
        self.api_calls.append((method, path, args, json))
        return {"state": "RUNNING"}


_UBLA_BODY = {"iam_configuration": {"uniformBucketLevelAccess": {"enabled": True}}}


def test_regional_body_enables_ubla_only():
    assert bucket.bucket_kwargs(_spec()) == _UBLA_BODY


def test_hns_body_enables_hns_and_ubla():
    body = bucket.bucket_kwargs(_spec(bucket_type="hns"))
    assert body["hierarchicalNamespace"] == {"enabled": True}
    assert body["iam_configuration"]["uniformBucketLevelAccess"]["enabled"] is True
    assert "customPlacementConfig" not in body


def test_zonal_body_pins_placement_and_rapid():
    body = bucket.bucket_kwargs(_spec(bucket_type="zonal", zone="us-central1-a"))
    assert body["storageClass"] == "RAPID"
    assert body["customPlacementConfig"] == {"dataLocations": ["us-central1-a"]}
    assert body["hierarchicalNamespace"] == {"enabled": True}


def test_missing_env_names_the_missing_vars():
    with pytest.raises(ValueError, match="GCSFS_SUBSYSTEM_BUCKET_PREFIX"):
        _spec(prefix="").validate()
    with pytest.raises(ValueError, match="GCSFS_SUBSYSTEM_LOCATION"):
        _spec(location="").validate()


def test_from_env_reads_what_run_py_exports(monkeypatch):
    monkeypatch.setenv("GCSFS_SUBSYSTEM_BUCKET_PREFIX", "pfx")
    monkeypatch.setenv("GCSFS_SUBSYSTEM_BUCKET_TYPE", "hns")
    monkeypatch.setenv("GCSFS_SUBSYSTEM_PROJECT", "p")
    monkeypatch.setenv("GCSFS_SUBSYSTEM_LOCATION", "us-central1")
    spec = bucket.BucketSpec.from_env()
    assert (spec.prefix, spec.bucket_type, spec.project) == ("pfx", "hns", "p")


def test_case_bucket_name_is_unique_and_legal():
    a = bucket.case_bucket_name("pfx", "read-hf-ptpq-stream-seq")
    b = bucket.case_bucket_name("pfx", "read-hf-ptpq-stream-seq")
    assert a != b
    assert a.startswith("pfx-read-hf-ptpq-stream-seq-")
    assert 3 <= len(a) <= 63


def test_case_bucket_name_truncates_to_the_gcs_limit():
    name = bucket.case_bucket_name("a" * 40, "read-hf-" + "x" * 60)
    assert len(name) <= 63
    assert not name.startswith("-") and "--" not in name.strip("-")


@pytest.mark.parametrize(
    "prefix",
    [
        "pfx",
        "gcsfs-ci-ssb-hns_rcu_warm-deadbeef",
        "0abc_1-2",
        "a" * 54,
    ],
)
def test_validate_bucket_prefix_accepts_legal_prefixes(prefix):
    bucket.validate_bucket_prefix(prefix)


@pytest.mark.parametrize(
    ("prefix", "match"),
    [
        ("", "must not be empty"),
        ("Bad!", "lowercase"),
        ("Bad.Prefix", "lowercase"),
        ("-", "start with a-z or 0-9"),
        ("-x", "start with a-z or 0-9"),
        ("_x", "start with a-z or 0-9"),
        ("Pfx-Region", "lowercase"),
        ("a" * 55, "at most 54 chars"),
        ("abc\n", "lowercase"),
    ],
)
def test_validate_bucket_prefix_rejects_invalid_prefixes(prefix, match):
    with pytest.raises(ValueError, match=match):
        bucket.validate_bucket_prefix(prefix)


def test_case_bucket_name_preserves_prefix_verbatim_and_trims_only_slug():
    rcu_prefix = "gcsfs-ci-ssb-hns_rcu_warm-deadbeef"
    name = bucket.case_bucket_name(rcu_prefix, "read-hf-ptpq")
    assert name.startswith(f"{rcu_prefix}-read-hf-ptpq-")
    assert len(name) <= 63

    max_prefix = "a" * 54
    max_name = bucket.case_bucket_name(max_prefix, "read-hf-long-case")
    assert max_name.startswith(f"{max_prefix}-")
    assert len(max_name) == 63

    for deterministic in (False, True):
        for bad_prefix in ("Bad!", "a" * 55):
            with pytest.raises(ValueError):
                bucket.case_bucket_name(
                    bad_prefix, "case1", deterministic=deterministic
                )


def test_bucket_spec_rejects_illegal_prefix_characters():
    with pytest.raises(ValueError):
        _spec(prefix="bad!prefix").validate()
    _spec(prefix="gcsfs-ci-ssb-hns_rcu_warm-deadbeef").validate()


def test_case_bucket_name_deterministic_is_stable_and_disjoint_for_long_similar_ids():
    p = "my-very-long-subsystem-benchmark-prefix-20261128"
    a = bucket.case_bucket_name(
        p, "load-llama_3_1_8b-pp2dp2tp2-from-fsdp-regional", deterministic=True
    )
    b = bucket.case_bucket_name(
        p, "load-llama_3_1_8b-pp2dp2tp2-from-hsdp-regional", deterministic=True
    )
    assert a == bucket.case_bucket_name(
        p, "load-llama_3_1_8b-pp2dp2tp2-from-fsdp-regional", deterministic=True
    )
    assert a != b
    for name in (a, b):
        assert len(name) <= 63
        assert re.fullmatch(r"[a-z0-9][a-z0-9-]*[a-z0-9]", name)


def test_case_bucket_forwards_deterministic_flag():
    spec = _spec()
    with bucket.case_bucket(spec, "load-gpt2", fs=_FakeFS()) as rand1:
        with bucket.case_bucket(spec, "load-gpt2", fs=_FakeFS()) as rand2:
            assert rand1 != rand2

    with bucket.case_bucket(spec, "load-gpt2", fs=_FakeFS(), deterministic=True) as p1:
        with bucket.case_bucket(
            spec, "load-gpt2", fs=_FakeFS(), deterministic=True
        ) as p2:
            assert p1 == p2
            assert p1 == (
                f"gs://{bucket.case_bucket_name(spec.prefix, 'load-gpt2', deterministic=True)}/data/"
            )


def test_bucket_name_of_reads_the_bucket_back_out_of_a_prefix():
    assert bucket.bucket_name_of("gs://pfx-read-hf-x-abcd1234/data/") == (
        "pfx-read-hf-x-abcd1234"
    )
    # Local runs have no bucket name.
    assert bucket.bucket_name_of("/tmp/case/data/") == ""


def test_case_bucket_creates_then_deletes():
    fs = _FakeFS()
    with bucket.case_bucket(_spec(bucket_type="hns"), "read-hf-x", fs=fs) as prefix:
        name = bucket.bucket_name_of(prefix)
        assert prefix == f"gs://{name}/data/"
        assert fs.made == [
            (
                name,
                {
                    "location": "us-central1",
                    **bucket.bucket_kwargs(_spec(bucket_type="hns")),
                },
            )
        ]
        assert fs.removed == []
    assert fs.removed == [f"{name}/"]
    assert fs.rmdirs == [name]


def test_case_bucket_deletes_even_when_the_case_raises():
    fs = _FakeFS()
    with pytest.raises(RuntimeError, match="boom"):
        with bucket.case_bucket(_spec(), "read-hf-x", fs=fs):
            raise RuntimeError("boom")
    assert fs.rmdirs and fs.rmdirs[0].startswith("pfx-regional-abcd1234-read-hf-x-")


def test_empty_bucket_still_gets_dropped():
    fs = _FakeFS(fail_rm=True)
    with bucket.case_bucket(_spec(), "read-hf-x", fs=fs) as prefix:
        pass
    assert fs.rmdirs == [bucket.bucket_name_of(prefix)]


@pytest.mark.parametrize(
    "bucket_type, expect_ubla_only",
    [
        ("zonal", False),
        ("rapid_cache_cold", True),
        ("rapid_cache_warm", True),
        ("standard_rcu_z", False),
        ("hns_rcu_cold", False),
    ],
)
def test_zonal_and_cache_types_require_zone(bucket_type, expect_ubla_only):
    with pytest.raises(ValueError, match="GCSFS_SUBSYSTEM_ZONE"):
        _spec(bucket_type=bucket_type).validate()
    spec = _spec(bucket_type=bucket_type, zone="us-central1-a")
    spec.validate()
    if expect_ubla_only:
        assert bucket.bucket_kwargs(spec) == _UBLA_BODY


def test_case_bucket_creates_waits_and_disables_rapid_cache():
    fs = _FakeFS()
    spec = _spec(bucket_type="rapid_cache_warm", zone="us-central1-a")
    with bucket.case_bucket(spec, "read-wds-x", fs=fs) as prefix:
        name = bucket.bucket_name_of(prefix)
        assert (
            "POST",
            "b/{}/anywhereCaches",
            (name,),
            {"zone": "us-central1-a", "ingestOnWrite": True},
        ) in fs.api_calls
        assert (
            "GET",
            "b/{}/anywhereCaches/{}",
            (name, "us-central1-a"),
            None,
        ) in fs.api_calls
        fs.entries = [f"{name}/", name, f"{name}/data/shard.tar"]
    assert (
        "POST",
        "b/{}/anywhereCaches/{}/disable",
        (name, "us-central1-a"),
        None,
    ) in fs.api_calls
    assert fs.removed == [[f"{name}/data/shard.tar"]]
    assert fs.rmdirs == []


def test_case_bucket_forwards_operation_to_rapid_cache_wait_running(monkeypatch):
    waits = []
    lro = {"name": "projects/_/buckets/b/operations/op-1"}
    monkeypatch.setattr(bucket.rapid_cache, "create", lambda *a, **kw: lro)
    monkeypatch.setattr(
        bucket.rapid_cache, "wait_running", lambda *a, **kw: waits.append((a, kw))
    )
    fs = _FakeFS()
    spec = _spec(bucket_type="rapid_cache_cold", zone="us-central1-a")
    with bucket.case_bucket(spec, "read-wds-x", fs=fs) as prefix:
        name = bucket.bucket_name_of(prefix)
        assert waits == [((fs, name, "us-central1-a"), {"operation": lro})]


@pytest.mark.parametrize(
    "bucket_type, hns", [("standard_rcu_warm", False), ("hns_rcu_z", True)]
)
def test_rcu_body_enables_ubla_and_only_hns_rcu_gets_hns(bucket_type, hns):
    body = bucket.bucket_kwargs(_spec(bucket_type=bucket_type, zone="us-central1-c"))
    assert body["iam_configuration"]["uniformBucketLevelAccess"]["enabled"] is True
    assert ("hierarchicalNamespace" in body) == hns
    assert "storageClass" not in body
    assert "customPlacementConfig" not in body


@pytest.mark.parametrize("bucket_type", bucket.BUCKET_TYPES)
def test_only_rcu_bodies_turn_off_soft_delete(bucket_type):
    body = bucket.bucket_kwargs(_spec(bucket_type=bucket_type, zone="us-central1-c"))
    if bucket_type in bucket.rcu.RCU_BUCKET_TYPES:
        assert body["softDeletePolicy"] == {"retentionDurationSeconds": 0}
    else:
        assert "softDeletePolicy" not in body


def test_rcu_case_creates_its_cache_and_disables_it_on_the_way_out(monkeypatch):
    waits = []
    monkeypatch.setattr(
        bucket.rcu, "wait_for_rcu_layout", lambda *a, **kw: waits.append((a, kw))
    )
    fs = _FakeFS()
    spec = _spec(bucket_type="standard_rcu_warm", zone="us-central1-c")
    with pytest.raises(RuntimeError, match="boom"):
        with bucket.case_bucket(spec, "read-hf-x", fs=fs) as prefix:
            name = bucket.bucket_name_of(prefix)
            assert prefix == f"gs://{name}/data/"
            assert fs.api_calls == [
                (
                    "POST",
                    "b/{}/rapidCaches",
                    (name,),
                    {
                        "zone": "us-central1-c",
                        "cacheType": "rapid-cache-ultra",
                        "admissionPolicy": "admit-on-first-miss",
                    },
                )
            ]
            # Staging must not start before gcsfs sees the bucket as RCU.
            assert waits == [
                (
                    (name, "standard_rcu_warm", "proj"),
                    {"operation": {"state": "RUNNING"}},
                )
            ]
            fs.entries = [f"{name}/", f"{name}/data/a"]
            raise RuntimeError("boom")
    assert fs.api_calls[1:] == [
        ("POST", "b/{}/rapidCaches/{}/disable", (name, "us-central1-c"), None)
    ]
    assert fs.removed == [[f"{name}/data/a"]]
    assert fs.rmdirs == []


def test_cache_bucket_teardown_skips_rm_and_rmdir_when_empty_or_missing():
    spec = _spec(bucket_type="standard_rcu_cold", zone="us-central1-c")
    fs_empty = _FakeFS(entries=["bkt/"])
    bucket._delete(fs_empty, "bkt", spec=spec)
    assert fs_empty.removed == []
    assert fs_empty.rmdirs == []

    fs_missing = _FakeFS(fail_ls=FileNotFoundError("gone"))
    bucket._delete(fs_missing, "bkt", spec=spec)
    assert fs_missing.removed == []
    assert fs_missing.rmdirs == []


def _owned_409_error():
    return HttpError(
        {
            "code": 409,
            "message": (
                "Your previous request to create the named bucket succeeded "
                "and you already own it."
            ),
        }
    )


def _mock_409_fs(metadata=None, ls_result=None, *, err=None, get_err=None):
    fs = create_autospec(gcsfs.GCSFileSystem, instance=True)
    fs.mkdir.side_effect = err if err is not None else _owned_409_error()
    if get_err is not None:
        fs.call.side_effect = get_err
    else:
        fs.call.return_value = metadata
    if ls_result is not None:
        fs.ls.return_value = ls_result
    return fs


@pytest.mark.parametrize(
    "ls_entry",
    ["data/ckpt.pt", "x#1"],
    ids=["live-object", "noncurrent-version"],
)
def test_case_bucket_409_non_empty_raises_actionable(ls_entry):
    spec = _spec()
    expected_name = bucket.case_bucket_name(
        spec.prefix, "load-gpt2", deterministic=True
    )
    fs = _mock_409_fs(
        metadata={
            "name": expected_name,
            "location": "US-CENTRAL1",
            "storageClass": "STANDARD",
        },
        ls_result=[f"{expected_name}/{ls_entry}"],
    )

    with pytest.raises(RuntimeError, match="use a fresh --bucket-prefix"):
        with bucket.case_bucket(spec, "load-gpt2", fs=fs, deterministic=True):
            pytest.fail("non-empty 409 bucket must not be yielded")

    fs.ls.assert_called_once_with(
        expected_name, detail=False, versions=True, refresh=True
    )
    fs.rm.assert_not_called()
    fs.rmdir.assert_not_called()


def test_409_adopts_matching_bucket():
    spec = _spec()
    expected_name = bucket.case_bucket_name(
        spec.prefix, "load-gpt2", deterministic=True
    )
    fs = _mock_409_fs(
        metadata={
            "name": expected_name,
            "location": "US-CENTRAL1",
            "storageClass": "STANDARD",
        },
        ls_result=[],
    )

    with bucket.case_bucket(spec, "load-gpt2", fs=fs, deterministic=True) as prefix:
        assert prefix == f"gs://{expected_name}/data/"
        fs.call.assert_called_once_with("GET", "b/{}", expected_name, json_out=True)
        fs.ls.assert_called_once_with(
            expected_name, detail=False, versions=True, refresh=True
        )
        fs.rm.assert_not_called()
        fs.rmdir.assert_not_called()

    fs.rm.assert_called_once_with(f"{expected_name}/", recursive=True)
    fs.rmdir.assert_not_called()


def test_409_adopts_matching_zonal_bucket():
    spec = _spec(bucket_type="zonal", zone="us-central1-a")
    expected_name = bucket.case_bucket_name(
        spec.prefix, "load-gpt2", deterministic=True
    )
    fs = _mock_409_fs(
        metadata={
            "name": expected_name,
            "location": "US-CENTRAL1",
            "storageClass": "RAPID",
            "hierarchicalNamespace": {"enabled": True},
            "customPlacementConfig": {"dataLocations": ["US-CENTRAL1-A"]},
        },
        ls_result=[],
    )

    with bucket.case_bucket(spec, "load-gpt2", fs=fs, deterministic=True) as prefix:
        assert prefix == f"gs://{expected_name}/data/"

    fs.rm.assert_called_once_with(f"{expected_name}/", recursive=True)
    fs.rmdir.assert_not_called()


@pytest.mark.parametrize("bucket_type", ["rapid_cache_warm", "standard_rcu_z"])
def test_409_rejects_rapid_cache_and_rcu_types(bucket_type):
    spec = _spec(bucket_type=bucket_type, zone="us-central1-a")
    fs = _mock_409_fs(metadata={}, ls_result=[])

    with pytest.raises(RuntimeError, match="use a fresh --bucket-prefix"):
        with bucket.case_bucket(spec, "load-gpt2", fs=fs, deterministic=True):
            pytest.fail("cache-enabled 409 bucket must not be adopted")

    fs.call.assert_not_called()
    fs.ls.assert_not_called()
    fs.rm.assert_not_called()
    fs.rmdir.assert_not_called()


@pytest.mark.parametrize(
    ("metadata", "get_err"),
    [
        pytest.param(None, FileNotFoundError("gone"), id="not-found"),
        pytest.param({}, None, id="empty-body"),
        pytest.param(None, None, id="none-body"),
    ],
)
def test_409_rejects_vanished_bucket(metadata, get_err):
    spec = _spec()
    expected_name = bucket.case_bucket_name(
        spec.prefix, "load-gpt2", deterministic=True
    )
    err = _owned_409_error()
    fs = _mock_409_fs(metadata=metadata, ls_result=[], err=err, get_err=get_err)

    with pytest.raises(HttpError) as exc_info:
        with bucket.case_bucket(spec, "load-gpt2", fs=fs, deterministic=True):
            pytest.fail("vanished bucket must not be adopted")

    assert exc_info.value is err
    fs.call.assert_called_once_with("GET", "b/{}", expected_name, json_out=True)
    fs.ls.assert_not_called()
    fs.rm.assert_not_called()
    fs.rmdir.assert_not_called()


@pytest.mark.parametrize(
    "spec_kw, item_fields, field_match",
    [
        pytest.param(
            {},
            {"location": "EUROPE-WEST4", "storageClass": "STANDARD"},
            "location",
            id="location",
        ),
        pytest.param(
            {"bucket_type": "hns"},
            {"location": "US-CENTRAL1", "storageClass": "STANDARD"},
            "hierarchicalNamespace",
            id="layout",
        ),
        pytest.param(
            {"bucket_type": "zonal", "zone": "us-central1-a"},
            {
                "location": "US-CENTRAL1",
                "storageClass": "STANDARD",
                "hierarchicalNamespace": {"enabled": True},
                "customPlacementConfig": {"dataLocations": ["US-CENTRAL1-A"]},
            },
            "storageClass",
            id="storage-class",
        ),
        pytest.param(
            {"bucket_type": "zonal", "zone": "us-central1-a"},
            {
                "location": "US-CENTRAL1",
                "storageClass": "RAPID",
                "hierarchicalNamespace": {"enabled": True},
                "customPlacementConfig": {"dataLocations": ["US-CENTRAL1-B"]},
            },
            r"customPlacementConfig\.dataLocations",
            id="zone",
        ),
    ],
)
def test_409_rejects_metadata_mismatch(spec_kw, item_fields, field_match):
    spec = _spec(**spec_kw)
    expected_name = bucket.case_bucket_name(
        spec.prefix, "load-gpt2", deterministic=True
    )
    fs = _mock_409_fs(metadata={"name": expected_name, **item_fields}, ls_result=[])

    with pytest.raises(
        RuntimeError, match=rf"{field_match}.*use a fresh --bucket-prefix"
    ):
        with bucket.case_bucket(spec, "load-gpt2", fs=fs, deterministic=True):
            pytest.fail("mismatched bucket must not be adopted")

    fs.ls.assert_not_called()
    fs.rm.assert_not_called()
    fs.rmdir.assert_not_called()


@pytest.mark.parametrize(
    "deterministic, error_response",
    [
        (
            False,
            {
                "code": 409,
                "message": (
                    "Your previous request to create the named bucket succeeded "
                    "and you already own it."
                ),
            },
        ),
        (
            True,
            {
                "code": 409,
                "message": (
                    "Sorry, that name is not available. Please try a different one."
                ),
            },
        ),
        (
            True,
            {"code": 500, "message": "Internal error"},
        ),
    ],
)
def test_case_bucket_reraises_when_409_not_adopted(deterministic, error_response):
    spec = _spec()
    err = HttpError(error_response)
    fs = create_autospec(gcsfs.GCSFileSystem, instance=True)
    fs.mkdir.side_effect = err

    with pytest.raises(HttpError) as exc_info:
        with bucket.case_bucket(spec, "load-gpt2", fs=fs, deterministic=deterministic):
            pytest.fail("bucket error must not be swallowed")

    assert exc_info.value is err
    fs.ls.assert_not_called()
    fs.rm.assert_not_called()
    fs.rmdir.assert_not_called()
