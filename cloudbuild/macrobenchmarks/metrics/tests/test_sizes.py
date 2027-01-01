import io
import tarfile
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
from metrics import sizes


class _FakeStorage:
    """list_blobs(bucket, prefix) over a canned {bucket: [(name, size), ...]}."""

    def __init__(self, by_bucket):
        self.by_bucket = by_bucket

    def list_blobs(self, bucket_name, prefix=""):
        for name, size in self.by_bucket.get(bucket_name, []):
            if name.startswith(prefix):
                yield SimpleNamespace(name=name, size=size)


def test_split_gs_path_handles_gs_gcs_and_bare():
    assert sizes.split_gs_path("gs://b/run/step-1") == ("b", "run/step-1")
    assert sizes.split_gs_path("gcs://b/run/step-1") == ("b", "run/step-1")
    assert sizes.split_gs_path("b/run/step-1") == ("b", "run/step-1")
    assert sizes.split_gs_path("gs://b") == ("b", "")


def test_gcs_du_sums_under_prefix_with_segment_boundary():
    client = _FakeStorage(
        {
            "b": [
                ("run/step-1/shard0", 100),
                ("run/step-1/shard1", 50),
                ("run/step-10/shard0", 999),
                ("run/step-100", 888),
                ("other", 7),
            ]
        }
    )
    assert sizes.gcs_du(client, "gs://b/run/step-1") == 150
    assert sizes.gcs_du(client, "gcs://b/run/step-1/") == 150
    assert sizes.gcs_du(client, "gs://b/run/step-100") == 888
    assert sizes.gcs_du(client, "gs://b") == 2044


def test_gcs_du_trailing_slash_excludes_same_name_file_and_scans_dir_prefix():
    seen_prefixes = []

    class _RecordingStorage(_FakeStorage):
        def list_blobs(self, bucket_name, prefix=""):
            seen_prefixes.append(prefix)
            return super().list_blobs(bucket_name, prefix=prefix)

    client = _RecordingStorage(
        {
            "b": [
                ("run/step-1", 40),
                ("run/step-1/shard0", 100),
                ("run/step-10/shard0", 999),
            ]
        }
    )
    assert sizes.gcs_du(client, "gs://b/run/step-1/") == 100
    assert seen_prefixes == ["run/step-1/"]


def test_gcs_du_none_when_no_match():
    client = _FakeStorage({"b": [("run/step-10/shard0", 100)]})
    assert sizes.gcs_du(client, "gs://b/run/step-1") is None
    assert sizes.gcs_du(client, "gs://b/missing") is None


def test_restored_checkpoint_location_picks_earliest_end():
    rows = [
        {"checkpoint_location": "gs://c/step200", "end_time": 200.0},
        {"checkpoint_location": "gs://c/step100", "end_time": 100.0},
        {"checkpoint_location": None, "end_time": 5.0},
    ]
    assert sizes.restored_checkpoint_location(rows) == "gs://c/step100"
    assert sizes.restored_checkpoint_location([]) is None


def test_dataset_du_and_sample_count_uses_largest_shard_and_respects_boundary():
    # du and count come from a single listing. The largest object is the
    # representative shard (its bytes/row best matches the du-weighted average);
    # a tiny sidecar or sibling prefix must not be chosen.
    client = _FakeStorage(
        {
            "ds": [
                ("train/_meta.json", 10),
                ("train/a.parquet", 990),
                ("train/big.parquet", 2000),  # largest under train/
                ("train2/huge.parquet", 9000),  # sibling prefix must be excluded
            ]
        }
    )

    def count_shard(blob):
        assert blob.name == "train/big.parquet"  # largest, not sidecar or sibling
        return 200  # 2000 bytes / 200 rows -> 10 bytes/sample

    du, count = sizes.dataset_du_and_sample_count(
        client, "gcs://ds/train", count_shard=count_shard
    )
    assert du == 3000  # 10 + 990 + 2000
    assert count == 300  # du 3000 / 10 bytes-per-sample


def test_shard_num_rows_uses_pyarrow_metadata_for_parquet(tmp_path, monkeypatch):
    parquet_path = tmp_path / "shard.parquet"
    pq.write_table(pa.table({"text": ["a", "b", "c", "d", "e"]}), parquet_path)

    def fail_hf(*args, **kwargs):
        raise AssertionError("datasets should not run for parquet")

    monkeypatch.setattr(sizes, "_hf_num_rows", fail_hf)
    assert sizes._shard_num_rows(str(tmp_path), "shard.parquet") == 5


def test_shard_num_rows_uses_hf_for_non_parquet(tmp_path, monkeypatch):
    called = []

    def fake_hf(local_dir, filename):
        called.append((local_dir, filename))
        return 42

    monkeypatch.setattr(sizes, "_hf_num_rows", fake_hf)
    assert sizes._shard_num_rows(str(tmp_path), "shard.jsonl") == 42
    assert called == [(str(tmp_path), "shard.jsonl")]


def test_hf_num_rows_counts_webdataset_tar_without_decoding_images(tmp_path):
    tar_path = tmp_path / "shard.tar"
    with tarfile.open(tar_path, "w") as tf:
        for i in range(3):
            for ext, data in (
                ("jpg", b"not-a-real-jpeg"),
                ("txt", f"cap {i}".encode()),
            ):
                info = tarfile.TarInfo(f"{i:04d}.{ext}")
                info.size = len(data)
                tf.addfile(info, io.BytesIO(data))
    assert sizes._hf_num_rows(str(tmp_path), "shard.tar") == 3


def test_hf_num_rows_counts_jsonl_and_csv(tmp_path):
    (tmp_path / "shard.jsonl").write_text('{"text": "a"}\n{"text": "b"}\n')
    (tmp_path / "shard.csv").write_text("x,y\n1,2\n3,4\n5,6\n")
    assert sizes._hf_num_rows(str(tmp_path), "shard.jsonl") == 2
    assert sizes._hf_num_rows(str(tmp_path), "shard.csv") == 3


def test_dataset_du_and_sample_count_none_when_no_objects():
    client = _FakeStorage({"ds": []})
    assert sizes.dataset_du_and_sample_count(
        client, "gs://ds", count_shard=lambda b: 5
    ) == (None, None)


def test_dataset_du_and_sample_count_du_survives_count_failure():
    # Counting a shard (download + parse) is best-effort: on failure du is still
    # returned so dataset_size_bytes is preserved; only the count is dropped.
    client = _FakeStorage({"ds": [("a.parquet", 1000)]})

    def boom(blob):
        raise RuntimeError("unparseable shard")

    du, count = sizes.dataset_du_and_sample_count(client, "gs://ds", count_shard=boom)
    assert du == 1000
    assert count is None


def test_dataset_du_and_sample_count_no_count_when_shard_uncountable():
    client = _FakeStorage({"ds": [("a.parquet", 100)]})
    du, count = sizes.dataset_du_and_sample_count(
        client, "gs://ds", count_shard=lambda b: 0
    )
    assert du == 100
    assert count is None


def test_size_rows_emits_dataset_size_sample_count_and_checkpoint():
    client = _FakeStorage(
        {
            "ds": [("train/0.parquet", 1000)],
            "ckpt": [("checkpoints/step100/shard0", 400)],
        }
    )
    rows = sizes.size_rows(
        client,
        dataset_bucket="ds",
        restored_location="gs://ckpt/checkpoints/step100",
        count_shard=lambda b: 100,  # 1000 bytes / 100 rows -> 10 bytes/sample
    )
    by_metric = {r.metric: r for r in rows}
    assert by_metric["dataset_size_bytes"].peak == 1000
    assert by_metric["dataset_sample_count"].peak == 100  # du 1000 / 10 per sample
    assert by_metric["checkpoint_restored_bytes"].peak == 400


def test_size_rows_skips_missing_inputs():
    client = _FakeStorage({"ds": []})  # dataset du -> None
    rows = sizes.size_rows(client, dataset_bucket="ds", restored_location=None)
    assert rows == []
