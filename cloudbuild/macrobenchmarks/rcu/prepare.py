"""Prepare the objects of a Rapid Cache Ultra (RCU) run from inside the cluster.

    stage-rapid SRC DST  Copy every object under SRC to the same relative path
                         under DST as RAPID objects using rcu_rapid_write=True
                         (gcloud cannot write RAPID on an RCU bucket).
    check PATH...        Fail unless gcsfs sees the bucket of every PATH as an
                         RCU bucket. A gcsfs without RCU support reads them
                         over HTTP.
    warm PATH...         Read the first MiB of every object under each PATH.
                         An admit-on-first-miss cache then ingests the whole
                         object, as long as the read comes from the cache zone.

scripts/rcu_stage.sh and scripts/rcu_prepare_reads.sh run this in a Job on the
workload node pool, which is in the cache zone. Keep it self-contained (stdlib
and gcsfs): the gcsfs wheel does not ship gcsfs.tests.
"""

import argparse
import contextlib
import logging
import shutil
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import gcsfs

MiB = 1 << 20
THREADS = 32
RAPID_PROBE_TIMEOUT_SECONDS = 300
RAPID_PROBE_INTERVAL_SECONDS = 10


def _sizes(fs, path):
    """Size of every object at or under path, keyed by its bucket/key name."""
    return {
        name: info["size"]
        for name, info in fs.find(path, detail=True).items()
        if not name.endswith("/")
    }


def _is_rapid_not_ready_error(exc) -> bool:
    """True when a RAPID probe failed because the RCU data plane isn't ready yet."""
    from google.api_core.exceptions import MethodNotImplemented

    from gcsfs.extended_gcsfs import RapidCacheUltraDisabledError

    if isinstance(exc, (RapidCacheUltraDisabledError, MethodNotImplemented)):
        return True
    if getattr(exc, "code", None) == 501 or getattr(exc, "status_code", None) == 501:
        return True
    return "GRPC_APPENDABLE_OBJECT_NOT_SUPPORTED" in str(exc)


def _probe_rapid_write(
    fs,
    dst_root,
    *,
    timeout_s=RAPID_PROBE_TIMEOUT_SECONDS,
    interval_s=RAPID_PROBE_INTERVAL_SECONDS,
    sleep=time.sleep,
    clock=time.monotonic,
):
    """Verify RAPID AAOW writes are ready on ``dst_root``'s bucket before fanning out.

    Writes and removes a 1-byte finalized RAPID object at the bucket root.
    Refuses any silent fallback to HTTP ``GCSFile`` so a bucket whose layout
    flapped back to non-RCU cannot falsely pass readiness with a STANDARD write.
    """
    from gcsfs.extended_gcsfs import RapidCacheUltraDisabledError
    from gcsfs.zonal_file import ZonalFile

    bucket = fs.split_path(dst_root)[0]
    deadline = clock() + timeout_s
    stale_probes = []
    attempt = 0
    while True:
        attempt += 1
        probe = f"gs://{bucket}/.rcu-rapid-probe-{uuid.uuid4().hex}"
        opened_non_zonal = False
        succeeded = False
        try:
            try:
                g = fs.open(probe, "wb", finalize_on_close=True)
                if not isinstance(g, ZonalFile):
                    opened_non_zonal = True
                    if hasattr(g, "discard"):
                        with contextlib.suppress(Exception):
                            g.discard()
                    if hasattr(g, "closed"):
                        g.closed = True
                    raise RapidCacheUltraDisabledError(
                        f"bucket {bucket!r} opened {type(g).__name__} instead of "
                        "ZonalFile; refusing HTTP fallback for RAPID write probe"
                    )
                with g:
                    g.write(b"x")
                succeeded = True
            finally:
                if not opened_non_zonal:
                    try:
                        fs.rm(probe)
                    except FileNotFoundError:
                        pass
                    except Exception as cleanup_exc:
                        if succeeded:
                            raise
                        stale_probes.append(probe)
                        logging.warning(
                            "could not delete RCU readiness probe %s: %s",
                            probe,
                            cleanup_exc,
                        )
            for stale_probe in stale_probes:
                try:
                    fs.rm(stale_probe)
                except FileNotFoundError:
                    pass
            return
        except Exception as exc:
            if succeeded or not _is_rapid_not_ready_error(exc):
                raise
            now = clock()
            if now >= deadline:
                raise
            if hasattr(fs, "invalidate_storage_layout_cache"):
                fs.invalidate_storage_layout_cache(bucket)
            wait_s = min(interval_s, deadline - now)
            print(
                f"RAPID write probe attempt {attempt} failed with not-ready "
                f"error ({exc}); retrying in {wait_s}s..."
            )
            sleep(wait_s)


def stage_rapid(
    fs,
    src,
    dst,
    *,
    check_paths=(),
    probe_timeout_s=RAPID_PROBE_TIMEOUT_SECONDS,
    probe_interval_s=RAPID_PROBE_INTERVAL_SECONDS,
    sleep=time.sleep,
    clock=time.monotonic,
):
    check(
        fs,
        [dst, *check_paths],
        timeout_s=probe_timeout_s,
        interval_s=probe_interval_s,
        sleep=sleep,
        clock=clock,
    )
    src_root = src.removeprefix("gs://").rstrip("/")
    dst_root = dst.rstrip("/")

    names = list(_sizes(fs, src))
    if not names:
        raise RuntimeError(f"no objects found to stage under {src!r}")

    for bucket in dict.fromkeys(fs.split_path(p)[0] for p in (dst_root, *check_paths)):
        _probe_rapid_write(
            fs,
            f"gs://{bucket}",
            timeout_s=probe_timeout_s,
            interval_s=probe_interval_s,
            sleep=sleep,
            clock=clock,
        )

    def copy(name):
        if name == src_root:
            target = dst_root
        elif name.startswith(src_root + "/"):
            target = f"{dst_root}/{name[len(src_root) + 1 :]}"
        else:
            raise ValueError(
                f"object {name!r} returned by find({src!r}) is outside {src_root!r}"
            )
        with fs.open(name, "rb") as f, fs.open(target, "wb") as g:
            shutil.copyfileobj(f, g, 16 * MiB)

    with ThreadPoolExecutor(THREADS) as pool:
        list(pool.map(copy, names))
    print(f"Staged {len(names)} objects from {src} to {dst}.")


def check(
    fs,
    paths,
    *,
    timeout_s=RAPID_PROBE_TIMEOUT_SECONDS,
    interval_s=RAPID_PROBE_INTERVAL_SECONDS,
    sleep=time.sleep,
    clock=time.monotonic,
):
    if not hasattr(fs, "_sync_lookup_bucket_layout"):
        raise SystemExit(
            "The gcsfs under test has no Rapid Cache Ultra support: it would "
            "read the run buckets over HTTP."
        )
    buckets = []
    for path in paths:
        bucket = fs.split_path(path)[0]
        if not bucket:
            raise SystemExit(
                f"Cannot check Rapid Cache Ultra layout: path {path!r} "
                "has no bucket name."
            )
        buckets.append(bucket)
    for bucket in buckets:
        deadline = clock() + timeout_s
        attempt = 0
        while True:
            attempt += 1
            layout = fs._sync_lookup_bucket_layout(bucket)
            if getattr(layout, "is_rcu", False):
                break
            now = clock()
            if now >= deadline:
                raise SystemExit(
                    f"gcsfs does not see bucket {bucket} as a Rapid Cache Ultra "
                    f"bucket (layout: {layout})."
                )
            if hasattr(fs, "invalidate_storage_layout_cache"):
                fs.invalidate_storage_layout_cache(bucket)
            wait_s = min(interval_s, deadline - now)
            print(
                f"RCU layout check attempt {attempt} for bucket {bucket} returned "
                f"is_rcu=False (layout: {layout}); retrying in {wait_s}s..."
            )
            sleep(wait_s)
    print(f"gcsfs sees {', '.join(buckets)} as Rapid Cache Ultra buckets.")


def warm(fs, paths):
    check(fs, paths)
    sizes = {}
    for path in paths:
        sizes.update(_sizes(fs, path))
    if not sizes:
        raise RuntimeError(f"no objects found to warm under {paths!r}")

    def read(name):
        if sizes[name]:
            fs.cat_file(name, start=0, end=min(sizes[name], MiB))

    with ThreadPoolExecutor(THREADS) as pool:
        list(pool.map(read, sizes))
    print(f"Read the first MiB of {len(sizes)} objects ({sum(sizes.values())} bytes).")


def main(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    commands = parser.add_subparsers(dest="command", required=True)
    stage = commands.add_parser("stage-rapid")
    stage.add_argument("src")
    stage.add_argument("dst")
    stage.add_argument(
        "--check-buckets",
        nargs="*",
        default=[],
        help=(
            "Additional bucket paths that must report an RCU layout and allow "
            "writing and deleting a temporary 1-byte RAPID readiness probe at "
            "the bucket root."
        ),
    )
    commands.add_parser("check").add_argument("paths", nargs="+")
    commands.add_parser("warm").add_argument("paths", nargs="+")
    args = parser.parse_args(argv)

    if args.command == "stage-rapid":
        # RCU writes default to HTTP (STANDARD); opt in to RAPID over gRPC.
        stage_rapid(
            gcsfs.GCSFileSystem(rcu_rapid_write=True),
            args.src,
            args.dst,
            check_paths=args.check_buckets,
        )
    elif args.command == "check":
        check(gcsfs.GCSFileSystem(), args.paths)
    else:
        warm(gcsfs.GCSFileSystem(), args.paths)


if __name__ == "__main__":
    main()
