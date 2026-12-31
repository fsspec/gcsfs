"""Shared gcsfs helpers used across benchmark suites."""

import inspect
import logging

import fsspec

_GRPC_CLIENT_ATTRS = ("_storage_control_client", "_grpc_client")
_RCU_Z_BUCKET_TYPES = frozenset({"standard_rcu_z", "hns_rcu_z"})


def _is_running(loop) -> bool:
    return (
        loop is not None
        and callable(getattr(loop, "is_running", None))
        and bool(loop.is_running())
    )


def _has_open_grpc_resources(fs) -> bool:
    if any(getattr(fs, attr, None) for attr in _GRPC_CLIENT_ATTRS):
        return True
    cache = getattr(fs, "_mrd_pool_cache", None)
    return (
        cache is not None
        and not getattr(cache, "_closed", False)
        and bool(getattr(cache, "_mrd_queues", None))
    )


def parallel_upload_used(fs, bucket_type: str | None, size_bytes: int | None) -> bool:
    """Whether gcsfs uploads a write of ``size_bytes`` with a parallel upload.

    Mirrors the routing in ``_pipe_file`` and ``_put_file``: the option must be
    on, writes on the gRPC path (Zonal, ``*_rcu_z``) must finalize, and the
    upload must reach ``parallel_upload_threshold``. Assumes ``rcu_rapid_write``
    is enabled on ``*_rcu_z`` filesystems.
    """
    used = bool(getattr(fs, "parallel_upload", False))
    finalize_on_close = getattr(fs, "finalize_on_close", None)
    if bucket_type == "zonal":
        # Zonal writes stay unfinalized unless finalize_on_close is True.
        used = used and bool(finalize_on_close)
    elif bucket_type in _RCU_Z_BUCKET_TYPES:
        # RCU writes finalize unless finalize_on_close is False.
        used = used and (finalize_on_close is None or bool(finalize_on_close))
    threshold = getattr(fs, "parallel_upload_threshold", None)
    if (
        isinstance(threshold, int)
        and not isinstance(threshold, bool)
        and isinstance(size_bytes, int)
        and not isinstance(size_bytes, bool)
    ):
        used = used and size_bytes >= threshold
    return used


def close_fs(fs) -> None:
    """Close a fresh gcsfs instance's gRPC clients and HTTP session.

    Logs errors instead of raising them, since it runs in finally blocks.
    """
    loop = getattr(fs, "loop", None)
    close_resources = getattr(fs, "_close_resources", None)
    if callable(close_resources) and inspect.iscoroutinefunction(close_resources):
        if _is_running(loop):
            try:
                fsspec.asyn.sync(loop, close_resources, timeout=5.0)
            except Exception as exc:
                logging.warning("could not close the gcsfs gRPC clients: %s", exc)
        elif _has_open_grpc_resources(fs):
            logging.warning(
                "skipping gcsfs gRPC client cleanup because the event loop is not running"
            )
    session = getattr(fs, "_session", None)
    if session is None or getattr(session, "closed", False) is True:
        return
    try:
        if _is_running(loop):
            if callable(
                getattr(session, "close", None)
            ) and inspect.iscoroutinefunction(session.close):
                fsspec.asyn.sync(loop, session.close, timeout=5.0)
            else:
                logging.warning(
                    "skipping gcsfs HTTP session cleanup because session.close "
                    "is not a coroutine function on a running loop"
                )
        elif hasattr(fs, "close_session"):
            fs.close_session(loop, session)
    except Exception as exc:
        logging.warning("could not close the gcsfs HTTP session: %s", exc)
