"""Pre-run permission and resource checks for benchmark pods and VMs."""

from __future__ import annotations

import contextlib
import importlib
import inspect
import logging
import os
import re
import subprocess
import sys

from gcsfs.tests.perf.subsystembenchmarks._common import (
    accelerator,
    cli,
    config_loader,
    placement,
)
from gcsfs.tests.perf.subsystembenchmarks.dataloading import bucket


class PreflightError(RuntimeError):
    """Raised when pre-run GCS bucket or model read checks fail."""


@contextlib.contextmanager
def _temp_env(overrides: dict[str, str]):
    """Temporarily apply env overrides and restore the prior state on exit."""
    if not overrides:
        yield
        return
    saved = {k: os.environ.get(k) for k in overrides}
    os.environ.update(overrides)
    try:
        yield
    finally:
        for key, prev in saved.items():
            if prev is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = prev


def _group_parts(group_dir: str) -> tuple[str, str] | None:
    """Return ``(subsystem, engine)`` for a group under ``subsystembenchmarks/``."""
    ssb_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    rel = os.path.relpath(os.path.abspath(group_dir), ssb_root)
    if rel.startswith("..") or os.path.isabs(rel):
        return None
    parts = rel.split(os.sep)
    if len(parts) != 2:
        return None
    return parts[0], parts[1]


def _group_configurator(group_dir: str):
    """Return the concrete ``BaseBenchmarkConfigurator`` for ``group_dir``, or None."""
    parts = _group_parts(group_dir)
    if parts is None:
        return None
    mod_name = f"gcsfs.tests.perf.subsystembenchmarks.{parts[0]}.{parts[1]}.configs"
    try:
        mod = importlib.import_module(mod_name)
    except ModuleNotFoundError as exc:
        if exc.name == mod_name or (
            exc.name is not None and mod_name.startswith(f"{exc.name}.")
        ):
            return None
        raise
    candidates = [
        obj
        for obj in vars(mod).values()
        if isinstance(obj, type)
        and issubclass(obj, config_loader.BaseBenchmarkConfigurator)
        and obj.__module__ == mod.__name__
    ]
    if len(candidates) != 1:
        return None
    return candidates[0](mod.__file__)


def _filter_case_ids_via_pytest(group_dir: str, filter_expr: str) -> set[str] | None:
    """Ask ``pytest --collect-only`` which case IDs match ``filter_expr``.

    Delegates ``-k`` matching directly to pytest instead of duplicating expression
    evaluation or hardcoding test filenames/names. Returns None if collection
    errored (e.g. invalid ``-k`` syntax), exited with no tests and no deselected
    items (e.g. module-level ``pytest.importorskip``), or produced no parseable
    node IDs, so preflight stays conservative and lets ``run_suite`` report any
    pytest error.
    """
    cmd = (
        [sys.executable, "-m", "pytest"]
        + cli.build_collect_args(group_dir, filter_expr=filter_expr)
        + ["--color=no"]
    )
    env = os.environ.copy()
    env.pop(placement.COLLECTED_CASES_FILE_ENV, None)
    env.pop("PYTEST_ADDOPTS", None)
    if not env.get("GCSFS_SUBSYSTEM_BUCKET_PREFIX"):
        env["GCSFS_SUBSYSTEM_BUCKET_PREFIX"] = "listing"
    proc = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=600)
    if proc.returncode == 5:
        if re.search(r"\b[1-9]\d* deselected\b", proc.stdout):
            return set()
        return None
    if proc.returncode != 0:
        return None
    matched: set[str] = set()
    for line in proc.stdout.splitlines():
        stripped = line.strip()
        if stripped.startswith("===") and stripped.endswith("==="):
            break
        if "::" not in stripped:
            continue
        after_file = stripped.split("::", 1)[1]
        if "[" in after_file and after_file.endswith("]"):
            matched.add(after_file.split("[", 1)[1][:-1])
    return matched or None


def config_model_ids(
    group_dir: str,
    *,
    model_id_override: str = "",
    sweep_axes: str | None = None,
    cases_filter: str | None = None,
    filter_expr: str = "",
) -> set[str]:
    """Return ``gs://`` model IDs referenced by the selected cases in ``group_dir``.

    Reuses the group's configurator with the current sweep axes, ``--model-id``
    override, ``--cases``/``--filter`` selections, and placement filtering so
    preflight only checks models that the run will actually use.
    """
    configurator = _group_configurator(group_dir)
    if configurator is None:
        raise PreflightError(
            f"no benchmark configurator found for group directory {group_dir!r}"
        )

    overrides: dict[str, str] = {}
    if model_id_override:
        overrides["GCSFS_SUBSYSTEM_MODEL_ID"] = model_id_override
    if sweep_axes is not None:
        overrides["GCSFS_SUBSYSTEM_SWEEP_AXES"] = sweep_axes
    if cases_filter is not None:
        overrides[placement.CASES_ENV] = cases_filter

    with _temp_env(overrides):
        cases = configurator.generate_cases()
        matched_ids = (
            _filter_case_ids_via_pytest(group_dir, filter_expr)
            if filter_expr and cases
            else None
        )

    raw_cases = (
        cases_filter
        if cases_filter is not None
        else os.environ.get(placement.CASES_ENV, "")
    ).strip()
    if raw_cases:
        wanted = set(raw_cases.split())
        cases = [c for c in cases if c.name in wanted]

    if matched_ids is not None:
        cases = [c for c in cases if c.name in matched_ids]

    if cases:
        # Same decision as placement.select, so preflight checks exactly the
        # models of the cases this run executes.
        job_n = placement.job_nodes()
        accel = accelerator.accelerator_type()
        resolved: list[int] = []

        def per_node() -> int:
            if not resolved:
                resolved.append(placement.devices_per_node())
            return resolved[0]

        kept = []
        for case in cases:
            include, reason = placement.case_decision(case, accel, job_n, per_node)
            if include and reason is None:
                kept.append(case)
        cases = kept

    ids: set[str] = set()
    for case in cases:
        mid = getattr(case, "model_id", "")
        if isinstance(mid, str) and mid.startswith("gs://"):
            ids.add(mid)
    return ids


def _preflight_bucket_name(bucket_prefix: str) -> str:
    return bucket.case_bucket_name(bucket_prefix, "pf")


def _close_fs(fs) -> None:
    """Close an owned gcsfs instance's gRPC clients and HTTP session."""
    if hasattr(fs, "_close_resources"):
        try:
            import fsspec

            fsspec.asyn.sync(fs.loop, fs._close_resources)
        except Exception as exc:
            logging.warning("could not close preflight gcsfs gRPC clients: %s", exc)
    session = getattr(fs, "session", None)
    if session is None or getattr(session, "closed", False) is True:
        return
    try:
        loop = getattr(fs, "loop", None)
        if (
            loop is not None
            and callable(getattr(loop, "is_running", None))
            and loop.is_running()
            and callable(getattr(session, "close", None))
            and inspect.iscoroutinefunction(session.close)
        ):
            import fsspec

            fsspec.asyn.sync(loop, session.close)
        elif hasattr(fs, "close_session"):
            fs.close_session(loop, session)
    except Exception as exc:
        logging.warning("could not close preflight gcsfs HTTP session: %s", exc)


def check(
    project: str,
    location: str,
    bucket_prefix: str,
    model_ids: set[str],
    *,
    check_bucket: bool = True,
    bucket_kwargs: dict | None = None,
    fs=None,
) -> None:
    """Verify the GCS operations a run needs before running any case.

    Creates and deletes a bucket with ``bucket_kwargs`` (the run's bucket tier, from
    ``dataloading.bucket.bucket_kwargs``), and for each ``gs://`` model lists its files
    and reads one byte (or fetches object metadata when all objects are 0-byte).
    """
    gs_models = sorted(m for m in model_ids if m.startswith("gs://"))
    if not check_bucket and not gs_models:
        return
    bucket_name = _preflight_bucket_name(bucket_prefix) if check_bucket else None
    owned_fs = fs is None
    if owned_fs:
        import gcsfs

        fs = gcsfs.GCSFileSystem(project=project, skip_instance_cache=True)

    try:
        if check_bucket:
            need_cleanup = True
            try:
                try:
                    fs.mkdir(bucket_name, location=location, **(bucket_kwargs or {}))
                except Exception as exc:
                    need_cleanup = False
                    raise PreflightError(
                        f"failed to create preflight bucket gs://{bucket_name} "
                        f"in project {project!r} ({location}): {exc}"
                    ) from exc
                try:
                    fs.rmdir(bucket_name)
                    need_cleanup = False
                except Exception as exc:
                    need_cleanup = False
                    raise PreflightError(
                        f"failed to delete preflight bucket gs://{bucket_name}: {exc}"
                    ) from exc
            except BaseException:
                if need_cleanup:
                    # Pod termination arrives as SIGINT and may land inside mkdir
                    # (after GCS created the bucket), between mkdir and rmdir, or
                    # inside rmdir: delete it before propagating.
                    with contextlib.suppress(Exception):
                        fs.rmdir(bucket_name)
                raise

        for model_id in gs_models:
            _check_model_readable(fs, model_id)
    finally:
        if owned_fs:
            _close_fs(fs)


def _check_model_readable(fs, model_id: str) -> None:
    try:
        entries = fs.ls(model_id, detail=True)
    except Exception as exc:
        raise PreflightError(f"failed to list model {model_id}: {exc}") from exc
    files = [
        e for e in entries if e.get("type") == "file" and not e["name"].endswith("/")
    ]
    if not files:
        raise PreflightError(
            f"model path {model_id} has no files (empty, only a folder placeholder, "
            "or inaccessible)"
        )
    nonempty = [e for e in files if e.get("size") is None or e["size"] > 0]
    if not nonempty:
        sample = files[0]["name"]
        try:
            if hasattr(fs, "invalidate_cache"):
                fs.invalidate_cache(sample)
            fs.info(sample)
        except Exception as exc:
            raise PreflightError(
                f"failed to read model object gs://{sample}: {exc}"
            ) from exc
        return
    sample = next(
        (e["name"] for e in nonempty if e["name"].rsplit("/", 1)[-1] == "config.json"),
        nonempty[0]["name"],
    )
    try:
        fs.cat_file(sample, start=0, end=1)
    except Exception as exc:
        raise PreflightError(
            f"failed to read model object gs://{sample}: {exc}"
        ) from exc
