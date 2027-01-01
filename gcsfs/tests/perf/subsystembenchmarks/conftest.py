import json
import multiprocessing
import os

# Keep the pytest benchmark parent off TorchTPU/libtpu autoload when test
# modules import torch; launched children run worker modules directly and
# child_env strips this for non-CPU ranks.
os.environ["TORCH_DEVICE_BACKEND_AUTOLOAD"] = "0"

import pytest

from gcsfs.tests.perf._common.resource_monitor import ResourceMonitor
from gcsfs.tests.perf.subsystembenchmarks._common import accelerator, placement
from gcsfs.tests.perf.subsystembenchmarks._common.benchmark_publish import (  # noqa: F401
    pytest_benchmark_generate_json,
    pytest_benchmark_update_machine_info,
)

# ResourceMonitor runs a sampler thread before DataLoader workers start. Force the safe
# start method before any benchmark creates workers; forking the threaded pytest process can
# inherit locked interpreter/library state and deadlock.
multiprocessing.set_start_method("spawn", force=True)


CASES_ENV = placement.CASES_ENV


def _is_empty_parameter_set(item) -> bool:
    skip = item.get_closest_marker("skip")
    reason = (skip.kwargs.get("reason", "") if skip is not None else "") or ""
    return reason.startswith("got empty parameter set")


@pytest.hookimpl(trylast=True)
def pytest_collection_modifyitems(config, items):
    """Enforce exact --cases selection; with --nodes, drop empty-parametrize items.

    Under --nodes a node with no matching case must collect nothing (run.py exits
    2); without it collection matches main.
    """
    if not config.getoption("--run-benchmarks", default=False):
        return
    if placement.job_nodes() is not None:
        items[:] = [item for item in items if not _is_empty_parameter_set(item)]

    raw_cases = os.environ.get(CASES_ENV, "").strip()
    if raw_cases:
        wanted = set(raw_cases.split())
        matched = []
        found = set()
        for item in items:
            callspec = getattr(item, "callspec", None)
            params = callspec.params.get("params") if callspec is not None else None
            name = getattr(params, "name", None)
            if name in wanted:
                matched.append(item)
                found.add(name)
        missing = sorted(wanted - found)
        if missing:
            raise pytest.UsageError(f"unknown case id(s): {', '.join(missing)}")
        items[:] = matched


def pytest_collection_finish(session):
    if not session.config.getoption("--run-benchmarks", default=False):
        return
    out_path = os.environ.get(placement.COLLECTED_CASES_FILE_ENV)
    if not out_path:
        return
    accel = None
    per_node = None
    cases_by_id = {}
    for item in session.items:
        if item.get_closest_marker("skip") is not None:
            continue
        callspec = getattr(item, "callspec", None)
        if callspec is None or "params" not in callspec.params:
            continue
        params = callspec.params["params"]
        if hasattr(params, "max_world_size") and hasattr(params, "name"):
            if accel is None:
                accel = accelerator.accelerator_type()
            if placement.is_host_only(params):
                dpn = 1
            else:
                if per_node is None:
                    per_node = placement.devices_per_node()
                dpn = per_node
            result = placement.plan(params, accel, dpn, nodes=None)
            if isinstance(result, placement.Skip):
                continue
            cases_by_id[params.name] = {"id": params.name, "nodes": result.active_nodes}
    entries = [cases_by_id[k] for k in sorted(cases_by_id)]
    with open(out_path, "w") as f:
        json.dump(entries, f)


@pytest.fixture(scope="session", autouse=True)
def _clean_subsystem_env(request):
    """Isolate subsystem unit tests from caller ``GCSFS_SUBSYSTEM_*`` env."""
    if request.config.getoption("--run-benchmarks", default=False):
        yield
        return
    with pytest.MonkeyPatch.context() as mp:
        for key in list(os.environ):
            if key.startswith("GCSFS_SUBSYSTEM_"):
                mp.delenv(key, raising=False)
        mp.setenv(accelerator.DEVICE_ENV, "cpu")
        yield


@pytest.fixture
def monitor():
    return ResourceMonitor
