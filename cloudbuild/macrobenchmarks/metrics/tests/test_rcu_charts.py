"""gcsfs.rcuRapidWrite in the workload charts: *_rcu_z runs (seed and
measured) set it so gcsfs writes RAPID objects to RCU buckets over gRPC; by
default writes go over HTTP (STANDARD)."""

from pathlib import Path

import pytest

from gcsfs.tests.perf._common import helm_test_utils as htu

WORKLOADS = (
    Path(__file__).resolve().parents[4] / "gcsfs/tests/perf/macrobenchmarks/workloads"
)
CHARTS = ["hf-datasets-pytorch-lightning", "ray-data-ray-train-pytorch"]


def _workload_env(chart, *sets):
    docs = htu.render(
        WORKLOADS / chart / "helm_chart",
        "t",
        values_files=("values_base.yaml",),
        set_values=sets,
    )
    return htu.container_env(htu.container(htu.jobset(docs)))


@pytest.mark.parametrize("chart", CHARTS)
def test_rcu_rapid_write_sets_fsspec_env_var(chart):
    env = _workload_env(chart, "gcsfs.rcuRapidWrite=true")

    assert env["FSSPEC_GCS_RCU_RAPID_WRITE"] == "true"
    assert "GCSFS_EXPERIMENTAL_ZB_HNS_SUPPORT" not in env


@pytest.mark.parametrize("chart", CHARTS)
@pytest.mark.parametrize(
    "sets", [(), ("gcsfs.rcuRapidWrite=false",)], ids=["default", "false"]
)
def test_rcu_rapid_write_is_omitted_by_default_and_when_false(chart, sets):
    env = _workload_env(chart, *sets)

    assert "FSSPEC_GCS_RCU_RAPID_WRITE" not in env
    assert "GCSFS_EXPERIMENTAL_ZB_HNS_SUPPORT" not in env
