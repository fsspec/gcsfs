"""Helm chart rendering and validation tests for hf-datasets-pytorch-lightning."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from gcsfs.tests.perf._common import helm_test_utils as htu

HELM_CHART_DIR = Path(__file__).resolve().parents[1] / "helm_chart"


def _render_raw(
    *sets: str,
    release: str = "t",
    namespace: str | None = None,
    set_json: tuple[str, ...] = (),
) -> subprocess.CompletedProcess:
    return htu.render_raw(
        HELM_CHART_DIR,
        release,
        values_files=("values_base.yaml",),
        set_values=sets,
        set_json=set_json,
        extra_args=("--namespace", namespace) if namespace is not None else (),
    )


def _render(
    *sets: str,
    release: str = "t",
    namespace: str | None = None,
    set_json: tuple[str, ...] = (),
) -> list[dict]:
    return htu.render(
        HELM_CHART_DIR,
        release,
        values_files=("values_base.yaml",),
        set_values=sets,
        set_json=set_json,
        extra_args=("--namespace", namespace) if namespace is not None else (),
    )


def _jobset(resources: list[dict]) -> dict:
    return htu.jobset(resources)


def _pod_template(resources: list[dict]) -> dict:
    return htu.pod_template(_jobset(resources))


def _container(resources: list[dict]) -> dict:
    return htu.container(_jobset(resources))


def _container_env(resources: list[dict]) -> dict[str, str | None]:
    return htu.container_env(_container(resources))


def _required_anti_affinity_terms(resources: list[dict]) -> list[dict]:
    return htu.required_anti_affinity_terms(htu.pod_spec(_jobset(resources)))


def test_cpu_default_render():
    resources = _render(release="rel-a")
    jobset = _jobset(resources)
    pod_meta = _pod_template(resources)["metadata"]
    pod_spec = _pod_template(resources)["spec"]
    container = _container(resources)
    env = _container_env(resources)

    resources_block = container.get("resources") or {}
    assert "nvidia.com/gpu" not in (resources_block.get("requests") or {})
    assert "nvidia.com/gpu" not in (resources_block.get("limits") or {})
    assert "resourceClaims" not in pod_spec
    assert "tolerations" not in pod_spec
    assert "kueue.x-k8s.io/queue-name" not in (jobset["metadata"].get("labels") or {})
    assert "declared-duration-minutes" not in (pod_meta.get("labels") or {})
    assert "gcsfs-macrobench/exclusive-node" not in (pod_meta.get("labels") or {})
    assert env["ACCELERATOR"] == "cpu"
    assert env["HOST_CACHE_PATH"] == "/workload/cache"
    assert "MODEL_STAGING_ROOT" not in env
    assert "SEED_TARGET_ACCELERATOR" not in env
    assert len(resources) == 4
    assert all(r["metadata"]["namespace"] == "default" for r in resources)
    assert _required_anti_affinity_terms(resources) == [
        {
            "topologyKey": "kubernetes.io/hostname",
            "labelSelector": {
                "matchLabels": {"jobset.sigs.k8s.io/jobset-name": "rel-a"},
            },
        }
    ]


def test_gpu_shared_cluster_render():
    resources = _render(
        "accelerator=gpu",
        "workload.ranksPerNode=8",
        "gpu.rdmaClaimTemplate=rdma-tmpl",
        "kueueQueue=q",
        "declaredDurationMinutes=150",
        "workload.hostCachePath=",
        "workload.exclusiveNode=true",
        "jobsetLabels.gcsfs-macrobench/infra-prefix=pfx",
        "jobsetLabels.true=yes",
        release="rel-a",
        namespace="ns1",
    )
    jobset = _jobset(resources)
    pod_template = _pod_template(resources)
    pod_spec = pod_template["spec"]
    container = _container(resources)
    env = _container_env(resources)

    assert len(resources) == 4
    assert all(r["metadata"]["namespace"] == "ns1" for r in resources)
    assert ".ns1.svc." in env["MASTER_ADDR"]
    # 26.10-py3 needs a newer NCCL than GKE GPU nodes provide.
    assert container["image"] == (
        "nvcr.io/nvidia/pytorch:26.08-py3@sha256:"
        "3becd068f49bd2ad38f90db5f9a4803019a76933a24e63d821376c44e7a9200a"
    )
    assert container["resources"]["requests"] == {"nvidia.com/gpu": 8}
    assert container["resources"]["limits"] == {"nvidia.com/gpu": 8}
    assert container["resources"]["claims"] == [{"name": "rdma"}]
    assert pod_spec["resourceClaims"] == [
        {"name": "rdma", "resourceClaimTemplateName": "rdma-tmpl"}
    ]
    assert {
        "nvidia.com/gpu",
        "cloud.google.com/impending-node-termination",
        "components.gke.io/gke-managed-components",
    } <= {t["key"] for t in pod_spec["tolerations"]}
    assert jobset["metadata"]["labels"] == {
        "gcsfs-macrobench/infra-prefix": "pfx",
        "true": "yes",
        "kueue.x-k8s.io/queue-name": "q",
    }
    assert pod_template["metadata"]["labels"] == {
        "declared-duration-minutes": "150",
        "gcsfs-macrobench/exclusive-node": "true",
    }
    assert (
        pod_template["metadata"]["annotations"][
            "kueue.x-k8s.io/podset-preferred-topology"
        ]
        == "kubernetes.io/hostname"
    )
    assert env["MODEL_STAGING_ROOT"] == "/dev/shm"
    assert "HOST_CACHE_PATH" not in env
    assert htu.EXCLUSIVE_NODE_TERM in _required_anti_affinity_terms(resources)
    assert len(_required_anti_affinity_terms(resources)) == 2


@pytest.mark.parametrize(
    ("sets", "expected_error"),
    [
        (
            (
                "accelerator=gpu",
                "kueueQueue=q",
                "workload.nodes=2",
                "workload.ranksPerNode=4",
            ),
            "needs full nodes",
        ),
        (
            (
                "accelerator=gpu",
                "gpu.gpusPerNode=4",
                "workload.ranksPerNode=8",
            ),
            "exceeds gpu.gpusPerNode=4",
        ),
        (
            ("accelerator=gpu", "workload.seedTargetAccelerator=gpu"),
            "workload.seedTargetAccelerator requires accelerator=cpu",
        ),
        (
            ("extraTolerations=not-a-list",),
            "extraTolerations must be a list",
        ),
    ],
    ids=[
        "partial-gpu-multinode-kueue",
        "ranks-exceed-gpus-per-node",
        "seed-target-on-gpu",
        "extra-tolerations-non-list",
    ],
)
def test_invalid_chart_values_fail(sets, expected_error):
    result = _render_raw(*sets)
    assert result.returncode != 0
    assert expected_error in result.stderr


@pytest.mark.parametrize(
    ("sets", "expected"),
    [
        ((), None),
        (("activeDeadlineSeconds=6000",), 6000),
        # Kubernetes fails a Job with a zero deadline as soon as it starts.
        (("activeDeadlineSeconds=0",), None),
    ],
    ids=["default", "set", "zero"],
)
def test_active_deadline_seconds_render(sets, expected):
    job_spec = _jobset(_render(*sets))["spec"]["replicatedJobs"][0]["template"]["spec"]
    assert job_spec.get("activeDeadlineSeconds") == expected


def test_lightning_extra_tolerations_added_in_cpu_and_appended_in_gpu():
    extra_json = (
        'extraTolerations=[{"key":"example.com/pool","operator":"Equal",'
        '"value":"cpu-pool","effect":"NoSchedule"}]'
    )
    expected_extra = {
        "key": "example.com/pool",
        "operator": "Equal",
        "value": "cpu-pool",
        "effect": "NoSchedule",
    }

    cpu_pod_spec = _pod_template(_render(set_json=(extra_json,)))["spec"]
    assert cpu_pod_spec["tolerations"] == [expected_extra]

    gpu_pod_spec = _pod_template(
        _render("accelerator=gpu", "workload.ranksPerNode=8", set_json=(extra_json,))
    )["spec"]
    assert gpu_pod_spec["tolerations"] == [
        {"key": "nvidia.com/gpu", "operator": "Exists"},
        {"key": "cloud.google.com/impending-node-termination", "operator": "Exists"},
        {"key": "components.gke.io/gke-managed-components", "operator": "Exists"},
        expected_extra,
    ]
