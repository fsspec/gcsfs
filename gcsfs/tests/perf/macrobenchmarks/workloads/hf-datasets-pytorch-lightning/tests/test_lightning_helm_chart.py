"""Helm chart rendering and validation tests for hf-datasets-pytorch-lightning."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

HELM_CHART_DIR = Path(__file__).resolve().parents[1] / "helm_chart"


def _helm_bin() -> str:
    helm_bin = shutil.which("helm") or os.environ.get("HELM_BIN", "")
    if not helm_bin or not os.path.isfile(helm_bin):
        pytest.skip("helm binary not available")
    return helm_bin


def _render_raw(
    *sets: str,
    release: str = "t",
    namespace: str | None = None,
) -> subprocess.CompletedProcess:
    cmd = [
        _helm_bin(),
        "template",
        release,
        str(HELM_CHART_DIR),
        "-f",
        str(HELM_CHART_DIR / "values_base.yaml"),
    ]
    if namespace is not None:
        cmd += ["--namespace", namespace]
    for value in sets:
        cmd += ["--set", value]
    return subprocess.run(cmd, capture_output=True, text=True, timeout=60)


def _render(
    *sets: str,
    release: str = "t",
    namespace: str | None = None,
) -> list[dict]:
    result = _render_raw(*sets, release=release, namespace=namespace)
    assert result.returncode == 0, result.stderr
    return [doc for doc in yaml.safe_load_all(result.stdout) if doc]


def _jobset(resources: list[dict]) -> dict:
    return next(r for r in resources if r.get("kind") == "JobSet")


def _pod_template(resources: list[dict]) -> dict:
    return _jobset(resources)["spec"]["replicatedJobs"][0]["template"]["spec"][
        "template"
    ]


def _container(resources: list[dict]) -> dict:
    (container,) = _pod_template(resources)["spec"]["containers"]
    return container


def _container_env(resources: list[dict]) -> dict[str, str | None]:
    return {e["name"]: e.get("value") for e in _container(resources)["env"]}


EXCLUSIVE_NODE_TERM = {
    "topologyKey": "kubernetes.io/hostname",
    "namespaceSelector": {},
    "labelSelector": {
        "matchLabels": {"gcsfs-macrobench/exclusive-node": "true"},
    },
}


def _required_anti_affinity_terms(resources: list[dict]) -> list[dict]:
    affinity = _pod_template(resources)["spec"].get("affinity") or {}
    return affinity.get("podAntiAffinity", {}).get(
        "requiredDuringSchedulingIgnoredDuringExecution", []
    )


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
    assert EXCLUSIVE_NODE_TERM in _required_anti_affinity_terms(resources)
    assert len(_required_anti_affinity_terms(resources)) == 2


def test_cpu_seed_target_and_exclusive_node_without_single_pod_per_node():
    resources = _render(
        "accelerator=cpu",
        "workload.seedTargetAccelerator=gpu",
        "workload.singlePodPerNode=false",
        "workload.exclusiveNode=true",
        release="rel-a",
    )
    assert _container_env(resources)["SEED_TARGET_ACCELERATOR"] == "gpu"
    assert _required_anti_affinity_terms(resources) == [EXCLUSIVE_NODE_TERM]


@pytest.mark.parametrize(
    ("sets", "expected_error"),
    [
        (("accelerator=tpu",), "accelerator must be 'cpu' or 'gpu'"),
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
            ("accelerator=cpu", "workload.seedTargetAccelerator=tpu"),
            "workload.seedTargetAccelerator must be empty or 'gpu'",
        ),
    ],
    ids=[
        "invalid-accelerator",
        "partial-gpu-multinode-kueue",
        "ranks-exceed-gpus-per-node",
        "seed-target-on-gpu",
        "seed-target-tpu",
    ],
)
def test_invalid_chart_values_fail(sets, expected_error):
    result = _render_raw(*sets)
    assert result.returncode != 0
    assert expected_error in result.stderr
