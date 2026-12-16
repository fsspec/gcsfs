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


def test_cpu_default_render_has_no_accelerator_resources():
    resources = _render()
    jobset = _jobset(resources)
    pod_spec = _pod_template(resources)["spec"]
    container = _container(resources)
    env = _container_env(resources)

    resources_block = container.get("resources") or {}
    assert "nvidia.com/gpu" not in (resources_block.get("requests") or {})
    assert "nvidia.com/gpu" not in (resources_block.get("limits") or {})
    assert "resourceClaims" not in pod_spec
    assert "kueue.x-k8s.io/queue-name" not in (jobset["metadata"].get("labels") or {})
    assert env["ACCELERATOR"] == "cpu"
    assert "SEED_TARGET_ACCELERATOR" not in env
    assert len(resources) == 4
    assert all(r["metadata"]["namespace"] == "default" for r in resources)


def test_gpu_requests_ranks_per_node_gpus_and_tolerations():
    resources = _render("accelerator=gpu", "workload.ranksPerNode=8")
    pod_spec = _pod_template(resources)["spec"]
    container = _container(resources)

    assert container["resources"]["requests"] == {"nvidia.com/gpu": 8}
    assert container["resources"]["limits"] == {"nvidia.com/gpu": 8}
    toleration_keys = {t["key"] for t in pod_spec["tolerations"]}
    assert {
        "nvidia.com/gpu",
        "cloud.google.com/impending-node-termination",
        "components.gke.io/gke-managed-components",
    } <= toleration_keys


def test_gpu_dra_claim_and_queue_annotations():
    resources = _render(
        "accelerator=gpu",
        "workload.ranksPerNode=8",
        "gpu.rdmaClaimTemplate=rdma-tmpl",
        "kueueQueue=q",
    )
    jobset = _jobset(resources)
    pod_template = _pod_template(resources)
    pod_spec = pod_template["spec"]
    container = _container(resources)

    assert pod_spec["resourceClaims"] == [
        {"name": "rdma", "resourceClaimTemplateName": "rdma-tmpl"}
    ]
    assert container["resources"]["claims"] == [{"name": "rdma"}]
    assert jobset["metadata"]["labels"]["kueue.x-k8s.io/queue-name"] == "q"
    assert (
        pod_template["metadata"]["annotations"][
            "kueue.x-k8s.io/podset-preferred-topology"
        ]
        == "kubernetes.io/hostname"
    )


def test_declared_duration_is_a_pod_template_label():
    default_pod_meta = _pod_template(_render())["metadata"]
    assert "declared-duration-minutes" not in (default_pod_meta.get("labels") or {})

    pod_meta = _pod_template(_render("declaredDurationMinutes=150"))["metadata"]
    assert pod_meta["labels"]["declared-duration-minutes"] == "150"


def test_jobset_labels_rendered():
    resources = _render(
        "jobsetLabels.gcsfs-macrobench/infra-prefix=pfx",
        "jobsetLabels.true=yes",
    )
    jobset = _jobset(resources)

    assert jobset["metadata"]["labels"]["gcsfs-macrobench/infra-prefix"] == "pfx"
    assert jobset["metadata"]["labels"]["true"] == "yes"


def test_release_namespace_is_used():
    resources = _render(namespace="ns1")
    env = _container_env(resources)

    assert len(resources) == 4
    assert all(r["metadata"]["namespace"] == "ns1" for r in resources)
    assert ".ns1.svc." in env["MASTER_ADDR"]


def test_invalid_accelerator_fails():
    result = _render_raw("accelerator=tpu")

    assert result.returncode != 0
    assert "accelerator must be 'cpu' or 'gpu'" in result.stderr


def test_multinode_queue_requires_full_gpu_nodes():
    result = _render_raw(
        "accelerator=gpu",
        "kueueQueue=q",
        "workload.nodes=2",
        "workload.ranksPerNode=4",
    )

    assert result.returncode != 0
    assert "needs full nodes" in result.stderr


def test_seed_target_only_on_cpu():
    result = _render_raw(
        "accelerator=gpu",
        "workload.seedTargetAccelerator=gpu",
    )
    assert result.returncode != 0
    assert "workload.seedTargetAccelerator requires accelerator=cpu" in result.stderr

    env = _container_env(
        _render("accelerator=cpu", "workload.seedTargetAccelerator=gpu")
    )
    assert env["SEED_TARGET_ACCELERATOR"] == "gpu"

    tpu_result = _render_raw("accelerator=cpu", "workload.seedTargetAccelerator=tpu")
    assert tpu_result.returncode != 0
    assert "workload.seedTargetAccelerator must be empty or 'gpu'" in tpu_result.stderr


def test_model_staging_root_uses_dev_shm_only_when_host_cache_disabled():
    default_env = _container_env(_render())
    assert "MODEL_STAGING_ROOT" not in default_env
    assert default_env["HOST_CACHE_PATH"] == "/workload/cache"

    no_cache_env = _container_env(_render("workload.hostCachePath="))
    assert no_cache_env["MODEL_STAGING_ROOT"] == "/dev/shm"
    assert "HOST_CACHE_PATH" not in no_cache_env


def _required_anti_affinity_terms(resources: list[dict]) -> list[dict]:
    affinity = _pod_template(resources)["spec"].get("affinity") or {}
    return affinity.get("podAntiAffinity", {}).get(
        "requiredDuringSchedulingIgnoredDuringExecution", []
    )


EXCLUSIVE_NODE_TERM = {
    "topologyKey": "kubernetes.io/hostname",
    "namespaceSelector": {},
    "labelSelector": {
        "matchLabels": {"gcsfs-macrobench/exclusive-node": "true"},
    },
}


def test_exclusive_node_off_by_default():
    resources = _render(release="rel-a")
    pod_labels = _pod_template(resources)["metadata"].get("labels") or {}
    terms = _required_anti_affinity_terms(resources)

    assert "gcsfs-macrobench/exclusive-node" not in pod_labels
    assert terms == [
        {
            "topologyKey": "kubernetes.io/hostname",
            "labelSelector": {
                "matchLabels": {"jobset.sigs.k8s.io/jobset-name": "rel-a"},
            },
        }
    ]


@pytest.mark.parametrize(
    "mode_sets",
    [
        ("accelerator=cpu",),
        ("accelerator=gpu", "workload.ranksPerNode=8"),
    ],
    ids=["cpu", "gpu"],
)
def test_exclusive_node_adds_label_and_cross_namespace_anti_affinity(mode_sets):
    resources = _render(
        *mode_sets,
        "workload.exclusiveNode=true",
        "declaredDurationMinutes=150",
        release="rel-a",
    )
    pod_labels = _pod_template(resources)["metadata"]["labels"]
    terms = _required_anti_affinity_terms(resources)

    assert pod_labels["gcsfs-macrobench/exclusive-node"] == "true"
    assert pod_labels["declared-duration-minutes"] == "150"
    assert terms == [
        {
            "topologyKey": "kubernetes.io/hostname",
            "labelSelector": {
                "matchLabels": {"jobset.sigs.k8s.io/jobset-name": "rel-a"},
            },
        },
        EXCLUSIVE_NODE_TERM,
    ]


def test_exclusive_node_works_when_single_pod_per_node_is_false():
    resources = _render(
        "workload.singlePodPerNode=false",
        "workload.exclusiveNode=true",
        release="rel-a",
    )
    pod_labels = _pod_template(resources)["metadata"]["labels"]
    terms = _required_anti_affinity_terms(resources)

    assert pod_labels["gcsfs-macrobench/exclusive-node"] == "true"
    assert terms == [EXCLUSIVE_NODE_TERM]
