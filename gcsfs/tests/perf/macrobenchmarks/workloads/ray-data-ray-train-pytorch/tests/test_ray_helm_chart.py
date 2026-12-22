"""Helm chart rendering and validation tests for ray-data-ray-train-pytorch."""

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
    set_json: tuple[str, ...] = (),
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
    for value in set_json:
        cmd += ["--set-json", value]
    return subprocess.run(cmd, capture_output=True, text=True)


def _render(
    *sets: str,
    release: str = "t",
    namespace: str | None = None,
    set_json: tuple[str, ...] = (),
) -> list[dict]:
    result = _render_raw(*sets, release=release, namespace=namespace, set_json=set_json)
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
    assert "tolerations" not in pod_spec
    assert "kueue.x-k8s.io/queue-name" not in (jobset["metadata"].get("labels") or {})
    assert "declared-duration-minutes" not in (pod_meta.get("labels") or {})
    assert "gcsfs-macrobench/exclusive-node" not in (pod_meta.get("labels") or {})
    assert env["ACCELERATOR"] == "cpu"
    assert env["USE_GPU"] == "false"
    assert not any(k.startswith(("TPU_", "RAY_TPU_")) for k in env)
    assert env["HOST_CACHE_PATH"] == "/workload/cache"
    assert "MODEL_STAGING_ROOT" not in env
    assert "SEED_TARGET_ACCELERATOR" not in env
    assert len(resources) >= 4
    assert all(r["metadata"]["namespace"] == "default" for r in resources)
    assert _required_anti_affinity_terms(resources) == [
        {
            "topologyKey": "kubernetes.io/hostname",
            "labelSelector": {
                "matchLabels": {"jobset.sigs.k8s.io/jobset-name": "rel-a"},
            },
        }
    ]


def test_workload_gpu_alias_renders_gpu():
    resources = _render("workload.gpu=true")
    container = _container(resources)
    env = _container_env(resources)

    assert env["ACCELERATOR"] == "gpu"
    assert env["USE_GPU"] == "true"
    # 26.10-py3 needs a newer NCCL than GKE GPU nodes provide.
    assert container["image"] == (
        "nvcr.io/nvidia/pytorch:26.08-py3@sha256:"
        "3becd068f49bd2ad38f90db5f9a4803019a76933a24e63d821376c44e7a9200a"
    )
    assert container["resources"]["requests"] == {"nvidia.com/gpu": 4}
    assert container["resources"]["limits"] == {"nvidia.com/gpu": 4}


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
        "jobsetLabels.123=num",
        "jobsetLabels.true=val",
        release="rel-a",
        namespace="ns1",
    )
    jobset = _jobset(resources)
    pod_template = _pod_template(resources)
    pod_spec = pod_template["spec"]
    container = _container(resources)
    env = _container_env(resources)

    assert len(resources) >= 4
    assert all(r["metadata"]["namespace"] == "ns1" for r in resources)
    assert ".ns1.svc." in env["RAY_HEAD_ADDRESS"]
    assert env["ACCELERATOR"] == "gpu"
    assert env["USE_GPU"] == "true"
    assert container["resources"]["requests"] == {"nvidia.com/gpu": 8}
    assert container["resources"]["limits"] == {"nvidia.com/gpu": 8}
    assert container["resources"]["claims"] == [{"name": "rdma"}]
    assert pod_spec["resourceClaims"] == [
        {"name": "rdma", "resourceClaimTemplateName": "rdma-tmpl"}
    ]
    toleration_keys = [t["key"] for t in pod_spec["tolerations"]]
    assert toleration_keys.count("nvidia.com/gpu") == 1
    assert {
        "nvidia.com/gpu",
        "cloud.google.com/impending-node-termination",
        "components.gke.io/gke-managed-components",
    } <= set(toleration_keys)
    assert env["TORCH_NCCL_TRACE_BUFFER_SIZE"] == "2000"
    assert env["TORCH_NCCL_DUMP_ON_TIMEOUT"] == "1"
    assert env["TORCH_NCCL_DEBUG_INFO_TEMP_FILE"] == "/tmp/ray/flight-recorder-"
    labels = jobset["metadata"]["labels"]
    assert labels == {
        "gcsfs-macrobench/infra-prefix": "pfx",
        "123": "num",
        "true": "val",
        "kueue.x-k8s.io/queue-name": "q",
    }
    assert all(isinstance(k, str) and isinstance(v, str) for k, v in labels.items())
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
    assert not any(k.startswith(("TPU_", "RAY_TPU_")) for k in env)
    assert _required_anti_affinity_terms(resources) == [
        {
            "topologyKey": "kubernetes.io/hostname",
            "labelSelector": {
                "matchLabels": {"jobset.sigs.k8s.io/jobset-name": "rel-a"},
            },
        },
        EXCLUSIVE_NODE_TERM,
    ]


@pytest.mark.parametrize(
    ("sets", "expected_error"),
    [
        (
            ("accelerator=bogus", "workload.gpu=true"),
            "accelerator must be 'cpu', 'gpu' or 'tpu' (got \"bogus\")",
        ),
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
                "workload.gpu=true",
                "kueueQueue=q",
                "workload.nodes=2",
                "workload.ranksPerNode=4",
            ),
            "needs full nodes",
        ),
        (
            (
                "accelerator=gpu",
                "kueueQueue=q",
                "workload.nodes=2",
                "workload.ranksPerNode=0",
                "gpu.gpusPerNode=4",
            ),
            "workload.ranksPerNode=0 is below gpu.gpusPerNode=4",
        ),
        (
            ("accelerator=gpu", "workload.seedTargetAccelerator=gpu"),
            "workload.seedTargetAccelerator requires accelerator=cpu",
        ),
        (
            ("workload.gpu=true", "workload.seedTargetAccelerator=gpu"),
            "workload.seedTargetAccelerator requires accelerator=cpu",
        ),
        (
            (
                "accelerator=tpu",
                "tpu.topology=2x2x2",
                "workload.nodes=2",
                "workload.ranksPerNode=8",
                "workload.trainingStrategy=fsdp_sharded",
                "workload.seedTargetAccelerator=gpu",
            ),
            "workload.seedTargetAccelerator requires accelerator=cpu",
        ),
        (
            ("extraTolerations=not-a-list",),
            "extraTolerations must be a list",
        ),
    ],
    ids=[
        "invalid-accelerator-even-with-gpu-alias",
        "partial-gpu-multinode-kueue",
        "partial-gpu-alias-multinode-kueue",
        "zero-ranks-multinode-kueue",
        "seed-target-on-gpu",
        "seed-target-on-gpu-alias",
        "seed-target-on-tpu",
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


_TPU_BASE = (
    "accelerator=tpu",
    "tpu.topology=2x2x2",
    "workload.nodes=2",
    "workload.ranksPerNode=8",
    "workload.trainingStrategy=fsdp_sharded",
)


def test_tpu_render():
    # 2-node 2x2x2 default (no priority class) + exclusiveNode.
    resources = _render(*_TPU_BASE, "workload.exclusiveNode=true", release="rel-a")
    jobset = _jobset(resources)
    pod_tmpl = _pod_template(resources)
    pod_spec = pod_tmpl["spec"]
    container = _container(resources)
    env = _container_env(resources)

    assert container["resources"]["requests"] == {"google.com/tpu": 4}
    assert container["resources"]["limits"] == {"google.com/tpu": 4}
    assert "nvidia.com/gpu" not in container["resources"]["requests"]
    assert "claims" not in container["resources"]
    assert "resourceClaims" not in pod_spec
    assert pod_spec["nodeSelector"]["cloud.google.com/gke-tpu-accelerator"] == "tpu7x"
    assert pod_spec["nodeSelector"]["cloud.google.com/gke-tpu-topology"] == "2x2x2"
    assert pod_spec["tolerations"] == [
        {"key": "google.com/tpu", "operator": "Exists", "effect": "NoSchedule"}
    ]
    assert "kueue.x-k8s.io/priority-class" not in (
        jobset["metadata"].get("labels") or {}
    )
    assert "priorityClassName" not in pod_spec
    assert not any(k.startswith("TORCH_NCCL_") for k in env)
    assert env["TPU_NAME"] == "rel-a"
    assert env["TPU_TOPOLOGY"] == "2x2x2"
    assert env["TPU_ACCELERATOR_TYPE"] == "tpu7x-16"
    assert env["TPU_TOPOLOGY_HINT"] == "2,2,2,2"
    assert env["RAY_TPU_RESOURCE_PER_CHIP"] == "2"
    assert env["RAY_TPU_ACCELERATOR_TYPE"] == "TPU-V7X"
    assert env["ACCELERATOR"] == "tpu"
    assert env["USE_GPU"] == "false"
    assert pod_tmpl["metadata"]["labels"]["gcsfs-macrobench/exclusive-node"] == "true"
    assert EXCLUSIVE_NODE_TERM in _required_anti_affinity_terms(resources)
    assert len(_required_anti_affinity_terms(resources)) == 2

    # 1-node 2x2x1 with priority class.
    single_resources = _render(
        "accelerator=tpu",
        "tpu.topology=2x2x1",
        "workload.nodes=1",
        "workload.ranksPerNode=8",
        "workload.trainingStrategy=fsdp_sharded",
        "tpu.priority=low",
    )
    single_env = _container_env(single_resources)
    assert single_env["TPU_TOPOLOGY"] == "2x2x1"
    assert single_env["TPU_TOPOLOGY_HINT"] == "2,2,1,2"
    assert single_env["TPU_ACCELERATOR_TYPE"] == "tpu7x-8"
    assert (
        _jobset(single_resources)["metadata"]["labels"]["kueue.x-k8s.io/priority-class"]
        == "low"
    )
    assert _pod_template(single_resources)["spec"]["priorityClassName"] == "low"


@pytest.mark.parametrize(
    ("sets", "release", "expected_error"),
    [
        (
            (
                "accelerator=tpu",
                "workload.nodes=2",
                "workload.ranksPerNode=8",
                "workload.trainingStrategy=fsdp_sharded",
            ),
            "t",
            "tpu.topology is required",
        ),
        (
            (
                "accelerator=tpu",
                "tpu.topology=2x2x2",
                "workload.nodes=2",
                "workload.ranksPerNode=8",
            ),
            "t",
            "TPU accelerator supports workload.trainingStrategy='fsdp_sharded' only",
        ),
        (
            (*_TPU_BASE, "workload.ranksPerNode=4"),
            "t",
            "must equal 2x tpu.chipsPerNode",
        ),
        (
            (*_TPU_BASE, "tpu.topology=2x2x4"),
            "t",
            "does not match workload.nodes",
        ),
        (
            _TPU_BASE,
            "a" * 21,
            "must be <= 20 characters",
        ),
        (
            (*_TPU_BASE, "gpu.rdmaClaimTemplate=x"),
            "t",
            "only supported when accelerator=gpu",
        ),
        (
            (*_TPU_BASE, "workload.gpu=true"),
            "t",
            "workload.gpu is only supported when accelerator is cpu or gpu",
        ),
        (
            (*_TPU_BASE, "tpu.priority=high"),
            "t",
            "tpu.priority must be empty or one of medium, low, very-low",
        ),
        (
            (*_TPU_BASE, "tpu.topology=2x2", "workload.nodes=1"),
            "t",
            "tpu.topology must be WxHxD chip dimensions",
        ),
        (
            (*_TPU_BASE, "tpu.accelerator=tpu-v6e-slice"),
            "t",
            "tpu.accelerator must be 'tpu7x' when accelerator=tpu",
        ),
        (
            (*_TPU_BASE, "tpu.rayAcceleratorType="),
            "t",
            "tpu.rayAcceleratorType is required when accelerator=tpu",
        ),
        (
            (*_TPU_BASE, r"nodeSelector.cloud\.google\.com/gke-tpu-topology=2x2x1"),
            "t",
            'nodeSelector cloud.google.com/gke-tpu-topology="2x2x1" conflicts with the chart\'s "2x2x2"',
        ),
    ],
)
def test_tpu_validation(sets, release, expected_error):
    result = _render_raw(*sets, release=release)

    assert result.returncode != 0
    assert expected_error in result.stderr


_JOBSET_EXCLUSIVE_TOPOLOGY = "alpha.jobset.sigs.k8s.io/exclusive-topology"
_KUEUE_REQUIRED_TOPOLOGY = "kueue.x-k8s.io/podset-required-topology"
_NODE_POOL_LABEL = "cloud.google.com/gke-nodepool"

_TPU_SINGLE_HOST = (
    "accelerator=tpu",
    "tpu.topology=2x2x1",
    "workload.nodes=1",
    "workload.ranksPerNode=8",
    "workload.trainingStrategy=fsdp_sharded",
)


@pytest.mark.parametrize(
    ("sets", "expected_jobset", "expected_pod"),
    [
        # A multi-host slice is one node pool: JobSet pins it without Kueue,
        # Kueue topology-aware scheduling pins it when a queue is set.
        (_TPU_BASE, _NODE_POOL_LABEL, None),
        ((*_TPU_BASE, "kueueQueue=q"), None, _NODE_POOL_LABEL),
        (_TPU_SINGLE_HOST, None, None),
        ((*_TPU_SINGLE_HOST, "kueueQueue=q"), None, None),
        ((), None, None),
        (("accelerator=gpu", "workload.ranksPerNode=8", "kueueQueue=q"), None, None),
    ],
)
def test_tpu_multi_host_pods_stay_in_one_node_pool(sets, expected_jobset, expected_pod):
    resources = _render(*sets)
    jobset_annotations = _jobset(resources)["metadata"].get("annotations") or {}
    pod_annotations = _pod_template(resources)["metadata"]["annotations"]

    assert jobset_annotations.get(_JOBSET_EXCLUSIVE_TOPOLOGY) == expected_jobset
    assert pod_annotations.get(_KUEUE_REQUIRED_TOPOLOGY) == expected_pod


def test_ray_extra_tolerations_added_in_cpu_and_appended_in_gpu_and_tpu():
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

    tpu_pod_spec = _pod_template(_render(*_TPU_BASE, set_json=(extra_json,)))["spec"]
    assert tpu_pod_spec["tolerations"] == [
        {"key": "google.com/tpu", "operator": "Exists", "effect": "NoSchedule"},
        expected_extra,
    ]
