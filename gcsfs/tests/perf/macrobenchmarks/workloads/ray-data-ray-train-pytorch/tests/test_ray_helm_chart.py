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
    assert "kueue.x-k8s.io/queue-name" not in (jobset["metadata"].get("labels") or {})
    assert "declared-duration-minutes" not in (pod_meta.get("labels") or {})
    assert "gcsfs-macrobench/exclusive-node" not in (pod_meta.get("labels") or {})
    assert env["ACCELERATOR"] == "cpu"
    assert env["USE_GPU"] == "false"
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
    ],
    ids=[
        "invalid-accelerator-even-with-gpu-alias",
        "partial-gpu-multinode-kueue",
        "partial-gpu-alias-multinode-kueue",
        "zero-ranks-multinode-kueue",
        "seed-target-on-gpu",
        "seed-target-on-gpu-alias",
        "seed-target-on-tpu",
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


def test_tpu_requests_chips_selectors_and_toleration():
    resources = _render(
        "accelerator=tpu",
        "tpu.topology=2x2x2",
        "workload.nodes=2",
        "workload.ranksPerNode=8",
        "workload.trainingStrategy=fsdp_sharded",
    )
    pod_spec = _pod_template(resources)["spec"]
    container = _container(resources)
    env = _container_env(resources)

    assert container["resources"]["requests"] == {"google.com/tpu": 4}
    assert container["resources"]["limits"] == {"google.com/tpu": 4}
    assert "nvidia.com/gpu" not in container["resources"]["requests"]
    assert "nvidia.com/gpu" not in container["resources"]["limits"]
    assert "claims" not in container["resources"]
    assert "resourceClaims" not in pod_spec
    assert pod_spec["nodeSelector"]["cloud.google.com/gke-tpu-accelerator"] == "tpu7x"
    assert pod_spec["nodeSelector"]["cloud.google.com/gke-tpu-topology"] == "2x2x2"
    assert pod_spec["tolerations"] == [
        {"key": "google.com/tpu", "operator": "Exists", "effect": "NoSchedule"}
    ]
    assert not any(k.startswith("TORCH_NCCL_") for k in env)


def test_tpu_env():
    resources = _render(
        "accelerator=tpu",
        "tpu.topology=2x2x2",
        "workload.nodes=2",
        "workload.ranksPerNode=8",
        "workload.trainingStrategy=fsdp_sharded",
    )
    env = _container_env(resources)

    assert env["TPU_NAME"] == "t"
    assert env["TPU_TOPOLOGY"] == "2x2x2"
    assert env["TPU_ACCELERATOR_TYPE"] == "tpu7x-16"
    assert env["TPU_TOPOLOGY_HINT"] == "2,2,2,2"
    assert env["RAY_TPU_RESOURCE_PER_CHIP"] == "2"
    assert env["RAY_TPU_ACCELERATOR_TYPE"] == "TPU-V7X"
    assert env["ACCELERATOR"] == "tpu"
    assert env["USE_GPU"] == "false"

    single_node_env = _container_env(
        _render(
            "accelerator=tpu",
            "tpu.topology=2x2x1",
            "workload.nodes=1",
            "workload.ranksPerNode=8",
            "workload.trainingStrategy=fsdp_sharded",
        )
    )
    assert single_node_env["TPU_TOPOLOGY"] == "2x2x1"
    assert single_node_env["TPU_TOPOLOGY_HINT"] == "2,2,1,2"
    assert single_node_env["TPU_ACCELERATOR_TYPE"] == "tpu7x-8"
    assert single_node_env["RAY_TPU_RESOURCE_PER_CHIP"] == "2"


def test_tpu_priority_sets_label_and_priority_class():
    default_resources = _render(
        "accelerator=tpu",
        "tpu.topology=2x2x2",
        "workload.nodes=2",
        "workload.ranksPerNode=8",
        "workload.trainingStrategy=fsdp_sharded",
    )
    default_jobset = _jobset(default_resources)
    default_pod_spec = _pod_template(default_resources)["spec"]
    assert "kueue.x-k8s.io/priority-class" not in (
        default_jobset["metadata"].get("labels") or {}
    )
    assert "priorityClassName" not in default_pod_spec

    prio_resources = _render(
        "accelerator=tpu",
        "tpu.topology=2x2x2",
        "workload.nodes=2",
        "workload.ranksPerNode=8",
        "workload.trainingStrategy=fsdp_sharded",
        "tpu.priority=low",
    )
    prio_jobset = _jobset(prio_resources)
    prio_pod_spec = _pod_template(prio_resources)["spec"]
    assert prio_jobset["metadata"]["labels"]["kueue.x-k8s.io/priority-class"] == "low"
    assert prio_pod_spec["priorityClassName"] == "low"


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
            (
                "accelerator=tpu",
                "tpu.topology=2x2x2",
                "workload.nodes=2",
                "workload.ranksPerNode=8",
                "workload.trainingStrategy=fsdp_full",
            ),
            "t",
            "TPU accelerator supports workload.trainingStrategy='fsdp_sharded' only",
        ),
        (
            (
                "accelerator=tpu",
                "tpu.topology=2x2x2",
                "workload.nodes=2",
                "workload.ranksPerNode=8",
                "workload.trainingStrategy=model_parallel_sharded",
            ),
            "t",
            "TPU accelerator supports workload.trainingStrategy='fsdp_sharded' only",
        ),
        (
            (
                "accelerator=tpu",
                "tpu.topology=2x2x2",
                "workload.nodes=2",
                "workload.ranksPerNode=4",
                "workload.trainingStrategy=fsdp_sharded",
            ),
            "t",
            "must equal 2x tpu.chipsPerNode",
        ),
        (
            (
                "accelerator=tpu",
                "tpu.topology=2x2x2",
                "workload.nodes=2",
                "workload.ranksPerNode=6",
                "workload.trainingStrategy=fsdp_sharded",
            ),
            "t",
            "must equal 2x tpu.chipsPerNode",
        ),
        (
            (
                "accelerator=tpu",
                "tpu.topology=2x2x4",
                "workload.nodes=2",
                "workload.ranksPerNode=8",
                "workload.trainingStrategy=fsdp_sharded",
            ),
            "t",
            "does not match workload.nodes",
        ),
        (
            (
                "accelerator=tpu",
                "tpu.topology=2x2x2",
                "workload.nodes=2",
                "workload.ranksPerNode=8",
                "workload.trainingStrategy=fsdp_sharded",
            ),
            "a" * 21,
            "must be <= 20 characters",
        ),
        (
            (
                "accelerator=tpu",
                "tpu.topology=2x2x2",
                "workload.nodes=2",
                "workload.ranksPerNode=8",
                "workload.trainingStrategy=fsdp_sharded",
                "gpu.rdmaClaimTemplate=x",
            ),
            "t",
            "only supported when accelerator=gpu",
        ),
        (
            (
                "accelerator=tpu",
                "tpu.topology=2x2x2",
                "workload.nodes=2",
                "workload.ranksPerNode=8",
                "workload.trainingStrategy=fsdp_sharded",
                "workload.gpu=true",
            ),
            "t",
            "workload.gpu is only supported when accelerator is cpu or gpu",
        ),
        (
            (
                "accelerator=tpu",
                "tpu.topology=2x2x2",
                "workload.nodes=2",
                "workload.ranksPerNode=8",
                "workload.trainingStrategy=fsdp_sharded",
                "tpu.priority=high",
            ),
            "t",
            "tpu.priority must be empty or one of medium, low, very-low",
        ),
        (
            (
                "accelerator=tpu",
                "tpu.topology=2x2",
                "workload.nodes=1",
                "workload.ranksPerNode=8",
                "workload.trainingStrategy=fsdp_sharded",
            ),
            "t",
            "tpu.topology must be WxHxD chip dimensions",
        ),
        (
            (
                "accelerator=tpu",
                "tpu.topology=2x2x1x2",
                "workload.nodes=2",
                "workload.ranksPerNode=8",
                "workload.trainingStrategy=fsdp_sharded",
            ),
            "t",
            "tpu.topology must be WxHxD chip dimensions",
        ),
        (
            (
                "accelerator=tpu",
                "tpu.accelerator=",
                "tpu.topology=2x2x2",
                "workload.nodes=2",
                "workload.ranksPerNode=8",
                "workload.trainingStrategy=fsdp_sharded",
            ),
            "t",
            "tpu.accelerator is required when accelerator=tpu",
        ),
        (
            (
                "accelerator=tpu",
                "tpu.accelerator=tpu-v6e-slice",
                "tpu.topology=2x2x2",
                "workload.nodes=2",
                "workload.ranksPerNode=8",
                "workload.trainingStrategy=fsdp_sharded",
            ),
            "t",
            "tpu.accelerator must be 'tpu7x' when accelerator=tpu",
        ),
        (
            (
                "accelerator=tpu",
                "tpu.rayAcceleratorType=",
                "tpu.topology=2x2x2",
                "workload.nodes=2",
                "workload.ranksPerNode=8",
                "workload.trainingStrategy=fsdp_sharded",
            ),
            "t",
            "tpu.rayAcceleratorType is required when accelerator=tpu",
        ),
        (
            (
                "accelerator=tpu",
                "tpu.topology=2x2x2",
                "workload.nodes=2",
                "workload.ranksPerNode=8",
                "workload.trainingStrategy=fsdp_sharded",
                r"nodeSelector.cloud\.google\.com/gke-tpu-accelerator=tpu-v6e-slice",
            ),
            "t",
            'nodeSelector cloud.google.com/gke-tpu-accelerator="tpu-v6e-slice" conflicts with the chart\'s "tpu7x"',
        ),
        (
            (
                "accelerator=tpu",
                "tpu.topology=2x2x2",
                "workload.nodes=2",
                "workload.ranksPerNode=8",
                "workload.trainingStrategy=fsdp_sharded",
                r"nodeSelector.cloud\.google\.com/gke-tpu-topology=2x2x1",
            ),
            "t",
            'nodeSelector cloud.google.com/gke-tpu-topology="2x2x1" conflicts with the chart\'s "2x2x2"',
        ),
    ],
)
def test_tpu_validation(sets, release, expected_error):
    result = _render_raw(*sets, release=release)

    assert result.returncode != 0
    assert expected_error in result.stderr


def test_cpu_and_gpu_renders_unchanged():
    for sets in (
        (),
        ("accelerator=gpu", "workload.ranksPerNode=8"),
    ):
        resources = _render(*sets)
        env = _container_env(resources)
        assert not any(k.startswith("TPU_") for k in env)
        assert not any(k.startswith("RAY_TPU_") for k in env)


def test_ray_default_tolerations_unchanged():
    cpu_pod_spec = _pod_template(_render())["spec"]
    assert "tolerations" not in cpu_pod_spec

    gpu_pod_spec = _pod_template(_render("accelerator=gpu", "workload.ranksPerNode=8"))[
        "spec"
    ]
    assert gpu_pod_spec["tolerations"] == [
        {"key": "nvidia.com/gpu", "operator": "Exists"},
        {"key": "cloud.google.com/impending-node-termination", "operator": "Exists"},
        {"key": "components.gke.io/gke-managed-components", "operator": "Exists"},
    ]

    tpu_pod_spec = _pod_template(
        _render(
            "accelerator=tpu",
            "tpu.topology=2x2x2",
            "workload.nodes=2",
            "workload.ranksPerNode=8",
            "workload.trainingStrategy=fsdp_sharded",
        )
    )["spec"]
    assert tpu_pod_spec["tolerations"] == [
        {"key": "google.com/tpu", "operator": "Exists", "effect": "NoSchedule"}
    ]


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

    tpu_pod_spec = _pod_template(
        _render(
            "accelerator=tpu",
            "tpu.topology=2x2x2",
            "workload.nodes=2",
            "workload.ranksPerNode=8",
            "workload.trainingStrategy=fsdp_sharded",
            set_json=(extra_json,),
        )
    )["spec"]
    assert tpu_pod_spec["tolerations"] == [
        {"key": "google.com/tpu", "operator": "Exists", "effect": "NoSchedule"},
        expected_extra,
    ]


@pytest.mark.parametrize(
    ("sets", "set_json"),
    [
        (("extraTolerations=not-a-list",), ()),
        ((), ('extraTolerations={"key":"example.com/pool"}',)),
    ],
)
def test_ray_extra_tolerations_non_list_fails(sets, set_json):
    result = _render_raw(*sets, set_json=set_json)
    assert result.returncode != 0
    assert "extraTolerations must be a list" in result.stderr
