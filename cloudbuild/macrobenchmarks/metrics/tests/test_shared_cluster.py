"""Tests for shared-cluster helpers in cloudbuild/macrobenchmarks/scripts/lib.sh.

Exercises connect_cluster, shared_workload_helm_args, seed_workload_helm_args,
and queue/eviction/deadline-aware wait_for_jobset by sourcing lib.sh under bash
with stubbed gcloud/kubectl/helm/date/sleep binaries (and rendering the real
Lightning Helm chart when the helm binary is installed).
"""

import os
import re
import shutil
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml

from .test_rcu_scripts import GCLOUD_STUB, HELM_STUB

REPO = Path(__file__).resolve().parents[4]
PIPELINE_YAML = REPO / "cloudbuild/macrobenchmarks/macrobenchmarks-cloudbuild.yaml"
LIB_SH = REPO / "cloudbuild/macrobenchmarks/scripts/lib.sh"
LIGHTNING_CHART = (
    REPO
    / "gcsfs/tests/perf/macrobenchmarks/workloads"
    / "hf-datasets-pytorch-lightning/helm_chart"
)
RAY_CHART = (
    REPO
    / "gcsfs/tests/perf/macrobenchmarks/workloads"
    / "ray-data-ray-train-pytorch/helm_chart"
)
PLUMBING = (
    "PATH",
    "STUB_LOG",
    "STUB_SEQ",
    "STUB_DATE_FILE",
    "FAILED_FILE",
    "BUILD_VARS_FILE",
    "WORKSPACE_DIR",
    "TMPDIR",
)

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")

# Kubectl stub that replays per-field responses from $STUB_SEQ (lines formatted
# as "<field>:<value>", where <field> is suspend|completed|failed|restarts).
# Each matching call pops the first line for that field; when none remain, it
# falls back to $STUB_<FIELD>_DEFAULT (empty if unset).
KUBECTL_SEQ_STUB = r"""#!/usr/bin/env bash
echo "kubectl $*" >> "$STUB_LOG"

pop_field() {
  local field="$1" default_val="$2" val=""
  if [[ -n "${STUB_SEQ:-}" && -f "$STUB_SEQ" ]]; then
    local lineno
    lineno=$(grep -n -m1 "^${field}:" "$STUB_SEQ" | cut -d: -f1 || true)
    if [[ -n "$lineno" ]]; then
      val=$(sed -n "${lineno}p" "$STUB_SEQ")
      val="${val#"${field}:"}"
      sed -i "${lineno}d" "$STUB_SEQ"
      if [[ "$val" == "__FAIL__" ]]; then
        return 1
      fi
      if [[ "$val" == "__NOTFOUND__" ]]; then
        echo 'Error from server (NotFound): jobsets.jobset.x-k8s.io "j" not found' >&2
        return 1
      fi
      printf '%s\n' "$val"
      return 0
    fi
  fi
  if [[ -n "$default_val" ]]; then
    printf '%s\n' "$default_val"
  fi
}

case "$*" in
  "get jobset "*"{.spec.suspend}"*)
    pop_field suspend "${STUB_SUSPEND_DEFAULT:-}" || exit 1 ;;
  "get jobset "*Completed*)
    pop_field completed "${STUB_COMPLETED_DEFAULT:-}" || exit 1 ;;
  "get jobset "*Failed*)
    pop_field failed "${STUB_FAILED_DEFAULT:-}" || exit 1 ;;
  "get jobset "*"{.status.restarts}"*)
    pop_field restarts "${STUB_RESTARTS_DEFAULT:-}" || exit 1 ;;
  "get --raw /apis/jobset.x-k8s.io/v1alpha2"*)
    if [[ -n "${STUB_JOBSET_API_FAIL:-}" ]]; then
      echo "Error from server (NotFound): the server could not find the requested resource" >&2
      exit 1
    fi
    printf '{"kind":"APIResourceList","resources":[{"name":"jobsets"}]}\n' ;;
  "get crd "*)
    echo "ERROR: check_cluster must not require cluster-scoped get crd" >&2
    exit 1 ;;
  "auth can-i "*)
    ans="${STUB_CAN_I:-yes}"
    # $STUB_CAN_I_DENY is a regex over "<verb> <resource>".
    if [[ -n "${STUB_CAN_I_DENY:-}" && "$3 $4" =~ $STUB_CAN_I_DENY ]]; then
      ans="no"
    fi
    if [[ -n "${STUB_CAN_I_WARN:-}" ]]; then
      echo "Warning: the client version is newer than the server version" >&2
    fi
    echo "$ans"
    [[ "$ans" == "yes" ]] || exit 1 ;;
  "get localqueues.kueue.x-k8s.io "*)
    if [[ "${STUB_LOCALQUEUE:-}" == "missing" ]]; then
      echo "Error from server (NotFound): localqueues.kueue.x-k8s.io \"$3\" not found" >&2
      exit 1
    fi
    if [[ "${STUB_LOCALQUEUE:-}" == "error" ]]; then
      echo "Error from server (InternalError): an error on the server" >&2
      exit 1
    fi
    echo "localqueue.kueue.x-k8s.io/$3" ;;
  "get serviceaccounts "*)
    if [[ "${STUB_SERVICEACCOUNT:-}" == "missing" ]]; then
      echo "Error from server (NotFound): serviceaccounts \"$3\" not found" >&2
      exit 1
    fi
    if [[ "${STUB_SERVICEACCOUNT:-}" == "error" ]]; then
      echo "Error from server (InternalError): an error on the server" >&2
      exit 1
    fi
    echo "serviceaccount/$3" ;;
  "get pods "*"nodeName"*)
    # $STUB_PODS holds one "<node>|<startTime>" line per pod.
    if [[ -n "${STUB_PODS_FAIL:-}" ]]; then
      echo 'Error from server (Forbidden): pods is forbidden' >&2
      exit 1
    fi
    if [[ -n "${STUB_PODS:-}" ]]; then
      printf '%s\n' "$STUB_PODS"
    fi ;;
  "get jobsets "*)
    if [[ -n "${STUB_JOBSETS:-}" ]]; then
      printf '%s\n' "$STUB_JOBSETS"
    fi ;;
  "config set-context "*)
    if [[ -n "${STUB_SET_CONTEXT_FAIL:-}" ]]; then
      echo "error: set-context failed" >&2
      exit 1
    fi ;;
  "describe jobset "*)
    if [[ -n "${STUB_DIAG_FAIL:-}" ]]; then
      echo "Error from server (InternalError): describe jobset failed" >&2
      exit 1
    fi
    if [[ -n "${STUB_DESCRIBE_JOBSET:-}" ]]; then
      printf '%s\n' "$STUB_DESCRIBE_JOBSET"
    fi ;;
  "get pods "*"-o wide"*)
    if [[ -n "${STUB_DIAG_FAIL:-}" ]]; then
      echo "Error from server (Forbidden): pods list failed" >&2
      exit 1
    fi ;;
  "get pods "*"containerStatuses"*)
    if [[ -n "${STUB_DIAG_FAIL:-}" ]]; then
      echo "Error from server (Forbidden): pods status failed" >&2
      exit 1
    fi
    if [[ -n "${STUB_POD_STATUS:-}" ]]; then
      printf '%s\n' "$STUB_POD_STATUS"
    fi ;;
  "get pods "*"metadata.name"*)
    if [[ -n "${STUB_DIAG_FAIL:-}" ]]; then
      echo "Error from server (Forbidden): pods names failed" >&2
      exit 1
    fi
    if [[ -n "${STUB_DIAG_PODS:-}" ]]; then
      printf '%s\n' "$STUB_DIAG_PODS"
    fi ;;
  "get events "*)
    if [[ -n "${STUB_DIAG_FAIL:-}" || -n "${STUB_EVENTS_FAIL:-}" ]]; then
      echo "Error from server (Forbidden): events is forbidden" >&2
      exit 1
    fi
    if [[ -n "${STUB_EVENTS:-}" ]]; then
      printf '%s\n' "$STUB_EVENTS"
    fi ;;
  "logs "*)
    pod="$2"
    if [[ -n "${STUB_LOGS_FAIL_POD:-}" && "$pod" == "$STUB_LOGS_FAIL_POD" ]]; then
      echo "Error from server (BadRequest): container is waiting to start" >&2
      exit 1
    fi
    echo "log-line-from-${pod}" ;;
esac
exit 0
"""

# Date stub that advances 30s per `date +%s` call using $STUB_DATE_FILE.
DATE_STUB = r"""#!/usr/bin/env bash
echo "date $*" >> "$STUB_LOG"
if [[ "$*" == "+%s" && -n "${STUB_DATE_FILE:-}" ]]; then
  now=$(cat "$STUB_DATE_FILE")
  echo "$now"
  echo $((now + 30)) > "$STUB_DATE_FILE"
  exit 0
fi
exec /bin/date "$@"
"""

GCLOUD_KUBECONFIG_STUB = (
    GCLOUD_STUB.rstrip().removesuffix("exit 0").rstrip()
    + '\necho "KUBECONFIG=${KUBECONFIG:-}" >> "$STUB_LOG"\nexit 0\n'
)


def _stub(body):
    return f"#!/usr/bin/env bash\n{body}\n"


@pytest.fixture
def env(tmp_path):
    """Stub plumbing plus default substitution and build vars."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in {
        "gcloud": GCLOUD_KUBECONFIG_STUB,
        "kubectl": KUBECTL_SEQ_STUB,
        "helm": HELM_STUB,
        "date": DATE_STUB,
        "sleep": _stub('echo "sleep $*" >> "$STUB_LOG"'),
    }.items():
        stub = bin_dir / name
        stub.write_text(body)
        stub.chmod(0o755)

    tmp_dir = tmp_path / "tmp"
    tmp_dir.mkdir()

    date_file = tmp_path / "epoch.txt"
    date_file.write_text("10000\n")

    seq_file = tmp_path / "kubectl_seq.txt"
    seq_file.write_text("")

    build_vars = tmp_path / "build_vars.env"
    build_vars.write_text(
        "export RUN_ID=buildid-test\n"
        "export CLUSTER_NAME=test-cluster\n"
        "export CLUSTER_LOCATION=us-central1-a\n"
        "export CHECKPOINT_BUCKET=ckpt-bucket\n"
        "export DATASET_BUCKET=dataset-bucket\n"
        "export RESULTS_BUCKET=results-bucket\n"
        "export REGION=us-central1\n"
    )
    return {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "STUB_LOG": str(tmp_path / "calls.log"),
        "STUB_SEQ": str(seq_file),
        "STUB_DATE_FILE": str(date_file),
        "FAILED_FILE": str(tmp_path / "FAILED"),
        "BUILD_VARS_FILE": str(build_vars),
        "WORKSPACE_DIR": str(tmp_path),
        "TMPDIR": str(tmp_dir),
        "PROJECT_ID": "test-project",
        "_INFRA_PREFIX": "pfx",
        "_ZONE": "us-central1-a",
        "_MACHINE_TYPE": "c4-standard-192",
        "_MODEL_ID": "gs://model-bucket/model",
        "_IMAGE": "test-image:1",
        "_HF_TOKEN": "",
        "_NODES": "2",
        "_RANKS_PER_NODE": "4",
        "_REQUIREMENTS": "gcsfs-under-test",
        "_TRAINING_STRATEGY": "ddp",
        "_TENSOR_PARALLEL_SIZE": "4",
        "_DATA_PARALLEL_SIZE": "2",
        "_EPOCHS": "3",
        "_SHUFFLE_BUFFER_SIZE": "10000",
        "_SHUFFLE_MAX_BUFFER_INPUT_SHARDS": "10",
        "_DATALOADER_PREFETCH_FACTOR": "2",
        "_DATALOADER_WORKERS": "4",
        "_DATASET_PATH": "gs://src-bucket/data",
        "_BUCKET_TYPE": "regional",
    }


def _run_lib(script, env, **overrides):
    run_env = {**env, **overrides}
    cmd = f'set -e\nsource "{LIB_SH}"\nsource "${{BUILD_VARS_FILE}}"\n{script}'
    proc = subprocess.run(
        ["bash", "-c", cmd],
        cwd=REPO,
        env=run_env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    log = Path(run_env["STUB_LOG"])
    calls = log.read_text().splitlines() if log.exists() else []
    return proc, calls


def _utc(epoch):
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _failures(env):
    failed = Path(env["FAILED_FILE"])
    return failed.read_text().split() if failed.exists() else []


def _render_jobset(chart, helm_args):
    helm = shutil.which("helm")
    if not helm:
        pytest.skip("helm binary not available")
    cmd = [
        helm,
        "template",
        "rel-test",
        str(chart),
        "-f",
        str(chart / "values_base.yaml"),
        *helm_args,
    ]
    rendered = subprocess.run(
        cmd, check=True, capture_output=True, text=True, timeout=60
    ).stdout
    return next(d for d in yaml.safe_load_all(rendered) if d and d["kind"] == "JobSet")


def _render_lightning_jobset(helm_args):
    return _render_jobset(LIGHTNING_CHART, helm_args)


def _render_ray_jobset(helm_args):
    return _render_jobset(RAY_CHART, helm_args)


def _collect_helm_args(fn_name, env, **overrides):
    run_env = {**env, **overrides}
    cmd = (
        f'set -e\nsource "{LIB_SH}"\nsource "${{BUILD_VARS_FILE}}"\n'
        f'{fn_name}\nprintf "%s\\0" "${{SHARED_HELM_ARGS[@]}}"'
    )
    proc = subprocess.run(
        ["bash", "-c", cmd],
        cwd=REPO,
        env=run_env,
        capture_output=True,
        check=True,
        timeout=60,
    )
    return [arg.decode() for arg in proc.stdout.split(b"\0")[:-1]]


# --- connect_cluster ------------------------------------------------------


def test_connect_cluster_cpu_and_shared(env):
    proc, calls = _run_lib(
        'connect_cluster\necho "DRIVER=${HELM_DRIVER:-}"\necho "KC=${KUBECONFIG:-}"',
        env,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    kc_cpu = re.search(r"^KC=(.+)$", proc.stdout, re.M).group(1)
    assert Path(kc_cpu).parent.parent == Path(env["TMPDIR"])
    assert (Path(kc_cpu).parent.stat().st_mode & 0o777) == 0o700
    assert calls == [
        "gcloud container clusters get-credentials test-cluster "
        "--zone=us-central1-a --project=test-project",
        f"KUBECONFIG={kc_cpu}",
    ]
    assert "DRIVER=\n" in proc.stdout

    Path(env["STUB_LOG"]).unlink(missing_ok=True)
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n"
        "export CLUSTER_PROJECT=cp\n"
        "export CLUSTER_LOCATION=us-central1\n"
        "export CLUSTER_NAME=c1\n"
        "export K8S_NAMESPACE=ns1\n"
    )
    proc, calls = _run_lib(
        'connect_cluster\necho "DRIVER=${HELM_DRIVER:-}"\necho "KC=${KUBECONFIG:-}"',
        env,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    kc_shared = re.search(r"^KC=(.+)$", proc.stdout, re.M).group(1)
    assert kc_shared != kc_cpu
    assert (Path(kc_shared).parent.stat().st_mode & 0o777) == 0o700
    assert calls == [
        "gcloud container clusters get-credentials c1 "
        "--location=us-central1 --project=cp",
        f"KUBECONFIG={kc_shared}",
        "kubectl config set-context --current --namespace=ns1",
    ]
    assert "DRIVER=configmap\n" in proc.stdout


# --- shared_workload_helm_args & seed_workload_helm_args ------------------


def test_shared_args_replace_nodepool_selector(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export DECLARED_DURATION_MINUTES=60\n"
    )
    helm_args = _collect_helm_args(
        "shared_workload_helm_args",
        env,
        _ACCELERATOR="gpu",
        _MACHINE_TYPE="a3-highgpu-4g",
        _ZONE="us-central1-a",
        _NODES="2",
        _RANKS_PER_NODE="4",
        _GPUS_PER_NODE="4",
        _KUEUE_QUEUE="q",
        _GPU_RDMA_CLAIM_TEMPLATE="rdma-tmpl",
        _HF_TOKEN="123456",
        _INFRA_PREFIX="pfx",
    )
    token_idx = helm_args.index("workload.hfToken=123456")
    assert helm_args[token_idx - 1] == "--set-string"

    jobset = _render_lightning_jobset(helm_args)
    pod_tmpl = jobset["spec"]["replicatedJobs"][0]["template"]["spec"]["template"]
    pod_spec = pod_tmpl["spec"]
    node_selector = pod_spec["nodeSelector"]

    assert "cloud.google.com/gke-nodepool" not in node_selector
    assert node_selector["node.kubernetes.io/instance-type"] == "a3-highgpu-4g"
    assert node_selector["topology.kubernetes.io/zone"] == "us-central1-a"
    assert jobset["metadata"]["labels"]["gcsfs-macrobench/infra-prefix"] == "pfx"
    assert jobset["metadata"]["labels"]["kueue.x-k8s.io/queue-name"] == "q"
    assert pod_tmpl["metadata"]["labels"]["declared-duration-minutes"] == "60"
    assert pod_tmpl["metadata"]["labels"]["gcsfs-macrobench/exclusive-node"] == "true"
    assert (
        len(
            pod_spec["affinity"]["podAntiAffinity"][
                "requiredDuringSchedulingIgnoredDuringExecution"
            ]
        )
        == 2
    )
    assert pod_spec["resourceClaims"] == [
        {"name": "rdma", "resourceClaimTemplateName": "rdma-tmpl"}
    ]
    assert all(v["name"] != "host-cache" for v in pod_spec["volumes"])
    (container,) = pod_spec["containers"]
    assert container["resources"]["requests"] == {"nvidia.com/gpu": 4}
    env_map = {e["name"]: e.get("value") for e in container["env"]}
    assert env_map["MODEL_STAGING_ROOT"] == "/dev/shm"
    assert "HOST_CACHE_PATH" not in env_map


def test_shared_args_cap_job_runtime_above_the_run_timeout(env):
    # A build that is cancelled or times out skips cleanup-helm, so the Job
    # itself must stop a hung run. The cap sits above the pipeline's own run
    # timeout, which should fire first and report the failure.
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export WORKLOAD_TIMEOUT_SECONDS=5400\n"
    )
    overrides = dict(
        _ACCELERATOR="gpu",
        _MACHINE_TYPE="a3-ultragpu-8g",
        _NODES="2",
        _RANKS_PER_NODE="8",
        _SEED_NODES="4",
        _SEED_RANKS_PER_NODE="4",
        _SEED_MACHINE_TYPE="n2d-standard-64",
        _KUEUE_QUEUE="q",
    )
    charts = (
        (_render_lightning_jobset, "hf-datasets-pytorch-lightning"),
        (_render_ray_jobset, "ray-data-ray-train-pytorch"),
    )
    for render, workload in charts:
        for fn_name in ("shared_workload_helm_args", "seed_workload_helm_args"):
            helm_args = _collect_helm_args(
                fn_name, env, _WORKLOAD=workload, **overrides
            )
            job_spec = render(helm_args)["spec"]["replicatedJobs"][0]["template"][
                "spec"
            ]
            assert job_spec["activeDeadlineSeconds"] == 5400 + 600, (workload, fn_name)


def test_cpu_args_leave_job_runtime_uncapped(env):
    jobset = _render_lightning_jobset(
        _collect_helm_args("shared_workload_helm_args", env)
    )
    job_spec = jobset["spec"]["replicatedJobs"][0]["template"]["spec"]
    assert "activeDeadlineSeconds" not in job_spec


def test_helm_uninstall_retry_reports_a_release_it_could_not_remove(env):
    helm = Path(env["PATH"].split(":", 1)[0]) / "helm"
    helm.write_text(
        _stub(
            'echo "helm $*" >> "$STUB_LOG"\n'
            'echo "Error: uninstall: timed out waiting for the condition" >&2\n'
            "exit 1"
        )
    )
    proc, calls = _run_lib("helm_uninstall_retry rel-1; echo rc=$?", env)

    assert _calls(calls, "helm uninstall") == ["helm uninstall rel-1"] * 3
    # Best-effort for every caller, so the leak has to be visible in the log.
    assert "rc=0" in proc.stdout
    assert "ERROR: helm uninstall rel-1" in proc.stderr
    assert "after 3 attempts" in proc.stderr


def test_seed_args_target_cpu_pool_and_mark_seed_target(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export DECLARED_DURATION_MINUTES=30\n"
    )
    helm_args = _collect_helm_args(
        "seed_workload_helm_args",
        env,
        _ACCELERATOR="gpu",
        _MACHINE_TYPE="a3-ultragpu-8g",
        _ZONE="us-central1-a",
        _NODES="2",
        _RANKS_PER_NODE="8",
        _SEED_NODES="4",
        _SEED_RANKS_PER_NODE="4",
        _SEED_MACHINE_TYPE="n2d-standard-64",
        _KUEUE_QUEUE="q",
        _GPU_RDMA_CLAIM_TEMPLATE="rdma-tmpl",
        _INFRA_PREFIX="pfx",
    )

    jobset = _render_lightning_jobset(helm_args)
    job_spec = jobset["spec"]["replicatedJobs"][0]["template"]["spec"]
    pod_tmpl = job_spec["template"]
    pod_spec = pod_tmpl["spec"]
    (container,) = pod_spec["containers"]
    env_map = {e["name"]: e.get("value") for e in container["env"]}

    resources = container.get("resources") or {}
    assert "nvidia.com/gpu" not in (resources.get("requests") or {})
    assert "nvidia.com/gpu" not in (resources.get("limits") or {})
    assert "resourceClaims" not in pod_spec
    assert "cloud.google.com/gke-nodepool" not in pod_spec["nodeSelector"]
    assert pod_spec["nodeSelector"]["node.kubernetes.io/instance-type"] == (
        "n2d-standard-64"
    )
    assert job_spec["parallelism"] == 4
    assert job_spec["completions"] == 4
    assert env_map["GPUS_PER_NODE"] == "4"
    assert env_map["SEED_TARGET_ACCELERATOR"] == "gpu"
    assert env_map["MODEL_STAGING_ROOT"] == "/dev/shm"
    assert "HOST_CACHE_PATH" not in env_map
    assert jobset["metadata"]["labels"]["gcsfs-macrobench/infra-prefix"] == "pfx"
    assert pod_tmpl["metadata"]["labels"]["gcsfs-macrobench/exclusive-node"] == "true"


def test_shared_args_render_ray_chart(env):
    cpu_args = _collect_helm_args(
        "shared_workload_helm_args",
        env,
        _WORKLOAD="ray-data-ray-train-pytorch",
    )
    assert not any("overwriteExistingRun" in arg for arg in cpu_args)

    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export DECLARED_DURATION_MINUTES=60\n"
    )
    helm_args = _collect_helm_args(
        "shared_workload_helm_args",
        env,
        _WORKLOAD="ray-data-ray-train-pytorch",
        _ACCELERATOR="gpu",
        _MACHINE_TYPE="a3-ultragpu-8g",
        _ZONE="us-central1-a",
        _NODES="2",
        _RANKS_PER_NODE="8",
        _KUEUE_QUEUE="q",
        _GPU_RDMA_CLAIM_TEMPLATE="rdma-tmpl",
        _INFRA_PREFIX="pfx",
    )

    jobset = _render_ray_jobset(helm_args)
    pod_tmpl = jobset["spec"]["replicatedJobs"][0]["template"]["spec"]["template"]
    pod_spec = pod_tmpl["spec"]
    node_selector = pod_spec["nodeSelector"]
    (container,) = pod_spec["containers"]
    env_map = {e["name"]: e.get("value") for e in container["env"]}

    assert "cloud.google.com/gke-nodepool" not in node_selector
    assert node_selector["node.kubernetes.io/instance-type"] == "a3-ultragpu-8g"
    assert node_selector["topology.kubernetes.io/zone"] == "us-central1-a"
    assert jobset["metadata"]["labels"]["gcsfs-macrobench/infra-prefix"] == "pfx"
    assert jobset["metadata"]["labels"]["kueue.x-k8s.io/queue-name"] == "q"
    assert pod_tmpl["metadata"]["labels"]["declared-duration-minutes"] == "60"
    assert pod_tmpl["metadata"]["labels"]["gcsfs-macrobench/exclusive-node"] == "true"
    assert (
        len(
            pod_spec["affinity"]["podAntiAffinity"][
                "requiredDuringSchedulingIgnoredDuringExecution"
            ]
        )
        == 2
    )
    assert pod_spec["resourceClaims"] == [
        {"name": "rdma", "resourceClaimTemplateName": "rdma-tmpl"}
    ]
    assert all(v["name"] != "host-cache" for v in pod_spec["volumes"])
    assert container["resources"]["requests"]["nvidia.com/gpu"] == 8
    assert container["resources"]["limits"]["nvidia.com/gpu"] == 8
    assert env_map["ACCELERATOR"] == "gpu"
    assert env_map["USE_GPU"] == "true"
    assert env_map["MODEL_STAGING_ROOT"] == "/dev/shm"
    assert "HOST_CACHE_PATH" not in env_map
    assert env_map["OVERWRITE_EXISTING_RUN"] == "true"

    lightning_args = _collect_helm_args(
        "shared_workload_helm_args",
        env,
        _WORKLOAD="hf-datasets-pytorch-lightning",
        _ACCELERATOR="gpu",
        _MACHINE_TYPE="a3-ultragpu-8g",
        _ZONE="us-central1-a",
        _NODES="2",
        _RANKS_PER_NODE="8",
        _KUEUE_QUEUE="q",
        _GPU_RDMA_CLAIM_TEMPLATE="rdma-tmpl",
        _INFRA_PREFIX="pfx",
    )
    assert not any("overwriteExistingRun" in arg for arg in lightning_args)


def test_seed_args_render_ray_chart_on_cpu(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export DECLARED_DURATION_MINUTES=30\n"
    )
    helm_args = _collect_helm_args(
        "seed_workload_helm_args",
        env,
        _WORKLOAD="ray-data-ray-train-pytorch",
        _ACCELERATOR="gpu",
        _MACHINE_TYPE="a3-ultragpu-8g",
        _ZONE="us-central1-a",
        _NODES="2",
        _RANKS_PER_NODE="8",
        _SEED_NODES="4",
        _SEED_RANKS_PER_NODE="4",
        _SEED_MACHINE_TYPE="n2d-standard-64",
        _KUEUE_QUEUE="q",
        _GPU_RDMA_CLAIM_TEMPLATE="rdma-tmpl",
        _INFRA_PREFIX="pfx",
    )

    jobset = _render_ray_jobset(helm_args)
    job_spec = jobset["spec"]["replicatedJobs"][0]["template"]["spec"]
    pod_tmpl = job_spec["template"]
    pod_spec = pod_tmpl["spec"]
    (container,) = pod_spec["containers"]
    env_map = {e["name"]: e.get("value") for e in container["env"]}

    resources = container.get("resources") or {}
    assert "nvidia.com/gpu" not in (resources.get("requests") or {})
    assert "nvidia.com/gpu" not in (resources.get("limits") or {})
    assert "resourceClaims" not in pod_spec
    assert "cloud.google.com/gke-nodepool" not in pod_spec["nodeSelector"]
    assert pod_spec["nodeSelector"]["node.kubernetes.io/instance-type"] == (
        "n2d-standard-64"
    )
    assert job_spec["parallelism"] == 4
    assert job_spec["completions"] == 4
    assert env_map["NNODES"] == "4"
    assert env_map["RANKS_PER_NODE"] == "4"
    assert env_map["USE_GPU"] == "false"
    assert env_map["ACCELERATOR"] == "cpu"
    assert env_map["SEED_TARGET_ACCELERATOR"] == "gpu"
    assert env_map["MODEL_STAGING_ROOT"] == "/dev/shm"
    assert "HOST_CACHE_PATH" not in env_map
    assert env_map["OVERWRITE_EXISTING_RUN"] == "true"
    assert jobset["metadata"]["labels"]["gcsfs-macrobench/infra-prefix"] == "pfx"
    assert pod_tmpl["metadata"]["labels"]["gcsfs-macrobench/exclusive-node"] == "true"


def test_shared_args_render_ray_chart_on_tpu(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export DECLARED_DURATION_MINUTES=60\n"
    )
    helm_args = _collect_helm_args(
        "shared_workload_helm_args",
        env,
        _WORKLOAD="ray-data-ray-train-pytorch",
        _ACCELERATOR="tpu",
        _MACHINE_TYPE="tpu7x-standard-4t",
        _ZONE="us-west1-a",
        _NODES="2",
        _RANKS_PER_NODE="8",
        _TRAINING_STRATEGY="fsdp_sharded",
        _TPU_ACCELERATOR="tpu7x",
        _TPU_TOPOLOGY="2x2x2",
        _TPU_PRIORITY="low",
        _TPU_CHIPS_PER_NODE="4",
        _KUEUE_QUEUE="",
        _GPU_RDMA_CLAIM_TEMPLATE="",
        _INFRA_PREFIX="pfx",
    )

    jobset = _render_ray_jobset(helm_args)
    pod_tmpl = jobset["spec"]["replicatedJobs"][0]["template"]["spec"]["template"]
    pod_spec = pod_tmpl["spec"]
    node_selector = pod_spec["nodeSelector"]
    (container,) = pod_spec["containers"]
    env_map = {e["name"]: e.get("value") for e in container["env"]}

    assert "cloud.google.com/gke-nodepool" not in node_selector
    assert node_selector["node.kubernetes.io/instance-type"] == "tpu7x-standard-4t"
    assert node_selector["topology.kubernetes.io/zone"] == "us-west1-a"
    assert node_selector["cloud.google.com/gke-tpu-accelerator"] == "tpu7x"
    assert node_selector["cloud.google.com/gke-tpu-topology"] == "2x2x2"
    assert jobset["metadata"]["labels"]["gcsfs-macrobench/infra-prefix"] == "pfx"
    assert jobset["metadata"]["labels"]["kueue.x-k8s.io/priority-class"] == "low"
    assert pod_spec["priorityClassName"] == "low"
    assert pod_tmpl["metadata"]["labels"]["declared-duration-minutes"] == "60"
    assert pod_tmpl["metadata"]["labels"]["gcsfs-macrobench/exclusive-node"] == "true"
    assert (
        len(
            pod_spec["affinity"]["podAntiAffinity"][
                "requiredDuringSchedulingIgnoredDuringExecution"
            ]
        )
        == 2
    )
    assert "resourceClaims" not in pod_spec
    assert all(v["name"] != "host-cache" for v in pod_spec["volumes"])
    assert container["resources"]["requests"]["google.com/tpu"] == 4
    assert container["resources"]["limits"]["google.com/tpu"] == 4
    assert "nvidia.com/gpu" not in container["resources"]["requests"]
    assert env_map["ACCELERATOR"] == "tpu"
    assert env_map["USE_GPU"] == "false"
    assert env_map["TPU_TOPOLOGY"] == "2x2x2"
    assert env_map["TPU_ACCELERATOR_TYPE"] == "tpu7x-16"
    assert env_map["TPU_TOPOLOGY_HINT"] == "2,2,2,2"
    assert env_map["MODEL_STAGING_ROOT"] == "/dev/shm"
    assert "HOST_CACHE_PATH" not in env_map
    assert env_map["OVERWRITE_EXISTING_RUN"] == "true"


def test_seed_args_render_ray_chart_on_cpu_for_tpu(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export DECLARED_DURATION_MINUTES=30\n"
    )
    helm_args = _collect_helm_args(
        "seed_workload_helm_args",
        env,
        _WORKLOAD="ray-data-ray-train-pytorch",
        _ACCELERATOR="tpu",
        _MACHINE_TYPE="tpu7x-standard-4t",
        _ZONE="us-west1-a",
        _NODES="2",
        _RANKS_PER_NODE="8",
        _TPU_ACCELERATOR="tpu7x",
        _TPU_TOPOLOGY="2x2x2",
        _TPU_PRIORITY="low",
        _TPU_CHIPS_PER_NODE="4",
        _SEED_NODES="4",
        _SEED_RANKS_PER_NODE="4",
        _SEED_MACHINE_TYPE="c4-standard-96",
        _KUEUE_QUEUE="",
        _GPU_RDMA_CLAIM_TEMPLATE="",
        _INFRA_PREFIX="pfx",
    )

    assert not any("tpu." in arg for arg in helm_args)
    jobset = _render_ray_jobset(helm_args)
    job_spec = jobset["spec"]["replicatedJobs"][0]["template"]["spec"]
    pod_tmpl = job_spec["template"]
    pod_spec = pod_tmpl["spec"]
    node_selector = pod_spec["nodeSelector"]
    (container,) = pod_spec["containers"]
    env_map = {e["name"]: e.get("value") for e in container["env"]}

    resources = container.get("resources") or {}
    assert "google.com/tpu" not in (resources.get("requests") or {})
    assert "google.com/tpu" not in (resources.get("limits") or {})
    assert "nvidia.com/gpu" not in (resources.get("requests") or {})
    assert "nvidia.com/gpu" not in (resources.get("limits") or {})
    assert "resourceClaims" not in pod_spec
    assert "priorityClassName" not in pod_spec
    assert "kueue.x-k8s.io/priority-class" not in jobset["metadata"].get("labels", {})
    assert "cloud.google.com/gke-tpu-accelerator" not in node_selector
    assert "cloud.google.com/gke-tpu-topology" not in node_selector
    assert "cloud.google.com/gke-nodepool" not in node_selector
    assert node_selector["node.kubernetes.io/instance-type"] == "c4-standard-96"
    assert job_spec["parallelism"] == 4
    assert job_spec["completions"] == 4
    assert env_map["NNODES"] == "4"
    assert env_map["RANKS_PER_NODE"] == "4"
    assert env_map["USE_GPU"] == "false"
    assert env_map["ACCELERATOR"] == "cpu"
    assert env_map["SEED_TARGET_ACCELERATOR"] == "tpu"
    assert env_map["MODEL_STAGING_ROOT"] == "/dev/shm"
    assert "HOST_CACHE_PATH" not in env_map
    assert env_map["OVERWRITE_EXISTING_RUN"] == "true"
    assert jobset["metadata"]["labels"]["gcsfs-macrobench/infra-prefix"] == "pfx"
    assert pod_tmpl["metadata"]["labels"]["gcsfs-macrobench/exclusive-node"] == "true"


# --- uninstall_release ----------------------------------------------------


def test_uninstall_release_uses_foreground_cascade_in_shared_mode(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export RUN_ID=buildid-test\n"
        "export SEED_RELEASE=buildid-test-s\n"
        "export CHECKPOINT_BUCKET=ckpt-bucket\n"
        "export SHARED_CLUSTER=true\n"
        "export CLUSTER_PROJECT=cluster-proj\n"
        "export CLUSTER_LOCATION=us-west1\n"
        "export CLUSTER_NAME=my-cluster\n"
        "export K8S_NAMESPACE=default\n"
    )
    proc, calls = _run_lib("uninstall_release rel-1", env)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert calls == ["helm uninstall rel-1 --cascade=foreground --wait --timeout 10m"]

    proc, calls = _run_step("cleanup-helm", env, _SKIP_CLEANUP="false")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _calls(calls, "helm uninstall") == [
        "helm uninstall buildid-test --cascade=foreground --wait --timeout 10m",
        "helm uninstall buildid-test-s --cascade=foreground --wait --timeout 10m",
    ]

    Path(env["STUB_SEQ"]).write_text("completed:True\n")
    proc, calls = _run_step(
        "seed-checkpoint",
        env,
        _SEED_CHECKPOINT="true",
        _CHECKPOINT_LOAD_PATH="",
        _SEED_NODES="4",
        _SEED_RANKS_PER_NODE="4",
        _SEED_MACHINE_TYPE="c4-standard-96",
        STUB_LS="gs://ckpt-bucket/seed/buildid-test-s/step-1.ckpt",
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _calls(calls, "helm uninstall") == [
        "helm uninstall buildid-test-s --cascade=foreground --wait --timeout 10m",
    ]


def test_uninstall_release_cpu_mode_unchanged(env):
    proc, calls = _run_lib("uninstall_release rel-1", env)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert calls == ["helm uninstall rel-1"]

    Path(env["STUB_LOG"]).unlink()
    proc, calls = _run_lib("uninstall_release rel-1 --wait", env)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert calls == ["helm uninstall --wait rel-1"]

    proc, calls = _run_step("cleanup-helm", env, _SKIP_CLEANUP="false")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _calls(calls, "helm uninstall") == [
        "helm uninstall buildid-test",
        "helm uninstall buildid-test-s",
    ]


# --- wait_for_jobset ------------------------------------------------------


def test_wait_for_jobset_cpu_deadline_caps_run_at_build_budget(env):
    # BUILD_DEADLINE_EPOCH is 1h (3600s) from t0=10000; run_timeout is 4h
    # (14400s); reserve_seconds=300 is ignored in CPU mode -> stops at
    # BUILD_DEADLINE_EPOCH (3600s / 30s = 120 polls), with no queue phase,
    # no eviction check, and no helm uninstall.
    Path(env["BUILD_VARS_FILE"]).write_text("export BUILD_DEADLINE_EPOCH=13600\n")
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload 300",
        env,
        WORKLOAD_TIMEOUT_SECONDS="14400",
    )

    assert proc.returncode == 1
    assert _failures(env) == ["run-workload"]
    assert "Timed out waiting for JobSet j" in proc.stdout
    assert "helm uninstall j" not in calls
    assert not any("{.spec.suspend}" in c for c in calls)
    assert not any("{.status.restarts}" in c for c in calls)
    assert "kubectl describe jobset j --request-timeout=30s" in calls
    assert (
        "kubectl get pods -l jobset.sigs.k8s.io/jobset-name=j -o wide "
        "--request-timeout=30s" in calls
    )
    sleeps = [c for c in calls if c == "sleep 30"]
    # 3600s / 30s = 120 ticks; allow +-1 poll around BUILD_DEADLINE_EPOCH.
    assert 119 <= len(sleeps) <= 121, f"expected ~120 polls, got {len(sleeps)}"


def test_wait_for_jobset_queue_deadline_uninstalls(env):
    # t0=10000, deadline=10900, run_timeout=600, reserve=0 -> queue_deadline=10300.
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=10900\n"
    )
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload",
        env,
        WORKLOAD_TIMEOUT_SECONDS="600",
        STUB_SUSPEND_DEFAULT="true",
    )

    assert proc.returncode == 1
    assert "Timed out waiting in the queue for JobSet j" in proc.stdout
    assert _failures(env) == ["run-workload"]
    assert "helm uninstall j --cascade=foreground --wait --timeout 10m" in calls
    assert "kubectl describe jobset j --request-timeout=30s" in calls


def test_wait_for_jobset_long_queue_then_success(env):
    # Suspended for 25 polls (750s > run_timeout of 600s), then admitted and Completed.
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=20000\n"
    )
    Path(env["STUB_SEQ"]).write_text(
        "suspend:true\n" * 25 + "suspend:false\ncompleted:True\n"
    )
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload",
        env,
        WORKLOAD_TIMEOUT_SECONDS="600",
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "JobSet j completed." in proc.stdout
    assert _failures(env) == []
    assert "helm uninstall j" not in calls
    assert len([c for c in calls if c == "sleep 30"]) == 25


def test_wait_for_jobset_requeues_on_eviction_and_succeeds(env):
    # Evicted once after running 60s (2 polls), then re-admitted with a fresh
    # 90s run timeout, runs another 60s (2 polls), and completes. Total run
    # time exceeds 90s, verifying the fresh run timeout after re-admission.
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=20000\n"
    )
    Path(env["STUB_SEQ"]).write_text(
        # Attempt 1: admitted, 2 running polls (suspend:false), then evicted (suspend:true).
        "suspend:false\n"
        "completed:\nfailed:\nsuspend:false\nrestarts:0\n"
        "completed:\nfailed:\nsuspend:false\nrestarts:0\n"
        "completed:\nfailed:\nsuspend:true\nrestarts:0\n"
        # Re-queued: 1 suspended poll, then re-admitted.
        "suspend:true\n"
        "suspend:false\n"
        # Attempt 2: 2 running polls, then completed.
        "completed:\nfailed:\nsuspend:false\nrestarts:0\n"
        "completed:\nfailed:\nsuspend:false\nrestarts:0\n"
        "completed:True\n"
    )
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload",
        env,
        WORKLOAD_TIMEOUT_SECONDS="90",
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "evicted (1/5)" in proc.stdout
    assert "JobSet j completed." in proc.stdout
    assert "JobSet j evictions: 1" in proc.stdout
    assert _failures(env) == []
    assert "helm uninstall j" not in calls


def test_wait_for_jobset_succeeds_at_eviction_cap_and_fails_above_cap(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=20000\n"
    )
    # Exactly at cap (MAX_EVICTIONS=2): 2 evictions then completes -> success.
    Path(env["STUB_SEQ"]).write_text(
        "suspend:false\ncompleted:\nsuspend:true\n"
        "suspend:false\ncompleted:\nsuspend:true\n"
        "suspend:false\ncompleted:True\n"
    )
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload",
        env,
        WORKLOAD_TIMEOUT_SECONDS="600",
        MAX_EVICTIONS="2",
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "evicted (1/2)" in proc.stdout
    assert "evicted (2/2)" in proc.stdout
    assert "JobSet j completed." in proc.stdout
    assert "JobSet j evictions: 2" in proc.stdout
    assert _failures(env) == []
    assert "helm uninstall j" not in calls

    # Exceeding cap (3rd eviction when MAX_EVICTIONS=2) -> fail + uninstall.
    Path(env["STUB_LOG"]).unlink(missing_ok=True)
    Path(env["STUB_SEQ"]).write_text(
        "suspend:false\nsuspend:true\n"
        "suspend:false\nsuspend:true\n"
        "suspend:false\nsuspend:true\n"
    )
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload",
        env,
        WORKLOAD_TIMEOUT_SECONDS="600",
        MAX_EVICTIONS="2",
    )

    assert proc.returncode == 1
    assert "evicted 3 times (limit: 2)" in proc.stdout
    assert "JobSet j evictions: 3" in proc.stdout
    assert _failures(env) == ["run-workload"]
    assert "helm uninstall j --cascade=foreground --wait --timeout 10m" in calls


@pytest.mark.parametrize(
    ("seq", "expected_msg", "expected_sleeps"),
    [
        ("suspend:false\nsuspend:false\nrestarts:1\n", "restarts=1", 0),
        (
            "suspend:__NOTFOUND__\nsuspend:__NOTFOUND__\nsuspend:__NOTFOUND__\n",
            "was deleted (NotFound)",
            2,
        ),
        (
            "suspend:false\n"
            "completed:__NOTFOUND__\ncompleted:__NOTFOUND__\ncompleted:__NOTFOUND__\n",
            "was deleted (NotFound)",
            2,
        ),
        ("suspend:true\nfailed:True\n", "failed while suspended", 0),
    ],
    ids=["restarts", "notfound-phase1", "notfound-phase2", "failed-while-suspended"],
)
def test_wait_for_jobset_shared_fail_fast(env, seq, expected_msg, expected_sleeps):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=90000\n"
    )
    Path(env["STUB_SEQ"]).write_text(seq)
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload",
        env,
        WORKLOAD_TIMEOUT_SECONDS="600",
    )

    assert proc.returncode == 1
    assert expected_msg in proc.stdout
    assert _failures(env) == ["run-workload"]
    assert len([c for c in calls if c == "sleep 30"]) == expected_sleeps
    assert "helm uninstall j --cascade=foreground --wait --timeout 10m" in calls


def test_wait_for_jobset_tolerates_transient_kubectl_errors(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=20000\n"
    )
    # Transient kubectl failure during both Phase 1 queue wait and Phase 2 run.
    Path(env["STUB_SEQ"]).write_text(
        "suspend:true\nsuspend:__FAIL__\nsuspend:true\nsuspend:false\n"
        "completed:__FAIL__\nfailed:__FAIL__\nsuspend:__FAIL__\nrestarts:__FAIL__\n"
        "completed:True\n"
    )
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload",
        env,
        WORKLOAD_TIMEOUT_SECONDS="600",
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "JobSet j completed." in proc.stdout
    assert "JobSet j evictions: 0" in proc.stdout
    assert _failures(env) == []
    assert "helm uninstall j" not in calls
    assert len([c for c in calls if c == "sleep 30"]) == 4


def test_run_workload_moves_start_time_and_captures_final_nodes_after_eviction(
    env, tmp_path
):
    # Shared-cluster run-workload: admitted at epoch 1700000000, evicted at
    # 1700000030, queued for 2 polls (1700000060, 1700000090), re-admitted
    # before the 1700000120 poll, then completes. start_time.txt moves to the
    # earliest start time of the final attempt's pods (1700000095), so evicted
    # attempt 1 is excluded and nothing the final pods logged is clipped, and
    # MEASURED_NODE_NAMES is captured after completion.
    Path(env["STUB_DATE_FILE"]).write_text("1700000000\n")
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export RUN_ID=buildid-test\n"
        "export SHARED_CLUSTER=true\n"
        "export CLUSTER_PROJECT=cp\n"
        "export CLUSTER_LOCATION=us-east1\n"
        "export CLUSTER_NAME=c1\n"
        "export K8S_NAMESPACE=ns1\n"
        "export CHECKPOINT_BUCKET=ckpt-bucket\n"
        "export DATASET_BUCKET=dataset-bucket\n"
        "export RESULTS_BUCKET=results-bucket\n"
        "export REGION=us-east1\n"
        "export BUILD_DEADLINE_EPOCH=1700020000\n"
    )
    Path(env["STUB_SEQ"]).write_text(
        "suspend:false\n"
        "completed:\nfailed:\nsuspend:true\nrestarts:0\n"
        "suspend:true\nsuspend:true\n"
        "suspend:false\n"
        "completed:True\n"
    )
    proc, calls = _run_step(
        "run-workload",
        env,
        _SEED_CHECKPOINT="false",
        _WORKLOAD_TIMEOUT_SECONDS="600",
        STUB_PODS=(
            f"node-final-1|{_utc(1700000097)}\n"
            f"node-final-2|{_utc(1700000095)}\n"
            f"node-final-1|{_utc(1700000099)}"
        ),
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _failures(env) == []
    assert "JobSet buildid-test evictions: 1" in proc.stdout
    assert (tmp_path / "start_time.txt").read_text().strip() == _utc(1700000095)
    assert (tmp_path / "end_time.txt").exists()
    assert _build_var(env, "MEASURED_NODE_NAMES") == "node-final-1,node-final-2"
    # Node capture must occur after the final Completed check (not before eviction).
    last_completed_idx = max(
        i for i, c in enumerate(calls) if 'Completed")].status}' in c
    )
    node_query_idx = next(
        i
        for i, c in enumerate(calls)
        if "kubectl get pods -l jobset.sigs.k8s.io/jobset-name=buildid-test" in c
        and "nodeName" in c
    )
    assert node_query_idx > last_completed_idx


SHARED_RUN_VARS = (
    "export RUN_ID=buildid-test\n"
    "export SHARED_CLUSTER=true\n"
    "export CLUSTER_PROJECT=cp\n"
    "export CLUSTER_LOCATION=us-east1\n"
    "export CLUSTER_NAME=c1\n"
    "export K8S_NAMESPACE=ns1\n"
    "export CHECKPOINT_BUCKET=ckpt-bucket\n"
    "export DATASET_BUCKET=dataset-bucket\n"
    "export RESULTS_BUCKET=results-bucket\n"
    "export REGION=us-east1\n"
    "export BUILD_DEADLINE_EPOCH=1700020000\n"
)


def test_run_workload_window_starts_at_final_pods_when_eviction_is_never_polled(
    env, tmp_path
):
    # Kueue evicts and re-admits the JobSet between two 30s polls, so no poll
    # ever sees .spec.suspend == true and no eviction is counted. The pods that
    # exist after completion belong to the final attempt, so the metrics window
    # must start at their earliest start time, not at the first admission.
    Path(env["STUB_DATE_FILE"]).write_text("1700000000\n")
    Path(env["BUILD_VARS_FILE"]).write_text(SHARED_RUN_VARS)
    Path(env["STUB_SEQ"]).write_text(
        "suspend:false\n"
        "completed:\nfailed:\nsuspend:false\nrestarts:0\n"
        "completed:True\n"
    )
    proc, _ = _run_step(
        "run-workload",
        env,
        _SEED_CHECKPOINT="false",
        _WORKLOAD_TIMEOUT_SECONDS="600",
        STUB_PODS=(
            f"node-a|{_utc(1700001205)}\n"
            f"node-b|{_utc(1700001203)}\n"
            f"|{_utc(1700001200)}"
        ),
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "JobSet buildid-test evictions: 0" in proc.stdout
    assert (tmp_path / "start_time.txt").read_text().strip() == _utc(1700001200)
    assert _build_var(env, "MEASURED_NODE_NAMES") == "node-a,node-b"


@pytest.mark.parametrize(
    "pod_stub",
    [{"STUB_PODS_FAIL": "1"}, {"STUB_PODS": ""}, {"STUB_PODS": "node-a|"}],
    ids=["list-forbidden", "no-pods", "no-start-time"],
)
def test_run_workload_warns_and_keeps_poll_window_without_final_pod_times(
    env, tmp_path, pod_stub
):
    # Suspended at the 1700000000 poll, admitted by the next one. When the final
    # pods' start times cannot be read, start_time.txt keeps that poll anchor
    # and the gap is reported instead of hidden.
    Path(env["STUB_DATE_FILE"]).write_text("1700000000\n")
    Path(env["BUILD_VARS_FILE"]).write_text(SHARED_RUN_VARS)
    Path(env["STUB_SEQ"]).write_text("suspend:true\nsuspend:false\ncompleted:True\n")
    proc, calls = _run_step(
        "run-workload",
        env,
        _SEED_CHECKPOINT="false",
        _WORKLOAD_TIMEOUT_SECONDS="600",
        **pod_stub,
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _failures(env) == []
    assert (tmp_path / "start_time.txt").read_text().strip() == _utc(1700000000)
    assert "WARNING" in proc.stderr and "buildid-test" in proc.stderr
    if "STUB_PODS_FAIL" in pod_stub:
        assert "Forbidden" in proc.stderr
        assert len(_calls(calls, "kubectl get pods")) == 3
        assert _build_var(env, "MEASURED_NODE_NAMES") == ""


def test_wait_for_jobset_fast_readmission_anchors_to_eviction_poll(env, tmp_path):
    # Admitted at 1700000000, evicted at 1700000030, then re-admitted during the
    # 30s sleep before Phase 1 polls again (1700000060). start_time.txt must
    # stay anchored at 1700000030 rather than jumping to post-admission 1700000060.
    start_file = tmp_path / "start_time.txt"
    start_file.write_text("2023-11-14T22:13:00Z\n")
    Path(env["STUB_DATE_FILE"]).write_text("1700000000\n")
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=1700020000\n"
    )
    Path(env["STUB_SEQ"]).write_text(
        "suspend:false\n"
        "completed:\nfailed:\nsuspend:true\nrestarts:0\n"
        "suspend:false\n"
        "completed:True\n"
    )
    proc, _ = _run_lib(
        f"wait_for_jobset j run-workload 0 {start_file}",
        env,
        WORKLOAD_TIMEOUT_SECONDS="600",
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "JobSet j evictions: 1" in proc.stdout
    expected_start = datetime.fromtimestamp(1700000030, tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    assert start_file.read_text().strip() == expected_start


# --- pipeline steps (shared cluster + CPU regression) ---------------------


def _load_pipeline():
    return yaml.safe_load(PIPELINE_YAML.read_text())


def _run_step(step_id, env, **overrides):
    pipeline = _load_pipeline()
    steps = {s["id"]: s for s in pipeline["steps"]}
    step = steps[step_id]
    values = {**pipeline.get("substitutions", {}), **env, **overrides}
    log = Path(values["STUB_LOG"])
    before = len(log.read_text().splitlines()) if log.exists() else 0
    run_env = {k: values[k] for k in PLUMBING if k in values}
    run_env.update({k: v for k, v in values.items() if k.startswith("STUB_")})
    for entry in step.get("env", []):
        name, template = entry.split("=", 1)
        run_env[name] = re.sub(
            r"\$\{(\w+)\}", lambda m: values.get(m.group(1), ""), template
        )
    proc = subprocess.run(
        ["bash", *step["args"]],
        cwd=REPO,
        env=run_env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    calls = log.read_text().splitlines()[before:] if log.exists() else []
    return proc, calls


def _calls(calls, prefix):
    return [c for c in calls if c.startswith(prefix)]


def _build_var(env, name):
    proc = subprocess.run(
        [
            "bash",
            "-c",
            f'set -e; source "$1"; printf "%s" "${{{name}-__UNSET__}}"',
            "_",
            str(env["BUILD_VARS_FILE"]),
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    )
    return None if proc.stdout == "__UNSET__" else proc.stdout


@pytest.fixture
def init_env(env):
    Path(env["BUILD_VARS_FILE"]).write_text("")
    return {
        **env,
        "BUILD_ID": "1234abcd-0000",
        "BRANCH_NAME": "main",
        "_GKE_SERVICE_ACCOUNT": "sa@example.com",
        "_WORKLOAD": "hf-datasets-pytorch-lightning",
        "_TRAINING_STRATEGY": "ddp",
        "_ENABLE_TIER1_NETWORKING": "true",
        "_SIMULATED_STEP_COMPUTE_SECONDS": "0.0",
        "_NODES": "2",
        "_RANKS_PER_NODE": "4",
        "_STEPS": "100",
        "_CHECKPOINT_INTERVAL": "25",
        "_CKPT_TO_KEEP": "1",
        "_PER_DEVICE_BATCH": "8",
        "_GRAD_ACCUM": "1",
        "_TENSOR_PARALLEL_SIZE": "4",
        "_DATA_PARALLEL_SIZE": "2",
        "_DATALOADER_WORKERS": "4",
        "_EPOCHS": "3",
        "_SHUFFLE_BUFFER_SIZE": "10000",
        "_SHUFFLE_MAX_BUFFER_INPUT_SHARDS": "10",
        "_DATALOADER_PREFETCH_FACTOR": "2",
        "_WORKLOAD_TIMEOUT_SECONDS": "7200",
        "_SEED_CHECKPOINT": "true",
        "_CHECKPOINT_LOAD_PATH": "",
        "_SKIP_CLEANUP": "false",
    }


@pytest.fixture
def shared_init_env(init_env):
    return {
        **init_env,
        "_ZONE": "us-east1-b",
        "_CLUSTER": "cluster-proj/us-east1/c1",
        "_ACCELERATOR": "gpu",
        "_NAMESPACE": "ns1",
        "_KUEUE_QUEUE": "q",
        "_GPU_RDMA_CLAIM_TEMPLATE": "rdma-tmpl",
        "_MACHINE_TYPE": "a3-ultragpu-8g",
        "_NODES": "2",
        "_RANKS_PER_NODE": "8",
        "_SEED_MACHINE_TYPE": "n2d-standard-64",
        "_SEED_NODES": "4",
        "_SEED_RANKS_PER_NODE": "4",
        "_TENSOR_PARALLEL_SIZE": "4",
        "_DATA_PARALLEL_SIZE": "4",
        "_SIMULATED_STEP_COMPUTE_SECONDS": "0",
        "_WORKLOAD_TIMEOUT_SECONDS": "7200",
        "_BUCKET_TYPE": "regional",
    }


def test_cluster_steps_noop_in_shared_mode(env):
    # Both SHARED_CLUSTER=true and defense-in-depth _CLUSTER env without SHARED_CLUSTER.
    for build_vars, extra in (
        (
            "export SHARED_CLUSTER=true\nexport CLUSTER_NAME=c1\n"
            "export CLUSTER_LOCATION=us-east1\nexport REGION=us-east1\n",
            {},
        ),
        (
            "export CLUSTER_NAME=c1\nexport CLUSTER_LOCATION=us-east1\n"
            "export REGION=us-east1\n",
            {"_CLUSTER": "cluster-proj/us-east1/c1"},
        ),
    ):
        Path(env["BUILD_VARS_FILE"]).write_text(build_vars)
        for step_id in ("create-cluster", "cleanup-cluster"):
            proc, calls = _run_step(step_id, env, _SKIP_CLEANUP="false", **extra)
            assert proc.returncode == 0, proc.stdout + proc.stderr
            assert _calls(calls, "gcloud container") == []
            assert _calls(calls, "gcloud compute") == []


def test_init_cpu_writes_6h_deadline_and_rejects_accelerator(init_env):
    # STUB_DATE_FILE starts at 10000 -> expected deadline = 10000 + 21600 - 1800 = 29800.
    proc, _ = _run_step("init-variables", init_env)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    deadline = int(_build_var(init_env, "BUILD_DEADLINE_EPOCH"))
    assert 29700 <= deadline <= 29900
    assert _build_var(init_env, "SEED_RELEASE") == "buildid-1234abcd-s"
    assert _build_var(init_env, "SHARED_CLUSTER") is None

    Path(init_env["BUILD_VARS_FILE"]).write_text("")
    proc, calls = _run_step("init-variables", init_env, _ACCELERATOR="gpu")
    assert proc.returncode == 1
    assert "ERROR:" in proc.stdout
    assert _calls(calls, "gcloud storage buckets") == []


@pytest.mark.parametrize(
    "workload",
    ["hf-datasets-pytorch-lightning", "ray-data-ray-train-pytorch"],
)
def test_init_shared_accepts_gpu_workloads_and_writes_vars(shared_init_env, workload):
    proc, _ = _run_step(
        "init-variables",
        shared_init_env,
        _WORKLOAD=workload,
        _ZONE="europe-west10-a",
        _CLUSTER="cluster-proj/europe-west10/c1",
        _GPUS_PER_NODE="8",
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _build_var(shared_init_env, "SHARED_CLUSTER") == "true"
    assert _build_var(shared_init_env, "CLUSTER_PROJECT") == "cluster-proj"
    assert _build_var(shared_init_env, "CLUSTER_LOCATION") == "europe-west10"
    assert _build_var(shared_init_env, "CLUSTER_NAME") == "c1"
    assert _build_var(shared_init_env, "REGION") == "europe-west10"
    assert _build_var(shared_init_env, "K8S_NAMESPACE") == "ns1"
    assert _build_var(shared_init_env, "DECLARED_DURATION_MINUTES") == "120"
    assert _build_var(shared_init_env, "SEED_RELEASE") == "buildid-1234abcd-s"
    assert (
        _build_var(shared_init_env, "CHECKPOINT_BUCKET")
        == "pfx-macrobench-shared-checkpoint-1234abcd"
    )
    assert (
        _build_var(shared_init_env, "DATASET_BUCKET")
        == "pfx-macrobench-shared-dataset-1234abcd"
    )
    # STUB_DATE_FILE starts at 10000 -> 10000 + 86400 - 1800 = 94600.
    deadline = int(_build_var(shared_init_env, "BUILD_DEADLINE_EPOCH"))
    assert 94500 <= deadline <= 94700


@pytest.fixture
def shared_tpu_init_env(shared_init_env):
    return {
        **shared_init_env,
        "_CLUSTER": "my-project/us-west1/my-cluster",
        "_ZONE": "us-west1-a",
        "_WORKLOAD": "ray-data-ray-train-pytorch",
        "_ACCELERATOR": "tpu",
        "_MACHINE_TYPE": "tpu7x-standard-4t",
        "_TPU_ACCELERATOR": "tpu7x",
        "_TPU_TOPOLOGY": "2x2x2",
        "_TPU_PRIORITY": "low",
        "_TPU_CHIPS_PER_NODE": "4",
        "_KUEUE_QUEUE": "",
        "_GPU_RDMA_CLAIM_TEMPLATE": "",
        "_NODES": "2",
        "_RANKS_PER_NODE": "8",
        "_SEED_MACHINE_TYPE": "c4-standard-96",
        "_SEED_NODES": "4",
        "_SEED_RANKS_PER_NODE": "4",
        "_TRAINING_STRATEGY": "fsdp_sharded",
    }


def test_init_shared_accepts_ray_tpu(shared_tpu_init_env):
    proc, _ = _run_step("init-variables", shared_tpu_init_env)

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _build_var(shared_tpu_init_env, "SHARED_CLUSTER") == "true"
    assert _build_var(shared_tpu_init_env, "CLUSTER_PROJECT") == "my-project"
    assert _build_var(shared_tpu_init_env, "CLUSTER_LOCATION") == "us-west1"
    assert _build_var(shared_tpu_init_env, "CLUSTER_NAME") == "my-cluster"
    assert _build_var(shared_tpu_init_env, "K8S_NAMESPACE") == "ns1"
    assert _build_var(shared_tpu_init_env, "DECLARED_DURATION_MINUTES") == "120"
    assert _build_var(shared_tpu_init_env, "SEED_RELEASE") == "buildid-1234abcd-s"
    assert (
        _build_var(shared_tpu_init_env, "CHECKPOINT_BUCKET")
        == "pfx-macrobench-shared-checkpoint-1234abcd"
    )
    assert (
        _build_var(shared_tpu_init_env, "DATASET_BUCKET")
        == "pfx-macrobench-shared-dataset-1234abcd"
    )
    deadline = int(_build_var(shared_tpu_init_env, "BUILD_DEADLINE_EPOCH"))
    assert 94500 <= deadline <= 94700

    # 1-node 3D topology (2x2x1 = 4 chips, 8 TensorCore ranks) is accepted.
    Path(shared_tpu_init_env["BUILD_VARS_FILE"]).write_text("")
    proc, _ = _run_step(
        "init-variables",
        shared_tpu_init_env,
        _NODES="1",
        _TPU_TOPOLOGY="2x2x1",
        _RANKS_PER_NODE="8",
        _SEED_NODES="2",
        _SEED_RANKS_PER_NODE="4",
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr


@pytest.mark.parametrize(
    ("case_id", "overrides", "expected_msg"),
    [
        (
            "lightning_on_tpu",
            {"_WORKLOAD": "hf-datasets-pytorch-lightning"},
            "requires _WORKLOAD=ray-data-ray-train-pytorch",
        ),
        (
            "missing_tpu_topology",
            {"_TPU_TOPOLOGY": ""},
            "_TPU_TOPOLOGY must match",
        ),
        (
            "missing_tpu_accelerator",
            {"_TPU_ACCELERATOR": ""},
            "_TPU_ACCELERATOR is required",
        ),
        (
            "unsupported_tpu_accelerator",
            {"_TPU_ACCELERATOR": "tpu-v6e-slice"},
            "_TPU_ACCELERATOR must be tpu7x",
        ),
        (
            "two_dim_tpu_topology",
            {
                "_NODES": "1",
                "_TPU_TOPOLOGY": "2x2",
                "_SEED_NODES": "2",
                "_SEED_RANKS_PER_NODE": "4",
            },
            "_TPU_TOPOLOGY must match WxHxD",
        ),
        (
            "topology_node_mismatch",
            {"_TPU_TOPOLOGY": "2x2x4", "_NODES": "2"},
            "does not match _NODES * _TPU_CHIPS_PER_NODE",
        ),
        (
            "one_rank_per_chip_rejected",
            {
                "_RANKS_PER_NODE": "4",
                "_SEED_NODES": "2",
                "_SEED_RANKS_PER_NODE": "4",
            },
            "_RANKS_PER_NODE (4) must equal 2 * _TPU_CHIPS_PER_NODE",
        ),
        (
            "unsupported_strategy_ddp",
            {"_TRAINING_STRATEGY": "ddp"},
            "supports _TRAINING_STRATEGY=fsdp_sharded",
        ),
        (
            "rdma_claim_set",
            {"_GPU_RDMA_CLAIM_TEMPLATE": "rdma-tmpl"},
            "_GPU_RDMA_CLAIM_TEMPLATE must be empty",
        ),
        (
            "unknown_tpu_priority_high",
            {"_TPU_PRIORITY": "high"},
            "_TPU_PRIORITY must be empty or one of medium, low, very-low",
        ),
        (
            "bad_tpu_chips_per_node",
            {"_TPU_CHIPS_PER_NODE": "0"},
            "_TPU_CHIPS_PER_NODE must be a positive integer",
        ),
    ],
)
def test_init_shared_rejects_tpu(shared_tpu_init_env, case_id, overrides, expected_msg):
    proc, calls = _run_step("init-variables", shared_tpu_init_env, **overrides)

    assert proc.returncode == 1, f"{case_id}: expected failure, got 0: {proc.stdout}"
    assert "ERROR:" in proc.stdout
    assert expected_msg in proc.stdout, f"{case_id}: unexpected error: {proc.stdout}"
    assert _calls(calls, "gcloud storage buckets") == []


@pytest.mark.parametrize(
    ("case_id", "overrides"),
    [
        ("bad_cluster_format", {"_CLUSTER": "not-a-cluster"}),
        ("tpu_with_lightning", {"_ACCELERATOR": "tpu"}),
        (
            "adk_workload",
            {"_WORKLOAD": "adk-agent", "_SEED_CHECKPOINT": "false", "_NODES": "1"},
        ),
        ("rcu_bucket_type", {"_BUCKET_TYPE": "standard_rcu_z"}),
        ("timeout_over_3h", {"_WORKLOAD_TIMEOUT_SECONDS": "10801"}),
        ("nonzero_simulated_compute", {"_SIMULATED_STEP_COMPUTE_SECONDS": "1.0"}),
        ("bad_namespace", {"_NAMESPACE": "Bad_NS"}),
        (
            "cluster_zone_region_mismatch",
            {"_ZONE": "us-central1-a", "_CLUSTER": "cluster-proj/europe-west1/c1"},
        ),
        (
            "ranks_exceed_gpus_per_node",
            {"_GPUS_PER_NODE": "4", "_RANKS_PER_NODE": "8"},
        ),
        (
            "partial_node_multinode_kueue",
            {
                "_NODES": "2",
                "_RANKS_PER_NODE": "4",
                "_GPUS_PER_NODE": "8",
                "_KUEUE_QUEUE": "default",
                "_SEED_NODES": "2",
                "_SEED_RANKS_PER_NODE": "4",
                "_TENSOR_PARALLEL_SIZE": "4",
                "_DATA_PARALLEL_SIZE": "2",
            },
        ),
        ("hf_token_disallowed_shared", {"_HF_TOKEN": "hf_super_secret_token"}),
        ("infra_prefix_too_long_shared", {"_INFRA_PREFIX": "a" * 26}),
        ("seed_world_mismatch", {"_SEED_NODES": "2", "_SEED_RANKS_PER_NODE": "4"}),
        (
            "tp_not_dividing_seed_ranks",
            {
                "_TRAINING_STRATEGY": "model_parallel_sharded",
                "_TENSOR_PARALLEL_SIZE": "4",
                "_DATA_PARALLEL_SIZE": "4",
                "_SEED_NODES": "8",
                "_SEED_RANKS_PER_NODE": "2",
            },
        ),
    ],
)
def test_init_shared_rejects(shared_init_env, case_id, overrides):
    proc, calls = _run_step("init-variables", shared_init_env, **overrides)

    assert proc.returncode == 1, f"{case_id}: expected failure, got 0: {proc.stdout}"
    assert "ERROR:" in proc.stdout
    assert "hf_super_secret_token" not in (proc.stdout + proc.stderr)
    assert _calls(calls, "gcloud storage buckets") == []


def test_check_cluster_fails_without_jobset_permission(env):
    # CPU mode: no-op.
    proc, calls = _run_step("check-cluster", env)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert calls == []
    assert _failures(env) == []

    # Shared mode: JobSet API exists and can-i=yes succeeds without get crd.
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n"
        "export CLUSTER_PROJECT=cluster-proj\n"
        "export CLUSTER_LOCATION=us-east1\n"
        "export CLUSTER_NAME=c1\n"
        "export K8S_NAMESPACE=ns1\n"
    )
    proc, calls = _run_step("check-cluster", env, STUB_CAN_I="yes")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _failures(env) == []
    assert any("kubectl get --raw /apis/jobset.x-k8s.io/v1alpha2" in c for c in calls)
    assert not any("get crd" in c for c in calls)

    # Shared mode: missing JobSet API records failure and names the resource.
    proc, _ = _run_step("check-cluster", env, STUB_JOBSET_API_FAIL="1")
    assert proc.returncode == 1
    assert _failures(env) == ["check-cluster"]
    assert "jobsets.jobset.x-k8s.io" in (proc.stdout + proc.stderr)
    Path(env["FAILED_FILE"]).unlink()

    # Shared mode: missing can-i permission records failure and names permission.
    proc, calls = _run_step("check-cluster", env, STUB_CAN_I="no")
    assert proc.returncode == 1
    assert _failures(env) == ["check-cluster"]
    assert "jobsets.jobset.x-k8s.io" in (proc.stdout + proc.stderr)
    assert any("kubectl get --raw /apis/jobset.x-k8s.io/v1alpha2" in c for c in calls)
    assert not any("get crd" in c for c in calls)
    assert any("kubectl auth can-i create jobsets.jobset.x-k8s.io" in c for c in calls)


SHARED_CHECK_VARS = (
    "export SHARED_CLUSTER=true\n"
    "export CLUSTER_PROJECT=cluster-proj\n"
    "export CLUSTER_LOCATION=us-east1\n"
    "export CLUSTER_NAME=c1\n"
    "export K8S_NAMESPACE=ns1\n"
)


def test_check_cluster_accepts_yes_despite_kubectl_warnings(env):
    # kubectl prints version-skew and deprecation warnings on stderr; they must
    # not turn every "yes" into a missing permission.
    Path(env["BUILD_VARS_FILE"]).write_text(SHARED_CHECK_VARS)
    proc, _ = _run_step("check-cluster", env, STUB_CAN_I_WARN="1", _KUEUE_QUEUE="q")

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _failures(env) == []


def test_check_cluster_names_every_missing_permission_the_pipeline_needs(env):
    # create jobsets alone is not enough: Helm keeps its release in ConfigMaps,
    # the wait loop reads the JobSet, and run-workload lists the pods. Without
    # get on jobsets the wait loop would poll until the queue deadline.
    Path(env["BUILD_VARS_FILE"]).write_text(SHARED_CHECK_VARS)
    proc, calls = _run_step(
        "check-cluster",
        env,
        STUB_CAN_I_DENY="^(get jobsets|update configmaps|list pods)",
    )

    output = proc.stdout + proc.stderr
    assert proc.returncode == 1
    assert _failures(env) == ["check-cluster"]
    for missing in (
        "get jobsets.jobset.x-k8s.io",
        "update configmaps",
        "list pods",
    ):
        assert missing in output
    assert "create jobsets.jobset.x-k8s.io" not in output
    assert "ns1" in output


@pytest.mark.parametrize(
    ("queue", "stub", "returncode", "queue_lookups", "message"),
    [
        ("q", {}, 0, 1, ""),
        ("q", {"STUB_LOCALQUEUE": "missing"}, 1, 1, "LocalQueue 'q'"),
        # Reading LocalQueues is optional RBAC: skip the lookup, do not fail.
        ("q", {"STUB_CAN_I_DENY": "localqueues"}, 0, 0, "skipping"),
        ("q", {"STUB_LOCALQUEUE": "error"}, 0, 1, "WARNING"),
        ("", {"STUB_LOCALQUEUE": "missing"}, 0, 0, ""),
    ],
    ids=[
        "queue-exists",
        "queue-missing",
        "cannot-read-queues",
        "lookup-error",
        "no-queue",
    ],
)
def test_check_cluster_rejects_a_kueue_queue_that_does_not_exist(
    env, queue, stub, returncode, queue_lookups, message
):
    # A JobSet labeled with a LocalQueue that does not exist stays suspended
    # until the queue deadline, hours after the buckets were created.
    Path(env["BUILD_VARS_FILE"]).write_text(SHARED_CHECK_VARS)
    proc, calls = _run_step("check-cluster", env, _KUEUE_QUEUE=queue, **stub)

    assert proc.returncode == returncode, proc.stdout + proc.stderr
    assert _failures(env) == (["check-cluster"] if returncode else [])
    lookups = _calls(calls, "kubectl get localqueues.kueue.x-k8s.io")
    assert len(lookups) == queue_lookups
    assert all(c.split()[3] == "q" for c in lookups)
    assert message in (proc.stdout + proc.stderr)


def test_cpu_reaper_never_matches_shared_bucket_names(env):
    now = datetime.now(timezone.utc)
    old = (now - timedelta(hours=48)).strftime("%Y-%m-%dT%H:%M:%S+0000")
    buckets = [
        f"pfx-macrobench-shared-checkpoint-x\t{old}",
        f"pfx-macrobench-shared-dataset-y\t{old}",
    ]
    proc, calls = _run_step(
        "cleanup-leaked-resources",
        env,
        STUB_BUCKETS="\n".join(buckets),
    )

    assert proc.returncode == 0, proc.stderr
    assert _calls(calls, "gcloud storage buckets delete") == []
    assert _calls(calls, "gcloud storage rm") == []


def _cpu_reaper_inventory(ages_hours):
    """Clusters and checkpoint buckets named after build IDs, with their ages."""
    now = datetime.now(timezone.utc)
    clusters, buckets = [], []
    for short_id, hours in ages_hours.items():
        created = (now - timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%S+0000")
        clusters.append(f"pfx-gke-{short_id}\tus-central1-a\t{created}")
        buckets.append(f"pfx-macrobench-checkpoint-{short_id}\t{created}")
    return {"STUB_CLUSTERS": "\n".join(clusters), "STUB_BUCKETS": "\n".join(buckets)}


def _reaped(calls):
    clusters = [c.split()[4] for c in _calls(calls, "gcloud container clusters delete")]
    buckets = [c.split()[4] for c in _calls(calls, "gcloud storage buckets delete")]
    return clusters, buckets


def test_cpu_reaper_keeps_resources_of_builds_still_running(env):
    # The pipeline timeout is 24h, and only the JobSet waits hold a CPU run to
    # its 6h budget, so a build can still be running (scraping, say) when its
    # cluster and buckets pass the 6h reap age. Names end in the first 8
    # characters of the owning build's ID.
    Path(env["PATH"].split(":", 1)[0]).joinpath("date").unlink()
    proc, calls = _run_step(
        "cleanup-leaked-resources",
        env,
        LOCATION="us-central1",
        STUB_ONGOING_BUILDS=(
            "aaaaaaaa-1111-2222-3333-444444444444\n"
            "cccccccc-1111-2222-3333-444444444444"
        ),
        **_cpu_reaper_inventory({"aaaaaaaa": 7, "bbbbbbbb": 7, "cccccccc": 1}),
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    (builds_list,) = _calls(calls, "gcloud builds list")
    assert "--ongoing" in builds_list
    assert "--region=us-central1" in builds_list
    assert "--limit=unlimited" in builds_list
    assert _reaped(calls) == (
        ["pfx-gke-bbbbbbbb"],
        ["gs://pfx-macrobench-checkpoint-bbbbbbbb"],
    )
    assert "pfx-gke-aaaaaaaa" in proc.stdout


@pytest.mark.parametrize(
    "overrides",
    [
        {"LOCATION": "us-central1", "STUB_FAIL": "builds list"},
        {"LOCATION": ""},
    ],
    ids=["list-fails", "no-region"],
)
def test_cpu_reaper_waits_for_pipeline_timeout_when_builds_are_unknown(env, overrides):
    # Without the list of running builds, only an age past the pipeline timeout
    # proves that the owning build has ended.
    Path(env["PATH"].split(":", 1)[0]).joinpath("date").unlink()
    proc, calls = _run_step(
        "cleanup-leaked-resources",
        env,
        STUB_FAIL_MESSAGE="ERROR: PERMISSION_DENIED",
        **overrides,
        **_cpu_reaper_inventory({"aaaaaaaa": 7, "bbbbbbbb": 30}),
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _reaped(calls) == (
        ["pfx-gke-bbbbbbbb"],
        ["gs://pfx-macrobench-checkpoint-bbbbbbbb"],
    )
    assert "WARNING" in proc.stdout + proc.stderr


def test_shared_reaper_uninstalls_only_labeled_old_releases(env):
    # Use real date so date -d parsing matches real UTC timestamps.
    Path(env["PATH"].split(":", 1)[0]).joinpath("date").unlink()
    now = datetime.now(timezone.utc)
    old = (now - timedelta(hours=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    young = (now - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n"
        "export CLUSTER_PROJECT=cluster-proj\n"
        "export CLUSTER_LOCATION=us-east1\n"
        "export CLUSTER_NAME=c1\n"
        "export K8S_NAMESPACE=ns1\n"
    )
    jobsets = "\n".join(
        [
            f"buildid-old1 {old}",
            f"buildid-new1 {young}",
            "buildid-badts not-a-timestamp",
        ]
    )
    buckets = "\n".join(
        [
            f"pfx-macrobench-shared-checkpoint-old1\t{old}",
            f"pfx-macrobench-shared-dataset-new1\t{young}",
            f"pfx-macrobench-checkpoint-cpu1\t{old}",
        ]
    )
    proc, calls = _run_step(
        "cleanup-leaked-resources",
        env,
        _CLUSTER="cluster-proj/us-east1/c1",
        _NAMESPACE="ns1",
        STUB_JOBSETS=jobsets,
        STUB_BUCKETS=buckets,
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _calls(calls, "gcloud container clusters list") == []
    assert _calls(calls, "gcloud container clusters delete") == []
    assert _calls(calls, "gcloud compute") == []
    get_jobsets = _calls(calls, "kubectl get jobsets")
    assert len(get_jobsets) == 1
    assert "-l gcsfs-macrobench/infra-prefix=pfx" in get_jobsets[0]
    assert _calls(calls, "helm uninstall") == [
        "helm uninstall buildid-old1 --cascade=foreground --wait --timeout 10m"
    ]
    deleted = [c.split()[4] for c in _calls(calls, "gcloud storage buckets delete")]
    assert deleted == ["gs://pfx-macrobench-shared-checkpoint-old1"]


@pytest.mark.parametrize(
    ("workload", "accelerator", "parser_mod", "expected_workload_name", "node_names"),
    [
        (
            "hf-datasets-pytorch-lightning",
            "gpu",
            "metrics.parsers.hf",
            "hf-pytorch-lightning-gpu",
            "n1,n2",
        ),
        (
            "hf-datasets-pytorch-lightning",
            "gpu",
            "metrics.parsers.hf",
            "hf-pytorch-lightning-gpu",
            "",
        ),
        (
            "ray-data-ray-train-pytorch",
            "gpu",
            "metrics.parsers.ray_train",
            "ray-data-ray-train-pytorch-gpu",
            "n1,n2",
        ),
        (
            "ray-data-ray-train-pytorch",
            "tpu",
            "metrics.parsers.ray_train",
            "ray-data-ray-train-pytorch-tpu",
            "n1,n2",
        ),
    ],
)
def test_scrape_uses_cluster_project_and_gpu_workload_name(
    env, tmp_path, workload, accelerator, parser_mod, expected_workload_name, node_names
):
    bin_dir = Path(env["PATH"].split(":", 1)[0])
    (bin_dir / "python3").write_text(
        '#!/usr/bin/env bash\necho "python3 $*" >> "$STUB_LOG"\n'
    )
    (bin_dir / "python3").chmod(0o755)
    (tmp_path / "start_time.txt").write_text("2026-12-15T00:00:00Z")
    (tmp_path / "end_time.txt").write_text("2026-12-15T01:00:00Z")
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export RUN_ID=buildid-test\n"
        "export SHARED_CLUSTER=true\n"
        "export CLUSTER_PROJECT=cp\n"
        "export CLUSTER_LOCATION=us-east1\n"
        "export CLUSTER_NAME=c\n"
        "export K8S_NAMESPACE=ns\n"
        f"export MEASURED_NODE_NAMES={node_names}\n"
        "export CHECKPOINT_BUCKET=ckpt-bucket\n"
        "export DATASET_BUCKET=dataset-bucket\n"
        "export RESULTS_BUCKET=results-bucket\n"
        "export REGION=us-east1\n"
    )

    proc, calls = _run_step(
        "scrape-metrics",
        env,
        _WORKLOAD=workload,
        _ACCELERATOR=accelerator,
        _STEPS="100",
        _CHECKPOINT_INTERVAL="25",
        _SEED_CHECKPOINT="true",
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    python_calls = _calls(calls, "python3")
    (parser_call,) = [c for c in python_calls if f"-m {parser_mod}" in c]
    assert "--project cp" in parser_call
    assert "--cluster-name c" in parser_call
    assert "--namespace ns" in parser_call

    calculate_calls = [c for c in python_calls if "-m metrics.calculate" in c]
    assert calculate_calls
    assert all(
        f"--workload-name {expected_workload_name}" in c for c in calculate_calls
    )
    if workload == "ray-data-ray-train-pytorch":
        assert all("--require-ray-metrics" in c for c in calculate_calls)

    (monitoring_call,) = [c for c in python_calls if "-m metrics.monitoring" in c]
    assert "--project test-project" in monitoring_call
    assert "--metrics-project cp" in monitoring_call
    assert "--cluster c" in monitoring_call
    assert "--namespace ns" in monitoring_call
    assert f"--node-names {node_names}" in monitoring_call
    if not node_names:
        assert "MEASURED_NODE_NAMES is empty" in proc.stdout


def test_cpu_mode_init_seed_run_workload_with_default_4h_timeout_after_50min(init_env):
    # Regression test for C1: default CPU run (_WORKLOAD_TIMEOUT_SECONDS=14400)
    # 50 minutes after init-variables must still poll both seed-checkpoint and
    # run-workload (not fail as a queue timeout), return 0 when the JobSets
    # complete, and never issue helm uninstall on a CPU-mode wait failure.
    proc, _ = _run_step(
        "init-variables",
        init_env,
        _WORKLOAD_TIMEOUT_SECONDS="14400",
        _SEED_CHECKPOINT="true",
        _CHECKPOINT_LOAD_PATH="",
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr

    # Put "now" 50 minutes (3000s) after init-variables (t0=10000 -> now=13000).
    Path(init_env["STUB_DATE_FILE"]).write_text("13000\n")
    seed_ckpt = (
        "gs://pfx-macrobench-checkpoint-1234abcd/seed/buildid-1234abcd-s/step-1.ckpt"
    )
    Path(init_env["STUB_SEQ"]).write_text("completed:\ncompleted:True\n")
    proc, seed_calls = _run_step(
        "seed-checkpoint",
        init_env,
        _WORKLOAD_TIMEOUT_SECONDS="14400",
        _SEED_CHECKPOINT="true",
        _CHECKPOINT_LOAD_PATH="",
        STUB_LS=seed_ckpt,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "Timed out waiting in the queue" not in proc.stdout
    assert not any("{.spec.suspend}" in c for c in seed_calls)
    assert any(c == "sleep 30" for c in seed_calls)

    Path(init_env["STUB_SEQ"]).write_text("completed:\ncompleted:True\n")
    proc, run_calls = _run_step(
        "run-workload",
        init_env,
        _WORKLOAD_TIMEOUT_SECONDS="14400",
        _SEED_CHECKPOINT="true",
        _CHECKPOINT_LOAD_PATH="",
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "Timed out waiting in the queue" not in proc.stdout
    assert not any("{.spec.suspend}" in c for c in run_calls)
    assert any(c == "sleep 30" for c in run_calls)
    assert _failures(init_env) == []

    # A CPU-mode wait failure in run-workload must not issue helm uninstall
    # (preserving _SKIP_CLEANUP=true debugging).
    Path(init_env["STUB_SEQ"]).write_text("failed:True\n")
    proc, fail_calls = _run_step(
        "run-workload",
        init_env,
        _WORKLOAD_TIMEOUT_SECONDS="14400",
        _SEED_CHECKPOINT="true",
        _CHECKPOINT_LOAD_PATH="",
    )
    assert proc.returncode == 1
    assert _failures(init_env) == ["run-workload"]
    assert _calls(fail_calls, "helm uninstall") == []


@pytest.mark.parametrize(
    ("step_id", "overrides"),
    [
        ("cleanup-leaked-resources", {"_CLUSTER": "cluster-proj/us-east1/c1"}),
        ("cleanup-helm", {"_SKIP_CLEANUP": "false"}),
    ],
)
def test_cleanup_steps_skip_kubectl_and_helm_when_connect_cluster_fails(
    env, step_id, overrides
):
    Path(env["PATH"].split(":", 1)[0]).joinpath("date").unlink()
    old = (datetime.now(timezone.utc) - timedelta(hours=30)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export RUN_ID=buildid-test\n"
        "export SEED_RELEASE=buildid-test-s\n"
        "export SHARED_CLUSTER=true\n"
        "export CLUSTER_PROJECT=cluster-proj\n"
        "export CLUSTER_LOCATION=us-east1\n"
        "export CLUSTER_NAME=c1\n"
        "export K8S_NAMESPACE=ns1\n"
    )
    proc, calls = _run_step(
        step_id,
        env,
        STUB_JOBSETS=f"buildid-old1 {old}",
        STUB_SET_CONTEXT_FAIL="1",
        **overrides,
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _calls(calls, "kubectl config set-context")
    assert _calls(calls, "kubectl get") == []
    assert _calls(calls, "helm uninstall") == []


# --- _SEED_TOLERATIONS ----------------------------------------------------


def test_init_shared_accepts_seed_tolerations(shared_init_env):
    proc, _ = _run_step(
        "init-variables",
        shared_init_env,
        _SEED_TOLERATIONS="a.example/pool=cpu-np,pool=cpu-np,example.com/dedicated=",
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr


@pytest.mark.parametrize(
    ("case_id", "value", "bad_item"),
    [
        ("missing_equals", "a.example/pool", "a.example/pool"),
        ("multiple_equals", "a.example/pool=a=b", "a.example/pool=a=b"),
        ("trailing_comma", "a.example/pool=cpu-np,", ""),
        ("uppercase_prefix", "Bad.Example/pool=cpu-np", "Bad.Example/pool=cpu-np"),
        ("multiple_slashes", "a/b/c=cpu-np", "a/b/c=cpu-np"),
        ("bad_name_char", "a.example/pool$1=cpu-np", "a.example/pool$1=cpu-np"),
        ("bad_value_char", "a.example/pool=cpu/np", "a.example/pool=cpu/np"),
        (
            "second_item_bad",
            "a.example/pool=cpu-np,bad$key=v",
            "bad$key=v",
        ),
    ],
)
def test_init_shared_rejects_bad_seed_tolerations(
    shared_init_env, case_id, value, bad_item
):
    proc, calls = _run_step("init-variables", shared_init_env, _SEED_TOLERATIONS=value)
    assert proc.returncode == 1, f"{case_id}: expected failure, got 0: {proc.stdout}"
    assert "ERROR:" in proc.stdout
    if bad_item:
        assert bad_item in proc.stdout, f"{case_id}: bad item not named: {proc.stdout}"
    assert _calls(calls, "gcloud storage buckets") == []


def test_init_cpu_rejects_seed_tolerations(init_env):
    proc, calls = _run_step(
        "init-variables", init_env, _SEED_TOLERATIONS="a.example/pool=cpu-np"
    )
    assert proc.returncode == 1, f"expected failure, got 0: {proc.stdout}"
    assert "ERROR:" in proc.stdout
    assert "_SEED_TOLERATIONS" in proc.stdout
    assert _calls(calls, "gcloud storage buckets") == []


@pytest.mark.parametrize(
    ("var_name", "value"),
    [
        ("_TPU_ACCELERATOR", "tpu7x"),
        ("_TPU_TOPOLOGY", "2x2x2"),
        ("_TPU_PRIORITY", "low"),
    ],
)
def test_init_rejects_tpu_only_substitutions_in_cpu_and_gpu_modes(
    init_env, shared_init_env, var_name, value
):
    for mode, base_env in (("cpu", init_env), ("gpu", shared_init_env)):
        proc, calls = _run_step("init-variables", base_env, **{var_name: value})
        assert (
            proc.returncode == 1
        ), f"{mode}/{var_name}: expected failure: {proc.stdout}"
        assert "ERROR:" in proc.stdout
        assert f"{var_name} is only supported when _ACCELERATOR=tpu" in proc.stdout
        assert _calls(calls, "gcloud storage buckets") == []


def test_seed_checkpoint_uninstalls_once_on_wait_failure(env):
    # Shared-cluster mode: wait_for_jobset already runs foreground uninstall on
    # failure, so seed-checkpoint must not issue a second helm uninstall.
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export RUN_ID=buildid-test\n"
        "export SEED_RELEASE=buildid-test-s\n"
        "export SHARED_CLUSTER=true\n"
        "export CLUSTER_PROJECT=cluster-proj\n"
        "export CLUSTER_LOCATION=us-west1\n"
        "export CLUSTER_NAME=c1\n"
        "export K8S_NAMESPACE=ns1\n"
        "export CHECKPOINT_BUCKET=ckpt-bucket\n"
        "export BUILD_DEADLINE_EPOCH=90000\n"
        "export WORKLOAD_TIMEOUT_SECONDS=3600\n"
    )
    Path(env["STUB_SEQ"]).write_text("suspend:false\nfailed:True\n")
    proc, calls = _run_step(
        "seed-checkpoint",
        env,
        _SEED_CHECKPOINT="true",
        _CHECKPOINT_LOAD_PATH="",
        _ACCELERATOR="tpu",
        _WORKLOAD="ray-data-ray-train-pytorch",
        _TRAINING_STRATEGY="fsdp_sharded",
        _SEED_NODES="4",
        _SEED_RANKS_PER_NODE="4",
        _SEED_MACHINE_TYPE="c4-standard-96",
        _TPU_ACCELERATOR="tpu7x",
        _TPU_TOPOLOGY="2x2x2",
        _TPU_PRIORITY="low",
        _TPU_CHIPS_PER_NODE="4",
    )
    assert proc.returncode == 1
    assert _calls(calls, "helm uninstall") == [
        "helm uninstall buildid-test-s --cascade=foreground --wait --timeout 10m"
    ]

    # CPU mode: wait_for_jobset does not uninstall on failure, so
    # seed-checkpoint still cleans up its seed release once.
    Path(env["FAILED_FILE"]).unlink()
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export RUN_ID=buildid-test\n"
        "export SEED_RELEASE=buildid-test-s\n"
        "export CLUSTER_NAME=test-cluster\n"
        "export CHECKPOINT_BUCKET=ckpt-bucket\n"
        "export BUILD_DEADLINE_EPOCH=30000\n"
        "export WORKLOAD_TIMEOUT_SECONDS=3600\n"
    )
    Path(env["STUB_SEQ"]).write_text("failed:True\n")
    proc, calls = _run_step(
        "seed-checkpoint",
        env,
        _SEED_CHECKPOINT="true",
        _CHECKPOINT_LOAD_PATH="",
        _CLUSTER="",
    )
    assert proc.returncode == 1
    assert _calls(calls, "helm uninstall") == ["helm uninstall buildid-test-s"]


@pytest.mark.parametrize(
    ("renderer", "accelerator"),
    [
        (_render_lightning_jobset, "gpu"),
        (_render_ray_jobset, "gpu"),
        (_render_ray_jobset, "tpu"),
    ],
)
def test_seed_args_render_seed_tolerations_on_real_charts(env, renderer, accelerator):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export DECLARED_DURATION_MINUTES=30\n"
    )
    overrides = {
        "_ACCELERATOR": accelerator,
        "_MACHINE_TYPE": (
            "a3-ultragpu-8g" if accelerator == "gpu" else "tpu7x-standard-4t"
        ),
        "_ZONE": "us-central1-a",
        "_NODES": "2",
        "_RANKS_PER_NODE": "8",
        "_SEED_NODES": "4",
        "_SEED_RANKS_PER_NODE": "4",
        "_SEED_MACHINE_TYPE": "c4-standard-96",
        "_SEED_TOLERATIONS": "a.example/pool=cpu-np,example.com/dedicated=seed-1",
        "_KUEUE_QUEUE": "",
        "_GPU_RDMA_CLAIM_TEMPLATE": "",
        "_INFRA_PREFIX": "pfx",
    }
    if accelerator == "tpu":
        overrides.update(
            {
                "_TRAINING_STRATEGY": "fsdp_sharded",
                "_TPU_ACCELERATOR": "tpu7x",
                "_TPU_TOPOLOGY": "2x2x2",
                "_TPU_PRIORITY": "low",
                "_TPU_CHIPS_PER_NODE": "4",
            }
        )

    seed_args = _collect_helm_args("seed_workload_helm_args", env, **overrides)
    jobset = renderer(seed_args)
    pod_spec = jobset["spec"]["replicatedJobs"][0]["template"]["spec"]["template"][
        "spec"
    ]
    assert pod_spec["tolerations"] == [
        {
            "key": "a.example/pool",
            "operator": "Equal",
            "value": "cpu-np",
            "effect": "NoSchedule",
        },
        {
            "key": "example.com/dedicated",
            "operator": "Equal",
            "value": "seed-1",
            "effect": "NoSchedule",
        },
    ]

    # Measured run must never receive extraTolerations from _SEED_TOLERATIONS.
    measured_args = _collect_helm_args("shared_workload_helm_args", env, **overrides)
    assert not any("extraTolerations" in arg for arg in measured_args)


def test_pipeline_wires_seed_tolerations_to_init_and_seed_only():
    pipeline = _load_pipeline()
    assert pipeline["substitutions"]["_SEED_TOLERATIONS"] == ""
    steps = {s["id"]: s for s in pipeline["steps"]}
    for step_id in ("init-variables", "seed-checkpoint"):
        assert "_SEED_TOLERATIONS=${_SEED_TOLERATIONS}" in steps[step_id].get("env", [])
    run_env_keys = {
        entry.split("=", 1)[0] for entry in steps["run-workload"].get("env", [])
    }
    assert "_SEED_TOLERATIONS" not in run_env_keys


# --- _K8S_SERVICE_ACCOUNT -------------------------------------------------


def test_pipeline_wires_k8s_service_account_to_every_kubernetes_step():
    pipeline = _load_pipeline()
    assert pipeline["substitutions"]["_K8S_SERVICE_ACCOUNT"] == "default"
    steps = {s["id"]: s for s in pipeline["steps"]}
    for step_id in (
        "init-variables",
        "check-cluster",
        "seed-checkpoint",
        "run-workload",
    ):
        assert "_K8S_SERVICE_ACCOUNT=${_K8S_SERVICE_ACCOUNT}" in steps[step_id].get(
            "env", []
        ), step_id


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({}, "default"),
        ({"_K8S_SERVICE_ACCOUNT": ""}, "default"),
        ({"_K8S_SERVICE_ACCOUNT": "gcsfs-bench"}, "gcsfs-bench"),
    ],
    ids=["unset", "empty", "custom"],
)
@pytest.mark.parametrize(
    "fn_name", ["shared_workload_helm_args", "seed_workload_helm_args"]
)
def test_shared_and_seed_args_set_pod_service_account(
    env, fn_name, overrides, expected
):
    Path(env["BUILD_VARS_FILE"]).write_text("export SHARED_CLUSTER=true\n")
    helm_args = _collect_helm_args(
        fn_name,
        env,
        _ACCELERATOR="gpu",
        _MACHINE_TYPE="a3-ultragpu-8g",
        _NODES="2",
        _RANKS_PER_NODE="8",
        _SEED_NODES="4",
        _SEED_RANKS_PER_NODE="4",
        _SEED_MACHINE_TYPE="n2d-standard-64",
        **overrides,
    )
    service_account_args = [a for a in helm_args if a.startswith("serviceAccount=")]
    assert service_account_args == [f"serviceAccount={expected}"]
    idx = helm_args.index(f"serviceAccount={expected}")
    assert helm_args[idx - 1] == "--set-string"


@pytest.mark.parametrize("renderer", [_render_lightning_jobset, _render_ray_jobset])
def test_shared_and_seed_args_render_pod_service_account(env, renderer):
    Path(env["BUILD_VARS_FILE"]).write_text("export SHARED_CLUSTER=true\n")
    overrides = dict(
        _ACCELERATOR="gpu",
        _MACHINE_TYPE="a3-ultragpu-8g",
        _NODES="2",
        _RANKS_PER_NODE="8",
        _SEED_NODES="4",
        _SEED_RANKS_PER_NODE="4",
        _SEED_MACHINE_TYPE="n2d-standard-64",
        _K8S_SERVICE_ACCOUNT="team.bench-ksa",
    )
    for fn_name in ("shared_workload_helm_args", "seed_workload_helm_args"):
        jobset = renderer(_collect_helm_args(fn_name, env, **overrides))
        pod_spec = jobset["spec"]["replicatedJobs"][0]["template"]["spec"]["template"][
            "spec"
        ]
        assert pod_spec["serviceAccountName"] == "team.bench-ksa", fn_name


# Longest valid ServiceAccount name: 253 characters of dot-separated labels.
MAX_LENGTH_SERVICE_ACCOUNT = ".".join(["a" * 63, "b" * 63, "c" * 63, "d" * 61])


@pytest.mark.parametrize(
    "value",
    [
        "default",
        "gcsfs-bench",
        "",
        "team.bench-ksa",
        "a.b.c",
        "0bench",
        MAX_LENGTH_SERVICE_ACCOUNT,
    ],
)
def test_init_shared_accepts_k8s_service_account(shared_init_env, value):
    proc, _ = _run_step("init-variables", shared_init_env, _K8S_SERVICE_ACCOUNT=value)
    assert proc.returncode == 0, proc.stdout + proc.stderr


@pytest.mark.parametrize(
    "value",
    [
        "Bad-SA",
        "bad_sa",
        "-leading-dash",
        "trailing-dash-",
        ".leading-dot",
        "trailing-dot.",
        "consecutive..dots",
        "label-.dash",
        "label.-dash",
        "has space",
        MAX_LENGTH_SERVICE_ACCOUNT + "d",
    ],
)
def test_init_shared_rejects_bad_k8s_service_account(shared_init_env, value):
    proc, calls = _run_step(
        "init-variables", shared_init_env, _K8S_SERVICE_ACCOUNT=value
    )
    assert proc.returncode == 1, f"{value}: expected failure, got 0: {proc.stdout}"
    assert (
        "ERROR: _K8S_SERVICE_ACCOUNT must be a valid RFC 1123 subdomain" in proc.stdout
    )
    assert _calls(calls, "gcloud storage buckets") == []


def test_init_cpu_rejects_non_default_k8s_service_account(init_env):
    proc, _ = _run_step("init-variables", init_env, _K8S_SERVICE_ACCOUNT="default")
    assert proc.returncode == 0, proc.stdout + proc.stderr

    proc, calls = _run_step(
        "init-variables", init_env, _K8S_SERVICE_ACCOUNT="gcsfs-bench"
    )
    assert proc.returncode == 1, f"expected failure, got 0: {proc.stdout}"
    assert (
        "_K8S_SERVICE_ACCOUNT is only supported in shared-cluster mode" in proc.stdout
    )
    assert _calls(calls, "gcloud storage buckets") == []


@pytest.mark.parametrize(
    ("service_account", "stub", "returncode", "lookups", "message"),
    [
        ("gcsfs-bench", {}, 0, 1, ""),
        (
            "gcsfs-bench",
            {"STUB_SERVICEACCOUNT": "missing"},
            1,
            1,
            "service account 'gcsfs-bench' does not exist in namespace ns1",
        ),
        # Reading service accounts is optional RBAC: skip the lookup, do not fail.
        ("gcsfs-bench", {"STUB_CAN_I_DENY": "serviceaccounts"}, 0, 0, "skipping"),
        ("gcsfs-bench", {"STUB_SERVICEACCOUNT": "error"}, 0, 1, "WARNING"),
        ("default", {"STUB_SERVICEACCOUNT": "missing"}, 0, 0, ""),
    ],
    ids=[
        "exists",
        "missing",
        "cannot-read-service-accounts",
        "lookup-error",
        "default-not-looked-up",
    ],
)
def test_check_cluster_rejects_a_k8s_service_account_that_does_not_exist(
    env, service_account, stub, returncode, lookups, message
):
    Path(env["BUILD_VARS_FILE"]).write_text(SHARED_CHECK_VARS)
    proc, calls = _run_step(
        "check-cluster", env, _K8S_SERVICE_ACCOUNT=service_account, **stub
    )

    assert proc.returncode == returncode, proc.stdout + proc.stderr
    assert _failures(env) == (["check-cluster"] if returncode else [])
    service_account_lookups = _calls(calls, "kubectl get serviceaccounts")
    assert (
        service_account_lookups
        == ["kubectl get serviceaccounts gcsfs-bench -o name"] * lookups
    )
    assert message in (proc.stdout + proc.stderr)


def test_wait_for_jobset_dumps_bounded_pod_diagnostics_before_uninstall(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\nexport BUILD_DEADLINE_EPOCH=20000\n"
    )
    Path(env["STUB_SEQ"]).write_text("suspend:false\ncompleted:\nfailed:True\n")
    jobset = "bench-jobset-1"
    proc, calls = _run_lib(
        f"wait_for_jobset {jobset} run-workload",
        env,
        STUB_DIAG_PODS=f"{jobset}-workload-0-1\tFailed\n{jobset}-workload-0-0\tFailed",
        STUB_POD_STATUS=(
            f"Pod: {jobset}-workload-0-1 phase=Failed container=workload "
            "state={terminated:{exitCode:137,reason:OOMKilled}}"
        ),
        STUB_EVENTS=(
            f"2026-12-30T10:05:00Z\tWarning\tOOMKilling\tPod/{jobset}-workload-0-1\t"
            '"Memory cgroup out of memory"\n'
            "2026-12-30T10:05:01Z\tWarning\tBackOff\tJob/other-tenant-pod\t"
            '"Back-off restarting"'
        ),
        STUB_LOGS_FAIL_POD=f"{jobset}-workload-0-0",
    )

    assert proc.returncode == 1
    assert _failures(env) == ["run-workload"]
    # Never run `kubectl describe pods`, which dumps plaintext container env vars.
    assert not any(c.startswith("kubectl describe pods") for c in calls)
    assert f"kubectl describe jobset {jobset} --request-timeout=30s" in calls
    assert (
        f"kubectl get pods -l jobset.sigs.k8s.io/jobset-name={jobset} -o wide "
        "--request-timeout=30s" in calls
    )
    assert any("containerStatuses" in c and "--request-timeout=30s" in c for c in calls)
    pods_list_idx = next(
        i
        for i, c in enumerate(calls)
        if "{range .items[*]}{.metadata.name}" in c
        and "{.status.phase}" in c
        and "--request-timeout=30s" in c
    )
    events_idx = next(
        i
        for i, c in enumerate(calls)
        if c.startswith("kubectl get events ")
        and "--field-selector type!=Normal" in c
        and "-o go-template=" in c
        and "--sort-by" not in c
        and "--request-timeout=30s" in c
    )
    assert pods_list_idx < events_idx

    # Sorted pod order; failing logs on pod 0 must not prevent dumping pod 1.
    log_calls = [c for c in calls if c.startswith("kubectl logs ")]
    expected_flags = (
        "--all-containers=true --ignore-errors=true --prefix=true --tail=500 "
        "--timestamps=true --request-timeout=30s"
    )
    assert log_calls == [
        f"kubectl logs {jobset}-workload-0-0 {expected_flags}",
        f"kubectl logs {jobset}-workload-0-1 {expected_flags}",
    ]
    assert (
        f"=== Logs for pod {jobset}-workload-0-1 (last 500 lines per container) ==="
        in proc.stdout
    )
    assert f"log-line-from-{jobset}-workload-0-1" in proc.stdout
    assert "OOMKilled" in proc.stdout
    assert f'Pod/{jobset}-workload-0-1\t"Memory cgroup out of memory"' in proc.stdout
    assert "other-tenant-pod" not in proc.stdout

    # All diagnostics must complete before Helm deletes the pods.
    uninstall_idx = next(
        i for i, c in enumerate(calls) if c.startswith(f"helm uninstall {jobset}")
    )
    last_log_idx = max(i for i, c in enumerate(calls) if c.startswith("kubectl logs "))
    assert last_log_idx < uninstall_idx


def test_wait_for_jobset_redacts_secrets_from_describe_jobset(env):
    Path(env["BUILD_VARS_FILE"]).write_text("export BUILD_DEADLINE_EPOCH=20000\n")
    Path(env["STUB_SEQ"]).write_text("completed:\nfailed:True\n")
    describe_output = "\n".join(
        [
            "Name:         bench-jobset-1",
            "Spec:",
            "  Topology Key: kubernetes.io/hostname",
            "  Tolerations:",
            "    Key: nvidia.com/gpu",
            "  Env:",
            "    Name:   HF_TOKEN",
            "    Value:  dummy-hf-token-value",
            "    Name:   PGPASSWORD",
            "    Value:  pg-leak-secret",
            "    Name:   authToken",
            "    Value:  camel-token-secret",
            "    Name:   API_KEY",
            "    Value:  top_secret_456",
            "    Name:   api_key",
            "    Value:  lower_api_secret",
            "    Name:   hf_token",
            "    Value:  lower_case_leak",
            "    Name:   Password",
            "    Value:  mixed_case_pass",
            "    Name:   SSH_KEY",
            "    Value:  ssh_secret_val",
            "    Name:   DB_DSN",
            "    Value:  postgres://user:pass@host/db",
            "    Name:   TOKENIZE_BATCH_SIZE",
            "    Value:  1000",
            "    Name:   MASTER_ADDR",
            "    Value:  bench-jobset-1-workload-0-0",
            "    Name:   MULTILINE_PRIVATE_KEY",
            "    Value:  -----BEGIN KEY-----",
            "LINE2SECRETBODY",
            "",
            "Name: spoofed-column-zero",
            "-----END KEY-----",
            "    Name:   HF_TOKEN",
            "    Value:  second-secret-after-multiline",
            "    Name:   GOOGLE_CREDENTIALS",
            "    Value:  {",
            '  "type": "service_account",',
            '  "private_key": "json-secret-body"',
            "}",
            "  Image: us-docker.pkg.dev/example/token-runner:latest",
            "  Env:",
            "    Name:   MY_SECRET_KEY",
            "    Value From:",
            "      Secret Key Ref: my-k8s-secret",
            "Events:",
            "  Warning  BackOff  10s  Back-off restarting",
        ]
    )
    proc, _ = _run_lib(
        "wait_for_jobset bench-jobset-1 run-workload",
        env,
        STUB_DESCRIBE_JOBSET=describe_output,
    )

    assert proc.returncode == 1
    combined = proc.stdout + proc.stderr
    for leaked in (
        "dummy-hf-token-value",
        "pg-leak-secret",
        "camel-token-secret",
        "LINE2SECRETBODY",
        "spoofed-column-zero",
        "-----END KEY-----",
        "second-secret-after-multiline",
        "json-secret-body",
        "top_secret_456",
        "lower_api_secret",
        "lower_case_leak",
        "mixed_case_pass",
        "ssh_secret_val",
        "postgres://user:pass@host/db",
    ):
        assert leaked not in combined
    assert "<REDACTED>" in combined
    assert "Value:  1000" in combined
    assert "Value:  bench-jobset-1-workload-0-0" in combined
    assert "Topology Key: kubernetes.io/hostname" in combined
    assert "Key: nvidia.com/gpu" in combined
    assert "Image: us-docker.pkg.dev/example/token-runner:latest" in combined
    assert "Secret Key Ref: my-k8s-secret" in combined
    assert "Back-off restarting" in combined


def test_wait_for_jobset_uninstalls_even_when_all_diagnostics_fail(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\nexport BUILD_DEADLINE_EPOCH=20000\n"
    )
    # Direct ERR-trap check on dump_jobset_diagnostics under set -eEo pipefail.
    diag_proc, _ = _run_lib(
        "set -eEo pipefail\n"
        "trap 'echo ERR_TRAP_FIRED >&2' ERR\n"
        "dump_jobset_diagnostics bench-jobset-1",
        env,
        STUB_DIAG_FAIL="1",
    )
    assert diag_proc.returncode == 0, diag_proc.stdout + diag_proc.stderr
    assert "ERR_TRAP_FIRED" not in diag_proc.stderr
    assert "Error from server (Forbidden): events is forbidden" in diag_proc.stderr

    Path(env["STUB_LOG"]).unlink()
    Path(env["STUB_SEQ"]).write_text("suspend:false\ncompleted:\nfailed:True\n")
    proc, calls = _run_lib(
        "wait_for_jobset bench-jobset-1 run-workload",
        env,
        STUB_DIAG_FAIL="1",
    )

    assert proc.returncode == 1
    assert _failures(env) == ["run-workload"]
    assert "Error from server (Forbidden): events is forbidden" in proc.stderr
    assert "kubectl describe jobset bench-jobset-1 --request-timeout=30s" in calls
    assert any("-o wide --request-timeout=30s" in c for c in calls)
    assert any("containerStatuses" in c for c in calls)
    pods_idx = next(
        i for i, c in enumerate(calls) if "{range .items[*]}{.metadata.name}" in c
    )
    events_idx = next(
        i for i, c in enumerate(calls) if c.startswith("kubectl get events ")
    )
    assert pods_idx < events_idx
    uninstall_cmd = (
        "helm uninstall bench-jobset-1 --cascade=foreground --wait --timeout 10m"
    )
    assert uninstall_cmd in calls
    assert events_idx < calls.index(uninstall_cmd)


def test_wait_for_jobset_timeout_dumps_pod_diagnostics(env):
    Path(env["BUILD_VARS_FILE"]).write_text("export BUILD_DEADLINE_EPOCH=10030\n")
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload",
        env,
        WORKLOAD_TIMEOUT_SECONDS="30",
        STUB_DIAG_PODS="j-workload-0-0",
    )

    assert proc.returncode == 1
    assert _failures(env) == ["run-workload"]
    expected_cmd = (
        "kubectl logs j-workload-0-0 --all-containers=true --ignore-errors=true "
        "--prefix=true --tail=500 --timestamps=true --request-timeout=30s"
    )
    assert expected_cmd in calls


def test_dump_jobset_diagnostics_events_sorting_scoping_and_403_stderr(env):
    jobset = "buildid-12345678"
    # Newer events.k8s.io/v1 entries (where lastTimestamp is null and
    # series.lastObservedTime or eventTime carries the effective timestamp)
    # arrive ahead of 105 older legacy events; chronological RFC 3339
    # normalization must keep them at the tail and order fractional seconds
    # after whole seconds.
    older_legacy = [
        f"2026-12-30T09:{i // 60:02d}:{i % 60:02d}Z\tWarning\tLegacyWarn\t"
        f'Job/{jobset}-workload-0\t"legacy-event-{i:03d}"'
        for i in range(105)
    ]
    events = [
        # Empty timestamp sorts earliest and is dropped by tail -n 100.
        f'\tWarning\tNoTimestamp\tJobSet/{jobset}\t"empty-ts-event"',
        # Fractional microsecond event at 10:05:00.500000Z must sort AFTER
        # whole-second 10:05:00Z.
        f"2026-12-30T10:05:00.500000Z\tWarning\tFailedScheduling\t"
        f'Pod/{jobset}-workload-0-0\t"v1-failed-scheduling"',
        f"2026-12-30T10:05:00Z\tWarning\tReachedMaxRestarts\t"
        f'JobSet/{jobset}\t"v1-reached-max-restarts"',
        f"2026-12-30T10:06:00.123456Z\tWarning\tWaitingForQuota\t"
        f'Workload/jobset-{jobset}-a1b2c\t"kueue-waiting-for-quota"',
        # Non-UTC offset (+02:00) normalizes to 10:07:00Z (newest).
        f"2026-12-30T12:07:00+02:00\tWarning\tBackoffLimitExceeded\t"
        f'Job/{jobset}-workload-0\t"offset-newest-event"',
        # Excluded siblings, RCU helpers, prefix collisions, and message mentions.
        f"2026-12-30T10:08:00Z\tWarning\tBackOff\t"
        f'JobSet/{jobset}-s\t"seed-jobset-event"',
        f"2026-12-30T10:08:01Z\tWarning\tBackOff\t"
        f'Pod/{jobset}-s-workload-0-0\t"seed-pod-event"',
        f"2026-12-30T10:08:02Z\tWarning\tWaitingForQuota\t"
        f'Workload/jobset-{jobset}-s-d3e4f\t"seed-workload-event"',
        f"2026-12-30T10:08:03Z\tWarning\tBackOff\t"
        f'Job/{jobset}-rcu-stage\t"rcu-job-event"',
        f"2026-12-30T10:08:04Z\tWarning\tFailed\t"
        f'Pod/{jobset}-rcu-stage-abcde\t"rcu-pod-event"',
        f"2026-12-30T10:08:05Z\tWarning\tUnhealthy\t"
        f'Pod/other-tenant-pod\t"mentions {jobset} in message"',
        f"2026-12-30T10:08:06Z\tWarning\tFailed\t"
        f'JobSet/{jobset}9\t"different-run-prefix"',
        *older_legacy,
    ]
    proc, calls = _run_lib(
        f"dump_jobset_diagnostics {jobset}",
        env,
        STUB_DIAG_PODS=f"{jobset}-workload-0-0\tFailed",
        STUB_EVENTS="\n".join(events),
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    events_call = next(c for c in calls if c.startswith("kubectl get events "))
    assert "--sort-by" not in events_call
    for token in (
        "-o go-template=",
        ".series",
        ".lastObservedTime",
        ".lastTimestamp",
        ".eventTime",
        ".metadata",
        ".creationTimestamp",
        'printf "%q"',
    ):
        assert token in events_call, token

    event_lines = [line for line in proc.stdout.splitlines() if "\tWarning\t" in line]
    assert len(event_lines) == 100
    assert "empty-ts-event" not in proc.stdout
    assert "legacy-event-000" not in proc.stdout
    assert "legacy-event-008" not in proc.stdout
    assert "legacy-event-009" in proc.stdout

    # Excluded objects must never appear.
    for excluded in (
        "seed-jobset-event",
        "seed-pod-event",
        "seed-workload-event",
        "rcu-job-event",
        "rcu-pod-event",
        "other-tenant-pod",
        "different-run-prefix",
    ):
        assert excluded not in proc.stdout

    # Exact chronological tail order across whole-second, fractional, and offset.
    tail_msgs = [line.split("\t")[-1] for line in event_lines[-5:]]
    assert tail_msgs == [
        '"legacy-event-104"',
        '"v1-reached-max-restarts"',
        '"v1-failed-scheduling"',
        '"kueue-waiting-for-quota"',
        '"offset-newest-event"',
    ]

    # Seed JobSet itself retains its own JobSet, pods, and Kueue Workload while
    # excluding the measured JobSet and its Workload.
    Path(env["STUB_LOG"]).unlink()
    seed_events = "\n".join(
        [
            f"2026-12-30T10:08:00Z\tWarning\tFailed\t"
            f'JobSet/{jobset}-s\t"seed-jobset-event"',
            f"2026-12-30T10:08:01Z\tWarning\tBackOff\t"
            f'Pod/{jobset}-s-workload-0-0\t"seed-pod-event"',
            f"2026-12-30T10:08:02Z\tWarning\tWaitingForQuota\t"
            f'Workload/jobset-{jobset}-s-d3e4f\t"seed-workload-event"',
            f"2026-12-30T10:08:03Z\tWarning\tFailed\t"
            f'JobSet/{jobset}\t"measured-jobset-event"',
            f"2026-12-30T10:08:04Z\tWarning\tWaitingForQuota\t"
            f'Workload/jobset-{jobset}-a1b2c\t"measured-workload-event"',
        ]
    )
    seed_proc, _ = _run_lib(
        f"dump_jobset_diagnostics {jobset}-s",
        env,
        STUB_DIAG_PODS=f"{jobset}-s-workload-0-0\tFailed",
        STUB_EVENTS=seed_events,
    )
    assert seed_proc.returncode == 0, seed_proc.stdout + seed_proc.stderr
    assert "seed-jobset-event" in seed_proc.stdout
    assert "seed-pod-event" in seed_proc.stdout
    assert "seed-workload-event" in seed_proc.stdout
    assert "measured-jobset-event" not in seed_proc.stdout
    assert "measured-workload-event" not in seed_proc.stdout

    # HTTP 403 on `kubectl get events` must be visible on stderr while still
    # dumping pod logs cleanly.
    Path(env["STUB_LOG"]).unlink()
    err_proc, _ = _run_lib(
        f"dump_jobset_diagnostics {jobset}",
        env,
        STUB_DIAG_PODS=f"{jobset}-workload-0-0\tFailed",
        STUB_EVENTS_FAIL="1",
    )
    assert err_proc.returncode == 0, err_proc.stdout + err_proc.stderr
    assert "Error from server (Forbidden): events is forbidden" in err_proc.stderr
    assert f"log-line-from-{jobset}-workload-0-0" in err_proc.stdout


def test_dump_jobset_diagnostics_caps_pod_logs_and_prioritizes_non_succeeded(env):
    jobset = "bench-jobset-20"
    pod_lines = [f"{jobset}-workload-0-{i:02d}\tSucceeded" for i in range(18)]
    pod_lines.append(f"{jobset}-workload-0-18\tPending")
    pod_lines.append(f"{jobset}-workload-0-19\tFailed")

    proc, calls = _run_lib(
        f"dump_jobset_diagnostics {jobset}",
        env,
        STUB_DIAG_PODS="\n".join(pod_lines),
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    log_pods = [c.split()[2] for c in calls if c.startswith("kubectl logs ")]
    assert len(log_pods) == 16
    assert log_pods[0] == f"{jobset}-workload-0-19"
    assert log_pods[1] == f"{jobset}-workload-0-18"
    assert log_pods[2:] == [f"{jobset}-workload-0-{i:02d}" for i in range(14)]
    for skipped in range(14, 18):
        assert f"{jobset}-workload-0-{skipped:02d}" not in log_pods
    assert "Skipping logs for 4 remaining pod(s) (cap: 16)." in proc.stdout


def test_dump_jobset_diagnostics_stops_pod_logs_at_time_budget(env):
    jobset = "bench-jobset-budget"
    pod_lines = [f"{jobset}-workload-0-{i:02d}\tFailed" for i in range(5)]
    script = (
        "kubectl() {\n"
        '  if [[ "$1" == "logs" ]]; then\n'
        "    SECONDS=$((SECONDS + 200))\n"
        "  fi\n"
        '  command kubectl "$@"\n'
        "}\n"
        f"dump_jobset_diagnostics {jobset}"
    )

    proc, calls = _run_lib(
        script,
        env,
        STUB_DIAG_PODS="\n".join(pod_lines),
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    log_pods = [c.split()[2] for c in calls if c.startswith("kubectl logs ")]
    assert log_pods == [
        f"{jobset}-workload-0-00",
        f"{jobset}-workload-0-01",
    ]
    assert (
        "Reached pod log diagnostics time budget (300s); skipping remaining pods."
        in proc.stdout
    )
    assert "Skipping logs for" not in proc.stdout
