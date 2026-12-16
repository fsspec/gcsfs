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
    echo "$ans"
    [[ "$ans" == "yes" ]] || exit 1 ;;
  "get pods "*"nodeName"*)
    if [[ -n "${STUB_POD_NODES:-}" ]]; then
      printf '%s' "$STUB_POD_NODES"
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


def _failures(env):
    failed = Path(env["FAILED_FILE"])
    return failed.read_text().split() if failed.exists() else []


def _render_lightning_jobset(helm_args):
    helm = shutil.which("helm")
    if not helm:
        pytest.skip("helm binary not available")
    cmd = [
        helm,
        "template",
        "rel-test",
        str(LIGHTNING_CHART),
        "-f",
        str(LIGHTNING_CHART / "values_base.yaml"),
        *helm_args,
    ]
    rendered = subprocess.run(
        cmd, check=True, capture_output=True, text=True, timeout=60
    ).stdout
    return next(d for d in yaml.safe_load_all(rendered) if d and d["kind"] == "JobSet")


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


def test_connect_cluster_cpu_is_unchanged(env):
    proc, calls = _run_lib(
        'connect_cluster\necho "DRIVER=${HELM_DRIVER:-}"\necho "KC1=${KUBECONFIG:-}"\n'
        'connect_cluster\necho "KC2=${KUBECONFIG:-}"',
        env,
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    kc1 = re.search(r"^KC1=(.+)$", proc.stdout, re.M).group(1)
    kc2 = re.search(r"^KC2=(.+)$", proc.stdout, re.M).group(1)
    assert kc1 != kc2
    for kc in (kc1, kc2):
        kc_path = Path(kc)
        assert kc_path.name == "config"
        assert kc_path.parent.parent == Path(env["TMPDIR"])
        assert kc_path.parent.name.startswith("kubeconfig.")
        assert kc_path.parent.is_dir()
        assert (kc_path.parent.stat().st_mode & 0o777) == 0o700
        assert not kc_path.exists()
    assert calls == [
        "gcloud container clusters get-credentials test-cluster "
        "--zone=us-central1-a --project=test-project",
        f"KUBECONFIG={kc1}",
        "gcloud container clusters get-credentials test-cluster "
        "--zone=us-central1-a --project=test-project",
        f"KUBECONFIG={kc2}",
    ]
    assert "DRIVER=\n" in proc.stdout


def test_connect_cluster_shared_uses_cluster_project_namespace_and_configmap_driver(
    env,
):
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
    kc = re.search(r"^KC=(.+)$", proc.stdout, re.M).group(1)
    kc_path = Path(kc)
    assert kc_path.name == "config"
    assert kc_path.parent.parent == Path(env["TMPDIR"])
    assert kc_path.parent.name.startswith("kubeconfig.")
    assert kc_path.parent.is_dir()
    assert (kc_path.parent.stat().st_mode & 0o777) == 0o700
    assert not kc_path.exists()
    assert calls == [
        "gcloud container clusters get-credentials c1 "
        "--location=us-central1 --project=cp",
        f"KUBECONFIG={kc}",
        "kubectl config set-context --current --namespace=ns1",
    ]
    assert "DRIVER=configmap\n" in proc.stdout


def test_connect_cluster_returns_nonzero_and_skips_helm_driver_on_set_context_failure(
    env,
):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n"
        "export CLUSTER_PROJECT=cp\n"
        "export CLUSTER_LOCATION=us-central1\n"
        "export CLUSTER_NAME=c1\n"
        "export K8S_NAMESPACE=ns1\n"
    )
    proc, _ = _run_lib(
        'set +e\nconnect_cluster\nrc=$?\necho "RC=$rc"\necho "DRIVER=${HELM_DRIVER:-}"\nexit 0',
        env,
        STUB_SET_CONTEXT_FAIL="1",
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "RC=1\n" in proc.stdout
    assert "DRIVER=\n" in proc.stdout


# --- shared_workload_helm_args & seed_workload_helm_args ------------------


def test_shared_args_replace_nodepool_selector(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export DECLARED_DURATION_MINUTES=60\n"
    )
    helm_args = _collect_helm_args(
        "shared_workload_helm_args",
        env,
        _ACCELERATOR="gpu",
        _MACHINE_TYPE="a3-ultragpu-8g",
        _ZONE="us-central1-a",
        _NODES="2",
        _RANKS_PER_NODE="8",
        _KUEUE_QUEUE="q",
        _GPU_RDMA_CLAIM_TEMPLATE="rdma-tmpl",
        _INFRA_PREFIX="pfx",
    )

    jobset = _render_lightning_jobset(helm_args)
    pod_tmpl = jobset["spec"]["replicatedJobs"][0]["template"]["spec"]["template"]
    pod_spec = pod_tmpl["spec"]
    node_selector = pod_spec["nodeSelector"]

    assert "cloud.google.com/gke-nodepool" not in node_selector
    assert node_selector["node.kubernetes.io/instance-type"] == "a3-ultragpu-8g"
    assert node_selector["topology.kubernetes.io/zone"] == "us-central1-a"
    assert jobset["metadata"]["labels"]["gcsfs-macrobench/infra-prefix"] == "pfx"
    assert jobset["metadata"]["labels"]["kueue.x-k8s.io/queue-name"] == "q"
    assert pod_tmpl["metadata"]["labels"]["declared-duration-minutes"] == "60"
    assert pod_spec["resourceClaims"] == [
        {"name": "rdma", "resourceClaimTemplateName": "rdma-tmpl"}
    ]
    assert all(v["name"] != "host-cache" for v in pod_spec["volumes"])
    (container,) = pod_spec["containers"]
    env_map = {e["name"]: e.get("value") for e in container["env"]}
    assert env_map["MODEL_STAGING_ROOT"] == "/dev/shm"
    assert "HOST_CACHE_PATH" not in env_map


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
    pod_spec = job_spec["template"]["spec"]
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


def test_seed_args_cpu_mode_matches_shared_workload_helm_args(env):
    shared_args = _collect_helm_args("shared_workload_helm_args", env)
    seed_args = _collect_helm_args("seed_workload_helm_args", env)
    assert seed_args == shared_args
    assert not any("exclusiveNode" in arg for arg in shared_args)

    jobset = _render_lightning_jobset(shared_args)
    pod_tmpl = jobset["spec"]["replicatedJobs"][0]["template"]["spec"]["template"]
    assert "gcsfs-macrobench/exclusive-node" not in (
        pod_tmpl["metadata"].get("labels") or {}
    )
    terms = pod_tmpl["spec"]["affinity"]["podAntiAffinity"][
        "requiredDuringSchedulingIgnoredDuringExecution"
    ]
    assert len(terms) == 1


def test_shared_and_seed_args_enable_exclusive_node_on_lightning_chart(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export DECLARED_DURATION_MINUTES=60\n"
    )
    common = {
        "_ACCELERATOR": "gpu",
        "_MACHINE_TYPE": "a3-ultragpu-8g",
        "_ZONE": "us-central1-a",
        "_NODES": "2",
        "_RANKS_PER_NODE": "8",
        "_SEED_NODES": "4",
        "_SEED_RANKS_PER_NODE": "4",
        "_SEED_MACHINE_TYPE": "n2d-standard-64",
        "_KUEUE_QUEUE": "q",
        "_GPU_RDMA_CLAIM_TEMPLATE": "rdma-tmpl",
        "_INFRA_PREFIX": "pfx",
    }
    expected_term = {
        "topologyKey": "kubernetes.io/hostname",
        "namespaceSelector": {},
        "labelSelector": {
            "matchLabels": {"gcsfs-macrobench/exclusive-node": "true"},
        },
    }
    for fn_name in ("shared_workload_helm_args", "seed_workload_helm_args"):
        helm_args = _collect_helm_args(fn_name, env, **common)
        assert "workload.exclusiveNode=true" in helm_args
        jobset = _render_lightning_jobset(helm_args)
        pod_tmpl = jobset["spec"]["replicatedJobs"][0]["template"]["spec"]["template"]
        assert (
            pod_tmpl["metadata"]["labels"]["gcsfs-macrobench/exclusive-node"] == "true"
        )
        terms = pod_tmpl["spec"]["affinity"]["podAntiAffinity"][
            "requiredDuringSchedulingIgnoredDuringExecution"
        ]
        assert expected_term in terms
        assert len(terms) == 2


# --- wait_for_jobset ------------------------------------------------------


def test_wait_for_jobset_cpu_mode_unchanged(env):
    Path(env["STUB_SEQ"]).write_text("completed:True\n")
    proc, calls = _run_lib("wait_for_jobset j run-workload", env)

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "JobSet j completed." in proc.stdout
    assert _failures(env) == []
    assert calls == [
        'kubectl get jobset j -o jsonpath={.status.conditions[?(@.type=="Completed")].status}',
        'kubectl get jobset j -o jsonpath={.status.conditions[?(@.type=="Failed")].status}',
    ]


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
    assert "kubectl describe jobset j" in calls
    assert "kubectl get pods -l jobset.sigs.k8s.io/jobset-name=j -o wide" in calls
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
    assert "helm uninstall j" in calls
    assert "kubectl describe jobset j" in calls


def test_wait_for_jobset_long_queue_then_success(env):
    # Suspended for 100 polls (3000s > run_timeout of 600s), then admitted,
    # then Completed.
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=20000\n"
    )
    Path(env["STUB_SEQ"]).write_text(
        "suspend:true\n" * 100 + "suspend:false\ncompleted:True\n"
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
    assert len([c for c in calls if c == "sleep 30"]) == 100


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
    assert "helm uninstall j" in calls


def test_wait_for_jobset_fails_on_restarts(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=20000\n"
    )
    # Phase 1: admitted (suspend:false). Phase 2: suspend:false, restarts:1.
    Path(env["STUB_SEQ"]).write_text("suspend:false\nsuspend:false\nrestarts:1\n")
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload",
        env,
        WORKLOAD_TIMEOUT_SECONDS="600",
    )

    assert proc.returncode == 1
    assert "restarts=1" in proc.stdout
    assert _failures(env) == ["run-workload"]
    assert "helm uninstall j" in calls


def test_wait_for_jobset_queue_deadline_during_requeue_fails(env):
    # t0=10000, deadline=10900, run_timeout=600, reserve=0 -> queue_deadline=10300.
    # Admitted immediately, then evicted, then stays suspended past queue_deadline.
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=10900\n"
    )
    Path(env["STUB_SEQ"]).write_text("suspend:false\nsuspend:true\n")
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload",
        env,
        WORKLOAD_TIMEOUT_SECONDS="600",
        STUB_SUSPEND_DEFAULT="true",
    )

    assert proc.returncode == 1
    assert "evicted (1/5)" in proc.stdout
    assert "Timed out waiting in the queue for JobSet j" in proc.stdout
    assert "JobSet j evictions: 1" in proc.stdout
    assert _failures(env) == ["run-workload"]
    assert "helm uninstall j" in calls


def test_wait_for_jobset_transient_kubectl_errors_during_run_phase(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=20000\n"
    )
    # Admitted, then 2 polls where all kubectl calls fail transiently, then completes.
    Path(env["STUB_SEQ"]).write_text(
        "suspend:false\n"
        "completed:__FAIL__\nfailed:__FAIL__\nsuspend:__FAIL__\nrestarts:__FAIL__\n"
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
    assert "was evicted" not in proc.stdout
    assert _failures(env) == []
    assert "helm uninstall j" not in calls


def test_wait_for_jobset_completed_wins_over_concurrent_suspend(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=20000\n"
    )
    # Admitted, then JobSet completes even though suspend is concurrently true.
    Path(env["STUB_SEQ"]).write_text("suspend:false\ncompleted:True\nsuspend:true\n")
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload",
        env,
        WORKLOAD_TIMEOUT_SECONDS="600",
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "JobSet j completed." in proc.stdout
    assert "JobSet j evictions: 0" in proc.stdout
    assert "was evicted" not in proc.stdout
    assert _failures(env) == []
    assert "helm uninstall j" not in calls


def test_wait_for_jobset_seed_evicted_without_start_time_file(env, tmp_path):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=20000\n"
    )
    Path(env["STUB_SEQ"]).write_text(
        "suspend:false\ncompleted:\nsuspend:true\nsuspend:false\ncompleted:True\n"
    )
    proc, calls = _run_lib(
        "wait_for_jobset seed-j seed-checkpoint 300",
        env,
        WORKLOAD_TIMEOUT_SECONDS="600",
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "JobSet seed-j completed." in proc.stdout
    assert "JobSet seed-j evictions: 1" in proc.stdout
    assert not (tmp_path / "start_time.txt").exists()
    assert "helm uninstall seed-j" not in calls


def test_run_workload_moves_start_time_and_captures_final_nodes_after_eviction(
    env, tmp_path
):
    # Shared-cluster run-workload: admitted at epoch 1700000000, evicted,
    # queued for 2 polls (1700000030, 1700000060), re-admitted before the
    # 1700000090 poll, then completes. start_time.txt is anchored to the last
    # suspended poll (1700000060 -> 2023-11-14T22:14:20Z) so logs emitted in
    # the up-to-30s gap after admission are never clipped while evicted attempt
    # 1 remains excluded, and MEASURED_NODE_NAMES is captured after completion.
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
        STUB_POD_NODES="node-final-1 node-final-2 node-final-1",
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _failures(env) == []
    assert "JobSet buildid-test evictions: 1" in proc.stdout
    expected_start = datetime.fromtimestamp(1700000060, tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    assert (tmp_path / "start_time.txt").read_text().strip() == expected_start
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


def test_wait_for_jobset_transient_kubectl_error_during_queue_wait(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=20000\n"
    )
    # Queued, then a transient kubectl failure, still queued, then admitted and
    # completed (first Phase 2 poll is not yet Completed, so a false admission
    # on the kubectl error would hit the eviction check on suspend:true).
    Path(env["STUB_SEQ"]).write_text(
        "suspend:true\nsuspend:__FAIL__\nsuspend:true\nsuspend:false\n"
        "completed:\ncompleted:True\n"
    )
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload",
        env,
        WORKLOAD_TIMEOUT_SECONDS="600",
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "evicted after admission" not in proc.stdout
    assert "JobSet j completed." in proc.stdout
    assert _failures(env) == []
    assert "helm uninstall j" not in calls
    # 3 sleeps in Phase 1 (true, __FAIL__, true) + 1 sleep in Phase 2 (not yet Completed).
    assert len([c for c in calls if c == "sleep 30"]) == 4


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


def test_pipeline_timeout_is_24h_and_cluster_steps_noop_in_shared_mode(env):
    pipeline = _load_pipeline()
    assert pipeline["timeout"] == "86400s"

    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n"
        "export CLUSTER_PROJECT=cluster-proj\n"
        "export CLUSTER_LOCATION=us-east1\n"
        "export CLUSTER_NAME=c1\n"
        "export REGION=us-east1\n"
    )
    for step_id in ("create-cluster", "cleanup-cluster"):
        proc, calls = _run_step(step_id, env, _SKIP_CLEANUP="false")
        assert proc.returncode == 0, proc.stdout + proc.stderr
        assert _calls(calls, "gcloud container") == []
        assert _calls(calls, "gcloud compute") == []


def test_cleanup_cluster_noops_when_cluster_env_set_without_shared_var(env):
    # Defense in depth (R1): even if build_vars.env lacks SHARED_CLUSTER,
    # _CLUSTER in step env prevents any delete against CLUSTER_NAME.
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export CLUSTER_NAME=c1\n"
        "export CLUSTER_LOCATION=us-east1\n"
        "export REGION=us-east1\n"
    )
    for step_id in ("create-cluster", "cleanup-cluster"):
        proc, calls = _run_step(
            step_id,
            env,
            _CLUSTER="cluster-proj/us-east1/c1",
            _SKIP_CLEANUP="false",
        )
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


def test_init_shared_accepts_lightning_gpu_and_writes_vars(shared_init_env):
    proc, _ = _run_step("init-variables", shared_init_env)

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _build_var(shared_init_env, "SHARED_CLUSTER") == "true"
    assert _build_var(shared_init_env, "CLUSTER_PROJECT") == "cluster-proj"
    assert _build_var(shared_init_env, "CLUSTER_LOCATION") == "us-east1"
    assert _build_var(shared_init_env, "CLUSTER_NAME") == "c1"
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


@pytest.mark.parametrize(
    ("case_id", "overrides"),
    [
        ("bad_cluster_format", {"_CLUSTER": "not-a-cluster"}),
        ("bad_cluster_short_project", {"_CLUSTER": "cp/us-east1/c1"}),
        ("bad_cluster_location", {"_CLUSTER": "cluster-proj/badloc/c1"}),
        ("bad_cluster_name", {"_CLUSTER": "cluster-proj/us-east1/BadName"}),
        ("tpu_with_lightning", {"_ACCELERATOR": "tpu"}),
        ("ray_workload", {"_WORKLOAD": "ray-data-ray-train-pytorch"}),
        ("rcu_bucket_type", {"_BUCKET_TYPE": "standard_rcu_z"}),
        (
            "adk_workload",
            {"_WORKLOAD": "adk-agent", "_SEED_CHECKPOINT": "false", "_NODES": "1"},
        ),
        ("timeout_over_3h", {"_WORKLOAD_TIMEOUT_SECONDS": "10801"}),
        ("nonzero_simulated_compute", {"_SIMULATED_STEP_COMPUTE_SECONDS": "1.0"}),
        ("bad_namespace", {"_NAMESPACE": "Bad_NS"}),
        ("bad_kueue_queue", {"_KUEUE_QUEUE": "Bad_Queue"}),
        ("bad_rdma_template", {"_GPU_RDMA_CLAIM_TEMPLATE": "Bad_RDMA"}),
        ("bad_gpus_per_node_zero", {"_GPUS_PER_NODE": "0"}),
        ("bad_gpus_per_node_text", {"_GPUS_PER_NODE": "eight"}),
        ("bad_infra_prefix_upper", {"_INFRA_PREFIX": "BadPfx"}),
        ("bad_infra_prefix_dot", {"_INFRA_PREFIX": "bad.pfx"}),
        ("bad_infra_prefix_too_long_shared", {"_INFRA_PREFIX": "a" * 26}),
        ("missing_machine_type", {"_MACHINE_TYPE": ""}),
        ("missing_seed_machine_type", {"_SEED_MACHINE_TYPE": ""}),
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
    assert _calls(calls, "helm uninstall") == ["helm uninstall buildid-old1"]
    deleted = [c.split()[4] for c in _calls(calls, "gcloud storage buckets delete")]
    assert deleted == ["gs://pfx-macrobench-shared-checkpoint-old1"]


def test_scrape_uses_cluster_project_and_gpu_workload_name(env, tmp_path):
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
        "export MEASURED_NODE_NAMES=n1,n2\n"
        "export CHECKPOINT_BUCKET=ckpt-bucket\n"
        "export DATASET_BUCKET=dataset-bucket\n"
        "export RESULTS_BUCKET=results-bucket\n"
        "export REGION=us-east1\n"
    )

    proc, calls = _run_step(
        "scrape-metrics",
        env,
        _WORKLOAD="hf-datasets-pytorch-lightning",
        _ACCELERATOR="gpu",
        _STEPS="100",
        _CHECKPOINT_INTERVAL="25",
        _SEED_CHECKPOINT="true",
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    python_calls = _calls(calls, "python3")
    (parser_call,) = [c for c in python_calls if "-m metrics.parsers.hf" in c]
    assert "--project cp" in parser_call
    assert "--cluster-name c" in parser_call
    assert "--namespace ns" in parser_call

    calculate_calls = [c for c in python_calls if "-m metrics.calculate" in c]
    assert calculate_calls
    assert all("--workload-name hf-pytorch-lightning-gpu" in c for c in calculate_calls)

    (monitoring_call,) = [c for c in python_calls if "-m metrics.monitoring" in c]
    assert "--project test-project" in monitoring_call
    assert "--metrics-project cp" in monitoring_call
    assert "--cluster c" in monitoring_call
    assert "--node-names n1,n2" in monitoring_call


def test_run_workload_records_measured_node_names(env):
    Path(env["STUB_SEQ"]).write_text("completed:True\n")
    proc, calls = _run_step(
        "run-workload",
        env,
        _SEED_CHECKPOINT="false",
        STUB_POD_NODES="node-a node-b node-a",
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _failures(env) == []
    assert _build_var(env, "MEASURED_NODE_NAMES") == "node-a,node-b"
    assert any(
        "kubectl get pods -l jobset.sigs.k8s.io/jobset-name=buildid-test" in c
        for c in calls
    )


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


def test_cleanup_leaked_resources_skips_kubectl_and_helm_when_connect_cluster_fails(
    env,
):
    Path(env["PATH"].split(":", 1)[0]).joinpath("date").unlink()
    now = datetime.now(timezone.utc)
    old = (now - timedelta(hours=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n"
        "export CLUSTER_PROJECT=cluster-proj\n"
        "export CLUSTER_LOCATION=us-east1\n"
        "export CLUSTER_NAME=c1\n"
        "export K8S_NAMESPACE=ns1\n"
    )
    proc, calls = _run_step(
        "cleanup-leaked-resources",
        env,
        _CLUSTER="cluster-proj/us-east1/c1",
        STUB_JOBSETS=f"buildid-old1 {old}",
        STUB_SET_CONTEXT_FAIL="1",
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _calls(calls, "kubectl config set-context")
    assert _calls(calls, "kubectl get") == []
    assert _calls(calls, "helm uninstall") == []


def test_cleanup_helm_skips_uninstall_when_connect_cluster_fails(env):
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
        "cleanup-helm",
        env,
        _SKIP_CLEANUP="false",
        STUB_SET_CONTEXT_FAIL="1",
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _calls(calls, "kubectl config set-context")
    assert _calls(calls, "kubectl get") == []
    assert _calls(calls, "helm uninstall") == []


def test_cleanup_leaked_resources_step_has_no_unused_namespace_env():
    pipeline = _load_pipeline()
    step = next(s for s in pipeline["steps"] if s["id"] == "cleanup-leaked-resources")
    env_keys = {entry.split("=", 1)[0] for entry in step.get("env", [])}
    assert "_NAMESPACE" not in env_keys


def test_wait_for_jobset_fails_fast_on_deleted_jobset_phase1(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=90000\n"
    )
    Path(env["STUB_SEQ"]).write_text(
        "suspend:__NOTFOUND__\nsuspend:__NOTFOUND__\nsuspend:__NOTFOUND__\n"
    )
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload",
        env,
        WORKLOAD_TIMEOUT_SECONDS="600",
    )
    assert proc.returncode == 1
    assert "was deleted (NotFound)" in proc.stdout
    assert _failures(env) == ["run-workload"]
    assert len([c for c in calls if c == "sleep 30"]) == 2
    assert "helm uninstall j" in calls


def test_wait_for_jobset_fails_fast_on_deleted_jobset_phase2(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=90000\n"
    )
    Path(env["STUB_SEQ"]).write_text(
        "suspend:false\n"
        "completed:__NOTFOUND__\ncompleted:__NOTFOUND__\ncompleted:__NOTFOUND__\n"
    )
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload",
        env,
        WORKLOAD_TIMEOUT_SECONDS="600",
    )
    assert proc.returncode == 1
    assert "was deleted (NotFound)" in proc.stdout
    assert _failures(env) == ["run-workload"]
    assert len([c for c in calls if c == "sleep 30"]) == 2
    assert "helm uninstall j" in calls


def test_wait_for_jobset_fails_fast_when_failed_while_suspended(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=90000\n"
    )
    Path(env["STUB_SEQ"]).write_text("suspend:true\nfailed:True\n")
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload",
        env,
        WORKLOAD_TIMEOUT_SECONDS="600",
    )
    assert proc.returncode == 1
    assert "failed while suspended" in proc.stdout
    assert _failures(env) == ["run-workload"]
    assert "helm uninstall j" in calls


def test_init_shared_accepts_two_digit_region_and_gpus_per_node(shared_init_env):
    proc, _ = _run_step(
        "init-variables",
        shared_init_env,
        _ZONE="europe-west10-a",
        _CLUSTER="cluster-proj/europe-west10/c1",
        _GPUS_PER_NODE="4",
        _RANKS_PER_NODE="4",
        _SEED_NODES="2",
        _SEED_RANKS_PER_NODE="4",
        _TENSOR_PARALLEL_SIZE="4",
        _DATA_PARALLEL_SIZE="2",
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _build_var(shared_init_env, "CLUSTER_LOCATION") == "europe-west10"
    assert _build_var(shared_init_env, "REGION") == "europe-west10"


def test_shared_args_uses_set_string_for_hf_token_and_passes_gpus_per_node(env):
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
        _HF_TOKEN="123456",
        _INFRA_PREFIX="pfx",
    )
    assert "--set-string" in helm_args
    idx = helm_args.index("workload.hfToken=123456")
    assert helm_args[idx - 1] == "--set-string"
    assert "gpu.gpusPerNode=4" in helm_args
    # Renders cleanly on a 4-GPU multi-node cluster with Kueue queue set.
    jobset = _render_lightning_jobset(helm_args)
    (container,) = jobset["spec"]["replicatedJobs"][0]["template"]["spec"]["template"][
        "spec"
    ]["containers"]
    assert container["resources"]["requests"] == {"nvidia.com/gpu": 4}


def test_scrape_warns_and_passes_empty_node_names_in_shared_mode(env, tmp_path):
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
        "export MEASURED_NODE_NAMES=\n"
        "export CHECKPOINT_BUCKET=ckpt-bucket\n"
        "export DATASET_BUCKET=dataset-bucket\n"
        "export RESULTS_BUCKET=results-bucket\n"
        "export REGION=us-east1\n"
    )
    proc, calls = _run_step(
        "scrape-metrics",
        env,
        _WORKLOAD="hf-datasets-pytorch-lightning",
        _ACCELERATOR="gpu",
        _STEPS="100",
        _CHECKPOINT_INTERVAL="25",
        _SEED_CHECKPOINT="true",
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "MEASURED_NODE_NAMES is empty" in proc.stdout
    (monitoring_call,) = [
        c for c in _calls(calls, "python3") if "-m metrics.monitoring" in c
    ]
    assert "--node-names " in monitoring_call
