"""Tests for shared-cluster helpers in cloudbuild/macrobenchmarks/scripts/lib.sh.

Exercises connect_cluster, shared_workload_helm_args, seed_workload_helm_args,
and queue/eviction/deadline-aware wait_for_jobset by sourcing lib.sh under bash
with stubbed gcloud/kubectl/helm/date/sleep binaries (and rendering the real
Lightning Helm chart when the helm binary is installed).
"""

import os
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

from .test_rcu_scripts import GCLOUD_STUB, HELM_STUB

REPO = Path(__file__).resolve().parents[4]
LIB_SH = REPO / "cloudbuild/macrobenchmarks/scripts/lib.sh"
LIGHTNING_CHART = (
    REPO
    / "gcsfs/tests/perf/macrobenchmarks/workloads"
    / "hf-datasets-pytorch-lightning/helm_chart"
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
    rendered = subprocess.run(cmd, check=True, capture_output=True, text=True).stdout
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
    )
    return [arg.decode() for arg in proc.stdout.split(b"\0")[:-1]]


# --- connect_cluster ------------------------------------------------------


def test_connect_cluster_cpu_is_unchanged(env):
    proc, calls = _run_lib(
        'connect_cluster\necho "DRIVER=${HELM_DRIVER:-}"\necho "KC=${KUBECONFIG:-}"',
        env,
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    expected_kc = f"{env['WORKSPACE_DIR']}/kubeconfig"
    assert calls == [
        "gcloud container clusters get-credentials test-cluster "
        "--zone=us-central1-a --project=test-project",
        f"KUBECONFIG={expected_kc}",
    ]
    assert "DRIVER=\n" in proc.stdout
    assert f"KC={expected_kc}\n" in proc.stdout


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
    expected_kc = f"{env['WORKSPACE_DIR']}/kubeconfig"
    assert calls == [
        "gcloud container clusters get-credentials c1 "
        "--location=us-central1 --project=cp",
        f"KUBECONFIG={expected_kc}",
        "kubectl config set-context --current --namespace=ns1",
    ]
    assert "DRIVER=configmap\n" in proc.stdout
    assert f"KC={expected_kc}\n" in proc.stdout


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
    assert jobset["metadata"]["labels"]["gcsfs-macrobench/infra-prefix"] == "pfx"


def test_seed_args_cpu_mode_matches_shared_workload_helm_args(env):
    shared_args = _collect_helm_args("shared_workload_helm_args", env)
    seed_args = _collect_helm_args("seed_workload_helm_args", env)
    assert seed_args == shared_args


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
    # (14400s); reserve is 300s -> effective budget is 3300s (~110 polls).
    Path(env["BUILD_VARS_FILE"]).write_text("export BUILD_DEADLINE_EPOCH=13600\n")
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload 300",
        env,
        WORKLOAD_TIMEOUT_SECONDS="14400",
    )

    assert proc.returncode == 1
    assert _failures(env) == ["run-workload"]
    assert "helm uninstall j" in calls
    sleeps = [c for c in calls if c == "sleep 30"]
    # 3300s / 30s = 110 ticks; allow +-2 polls around the 1h-minus-reserve cap.
    assert 108 <= len(sleeps) <= 112, f"expected ~110 polls, got {len(sleeps)}"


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


def test_wait_for_jobset_fails_on_eviction(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export SHARED_CLUSTER=true\n" "export BUILD_DEADLINE_EPOCH=20000\n"
    )
    # Phase 1: admitted (suspend:false). Phase 2: re-suspended (suspend:true).
    Path(env["STUB_SEQ"]).write_text("suspend:false\nsuspend:true\n")
    proc, calls = _run_lib(
        "wait_for_jobset j run-workload",
        env,
        WORKLOAD_TIMEOUT_SECONDS="600",
    )

    assert proc.returncode == 1
    assert "JobSet j was evicted after admission" in proc.stdout
    assert _failures(env) == ["run-workload"]
    assert "helm uninstall j" in calls


def test_wait_for_jobset_fails_on_restarts_eviction(env):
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
    assert "JobSet j was evicted after admission" in proc.stdout
    assert _failures(env) == ["run-workload"]
    assert "helm uninstall j" in calls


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
