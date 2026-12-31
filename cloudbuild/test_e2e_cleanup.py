"""Unit tests for cloudbuild/e2e-tests-cloudbuild.yaml and cloudbuild/cleanup.sh."""

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

CLOUDBUILD_DIR = Path(__file__).resolve().parent
E2E_CONFIG = CLOUDBUILD_DIR / "e2e-tests-cloudbuild.yaml"
CLEANUP_SCRIPT = CLOUDBUILD_DIR / "cleanup.sh"


def _load_e2e_config():
    import yaml

    return yaml.safe_load(E2E_CONFIG.read_text())


# wait_for_free_slot in cleanup.sh relies on `wait -n -p`, added in Bash 5.1.
HAS_BASH_51 = (
    shutil.which("bash") is not None
    and subprocess.run(
        [
            "bash",
            "-c",
            "(( BASH_VERSINFO[0] > 5 || (BASH_VERSINFO[0] == 5 && BASH_VERSINFO[1] >= 1) ))",
        ],
        capture_output=True,
    ).returncode
    == 0
)

GCLOUD_STUB = r"""#!/usr/bin/env bash
echo "gcloud $*" >> "$STUB_LOG"
case "$*" in
  "compute instances describe "*)
    exit 1 ;;
  "storage buckets describe "*)
    exit 1 ;;
  "storage buckets list "*)
    exit 0 ;;
  "storage rm "*)
    bucket=""
    for arg in "$@"; do
      if [[ "$arg" == gs://* ]]; then
        bucket="$arg"
        break
      fi
    done
    if [[ "${STUB_RM_MODE:-}" == "mixed" ]]; then
      case "$bucket" in
        gs://gcsfs-test-versioned-deadbeef-gw0)
          printf 'ERROR: (gcloud.storage.rm) %s not found: 404.\n' "$bucket" >&2
          exit 1 ;;
        gs://gcsfs-test-hns-deadbeef-gw0)
          printf '%s\n%s\n' \
            'Removing objects:' \
            'ERROR: (gcloud.storage.rm) HTTPError 404: The specified bucket does not exist.' >&2
          exit 1 ;;
        gs://gcsfs-test-zonal-deadbeef-gw0)
          printf 'ERROR: (gcloud.storage.rm) HTTPError 403: AccessDenied.\n' >&2
          exit 1 ;;
        *)
          exit 0 ;;
      esac
    fi
    if [[ -n "${STUB_RM_STDERR:-}" ]]; then
      msg="${STUB_RM_STDERR//__BUCKET__/$bucket}"
      printf '%b\n' "$msg" >&2
      exit 1
    fi
    exit 0 ;;
esac
exit 0
"""


@pytest.fixture
def cleanup_env(tmp_path):
    """Build an isolated environment with a stubbed gcloud binary on PATH."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    gcloud_stub = bin_dir / "gcloud"
    gcloud_stub.write_text(GCLOUD_STUB)
    gcloud_stub.chmod(0o755)
    return {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "STUB_LOG": str(tmp_path / "gcloud.log"),
        "PROJECT_ID": "test-project",
        "ZONE": "us-central1-a",
        "RCU_CROSS_ZONE": "us-central1-b",
        "SHORT_BUILD_ID": "deadbeef",
        "WORKERS_STANDARD": "1",
        "WORKERS_HNS": "1",
        "WORKERS_ZONAL": "1",
        "WORKERS_ZONAL_CORE": "1",
        "WORKERS_RCU": "1",
        "WORKERS_HNS_RCU": "1",
        "MAX_PARALLEL_JOBS": "4",
    }


def _run_cleanup(cleanup_env, **overrides):
    env = {**cleanup_env, **overrides}
    proc = subprocess.run(
        ["bash", str(CLEANUP_SCRIPT)],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    log_path = Path(env["STUB_LOG"])
    calls = log_path.read_text().splitlines() if log_path.exists() else []
    return proc, calls


def test_e2e_cloudbuild_enables_dynamic_substitutions():
    config = _load_e2e_config()
    dynamic_pattern = re.compile(r"\$\{[^}]+\}|^\$[A-Z_][A-Z0-9_]*$")
    expanding_keys = [
        key
        for key, value in config.get("substitutions", {}).items()
        if isinstance(value, str) and dynamic_pattern.search(value)
    ]

    assert expanding_keys, "Expected at least one substitution using dynamic expansion"
    assert (
        config.get("options", {}).get("dynamic_substitutions") is True
    ), f"dynamic_substitutions must be true for: {expanding_keys}"


def test_e2e_cloudbuild_substitutions_avoid_double_dollar_escapes():
    config = _load_e2e_config()
    substitutions = config["substitutions"]

    # With dynamic_substitutions, Cloud Build collapses $$ to a single $ inside
    # substitution values before step substitution. Keep shell $$ escapes in
    # step scripts instead of substitutions.
    for key, value in substitutions.items():
        assert "$$" not in str(value), f"{key} contains $$ inside substitutions"


def test_e2e_cloudbuild_fields_only_reference_known_substitutions():
    config = _load_e2e_config()
    subst_re = re.compile(r"\$\$|\$(?:\{([A-Z_][A-Z0-9_]*)\}|([A-Z_][A-Z0-9_]*))")
    builtin_substitutions = {
        "PROJECT_ID",
        "PROJECT_NUMBER",
        "BUILD_ID",
        "LOCATION",
        "COMMIT_SHA",
        "SHORT_SHA",
        "REPO_NAME",
        "REPO_FULL_NAME",
        "BRANCH_NAME",
        "TAG_NAME",
        "REVISION_ID",
        "TRIGGER_NAME",
        "TRIGGER_BUILD_CONFIG_PATH",
        "SERVICE_ACCOUNT_EMAIL",
        "SERVICE_ACCOUNT",
    }
    # Supplied by triggers or --substitutions without a default in this YAML.
    external_substitutions = {
        "_GCSFS_KEY_NAME",
        "_GCSFS_KEY_RING_NAME",
        "_ZONAL_VM_SERVICE_ACCOUNT",
    }
    allowed = (
        set(config.get("substitutions") or {})
        | builtin_substitutions
        | external_substitutions
    )
    fields = []
    for step in config["steps"]:
        step_id = step.get("id", "<unnamed>")
        # Check all step fields Cloud Build substitutes (script does not undergo
        # template substitution and receives substitutions via env instead).
        for field in ("name", "entrypoint", "dir"):
            if step.get(field) is not None:
                fields.append((f"step {step_id!r} {field}", str(step[field])))
        for arg in step.get("args") or []:
            fields.append((f"step {step_id!r} arg", str(arg)))
        for env in step.get("env") or []:
            fields.append((f"step {step_id!r} env", str(env)))
    pool_name = ((config.get("options") or {}).get("pool") or {}).get("name")
    if pool_name is not None:
        fields.append(("options.pool.name", str(pool_name)))

    for label, text in fields:
        for match in subst_re.finditer(text):
            name = match.group(1) or match.group(2)
            if name:
                assert (
                    name in allowed
                ), f"{label} has unknown Cloud Build substitution {name!r}"

    # dynamic_substitutions expands braced ${...} refs anywhere and unbraced
    # $VAR at the start of a value, turning unknown names into empty strings.
    value_ref_re = re.compile(
        r"\$\$|\$\{#?([A-Za-z_][A-Za-z0-9_]*)|^\$([A-Z_][A-Z0-9_]*)"
    )
    for key, value in (config.get("substitutions") or {}).items():
        for match in value_ref_re.finditer(str(value)):
            name = match.group(1) or match.group(2)
            if name:
                assert (
                    name in allowed
                ), f"substitutions.{key} references unknown {name!r}"


@pytest.mark.skipif(not HAS_BASH_51, reason="cleanup.sh requires Bash 5.1+")
@pytest.mark.parametrize(
    "rm_stderr",
    [
        pytest.param(
            "ERROR: (gcloud.storage.rm) __BUCKET__ not found: 404.",
            id="custom-bucket-404",
        ),
        pytest.param(
            r"Removing objects:\nERROR: (gcloud.storage.rm) HTTPError 404: "
            r"The specified bucket does not exist. This command is authenticated "
            r"as runner@example.iam.gserviceaccount.com which is the active "
            r"account specified by the [core/account] property.",
            id="default-http-404-bucket-missing",
        ),
    ],
)
def test_cleanup_ignores_missing_bucket_404_errors(cleanup_env, rm_stderr):
    proc, calls = _run_cleanup(cleanup_env, STUB_RM_STDERR=rm_stderr)

    assert proc.returncode == 0
    assert any(c.startswith("gcloud storage rm ") for c in calls)
    assert "ERROR: failed to delete" not in proc.stderr
    assert "ALERT: GCSFS E2E Cleanup Failed" not in proc.stdout


@pytest.mark.skipif(not HAS_BASH_51, reason="cleanup.sh requires Bash 5.1+")
@pytest.mark.parametrize(
    "rm_stderr",
    [
        pytest.param(
            "ERROR: (gcloud.storage.rm) HTTPError 404: The specified object does not exist.",
            id="object-not-found-404",
        ),
        pytest.param(
            "ERROR: (gcloud.storage.rm) HTTPError 404: Project 'test-project' not found.",
            id="project-not-found-404",
        ),
        pytest.param(
            "ERROR: (gcloud.storage.rm) HTTPError 400: Invalid argument.",
            id="bad-request-400",
        ),
        pytest.param(
            "ERROR: (gcloud.storage.rm) HTTPError 403: AccessDenied.",
            id="permission-denied-403",
        ),
        pytest.param(
            "ERROR: (gcloud.storage.rm) HTTPError 409: The bucket you tried to delete is not empty.",
            id="bucket-not-empty-409",
        ),
        pytest.param(
            "ERROR: (gcloud.storage.rm) HTTPError 412: Precondition Failed.",
            id="precondition-failed-412",
        ),
    ],
)
def test_cleanup_alerts_on_non_bucket_404_and_real_errors(cleanup_env, rm_stderr):
    proc, _ = _run_cleanup(cleanup_env, STUB_RM_STDERR=rm_stderr)

    assert proc.returncode == 0
    assert "ERROR: failed to delete gs://" in proc.stderr
    assert "ALERT: GCSFS E2E Cleanup Failed" in proc.stdout


@pytest.mark.skipif(not HAS_BASH_51, reason="cleanup.sh requires Bash 5.1+")
def test_cleanup_reports_only_failing_bucket_in_mixed_batch(cleanup_env):
    proc, _ = _run_cleanup(cleanup_env, STUB_RM_MODE="mixed")

    assert proc.returncode == 0
    assert "ALERT: GCSFS E2E Cleanup Failed" in proc.stdout
    error_lines = [
        line
        for line in proc.stderr.splitlines()
        if line.startswith("ERROR: failed to delete ")
    ]
    assert len(error_lines) == 1
    assert "gs://gcsfs-test-zonal-deadbeef-gw0" in error_lines[0]
    assert "HTTPError 403: AccessDenied." in error_lines[0]


@pytest.mark.parametrize(
    "bad_value",
    [
        "0",
        "-1",
        "abc",
        "08",
        " ",
        " 1",
        "1 ",
        "\t1",
        "1\n",
        pytest.param("\u0662", id="non-ascii-digit"),
    ],
)
def test_cleanup_rejects_invalid_max_parallel_jobs(cleanup_env, bad_value):
    overrides = {"MAX_PARALLEL_JOBS": bad_value}
    if not bad_value.isascii():
        overrides["LC_ALL"] = "en_US.UTF-8"
    proc, calls = _run_cleanup(cleanup_env, **overrides)

    assert proc.returncode != 0
    assert "MAX_PARALLEL_JOBS must be a positive integer" in proc.stderr
    assert calls == []


@pytest.mark.skipif(not HAS_BASH_51, reason="cleanup.sh requires Bash 5.1+")
@pytest.mark.parametrize(
    "good_value",
    [pytest.param("", id="empty-uses-default"), pytest.param("1", id="one")],
)
def test_cleanup_accepts_empty_and_positive_max_parallel_jobs(cleanup_env, good_value):
    proc, calls = _run_cleanup(cleanup_env, MAX_PARALLEL_JOBS=good_value)

    assert proc.returncode == 0, proc.stderr
    assert "MAX_PARALLEL_JOBS must be a positive integer" not in proc.stderr
    assert any(c.startswith("gcloud storage rm ") for c in calls)


@pytest.mark.skipif(not HAS_BASH_51, reason="cleanup.sh requires Bash 5.1+")
@pytest.mark.parametrize(
    ("max_jobs", "pids"),
    [("0", "()"), ("1", "(999999999)")],
    ids=["zero-limit", "unknown-pid"],
)
def test_cleanup_wait_for_free_slot_breaks_when_wait_returns_no_pid(max_jobs, pids):
    fn_def = subprocess.run(
        ["sed", "-n", "/^wait_for_free_slot()/,/^}/p", str(CLEANUP_SCRIPT)],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    ).stdout
    assert "wait_for_free_slot" in fn_def
    script = (
        f"set -e\n{fn_def}\n"
        f"MAX_PARALLEL_JOBS={max_jobs}\n"
        f"BACKGROUND_PIDS={pids}\n"
        "BACKGROUND_FAILED=0\n"
        "wait_for_free_slot\n"
        'printf "failed=%s count=%s\\n" "$BACKGROUND_FAILED" "${#BACKGROUND_PIDS[@]}"\n'
    )
    proc = subprocess.run(
        ["bash", "-c", script],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert proc.returncode == 0, proc.stderr
    assert "failed=1 count=0" in proc.stdout
