"""Focused tests for macrobenchmark init validation, Helm quoting, and scrape hardening."""

import json
import shlex
import shutil
import stat
import subprocess
from pathlib import Path

import pytest
import yaml
from metrics.tests.test_rcu_scripts import (  # noqa: F401 (pytest fixtures)
    REPO,
    STEPS,
    _add_build_vars,
    _calls,
    _failures,
    _run_step,
    _stub,
    env,
    init_env,
)
from metrics.tests.test_shared_cluster import _build_var

MACRO_DIR = REPO / "cloudbuild/macrobenchmarks"
LIB_SH = MACRO_DIR / "scripts/lib.sh"
LAUNCHER_COMMON = REPO / "gcsfs/tests/perf/_common/helm/launcher_common.sh"
PIPELINE = yaml.safe_load((MACRO_DIR / "macrobenchmarks-cloudbuild.yaml").read_text())

BUCKET_DESC_GCLOUD_STUB = _stub(r"""echo "gcloud $*" >> "$STUB_LOG"
if [[ -n "${STUB_FAIL:-}" && "$*" =~ $STUB_FAIL ]]; then exit 1; fi
case "$*" in
  "storage buckets describe"*"default_storage_class"*)
    b="${4#gs://}"
    found=""
    if [[ -n "${STUB_BUCKET_DESC_MAP:-}" ]]; then
      while IFS='=' read -r map_b map_v; do
        if [[ "$map_b" == "$b" ]]; then
          found="$map_v"
          break
        fi
      done <<< "$STUB_BUCKET_DESC_MAP"
    fi
    printf '%s\n' "${found:-US-CENTRAL1|STANDARD|}" ;;
esac
exit 0""")

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")


def _write_exe(path: Path, body: str) -> Path:
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)
    return path


def _run_bash(script: str, *, extra_env: dict[str, str] | None = None):
    run_env = {"PATH": "/usr/bin:/bin", **(extra_env or {})}
    return subprocess.run(
        ["bash", "--noprofile", "--norc", "-c", script],
        cwd=REPO,
        env=run_env,
        capture_output=True,
        text=True,
        timeout=60,
    )


def _setup_scrape_env(env_dict: dict[str, str], python_body: str) -> None:
    bin_dir = Path(env_dict["PATH"].split(":", 1)[0])
    ws = Path(env_dict["WORKSPACE_DIR"])
    _write_exe(bin_dir / "python3", _stub(python_body))
    (ws / "start_time.txt").write_text("2026-11-24T00:00:00Z")
    (ws / "end_time.txt").write_text("2026-11-24T01:00:00Z")
    _add_build_vars(
        env_dict, BRANCH_NAME="main", RUN_DATASET_PATH="gs://dataset-bucket/"
    )


def test_pipeline_yaml_and_readme_wiring():
    assert PIPELINE["substitutions"]["_TORCH_DISTRIBUTED_TIMEOUT_SECONDS"] == ""
    assert "_SKIP_CLEANUP=${_SKIP_CLEANUP}" in STEPS["init-variables"]["env"]
    tpu_entries = (
        "_TPU_ACCELERATOR=${_TPU_ACCELERATOR}",
        "_TPU_TOPOLOGY=${_TPU_TOPOLOGY}",
        "_TPU_PRIORITY=${_TPU_PRIORITY}",
        "_TPU_CHIPS_PER_NODE=${_TPU_CHIPS_PER_NODE}",
    )
    for entry in tpu_entries:
        assert entry not in STEPS["seed-checkpoint"]["env"]
        assert entry in STEPS["init-variables"]["env"]
        assert entry in STEPS["run-workload"]["env"]
    readme = (MACRO_DIR / "README.md").read_text()
    assert '| `_TORCH_DISTRIBUTED_TIMEOUT_SECONDS` | `""` |' in readme


def test_launcher_common_mode_options_idempotency_and_surface():
    assert (stat.S_IMODE(LAUNCHER_COMMON.stat().st_mode) & 0o111) == 0
    res = _run_bash(
        f"before=\"$-:$(set -o | awk '/pipefail/{{print $2}}')\"\n"
        f"source {shlex.quote(str(LAUNCHER_COMMON))}\n"
        f"after=\"$-:$(set -o | awk '/pipefail/{{print $2}}')\"\n"
        "funcs=$(declare -F | awk '{print $3}' | sort | paste -sd, -)\n"
        "retry() { echo sentinel; }\n"
        f"source {shlex.quote(str(LAUNCHER_COMMON))}\n"
        'printf "%s|%s|%s|%s\\n" "$before" "$after" "$funcs" "$(retry)"\n'
    )
    assert res.returncode == 0, res.stderr
    before, after, funcs, sentinel = res.stdout.strip().split("|")
    assert before == after
    assert funcs == "redact_urls,retry"
    assert sentinel == "sentinel"


def test_retry_transient_success_and_backoff_on_exhaustion(tmp_path):
    counter = tmp_path / "count"
    counter.write_text("0")
    flaky = _write_exe(
        tmp_path / "flaky.sh",
        _stub(
            f"n=$(( $(cat {shlex.quote(str(counter))}) + 1 ))\n"
            f'echo "$n" > {shlex.quote(str(counter))}\n'
            "(( n >= 3 ))"
        ),
    )
    ok = _run_bash(
        f"set -euo pipefail\nsource {shlex.quote(str(LAUNCHER_COMMON))}\n"
        f"RETRY_SLEEP=0 retry {shlex.quote(str(flaky))}\n"
    )
    assert ok.returncode == 0, ok.stderr
    assert counter.read_text().strip() == "3"

    sleeps = tmp_path / "sleeps"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    _write_exe(bin_dir / "sleep", _stub(f'echo "$*" >> {shlex.quote(str(sleeps))}'))
    fail = _write_exe(tmp_path / "fail.sh", _stub("exit 42"))
    exhausted = _run_bash(
        f"set -euo pipefail\nsource {shlex.quote(str(LAUNCHER_COMMON))}\n"
        f"RETRY_SLEEP=2 retry {shlex.quote(str(fail))}\n",
        extra_env={"PATH": f"{bin_dir}:/usr/bin:/bin"},
    )
    assert exhausted.returncode == 42
    assert sleeps.read_text().splitlines() == ["2", "4"]

    no_args = _run_bash(
        f"set -euo pipefail\nsource {shlex.quote(str(LAUNCHER_COMMON))}\nretry\n"
    )
    assert no_args.returncode == 2


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (
            "https://u:p@ss@github.com/org/repo.git",
            "https://***@github.com/org/repo.git",
        ),
        (
            "https://u:pw@storage.googleapis.com/b/g.whl?X-Goog-Signature=SECRET&k=1#sha256=abc",
            "https://***@storage.googleapis.com/b/g.whl?...#sha256=abc",
        ),
        (
            "\"https://u:p@ss@a.example\" 'https://u2:pw2@b.example?sig=SECRET#sha256=xyz'",
            "\"https://***@a.example\" 'https://***@b.example?...#sha256=xyz'",
        ),
        (
            "git+https://u:p@ss@github.com/org/repo.git@main?tok=SECRET#egg=pkg",
            "git+https://***@github.com/org/repo.git@main?...#egg=pkg",
        ),
    ],
    ids=[
        "at-in-password",
        "preserves-fragment",
        "does-not-cross-quotes",
        "vcs-ref-and-fragment",
    ],
)
def test_redact_urls_arg_cases(raw, expected):
    res = _run_bash(
        f'set -euo pipefail\nsource {shlex.quote(str(LAUNCHER_COMMON))}\nredact_urls "$RAW"\n',
        extra_env={"RAW": raw},
    )
    assert res.returncode == 0, res.stderr
    assert res.stdout == expected


def test_redact_urls_empty_arg_does_not_block():
    proc = subprocess.Popen(
        [
            "bash",
            "--noprofile",
            "--norc",
            "-euo",
            "pipefail",
            "-c",
            f"source {shlex.quote(str(LAUNCHER_COMMON))}\nredact_urls ''",
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env={"PATH": "/usr/bin:/bin"},
        text=True,
    )
    try:
        assert proc.wait(timeout=5) == 0
        assert proc.stdout is not None and proc.stdout.read() == ""
    finally:
        for stream in (proc.stdin, proc.stdout, proc.stderr):
            if stream is not None:
                stream.close()
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


def test_yaml_quote_round_trips():
    for sample in ("plain", 'a"b\\c', "line1\nline2\r\ttab", "null", "a,b{c}"):
        q = _run_bash(
            f'set -euo pipefail\nsource {shlex.quote(str(LIB_SH))}\n_yaml_quote "$VAL"\n',
            extra_env={"VAL": sample},
        )
        assert q.returncode == 0, q.stderr
        assert json.loads(q.stdout) == sample
        assert yaml.safe_load(q.stdout) == sample


@pytest.mark.parametrize(
    ("overrides", "expected_vars"),
    [
        *(({"_STEPS": s}, {}) for s in ("-1", "1", "100")),
        *(
            (
                {"_TORCH_DISTRIBUTED_TIMEOUT_SECONDS": t},
                {"TORCH_DISTRIBUTED_TIMEOUT_SECONDS": t},
            )
            for t in ("", "900", "7200")
        ),
        *(({"_SKIP_CLEANUP": v}, {}) for v in ("", "true", "false")),
        *(({"_MACHINE_TYPE": mt}, {}) for mt in ("a", "c4-standard-192", "a" * 63)),
    ],
)
def test_init_accepts_valid_substitutions(
    init_env, overrides, expected_vars  # noqa: F811
):
    proc, _ = _run_step("init-variables", init_env, **overrides)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    for name, value in expected_vars.items():
        assert _build_var(init_env, name) == value


@pytest.mark.parametrize(
    ("overrides", "expected_var"),
    [
        *(({"_STEPS": s}, "_STEPS") for s in ("", "0", "-2", "1+1", "abc")),
        *(
            (
                {"_TORCH_DISTRIBUTED_TIMEOUT_SECONDS": t},
                "_TORCH_DISTRIBUTED_TIMEOUT_SECONDS",
            )
            for t in ("0", "-5", "abc", "1.5")
        ),
        *(({"_SKIP_CLEANUP": v}, "_SKIP_CLEANUP") for v in ("True", "yes", "1")),
        (
            {"_SIMULATED_STEP_COMPUTE_SECONDS": "1.0\nbad"},
            "_SIMULATED_STEP_COMPUTE_SECONDS",
        ),
        ({"_ZONE": "us-central1-a\nbad"}, "_ZONE"),
        ({"_NODES": "1\n+a[$(echo PWN)]"}, "_NODES"),
        ({"_CHECKPOINT_INTERVAL": "25\n+a[$(echo PWN)]"}, "_CHECKPOINT_INTERVAL"),
        ({"_SHUFFLE_BUFFER_SIZE": "0\n+a[$(echo PWN)]"}, "_SHUFFLE_BUFFER_SIZE"),
        *(
            ({"_MACHINE_TYPE": mt}, "_MACHINE_TYPE")
            for mt in (
                "A3-highgpu-8g",
                "bad_type",
                "bad.type",
                "-leading",
                "trailing-",
                "a" * 64,
                "c4-standard-48,workload.image=evil:1",
                "c4-standard-48\n",
                "c4-standard-48\nbad",
                "c4 standard",
                "café",
            )
        ),
        *(
            ({"_DATASET_PATH": p}, "dataset path")
            for p in ("my-bucket", "gs://src-bucket\nevil", "gs://")
        ),
    ],
)
def test_init_rejects_invalid_substitutions_before_gcloud(
    init_env, overrides, expected_var  # noqa: F811
):
    proc, calls = _run_step("init-variables", init_env, **overrides)
    assert proc.returncode == 1
    assert expected_var in proc.stdout
    assert _calls(calls, "gcloud") == []
    assert _build_var(init_env, "RUN_ID") is None


@pytest.mark.parametrize("bad_path", ["my-ckpt", "gs://ckpt-bucket\nevil", "gs:///sub"])
def test_init_rejects_malformed_checkpoint_load_uri(init_env, bad_path):  # noqa: F811
    proc, calls = _run_step("init-variables", init_env, _CHECKPOINT_LOAD_PATH=bad_path)
    assert proc.returncode == 1
    assert "checkpoint-load path" in proc.stdout
    assert Path(init_env["BUILD_VARS_FILE"]).read_text() == ""
    assert all(
        "gs://src-bucket " in c
        for c in _calls(calls, "gcloud storage buckets describe")
    )


def test_init_preserves_dash_branch_overwrites_stale_vars_and_skips_adk_dataset_bucket(
    init_env,  # noqa: F811
):
    build_vars = Path(init_env["BUILD_VARS_FILE"])
    build_vars.write_text("export STALE_VAR=1\n")
    proc, _ = _run_step("init-variables", init_env, BRANCH_NAME="-n")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _build_var(init_env, "BRANCH_NAME") == "-n"
    assert _build_var(init_env, "DATASET_SRC_IS_RAPID") == "no"
    assert _build_var(init_env, "STALE_VAR") is None

    proc, _ = _run_step(
        "init-variables",
        init_env,
        _WORKLOAD="adk-agent",
        _SCENARIO="iterative-workspace",
        _SEED_CHECKPOINT="false",
        _NODES="1",
        _DATASET_PATH="gs://ignored-for-adk",
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert _build_var(init_env, "DATASET_BUCKET") is None
    assert _build_var(init_env, "DATASET_SRC_IS_RAPID") is None


@pytest.mark.parametrize(
    ("overrides", "desc_map", "want_rc", "want_msg", "want_rapid"),
    [
        (
            {
                "_BUCKET_TYPE": "regional",
                "_DATASET_PATH": "gs://my-rapid-dataset/parquet",
                "_CHECKPOINT_LOAD_PATH": "gs://my-rapid-ckpt/step1.ckpt",
            },
            "my-rapid-dataset=US-CENTRAL1|STANDARD|\nmy-rapid-ckpt=US-CENTRAL1|STANDARD|",
            0,
            "matches regional",
            "no",
        ),
        (
            {
                "_BUCKET_TYPE": "zonal",
                "_ZONE": "us-central1-a",
                "_CHECKPOINT_LOAD_PATH": "gs://ckpt-us-central1-a/step1.ckpt",
            },
            "src-bucket=US-CENTRAL1|RAPID|us-central1-a\n"
            "ckpt-us-central1-a=US-CENTRAL1|RAPID|us-central1-b",
            1,
            "not placed in zone us-central1-a",
            None,
        ),
        (
            {
                "_BUCKET_TYPE": "zonal",
                "_ZONE": "us-central1-a",
                "_CHECKPOINT_LOAD_PATH": "gs://ckpt-zonal/step1.ckpt",
            },
            "src-bucket=US-CENTRAL1|RAPID|us-central1-a\n"
            "ckpt-zonal=US-CENTRAL1|RAPID|us-central1-b,us-central1-a",
            0,
            "matches zonal",
            "yes",
        ),
        (
            {
                "_BUCKET_TYPE": "zonal",
                "_CHECKPOINT_LOAD_PATH": "gs://ckpt-std/step1.ckpt",
            },
            "ckpt-std=US-CENTRAL1|STANDARD|us-central1-a",
            1,
            "requires a RAPID checkpoint-load bucket",
            None,
        ),
        (
            {
                "_BUCKET_TYPE": "regional",
                "_CHECKPOINT_LOAD_PATH": "gs://ckpt-west/step1.ckpt",
            },
            "ckpt-west=US-WEST1|STANDARD|",
            1,
            "not region 'us-central1'",
            None,
        ),
    ],
    ids=[
        "ignores-rapid-in-name",
        "ignores-zone-in-name",
        "matches-zonal-list-and-rapid-dataset",
        "rejects-non-rapid-for-zonal",
        "rejects-wrong-region",
    ],
)
def test_init_validate_bucket_structured_fields(
    init_env, overrides, desc_map, want_rc, want_msg, want_rapid  # noqa: F811
):
    bin_dir = Path(init_env["PATH"].split(":", 1)[0])
    _write_exe(bin_dir / "gcloud", BUCKET_DESC_GCLOUD_STUB)
    proc, _ = _run_step(
        "init-variables", init_env, STUB_BUCKET_DESC_MAP=desc_map, **overrides
    )
    assert proc.returncode == want_rc, proc.stdout + proc.stderr
    assert want_msg in proc.stdout
    if want_rc == 0:
        assert _build_var(init_env, "DATASET_SRC_IS_RAPID") == want_rapid
    else:
        assert Path(init_env["BUILD_VARS_FILE"]).read_text() == ""


def test_run_workload_timeout_optional_and_set_literal_flags(env):  # noqa: F811
    _add_build_vars(env, RUN_DATASET_PATH="gs://dataset-bucket/")
    proc, calls = _run_step(
        "run-workload",
        env,
        _TORCH_DISTRIBUTED_TIMEOUT_SECONDS="",
        _SEED_CHECKPOINT="false",
        _CHECKPOINT_LOAD_PATH="gs://ckpt/a,b{c}.ckpt",
        _SCENARIO="gen,media{1}",
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    (install,) = _calls(calls, "helm install")
    assert "torchDistributedTimeoutSeconds" not in install
    assert "--set-literal gcsfs.ckptLoadPath=gs://ckpt/a,b{c}.ckpt" in install
    assert "--set-literal workload.scenario=gen,media{1}" in install

    Path(env["STUB_LOG"]).unlink()
    proc, calls = _run_step(
        "run-workload",
        env,
        _TORCH_DISTRIBUTED_TIMEOUT_SECONDS="1800",
        _SEED_CHECKPOINT="false",
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    (install,) = _calls(calls, "helm install")
    assert "--set workload.torchDistributedTimeoutSeconds=1800" in install


def test_scrape_metrics_utc_log_end_time_redaction_and_pip_retry(
    env, tmp_path  # noqa: F811
):
    real_date = shutil.which("date")
    assert real_date is not None
    bin_dir = Path(env["PATH"].split(":", 1)[0])
    _write_exe(
        bin_dir / "date",
        _stub(f'echo "date $*" >> "$STUB_LOG"\nexec {shlex.quote(real_date)} "$@"'),
    )
    pip_count = tmp_path / "pip_count"
    pip_count.write_text("0")
    _setup_scrape_env(
        env,
        f'echo "python3 $*" >> "$STUB_LOG"\n'
        f'if [[ "$*" == "-m pip install"* ]]; then\n'
        f"  n=$(( $(cat {shlex.quote(str(pip_count))}) + 1 ))\n"
        f'  echo "$n" > {shlex.quote(str(pip_count))}\n'
        f"  (( n >= 2 )) || exit 1\n"
        f"fi",
    )
    _add_build_vars(env, RETRY_SLEEP="0")
    raw_reqs = (
        "gcsfs @ https://u:p@ss@host/b/gcsfs.whl?X-Goog-Signature=SECRET#sha256=dead "
        "git+https://tok@github.com/org/pkg.git@v1"
    )
    expected_reqs = (
        "gcsfs @ https://***@host/b/gcsfs.whl?...#sha256=dead "
        "git+https://***@github.com/org/pkg.git@v1"
    )
    proc, calls = _run_step(
        "scrape-metrics",
        env,
        _REQUIREMENTS=raw_reqs,
        _STEPS="100",
        _CHECKPOINT_INTERVAL="25",
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert pip_count.read_text().strip() == "2"
    assert "date -u +%Y%m%d" in calls
    assert "date -u +%Y%m%d-%H%M%S" in calls
    (parser_call,) = [c for c in _calls(calls, "python3") if "-m metrics.parsers." in c]
    assert "--end-time 2026-11-24T01:01:00Z" in parser_call
    (mon_call,) = [c for c in _calls(calls, "python3") if "-m metrics.monitoring" in c]
    assert "--end-time 2026-11-24T01:00:00Z" in mon_call
    calc_calls = [c for c in _calls(calls, "python3") if "-m metrics.calculate" in c]
    assert calc_calls
    for call in calc_calls:
        assert f"--requirements {expected_reqs} --in-dir " in call


def test_scrape_metrics_records_failure_when_pip_install_exhausts_retries(
    env,  # noqa: F811
):
    _setup_scrape_env(
        env,
        'echo "python3 $*" >> "$STUB_LOG"\n'
        'if [[ "$*" == "-m pip install"* ]]; then exit 1; fi',
    )
    _add_build_vars(env, RETRY_SLEEP="0")
    proc, calls = _run_step(
        "scrape-metrics", env, _STEPS="100", _CHECKPOINT_INTERVAL="25"
    )
    assert proc.returncode == 1
    assert "after 3 attempts" in proc.stderr
    assert _failures(env) == ["scrape-metrics"]
    assert len([c for c in _calls(calls, "python3 -m pip install")]) == 3


@pytest.mark.parametrize(
    "fail_module",
    ["metrics.parsers.", "metrics.calculate"],
    ids=["parser", "calculate"],
)
def test_scrape_metrics_skips_sleep_on_final_attempt(env, fail_module):  # noqa: F811
    _setup_scrape_env(
        env,
        'echo "python3 $*" >> "$STUB_LOG"\n'
        f'if [[ "$*" == *"-m {fail_module}"* ]]; then exit 1; fi',
    )
    _add_build_vars(env, SCRAPE_MAX_ATTEMPTS="2", SCRAPE_RETRY_SLEEP_SECONDS="90")
    proc, calls = _run_step(
        "scrape-metrics", env, _STEPS="100", _CHECKPOINT_INTERVAL="25"
    )
    assert proc.returncode == 1
    assert _failures(env) == ["scrape-metrics"]
    assert _calls(calls, "sleep") == ["sleep 60", "sleep 90"]
