"""Guardrails for the per-PR CI suite (cloudbuild/subsystembenchmarks/scripts/run-ci.sh).

The CI suite exists to catch framework-lifecycle bugs (#1009, #1025, #1031, #1104), so its
shrunken configs must keep the lifecycle features those bugs needed.
"""

import glob
import importlib
import itertools
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import textwrap
import time
import tomllib

import pytest
import yaml

from gcsfs.tests.perf.subsystembenchmarks import run

# group -> (configurator class, uses PyTorch DataLoader workers)
_CI_DATALOADING_GROUPS = {
    "huggingface_datasets": ("HuggingFaceReadConfigurator", True),
    "ray_data": ("RayDataReadConfigurator", False),
    "webdataset": ("WebDatasetReadConfigurator", True),
}


@pytest.mark.parametrize("group", sorted(_CI_DATALOADING_GROUPS))
def test_ci_config_yields_one_lifecycle_case(group, monkeypatch):
    monkeypatch.setenv("GCSFS_SUBSYSTEM_CONFIG", "configs.ci.yaml")
    monkeypatch.setenv("GCSFS_SUBSYSTEM_SWEEP_AXES", "baseline")  # run-ci.sh passes it
    monkeypatch.delenv("GCSFS_BENCHMARK_FILTER", raising=False)
    configs = importlib.import_module(
        f"gcsfs.tests.perf.subsystembenchmarks.dataloading.{group}.configs"
    )
    class_name, uses_dataloader_workers = _CI_DATALOADING_GROUPS[group]

    cases = getattr(configs, class_name)(configs.__file__).generate_cases()

    assert len(cases) == 1
    (case,) = cases
    assert case.rounds >= 2  # crosses an epoch boundary (#1104)
    assert case.world_size >= 2  # multi-rank
    if uses_dataloader_workers:
        # num_workers > 0 makes the drivers set persistent_workers=True (#1009/#1025/#1031)
        assert case.num_workers >= 1


_REPO_ROOT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", "..")
)
_RUN_CI = os.path.join(
    _REPO_ROOT, "cloudbuild", "subsystembenchmarks", "scripts", "run-ci.sh"
)


def _ci_cases():
    """Parse the `CASES=( "name|group|bucket_type|filter" ... )` table in run-ci.sh."""
    with open(_RUN_CI) as f:
        text = f.read()
    block = text.split("CASES=(", 1)[1].split("\n)", 1)[0]
    return [
        tuple(line.strip().strip('"').split("|"))
        for line in block.splitlines()
        if line.strip().startswith('"')
    ]


def test_run_ci_case_table_matches_the_design():
    cases = _ci_cases()
    names = [case[0] for case in cases]
    assert len(cases) == 11
    assert len(set(names)) == len(names)
    groups = set(run.discover_groups())
    for name, group, bucket_type, filter_expr in cases:
        assert group in groups, name
        assert bucket_type in ("regional", "zonal", "hns"), name
        if group.startswith("checkpointing/"):
            # Without a filter a checkpoint group runs both its read and write tests.
            # Case ids start with load-/save- (checkpointing/configurator.py).
            assert filter_expr in ("save", "load"), name
        else:
            assert filter_expr == "", name


# Case names encode what each row runs: ckpt-<read|write>-<pl|ray>-<bucket> and
# dl-<hf|ray|wds>-<bucket>. Tying every column to the name catches a row that silently
# runs the wrong test (e.g. a "read" case filtered to save) or the wrong bucket.
_NAME_TO_CKPT_GROUP = {
    "pl": "checkpointing/pytorch_lightning",
    "ray": "checkpointing/ray_pytorch",
}
_NAME_TO_CKPT_FILTER = {"read": "load", "write": "save"}
_NAME_TO_DL_GROUP = {
    "hf": "dataloading/huggingface_datasets",
    "ray": "dataloading/ray_data",
    "wds": "dataloading/webdataset",
}


def test_run_ci_case_names_match_their_group_bucket_and_filter():
    for name, group, bucket_type, filter_expr in _ci_cases():
        kind, *middle, bucket_token = name.split("-")
        assert bucket_token == bucket_type, name
        if kind == "ckpt":
            op, framework = middle
            expected = (_NAME_TO_CKPT_GROUP[framework], _NAME_TO_CKPT_FILTER[op])
        else:
            assert kind == "dl", name
            (framework,) = middle
            expected = (_NAME_TO_DL_GROUP[framework], "")
        assert (group, filter_expr) == expected, name


def test_run_ci_covers_every_checkpoint_combination():
    # Save and load, for both frameworks, on Rapid (zonal) and Standard (regional).
    got = sorted(
        tuple(name.split("-")[1:])
        for name, *_ in _ci_cases()
        if name.startswith("ckpt-")
    )
    want = sorted(
        itertools.product(("read", "write"), ("pl", "ray"), ("zonal", "regional"))
    )
    assert got == want


def test_run_ci_groups_have_ci_configs():
    ssb_root = os.path.dirname(run.__file__)
    for name, group, _, _ in _ci_cases():
        assert os.path.exists(os.path.join(ssb_root, group, "configs.ci.yaml")), name


def test_run_ci_uses_ci_config_for_every_group():
    with open(_RUN_CI) as f:
        text = f.read()
    assert 'GCSFS_SUBSYSTEM_CONFIG="configs.ci.yaml"' in text
    assert 'config="configs.yaml"' not in text


# group -> configurator class
_CI_CHECKPOINT_GROUPS = {
    "pytorch_lightning": "PyTorchLightningCheckpointConfigurator",
    "ray_pytorch": "RayCheckpointConfigurator",
}


@pytest.mark.parametrize("group", sorted(_CI_CHECKPOINT_GROUPS))
def test_ci_checkpoint_config_yields_multi_rank_save_and_load(group, monkeypatch):
    monkeypatch.setenv("GCSFS_SUBSYSTEM_CONFIG", "configs.ci.yaml")
    monkeypatch.setenv("GCSFS_SUBSYSTEM_SWEEP_AXES", "baseline")  # run-ci.sh passes it
    for key in (
        "GCSFS_BENCHMARK_FILTER",
        "GCSFS_SUBSYSTEM_MODEL_ID",
    ):
        monkeypatch.delenv(key, raising=False)
    configs = importlib.import_module(
        f"gcsfs.tests.perf.subsystembenchmarks.checkpointing.{group}.configs"
    )

    cases = getattr(configs, _CI_CHECKPOINT_GROUPS[group])(
        configs.__file__
    ).generate_cases()

    assert sorted(c.scenario for c in cases) == ["checkpoint_read", "checkpoint_write"]
    for case in cases:
        # ddp spawns real ranks without the Llama-only FSDP/TP wrapping (gpt2 has no
        # .model.layers), so the multi-process save/load path runs on the small model.
        assert case.strategy == "ddp"
        assert case.world_size >= 2
        assert case.rounds >= 2  # a second save/load on the same filesystem


def _run_ci_text():
    with open(_RUN_CI) as f:
        return f.read()


def test_run_ci_installs_the_code_under_test_after_framework_requirements():
    # datasets caps fsspec below what gcsfs needs; installing the code under test last
    # makes gcsfs's own floors win (otherwise fsspec is downgraded and gcsfs breaks).
    text = _run_ci_text()
    requirements = text.index('-r "$SSB/$group/requirements.txt"')
    upstream = text.index('install --quiet "$UPSTREAM/fsspec"')
    gcsfs = text.index('"$venv/bin/pip" install --quiet -e .')
    assert requirements < upstream < gcsfs


def test_run_ci_tests_against_upstream_fsspec_and_storage_main():
    text = _run_ci_text()
    assert "https://github.com/fsspec/filesystem_spec.git" in text
    assert "https://github.com/googleapis/google-cloud-python.git" in text
    assert "packages/google-cloud-storage" in text
    # Exported, the pretend version would also stamp the fsspec checkout as 0.0.0.
    assert "export SETUPTOOLS_SCM_PRETEND_VERSION" not in text
    assert 'env "${GCSFS_BUILD_ENV[@]}"' in text


def test_run_ci_skips_the_monitoring_waits():
    # The default scrape waits (420s + 60s retry) would nearly fill
    # CASE_TIMEOUT_SECONDS, so CI cases must keep both waits at 0.
    text = _run_ci_text()
    assert '"--amplification-wait=0"' in text
    assert '"--amplification-retry-wait=0"' in text


def test_run_ci_gives_each_case_its_own_port_block():
    from gcsfs.tests.perf.subsystembenchmarks.checkpointing import _dist

    text = _run_ci_text()
    assert f"PORT_BLOCK_SIZE={_dist.PORT_BLOCK_SIZE}" in text
    assert (
        'GCSFS_SUBSYSTEM_PORT_BASE="$((PORT_BLOCK_START + i * PORT_BLOCK_SIZE))"'
        in text
    )
    start = int(text.split("PORT_BLOCK_START=", 1)[1].split("\n", 1)[0])
    last = start + len(_ci_cases()) * _dist.PORT_BLOCK_SIZE
    # Above Ray's default worker ports, below the Linux ephemeral range.
    assert 19999 < start and last <= 32768


def test_run_ci_is_valid_bash():
    subprocess.run(["bash", "-n", _RUN_CI], check=True, timeout=30)


def test_setup_sh_is_valid_bash():
    setup_path = os.path.join(
        _REPO_ROOT, "cloudbuild", "subsystembenchmarks", "scripts", "setup.sh"
    )
    subprocess.run(["bash", "-n", setup_path], check=True, timeout=30)


_CLOUDBUILD = os.path.join(
    _REPO_ROOT,
    "cloudbuild",
    "subsystembenchmarks",
    "subsystembenchmarks-cloudbuild.yaml",
)


def _cloudbuild_yaml():
    with open(_CLOUDBUILD) as f:
        return f.read()


def test_cloudbuild_mode_defaults_to_nightly_and_rejects_unknown_modes():
    cb = _cloudbuild_yaml()
    assert '_MODE: "nightly"' in cb
    assert "nightly|ci) ;;" in cb
    assert "printf 'export MODE=%q\\n' \"$${_MODE}\"" in cb


def test_cloudbuild_ci_mode_runs_run_ci_and_nightly_keeps_setup():
    cb = _cloudbuild_yaml()
    branch = cb.split('if [ "$$MODE" = "ci" ]; then', 1)[1].split("\n        fi\n", 1)[
        0
    ]
    ci_branch, nightly_branch = branch.split("\n        else\n", 1)
    assert "scripts/run-ci.sh" in ci_branch
    assert "scripts/setup.sh" not in ci_branch
    assert "scripts/setup.sh" in nightly_branch
    assert "scripts/run-benchmarks.sh" in nightly_branch


def test_cloudbuild_passes_the_ci_model_id_to_run_ci():
    # Each CI project points the suite at a model copy its VM service account can read.
    cb = _cloudbuild_yaml()
    assert '_CI_MODEL_ID: ""' in cb
    assert '"_CI_MODEL_ID=${_CI_MODEL_ID}"' in cb
    assert "printf 'export CI_MODEL_ID=%q\\n' \"$${_CI_MODEL_ID}\"" in cb
    text = _run_ci_text()
    assert 'CI_MODEL_ID="${CI_MODEL_ID:-gs://huggingface-model-weights/gpt2}"' in text


def test_run_ci_stages_the_model_under_its_own_basename(monkeypatch):
    # CPU checkpoint cases load a gs:// model id from /tmp/<basename>.
    from gcsfs.tests.perf.subsystembenchmarks._common import accelerator
    from gcsfs.tests.perf.subsystembenchmarks.checkpointing import model_staging

    text = _run_ci_text()
    assert 'MODEL_DIR=$(basename "${CI_MODEL_ID%/}")' in text
    assert 'mv "$HOME/$MODEL_DIR" "/tmp/$MODEL_DIR"' in text
    assert '"$HOME/gpt2"' not in text
    monkeypatch.setenv(accelerator.DEVICE_ENV, "cpu")
    assert model_staging.model_dir("gs://bucket/models/gpt2/") == "/tmp/gpt2"


def test_upload_results_works_without_nightly_venv():
    path = os.path.join(
        _REPO_ROOT, "cloudbuild", "subsystembenchmarks", "scripts", "upload-results.sh"
    )
    with open(path) as f:
        text = f.read()
    assert "if [[ -f env/bin/activate ]]; then" in text


# --- run_case_with_timeout (run-ci.sh) ----------------------------------------------

# run.py -> pytest (subprocess) -> spawn Manager + 2 ranks, all stuck, like a hung case.
# Each process appends its pid to argv[1] so the test can check none survives.
_HUNG_CASE = textwrap.dedent("""
    import multiprocessing as mp
    import os
    import subprocess
    import sys
    import threading
    import time


    def record(pid_file, pid):
        with open(pid_file, "a") as f:
            f.write(f"{pid}\\n")


    def rank(pid_file):
        record(pid_file, os.getpid())
        threading.Thread(target=time.sleep, args=(600,), daemon=True).start()
        time.sleep(600)


    if __name__ == "__main__":
        pid_file = sys.argv[1]
        record(pid_file, os.getpid())
        if sys.argv[2:] == ["pytest"]:
            ctx = mp.get_context("spawn")
            manager = ctx.Manager()
            record(pid_file, manager._process.pid)
            ranks = [ctx.Process(target=rank, args=(pid_file,)) for _ in range(2)]
            for r in ranks:
                r.start()
            for r in ranks:
                r.join()
        else:
            cmd = [sys.executable, __file__, pid_file, "pytest"]
            sys.exit(subprocess.run(cmd).returncode)
    """)


def _run_case_with_timeout(tmp_path, timeout_s, *cmd):
    """Runs run-ci.sh's run_case_with_timeout under the script's own shell options."""
    text = _run_ci_text()
    body = text.split("\nrun_case_with_timeout() {\n", 1)[1].split("\n}\n", 1)[0]
    script = (
        "set -euo pipefail\n"
        f"run_case_with_timeout() {{\n{body}\n}}\n"
        'rc=0; run_case_with_timeout "$@" || rc=$?; echo "rc=$rc"\n'
    )
    marker = tmp_path / "timed_out"
    log = tmp_path / "run.log"
    env = dict(os.environ, PYTHONFAULTHANDLER="1")
    # Redirect to a regular file (like run-ci.sh's `>"$out/run.log" 2>&1`) so any leaked
    # orphan process cannot hold a capture pipe open until the subprocess timeout.
    with open(log, "w") as out_f:
        subprocess.run(
            ["bash", "-c", script, "bash", str(timeout_s), str(marker), *cmd],
            env=env,
            stdout=out_f,
            stderr=subprocess.STDOUT,
            timeout=120,
        )
    out = log.read_text()
    rc = int(re.findall(r"^rc=(\d+)$", out, re.M)[-1])
    return rc, out, marker


def test_run_case_with_timeout_returns_the_command_status(tmp_path):
    rc, _, marker = _run_case_with_timeout(tmp_path, 60, "bash", "-c", "exit 3")
    assert rc == 3
    assert not marker.exists()
    rc, _, _ = _run_case_with_timeout(tmp_path, 60, "true")
    assert rc == 0


def test_run_case_with_timeout_dumps_each_process_alone_then_kills_all(tmp_path):
    case = tmp_path / "hung_case.py"
    case.write_text(_HUNG_CASE)
    pid_file = tmp_path / "pids"

    rc, out, marker = _run_case_with_timeout(
        tmp_path, 3, sys.executable, str(case), str(pid_file)
    )

    assert rc == 124
    assert marker.exists()
    sections = re.findall(r"^===== pid \d+: ", out, re.M)
    dumps = re.findall(r"^Fatal Python error: Aborted$", out, re.M)
    # run.py, pytest, the Manager, 2 ranks (+ the resource tracker), one dump each.
    assert len(sections) >= 5
    assert len(dumps) == len(sections)
    # `timeout --signal=ABRT` aborts them all at once and the dumps interleave mid-line.
    mashed = re.compile(r"Fatal Python error.*Fatal Python error|Thread 0x.*Thread 0x")
    assert not [line for line in out.splitlines() if mashed.search(line)]
    pids = [int(p) for p in pid_file.read_text().split()]
    assert len(pids) == 5
    assert _wait_until_gone(pids) == []


# Mirrors launcher._owned_process_group spawning torchrun (start_new_session=True) with
# rank workers in the detached session, plus a nested detached child, a same-session
# sibling, and a reparented member of root's process group.
_HUNG_NEW_SESSION_CASE = textwrap.dedent("""
    import os
    import subprocess
    import sys
    import time


    def record(pid_file, role):
        with open(pid_file, "a") as f:
            f.write(f"{role} {os.getpid()} {os.getpgrp()}\\n")
            f.flush()


    if __name__ == "__main__":
        pid_file = sys.argv[1]
        role = sys.argv[2] if len(sys.argv) > 2 else "root"
        if role == "reparent_parent":
            subprocess.Popen([sys.executable, __file__, pid_file, "reparented"])
            sys.exit(0)
        record(pid_file, role)
        if role == "root":
            subprocess.run(
                [sys.executable, __file__, pid_file, "reparent_parent"], check=True
            )
            detached = subprocess.Popen(
                [sys.executable, __file__, pid_file, "detached"],
                start_new_session=True,
            )
            sibling = subprocess.Popen(
                [sys.executable, __file__, pid_file, "sibling"],
            )
            detached.wait()
            sibling.wait()
        elif role == "detached":
            grandchild = subprocess.Popen(
                [sys.executable, __file__, pid_file, "grandchild"],
            )
            nested = subprocess.Popen(
                [sys.executable, __file__, pid_file, "nested_detached"],
                start_new_session=True,
            )
            grandchild.wait()
            nested.wait()
        else:
            time.sleep(600)
    """)


def test_run_case_with_timeout_dumps_and_kills_new_session_children(tmp_path):
    case = tmp_path / "hung_new_session.py"
    case.write_text(_HUNG_NEW_SESSION_CASE)
    pid_file = tmp_path / "pids"

    try:
        rc, out, marker = _run_case_with_timeout(
            tmp_path, 3, sys.executable, str(case), str(pid_file)
        )
        pids_by_role = {}
        pgids_by_role = {}
        for line in pid_file.read_text().splitlines():
            role, pid_s, pgid_s = line.split()
            pids_by_role[role] = int(pid_s)
            pgids_by_role[role] = int(pgid_s)

        assert set(pids_by_role) == {
            "root",
            "sibling",
            "reparented",
            "detached",
            "grandchild",
            "nested_detached",
        }
        assert pgids_by_role["sibling"] == pgids_by_role["root"]
        assert pgids_by_role["reparented"] == pgids_by_role["root"]
        assert pgids_by_role["detached"] != pgids_by_role["root"]
        assert pgids_by_role["grandchild"] == pgids_by_role["detached"]
        assert pgids_by_role["nested_detached"] not in {
            pgids_by_role["root"],
            pgids_by_role["detached"],
        }

        assert rc == 124
        assert marker.exists()

        dumped_pids = [int(p) for p in re.findall(r"^===== pid (\d+): ", out, re.M)]
        dumps = re.findall(r"^Fatal Python error: Aborted$", out, re.M)
        all_pids = list(pids_by_role.values())
        assert set(all_pids) <= set(dumped_pids), (
            f"Missing stack dumps for detached-session processes: "
            f"expected {pids_by_role}, dumped {dumped_pids}"
        )
        assert len(dumps) == len(dumped_pids)
        assert dumped_pids.index(pids_by_role["grandchild"]) < dumped_pids.index(
            pids_by_role["detached"]
        )
        assert dumped_pids.index(pids_by_role["nested_detached"]) < dumped_pids.index(
            pids_by_role["detached"]
        )
        assert dumped_pids.index(pids_by_role["detached"]) < dumped_pids.index(
            pids_by_role["root"]
        )
        mashed = re.compile(
            r"Fatal Python error.*Fatal Python error|Thread 0x.*Thread 0x"
        )
        assert not [line for line in out.splitlines() if mashed.search(line)]
        assert _wait_until_gone(all_pids) == []
    finally:
        # Clean up any leaked detached-session processes if an assertion failed.
        if pid_file.exists():
            recorded = [
                (int(parts[1]), int(parts[2]))
                for line in pid_file.read_text().splitlines()
                if len(parts := line.split()) >= 3
            ]
            alive = set(_wait_until_gone([p for p, _ in recorded], timeout_s=0))
            if alive:
                my_pgid = os.getpgrp()
                for pid, pgid in recorded:
                    if pid not in alive:
                        continue
                    if pgid > 1 and pgid != my_pgid:
                        try:
                            os.killpg(pgid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                _wait_until_gone(list(alive), timeout_s=5)


# Like a Ray worker whose parent died: it moved into its own process group and was
# reparented out of the case's tree, but it is still in the case's session.
_HUNG_ORPHAN_CASE = textwrap.dedent("""
    import os
    import subprocess
    import sys
    import time


    if __name__ == "__main__":
        pid_file = sys.argv[1]
        role = sys.argv[2] if len(sys.argv) > 2 else "root"
        if role == "orphan_parent":
            subprocess.Popen([sys.executable, __file__, pid_file, "orphan"], process_group=0)
            sys.exit(0)
        with open(pid_file, "a") as f:
            f.write(f"{role} {os.getpid()} {os.getpgrp()} {os.getsid(0)}\\n")
        if role == "root":
            subprocess.run([sys.executable, __file__, pid_file, "orphan_parent"], check=True)
        time.sleep(600)
    """)


def test_run_case_with_timeout_dumps_and_kills_orphans_in_the_case_session(tmp_path):
    case = tmp_path / "hung_orphan.py"
    case.write_text(_HUNG_ORPHAN_CASE)
    pid_file = tmp_path / "pids"
    recorded = {}
    try:
        rc, out, marker = _run_case_with_timeout(
            tmp_path, 3, sys.executable, str(case), str(pid_file)
        )
        for line in pid_file.read_text().splitlines():
            role, pid_s, pgid_s, sid_s = line.split()
            recorded[role] = (int(pid_s), int(pgid_s), int(sid_s))
        assert set(recorded) == {"root", "orphan"}
        root_pid, root_pgid, root_sid = recorded["root"]
        orphan_pid, orphan_pgid, orphan_sid = recorded["orphan"]
        assert orphan_pgid not in (root_pgid, 1) and orphan_sid == root_sid

        assert rc == 124
        assert marker.exists()
        dumped = [int(p) for p in re.findall(r"^===== pid (\d+): ", out, re.M)]
        assert {root_pid, orphan_pid} <= set(dumped), out
        dumps = re.findall(r"^Fatal Python error: Aborted$", out, re.M)
        assert len(dumps) == len(dumped)
        assert _wait_until_gone([root_pid, orphan_pid]) == []
    finally:
        for pid, _, _ in recorded.values():
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


def _wait_until_gone(pids, timeout_s=10):
    """Returns the pids still running (zombies count as gone) after up to timeout_s."""

    def running(pid):
        try:
            with open(f"/proc/{pid}/stat") as f:
                return f.read().rsplit(")", 1)[1].split()[0] != "Z"
        except FileNotFoundError:
            return False

    deadline = time.monotonic() + timeout_s
    while (alive := [p for p in pids if running(p)]) and time.monotonic() < deadline:
        time.sleep(0.1)
    return alive


# --- Cloud Build configuration -------------------------------------------------------


def _cloudbuild_step_script(step_id):
    with open(_CLOUDBUILD) as f:
        steps = yaml.safe_load(f)["steps"]
    (step,) = [s for s in steps if s["id"] == step_id]
    return step["args"][-1]


def _init_variables(tmp_path, **subs):
    """Runs the init-variables step and returns the build_vars.env it writes."""
    env_file = tmp_path / "build_vars.env"
    script = (
        _cloudbuild_step_script("init-variables")
        .replace("$$", "$")
        .replace("/workspace/build_vars.env", str(env_file))
    )
    env = {
        "PATH": os.environ["PATH"],
        "BUILD_ID": "62b31d50-92de-4aa3-9095-82ada77a76b6",
        "BRANCH_NAME": "feat/x",
        "_INFRA_PREFIX": "gcsfs-ci-ssb",
        "_ZONE": "us-central1-b",
        "_MACHINE_TYPE": "c4-highmem-96",
        "_BUCKET_TYPE": "regional",
        "_MODE": "nightly",
        **subs,
    }
    proc = subprocess.run(
        ["bash", "-c", script], env=env, capture_output=True, text=True
    )
    if proc.returncode:
        return None, proc.stdout + proc.stderr
    exports = dict(re.findall(r"^export (\w+)=(.*)$", env_file.read_text(), re.M))
    return exports, ""


@pytest.mark.parametrize("bucket_type", ["regional", "zonal", "", "bogus"])
def test_cloudbuild_ci_mode_ignores_bucket_type(tmp_path, bucket_type):
    # run-ci.sh picks each case's bucket type, so ci bucket names must not claim one.
    exports, err = _init_variables(tmp_path, _MODE="ci", _BUCKET_TYPE=bucket_type)
    assert exports is not None, err
    assert exports["BUCKET_PREFIX"] == "gcsfs-ci-ssb-ci-62b31d50"


def test_cloudbuild_nightly_mode_names_and_checks_the_bucket_type(tmp_path):
    exports, _ = _init_variables(tmp_path, _BUCKET_TYPE="zonal")
    assert exports["BUCKET_PREFIX"] == "gcsfs-ci-ssb-zonal-62b31d50"
    exports, err = _init_variables(tmp_path, _BUCKET_TYPE="")
    assert exports is None
    assert "unknown _BUCKET_TYPE" in err


def test_cloudbuild_declares_parallel_upload_substitution():
    cb = yaml.safe_load(_cloudbuild_yaml())
    assert cb["substitutions"]["_PARALLEL_UPLOAD"] == ""
    (step,) = [s for s in cb["steps"] if s["id"] == "init-variables"]
    assert "_PARALLEL_UPLOAD=${_PARALLEL_UPLOAD}" in step["env"]


@pytest.mark.parametrize(
    "value, exported", [("", "''"), ("true", "true"), ("false", "false")]
)
def test_cloudbuild_nightly_exports_parallel_upload(tmp_path, value, exported):
    exports, err = _init_variables(
        tmp_path, _GROUP="checkpointing/pytorch_lightning", _PARALLEL_UPLOAD=value
    )
    assert exports is not None, err
    assert exports["PARALLEL_UPLOAD"] == exported


@pytest.mark.parametrize(
    "subs",
    [
        {"_GROUP": "dataloading/huggingface_datasets"},
        {"_GROUP": "checkpointing/pytorch_lightning", "_BUCKET_TYPE": "hns_rcu_warm"},
        {
            "_GROUP": "checkpointing/pytorch_lightning",
            "_BUCKET_TYPE": "standard_rcu_cold",
        },
    ],
)
def test_cloudbuild_nightly_rejects_parallel_upload_runs_without_saves(tmp_path, subs):
    """Fails before the VM is created, like run.py would on the VM."""
    exports, err = _init_variables(tmp_path, _PARALLEL_UPLOAD="true", **subs)
    assert exports is None
    assert "_PARALLEL_UPLOAD=true" in err


def test_cloudbuild_nightly_rejects_unknown_parallel_upload(tmp_path):
    exports, err = _init_variables(tmp_path, _PARALLEL_UPLOAD="bogus")
    assert exports is None
    assert "_PARALLEL_UPLOAD" in err


def test_cloudbuild_ci_mode_ignores_parallel_upload(tmp_path):
    exports, err = _init_variables(tmp_path, _MODE="ci", _PARALLEL_UPLOAD="bogus")
    assert exports is not None, err
    assert exports["PARALLEL_UPLOAD"] == "''"


@pytest.mark.parametrize("value", ["", "true"])
def test_run_benchmarks_passes_parallel_upload_only_when_set(tmp_path, value):
    home = tmp_path / "home"
    activate = home / "gcsfs" / "env" / "bin" / "activate"
    activate.parent.mkdir(parents=True)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    argv_log = tmp_path / "python_argv"
    (bin_dir / "python").write_text(f'#!/bin/sh\nprintf "%s\\n" "$@" > {argv_log}\n')
    (bin_dir / "python").chmod(0o755)
    activate.write_text(f'export PATH="{bin_dir}:$PATH"\n')
    build_vars = {
        "GROUP": "checkpointing/pytorch_lightning",
        "SWEEP_AXES": "",
        "FILTER": "",
        "BUCKET_PREFIX": "p",
        "BUCKET_TYPE": "regional",
        "PROJECT_ID": "proj",
        "REGION": "us-central1",
        "ZONE": "us-central1-a",
        "MODEL_ID": "",
        "PARALLEL_UPLOAD": value,
    }
    (home / "ssb_cloudbuild.env").write_text(
        "".join(f"export {k}={shlex.quote(v)}\n" for k, v in build_vars.items())
    )
    script = os.path.join(
        _REPO_ROOT, "cloudbuild", "subsystembenchmarks", "scripts", "run-benchmarks.sh"
    )

    subprocess.run(
        ["bash", script],
        env={"HOME": str(home), "PATH": os.environ["PATH"]},
        check=True,
        capture_output=True,
    )

    flags = [a for a in argv_log.read_text().splitlines() if "--parallel-upload" in a]
    assert flags == ([f"--parallel-upload={value}"] if value else [])


def test_cloudbuild_reaps_leaked_ci_and_nightly_case_buckets_only():
    script = _cloudbuild_step_script("cleanup-leaked-resources")
    pattern = re.search(r"=~ (\^\$\{_INFRA_PREFIX\}\S+) \]\]", script).group(1)
    reaped = re.compile(pattern.replace("${_INFRA_PREFIX}", "gcsfs-ci-ssb")).match
    assert reaped("gcsfs-ci-ssb-ci-62b31d50-load-gpt2-ddp-ws2-zon-5782f6cc")
    assert reaped("gcsfs-ci-ssb-zonal-62b31d50-read-hf-txpq-a2bbe381")
    assert reaped("gcsfs-ci-ssb-standard_rcu_z-62b31d50-read-hf-txpq-a2bbe381")
    assert reaped("gcsfs-ci-ssb-hns_rcu_warm-62b31d50-load-gpt2-dcp-5782f6cc")
    assert not reaped("gcsfs-ci-ssb-run-results")
    assert not reaped("gcsfs-ci-ssb-models")


def _run_step_with_fake_gcloud_result(
    tmp_path,
    step_id,
    build_vars,
    gcloud_body="",
    *,
    extra_env=None,
    extra_bins=None,
    allow_failure=False,
):
    """Runs a cloud-sdk step against a fake gcloud (and a no-op sleep).

    Returns ``(proc, calls, workspace)``. Asserts success unless ``allow_failure`` is True.
    """
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "build_vars.env").write_text(
        "".join(f"export {k}={v}\n" for k, v in build_vars.items())
    )
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    calls = tmp_path / "gcloud_calls"
    calls.touch()
    (bin_dir / "gcloud").write_text(
        f'#!/bin/bash\nGCLOUD_CALLS={calls}\necho "$*" >> "$GCLOUD_CALLS"\n'
        f"{gcloud_body}\n"
    )
    (bin_dir / "gcloud").chmod(0o755)
    (bin_dir / "sleep").write_text("#!/bin/sh\n")
    (bin_dir / "sleep").chmod(0o755)
    for name, body in (extra_bins or {}).items():
        tool = bin_dir / name
        tool.write_text(body)
        tool.chmod(0o755)
    script = (
        _cloudbuild_step_script(step_id)
        .replace("$$", "$")
        .replace("/workspace/", f"{workspace}/")
    )
    env = {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        # Cloud Build substitutions, which bash sees as plain variables here.
        "PROJECT_ID": "proj",
        "_INFRA_PREFIX": "gcsfs-ci-ssb",
    }
    if extra_env:
        env.update(extra_env)
    proc = subprocess.run(
        ["bash", "-c", script],
        cwd=_REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
    )
    if not allow_failure:
        assert proc.returncode == 0, proc.stdout + proc.stderr
        assert not (workspace / "FAILED").exists(), proc.stdout + proc.stderr
    return proc, calls.read_text().splitlines(), workspace


def _run_step_with_fake_gcloud(tmp_path, step_id, build_vars, gcloud_body=""):
    """Runs a cloud-sdk step against a fake gcloud (and a no-op sleep).

    The step must succeed. Returns the gcloud calls in order.
    """
    _, calls, _ = _run_step_with_fake_gcloud_result(
        tmp_path, step_id, build_vars, gcloud_body
    )
    return calls


_LEAKED_RCU_BUCKET = "gcsfs-ci-ssb-hns_rcu_cold-62b31d50-read-hf-x-a2bbe381"
# A bucket listing line (as `gcloud storage ls` and `buckets list` print it) and a
# running cache on it.
_FAKE_RCU_GCLOUD = f"""
case "$*" in
  "storage ls"*) echo "gs://{_LEAKED_RCU_BUCKET}/";;
  "storage buckets list"*) echo "gs://{_LEAKED_RCU_BUCKET}/ 2026-01-01T00:00:00+00:00";;
  "alpha storage buckets rapid-caches list"*)
    printf '{_LEAKED_RCU_BUCKET}/us-central1-b\\trunning\\n';;
esac
"""


@pytest.mark.parametrize("step_id", ["delete-buckets", "cleanup-leaked-resources"])
def test_cloudbuild_disables_rcu_caches_before_removing_their_bucket(tmp_path, step_id):
    calls = _run_step_with_fake_gcloud(
        tmp_path,
        step_id,
        {
            "BUCKET_PREFIX": "gcsfs-ci-ssb-hns_rcu_cold-62b31d50",
            "RESULTS_BUCKET": "gcsfs-ci-ssb-run-results",
        },
        _FAKE_RCU_GCLOUD,
    )
    disables = [
        i
        for i, c in enumerate(calls)
        if c.startswith(
            f"alpha storage buckets rapid-caches disable {_LEAKED_RCU_BUCKET}/us-central1-b"
        )
    ]
    removals = [
        i
        for i, c in enumerate(calls)
        if c.startswith(f"storage rm --recursive gs://{_LEAKED_RCU_BUCKET}")
        or c.startswith(f"storage buckets delete gs://{_LEAKED_RCU_BUCKET}")
    ]
    assert len(disables) == 1, calls
    assert removals and disables[0] < min(removals), calls


def test_cloudbuild_run_source_defaults_to_manual_and_rejects_unknown_values(tmp_path):
    cb = yaml.safe_load(_cloudbuild_yaml())
    assert cb["substitutions"]["_RUN_SOURCE"] == "manual"
    (init_step,) = [s for s in cb["steps"] if s["id"] == "init-variables"]
    assert "_RUN_SOURCE=${_RUN_SOURCE}" in init_step["env"]

    exports, err = _init_variables(tmp_path)
    assert exports is not None, err
    assert exports["RUN_SOURCE"] == "manual"

    exports, err = _init_variables(tmp_path, _RUN_SOURCE="scheduled")
    assert exports is not None, err
    assert exports["RUN_SOURCE"] == "scheduled"

    exports, err = _init_variables(tmp_path, _RUN_SOURCE="bogus")
    assert exports is None
    assert "unknown _RUN_SOURCE" in err


@pytest.mark.parametrize(
    "mode, run_source, root",
    [
        ("ci", "manual", "subsystembenchmarks-ci"),
        ("ci", "scheduled", "subsystembenchmarks-ci"),
        ("nightly", "manual", "subsystembenchmarks-manual"),
        ("nightly", None, "subsystembenchmarks-manual"),
        ("nightly", "scheduled", "subsystembenchmarks"),
    ],
)
def test_upload_results_keeps_ci_and_manual_artifacts_out_of_bigquery_ingestion(
    tmp_path, mode, run_source, root
):
    # The ingestion external table reads gs://<prefix>-run-results/subsystembenchmarks/*.csv.
    home = tmp_path / "home"
    (home / "gcsfs/gcsfs/tests/perf/subsystembenchmarks/__run__/ci").mkdir(parents=True)
    run_source_line = f"export RUN_SOURCE={run_source}\n" if run_source else ""
    (home / "ssb_cloudbuild.env").write_text(
        f"export MODE={mode}\n{run_source_line}export RESULTS_BUCKET=b-run-results\n"
        "export BRANCH_NAME=main\nexport RUN_ID=build-1\n"
    )
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    calls = tmp_path / "gcloud_calls"
    (bin_dir / "gcloud").write_text(f'#!/bin/sh\necho "$@" >> {calls}\n')
    (bin_dir / "gcloud").chmod(0o755)
    script = os.path.join(
        _REPO_ROOT, "cloudbuild", "subsystembenchmarks", "scripts", "upload-results.sh"
    )
    env = {"HOME": str(home), "PATH": f"{bin_dir}:{os.environ['PATH']}"}

    subprocess.run(["bash", script], env=env, check=True, capture_output=True)

    dest = calls.read_text().split()[-1]
    assert re.fullmatch(
        rf"gs://b-run-results/{root}/branch=main/\d{{8}}/build-1/", dest
    )
    schema_path = os.path.join(
        _REPO_ROOT,
        "cloudbuild",
        "subsystembenchmarks",
        "subsystembenchmarks_schema.json",
    )
    with open(schema_path) as f:
        schema_uri = json.load(f)["sourceUris"][0].replace("@INFRA_PREFIX@", "b")
    glob_re = re.compile("^" + re.escape(schema_uri).replace(r"\*", ".*") + "$")
    sample_csv = f"{dest}20261124-000000/results.csv"
    assert bool(glob_re.match(sample_csv)) is (
        mode == "nightly" and run_source == "scheduled"
    )


def test_cloudbuild_default_model_id_is_empty():
    subs = yaml.safe_load(_cloudbuild_yaml())["substitutions"]
    assert subs["_MODEL_ID"] == ""


def test_setup_stages_model_for_legacy_checkpoint_groups_only(tmp_path):
    setup_path = os.path.join(
        _REPO_ROOT, "cloudbuild", "subsystembenchmarks", "scripts", "setup.sh"
    )
    subprocess.run(["bash", "-n", setup_path], check=True)
    with open(setup_path) as f:
        setup_text = f.read()

    stage_block = setup_text.split(
        '-r "gcsfs/tests/perf/subsystembenchmarks/$GROUP/requirements.txt" >/dev/null\n',
        1,
    )[1].split('\nread -r -a REQUIREMENT_SPECS <<< "$REQUIREMENTS_OVERRIDE"', 1)[0]

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    calls = tmp_path / "gcloud_calls"
    (bin_dir / "curl").write_text(
        "#!/bin/sh\ntouch google-cloud-cli-linux-x86_64.tar.gz\n"
    )
    (bin_dir / "curl").chmod(0o755)
    (bin_dir / "tar").write_text(
        "#!/bin/sh\n"
        "mkdir -p google-cloud-sdk/bin\n"
        f'printf "#!/bin/sh\\necho \\"\\$@\\" >> {calls}\\n" > google-cloud-sdk/bin/gcloud\n'
        "chmod 0755 google-cloud-sdk/bin/gcloud\n"
    )
    (bin_dir / "tar").chmod(0o755)

    py_bin = os.path.dirname(sys.executable)
    env_path = f"{bin_dir}:{py_bin}:{os.environ['PATH']}"

    def run_stage(group: str, model_id: str) -> tuple[list[str], str]:
        calls.write_text("")
        fake_tmp = tmp_path / f"tmp-{len(list(tmp_path.iterdir()))}"
        fake_tmp.mkdir()
        script = (
            "set -euo pipefail\n"
            + stage_block.replace("/tmp", str(fake_tmp))
            + '\nprintf "FINAL_MODEL_ID=%s\\n" "${MODEL_ID:-}"\n'
        )
        proc = subprocess.run(
            ["bash", "-c", script],
            cwd=_REPO_ROOT,
            env={"PATH": env_path, "GROUP": group, "MODEL_ID": model_id},
            capture_output=True,
            text=True,
            check=True,
        )
        final_mid = re.findall(r"^FINAL_MODEL_ID=(.*)$", proc.stdout, re.M)[-1]
        return calls.read_text().splitlines(), final_mid

    # 1. Legacy checkpointing group with empty MODEL_ID stages common.model_id without mutating MODEL_ID.
    pl_calls, pl_mid = run_stage("checkpointing/pytorch_lightning", "")
    assert len(pl_calls) == 1
    assert pl_calls[0].startswith(
        "storage cp -r gs://huggingface-model-weights/Llama-3.1-8B "
    )
    assert pl_mid == ""

    # 2. Legacy checkpointing group with explicit MODEL_ID override stages the override.
    ray_calls, ray_mid = run_stage("checkpointing/ray_pytorch", "gs://custom/model/")
    assert len(ray_calls) == 1
    assert ray_calls[0].startswith("storage cp -r gs://custom/model ")
    assert ray_mid == "gs://custom/model/"

    # 3. DCP checkpointing groups stage via gcsfs in Python and never install standalone gcloud.
    for dcp_group in ("checkpointing/pytorch", "checkpointing/pytorch_load"):
        dcp_calls, _ = run_stage(dcp_group, "gs://custom/model")
        assert dcp_calls == []


def test_group_requirements_exclude_torch_pin_and_cpu_requirements_pins_torch():
    ssb = os.path.join(_REPO_ROOT, "gcsfs", "tests", "perf", "subsystembenchmarks")
    cpu_req = os.path.join(ssb, "requirements-cpu.txt")
    assert os.path.isfile(cpu_req)
    assert "torch==2.15.0" in open(cpu_req).read().splitlines()

    req_files = sorted(
        [
            p
            for p in glob.glob(os.path.join(ssb, "requirements*.txt"))
            if os.path.basename(p) != "requirements-cpu.txt"
        ]
        + glob.glob(os.path.join(ssb, "*", "*", "requirements*.txt"))
    )
    assert os.path.join(ssb, "requirements-common.txt") in req_files
    for path in req_files:
        lines = [
            line.strip().lower()
            for line in open(path).read().splitlines()
            if line.strip() and not line.strip().startswith("#")
        ]
        assert not any(re.match(r"^torch\b", line) for line in lines), path


def test_setup_and_run_ci_keep_main_install_order():
    # setup.sh (main): editable gcsfs first, then torch pin + group requirements.
    setup_text = open(
        os.path.join(
            _REPO_ROOT, "cloudbuild", "subsystembenchmarks", "scripts", "setup.sh"
        )
    ).read()
    editable = setup_text.index("pip install -e .")
    assert editable < setup_text.index("requirements-cpu.txt")
    assert editable < setup_text.index("$GROUP/requirements.txt")

    ci_text = open(
        os.path.join(
            _REPO_ROOT, "cloudbuild", "subsystembenchmarks", "scripts", "run-ci.sh"
        )
    ).read()
    # run-ci.sh (main): framework requirements (with the torch pin) first, then
    # upstream libraries and editable gcsfs last.
    assert ci_text.index('-r "$SSB/requirements-cpu.txt"') < ci_text.index(
        "install --quiet -e ."
    )


_PYTORCH_CPU_INDEX = "https://download.pytorch.org/whl/cpu"


def test_run_ci_preinstalls_cpu_torch_without_affecting_nightly_setup():
    ci_text = open(_RUN_CI).read()
    cpu_preinstall = f'install --quiet --no-deps --index-url {_PYTORCH_CPU_INDEX} -r "$SSB/requirements-cpu.txt"'
    combined_install = 'install --quiet -r "$SSB/requirements-cpu.txt" -r "$SSB/$group/requirements.txt"'
    assert cpu_preinstall in ci_text
    assert ci_text.index(cpu_preinstall) < ci_text.index(combined_install)

    # Nightly setup.sh can run on GPU VMs and must not force the CPU wheel index.
    setup_text = open(
        os.path.join(
            _REPO_ROOT, "cloudbuild", "subsystembenchmarks", "scripts", "setup.sh"
        )
    ).read()
    assert _PYTORCH_CPU_INDEX not in setup_text


# --- GitHub Actions CI workflow (.github/workflows/ci.yml) ---------------------------

_GITHUB_CI = os.path.join(_REPO_ROOT, ".github", "workflows", "ci.yml")


def _github_ci_job(job_name):
    with open(_GITHUB_CI) as f:
        workflow = yaml.safe_load(f)
    return workflow["jobs"][job_name]


def _expected_ci_requirements():
    ssb_rel = "gcsfs/tests/perf/subsystembenchmarks"
    expected = {f"{ssb_rel}/requirements-cpu.txt", f"{ssb_rel}/requirements-common.txt"}
    common_req = f"{ssb_rel}/checkpointing/pytorch/requirements-common.txt"
    if os.path.isfile(os.path.join(_REPO_ROOT, common_req)):
        expected.add(common_req)
    for group in run.discover_groups():
        expected.add(f"{ssb_rel}/{group}/requirements.txt")
    return expected


def test_ci_installs_every_group_requirements(tmp_path):
    job = _github_ci_job("subsystembenchmark-unit-tests")
    steps = job["steps"]
    expected = _expected_ci_requirements()
    group_glob = "gcsfs/tests/perf/subsystembenchmarks/*/*/requirements.txt"

    # 1. Explicit actions/cache hashes every requirements file (not ci.yml) and
    # avoids actions/setup-python's built-in cache restore-key fallback.
    (setup_py_step,) = [
        s for s in steps if str(s.get("uses", "")).startswith("actions/setup-python@")
    ]
    assert "cache" not in setup_py_step.get("with", {})
    (cache_step,) = [
        s for s in steps if str(s.get("uses", "")).startswith("actions/cache@")
    ]
    cache_key = cache_step["with"]["key"]
    hash_match = re.search(r"hashFiles\(([^)]+)\)", cache_key)
    assert hash_match, f"cache key missing hashFiles(...): {cache_key!r}"
    cache_patterns = re.findall(r"'([^']+)'|\"([^\"]+)\"", hash_match.group(1))
    cache_patterns = [a or b for a, b in cache_patterns]
    assert group_glob in cache_patterns
    assert ".github/workflows/ci.yml" not in cache_patterns
    cached_paths = {
        os.path.relpath(match, _REPO_ROOT).replace(os.sep, "/")
        for pattern in cache_patterns
        for match in glob.glob(os.path.join(_REPO_ROOT, pattern))
        if os.path.isfile(match)
    }
    assert expected <= cached_paths, sorted(expected - cached_paths)

    # 2. Install step pre-installs CPU-only torch without deps, resolves every
    # group requirements file against PyPI, and runs `pip install -e .` last.
    [(install_idx, install_step)] = [
        (i, s) for i, s in enumerate(steps) if "pip install" in str(s.get("run", ""))
    ]
    install_script = install_step["run"]
    assert group_glob in install_script
    subprocess.run(["bash", "-n"], input=install_script, text=True, check=True)

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    calls_file = tmp_path / "pip_calls.jsonl"
    calls_file.touch()

    fake_python = bin_dir / "python"
    fake_python.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        'with open(os.environ["PIP_CALLS"], "a") as f:\n'
        '    f.write(json.dumps(sys.argv[1:]) + "\\n")\n'
    )
    fake_python.chmod(0o755)
    fake_pip = bin_dir / "pip"
    fake_pip.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        'with open(os.environ["PIP_CALLS"], "a") as f:\n'
        '    f.write(json.dumps(["-m", "pip", *sys.argv[1:]]) + "\\n")\n'
    )
    fake_pip.chmod(0o755)

    env = {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "PIP_CALLS": str(calls_file),
    }
    subprocess.run(
        ["bash", "-eo", "pipefail", "-c", install_script],
        cwd=_REPO_ROOT,
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )

    pip_calls = [
        argv
        for argv in (
            json.loads(line) for line in calls_file.read_text().splitlines() if line
        )
        if argv[:3] == ["-m", "pip", "install"]
    ]
    assert len(pip_calls) >= 3, pip_calls

    assert pip_calls[0] == [
        "-m",
        "pip",
        "install",
        "--no-deps",
        "--index-url",
        _PYTORCH_CPU_INDEX,
        "-r",
        "gcsfs/tests/perf/subsystembenchmarks/requirements-cpu.txt",
    ], pip_calls[0]
    for later_call in pip_calls[1:]:
        assert "--no-deps" not in later_call, later_call
        assert not any(
            arg.startswith(("-i", "--index-url", "--extra-index-url"))
            for arg in later_call
        ), later_call
    for env_var in ("PIP_INDEX_URL", "PIP_EXTRA_INDEX_URL"):
        assert env_var not in install_script
        assert env_var not in install_step.get("env", {})
        assert env_var not in job.get("env", {})

    install_items = []
    for argv in pip_calls[1:]:
        i = 3
        while i < len(argv):
            tok = argv[i]
            if tok in ("-r", "--requirement", "-e", "--editable") and i + 1 < len(argv):
                flag = "-r" if tok in ("-r", "--requirement") else "-e"
                install_items.append((flag, argv[i + 1]))
                i += 2
            else:
                i += 1

    req_indices = {
        os.path.normpath(val).replace(os.sep, "/"): idx
        for idx, (flag, val) in enumerate(install_items)
        if flag == "-r"
    }
    missing = sorted(expected - set(req_indices))
    assert not missing, f"CI install step missing requirements: {missing}"

    editable_indices = [
        idx
        for idx, (flag, val) in enumerate(install_items)
        if flag == "-e" and val == "."
    ]
    assert (
        editable_indices
    ), f"CI install step never ran `pip install -e .`: {install_items}"
    first_editable = min(editable_indices)
    last_req = max(req_indices[path] for path in expected)
    assert first_editable > last_req, (
        "`pip install -e .` must run after all requirements files "
        f"(editable idx={first_editable}, last req idx={last_req})"
    )

    # 3. A guard step between install and pytest fails fast if CUDA torch slips in.
    [(pytest_idx, _)] = [
        (i, s) for i, s in enumerate(steps) if "pytest" in str(s.get("run", ""))
    ]
    assert any(
        "torch.version.cuda is None" in str(s.get("run", ""))
        for s in steps[install_idx + 1 : pytest_idx]
    ), "missing pre-pytest CPU-only torch verification step"


def test_ci_runs_common_and_subsystem_tests(tmp_path):
    job = _github_ci_job("subsystembenchmark-unit-tests")
    includes = job["strategy"]["matrix"]["include"]
    assert includes

    (pytest_step,) = [s for s in job["steps"] if "pytest" in str(s.get("run", ""))]
    step_env = pytest_step.get("env", {})
    assert step_env == {
        "SHARD": "${{ matrix.shard }}",
        "TARGETS": "${{ matrix.targets }}",
        "IGNORE": "${{ matrix.ignore }}",
        "MARKER": "${{ matrix.marker }}",
    }
    run_script = pytest_step["run"]
    subprocess.run(["bash", "-n"], input=run_script, text=True, check=True)

    with open(os.path.join(_REPO_ROOT, "pyproject.toml"), "rb") as f:
        markers = tomllib.load(f)["tool"]["pytest"]["ini_options"]["markers"]
    registered_markers = {entry.split(":", 1)[0].strip() for entry in markers}

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    calls_file = tmp_path / "pytest_calls.jsonl"
    calls_file.touch()
    fake_pytest = bin_dir / "pytest"
    fake_pytest.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        'with open(os.environ["PYTEST_CALLS"], "a") as f:\n'
        '    f.write(json.dumps(sys.argv[1:]) + "\\n")\n'
    )
    fake_pytest.chmod(0o755)
    base_env = {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "PYTEST_CALLS": str(calls_file),
    }

    # Missing TARGETS must fail fast rather than invoking pytest with no paths.
    missing_targets = subprocess.run(
        ["bash", "-eo", "pipefail", "-c", run_script],
        cwd=_REPO_ROOT,
        env={**base_env, "SHARD": "empty", "TARGETS": "", "IGNORE": "", "MARKER": ""},
        capture_output=True,
        text=True,
    )
    assert missing_targets.returncode != 0
    assert calls_file.read_text() == ""

    seen_shards = set()
    all_targets = set()
    all_ignores = set()
    by_scope = {}
    for entry in includes:
        assert set(entry) <= {"shard", "targets", "ignore", "marker"}, entry
        shard = entry["shard"]
        assert shard and shard not in seen_shards, f"duplicate/empty shard: {shard!r}"
        seen_shards.add(shard)

        targets = {t.rstrip("/") for t in entry["targets"].split()}
        assert targets, f"shard {shard!r} has no targets"
        ignore = entry.get("ignore", "").rstrip("/")
        ignores = {ignore} if ignore else set()
        for path in targets | ignores:
            assert os.path.exists(
                os.path.join(_REPO_ROOT, path)
            ), f"shard {shard!r} references missing path: {path}"
        assert not any(
            t == ig or t.startswith(f"{ig}/") for t in targets for ig in ignores
        ), f"shard {shard!r} ignores its own target: {targets} vs {ignores}"

        calls_file.write_text("")
        subprocess.run(
            ["bash", "-eo", "pipefail", "-c", run_script],
            cwd=_REPO_ROOT,
            env={
                **base_env,
                "SHARD": shard,
                "TARGETS": entry["targets"],
                "IGNORE": entry.get("ignore", ""),
                "MARKER": entry.get("marker", ""),
            },
            check=True,
            capture_output=True,
            text=True,
        )
        shard_calls = [
            json.loads(line) for line in calls_file.read_text().splitlines() if line
        ]
        expected_argv = entry["targets"].split()
        if entry.get("ignore"):
            expected_argv.append(f"--ignore={entry['ignore']}")
        if entry.get("marker"):
            expected_argv.extend(["-m", entry["marker"]])
        expected_argv.append("--run-benchmarks-infra")
        assert shard_calls == [expected_argv], (shard, shard_calls)

        all_targets |= targets
        all_ignores |= ignores
        scope = (tuple(sorted(targets)), tuple(sorted(ignores)))
        by_scope.setdefault(scope, []).append(entry.get("marker"))

    assert "gcsfs/tests/perf/_common" in all_targets
    assert "gcsfs/tests/perf/subsystembenchmarks" in all_targets
    assert (
        all_ignores <= all_targets
    ), f"ignored paths not covered by any shard: {sorted(all_ignores - all_targets)}"

    for scope, marker_exprs in by_scope.items():
        if None in marker_exprs:
            continue
        positives = {m for m in marker_exprs if not m.startswith("not ")}
        negatives = {m[4:] for m in marker_exprs if m.startswith("not ")}
        assert (
            positives and positives == negatives
        ), f"incomplete marker complement for {scope}: {marker_exprs}"
        for expr in positives:
            assert (
                expr in registered_markers
            ), f"unregistered pytest marker {expr!r} in pyproject.toml"


def test_wait_for_ssh_retries_supports_optional_project_and_dumps_serial_on_timeout(
    tmp_path,
):
    script = os.path.join(_REPO_ROOT, "cloudbuild", "wait_for_ssh.sh")
    subprocess.run(["bash", "-n", script], check=True)

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    calls = tmp_path / "gcloud_calls"
    counter = tmp_path / "ssh_count"
    (bin_dir / "sleep").write_text("#!/bin/sh\n")
    (bin_dir / "sleep").chmod(0o755)
    (bin_dir / "gcloud").write_text(
        f"#!/bin/bash\n"
        f'echo "$*" >> {calls}\n'
        f'if [[ "$1 $2" == "compute ssh" ]]; then\n'
        f"  n=$(cat {counter} 2>/dev/null || echo 0)\n"
        f"  n=$((n + 1))\n"
        f'  echo "$n" > {counter}\n'
        f'  if [[ "${{FAIL_SSH_TIMES:-0}}" -ge "$n" ]]; then exit 255; fi\n'
        f"  exit 0\n"
        f"fi\n"
        f'if [[ "$1 $2 $3" == "compute instances get-serial-port-output" ]]; then\n'
        f'  echo "serial-boot-diagnostic-line"\n'
        f"  exit 0\n"
        f"fi\n"
    )
    (bin_dir / "gcloud").chmod(0o755)

    base_env = {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "SSH_KEY_FILE": str(tmp_path / "key"),
        "SSH_MAX_ATTEMPTS": "3",
        "SSH_SLEEP_SECONDS": "0",
    }

    # 1. Succeeds on attempt 2 with explicit project and ConnectTimeout/BatchMode flags.
    calls.write_text("")
    counter.write_text("0")
    proc = subprocess.run(
        ["bash", script, "test-vm", "us-central1-a", "my-proj"],
        env={**base_env, "FAIL_SSH_TIMES": "1"},
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    recorded = calls.read_text().splitlines()
    assert len(recorded) == 2
    assert "--project=my-proj" in recorded[0]
    assert "--ssh-flag=-oConnectTimeout=15" in recorded[0]
    assert "--ssh-flag=-oBatchMode=yes" in recorded[0]

    # 2. Works with 2 args (backward compatibility with e2e-tests-cloudbuild.yaml).
    calls.write_text("")
    counter.write_text("0")
    proc = subprocess.run(
        ["bash", script, "test-vm", "us-central1-a"],
        env=base_env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "--project=" not in calls.read_text()

    # 3. On timeout, dumps serial port 1 tail and exits 1.
    calls.write_text("")
    counter.write_text("0")
    proc = subprocess.run(
        ["bash", script, "test-vm", "us-central1-a", "my-proj"],
        env={**base_env, "FAIL_SSH_TIMES": "99"},
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 1
    assert "serial-boot-diagnostic-line" in proc.stderr
    recorded = calls.read_text().splitlines()
    assert any(
        "compute instances get-serial-port-output test-vm --project=my-proj --zone=us-central1-a --port=1"
        in c
        for c in recorded
    )


def test_wait_for_ssh_kills_hung_ssh_probe_and_child_processes(tmp_path):
    script = os.path.join(_REPO_ROOT, "cloudbuild", "wait_for_ssh.sh")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    calls = tmp_path / "gcloud_calls"
    child_pids_file = tmp_path / "child_pids"
    (bin_dir / "sleep").write_text("#!/bin/sh\n")
    (bin_dir / "sleep").chmod(0o755)
    (bin_dir / "gcloud").write_text(
        f"#!/bin/bash\n"
        f'echo "$*" >> {calls}\n'
        f'if [[ "$1 $2" == "compute ssh" ]]; then\n'
        f'  "{sys.executable}" -c "import time; time.sleep(60)" &\n'
        f'  echo "$!" >> {child_pids_file}\n'
        f"  wait\n"
        f"  exit 0\n"
        f"fi\n"
        f'if [[ "$1 $2 $3" == "compute instances get-serial-port-output" ]]; then\n'
        f'  echo "hung-probe-serial-tail"\n'
        f"  exit 0\n"
        f"fi\n"
    )
    (bin_dir / "gcloud").chmod(0o755)

    start = time.monotonic()
    proc = subprocess.run(
        ["bash", script, "test-vm", "us-central1-a", "my-proj"],
        env={
            "PATH": f"{bin_dir}:{os.environ['PATH']}",
            "SSH_KEY_FILE": str(tmp_path / "key"),
            "SSH_MAX_ATTEMPTS": "2",
            "SSH_SLEEP_SECONDS": "0",
            "SSH_ATTEMPT_TIMEOUT": "1",
        },
        capture_output=True,
        text=True,
        timeout=20,
    )
    elapsed = time.monotonic() - start

    assert proc.returncode == 1
    assert elapsed < 10, f"hung SSH probe took {elapsed:.1f}s"
    assert "hung-probe-serial-tail" in proc.stderr
    recorded = calls.read_text().splitlines()
    assert sum(c.startswith("compute ssh test-vm ") for c in recorded) == 2
    child_pids = [int(p) for p in child_pids_file.read_text().split()]
    assert len(child_pids) == 2
    assert _wait_until_gone(child_pids, timeout_s=5) == []


def test_subsystem_ssh_timeout_records_failed_step(tmp_path):
    """SSH timeout in run-subsystembenchmarks must record FAILED once."""
    fake_gcloud = """
if [[ "$1 $2" == "compute ssh" ]]; then
  exit 255
fi
if [[ "$1 $2 $3" == "compute instances get-serial-port-output" ]]; then
  echo "vm-boot-log-tail"
  exit 0
fi
exit 0
"""
    proc, calls, workspace = _run_step_with_fake_gcloud_result(
        tmp_path,
        "run-subsystembenchmarks",
        {"VM_NAME": "ssb-vm-1234", "ZONE": "us-central1-a", "MODE": "nightly"},
        fake_gcloud,
        extra_env={"SSH_MAX_ATTEMPTS": "2", "SSH_SLEEP_SECONDS": "0"},
        allow_failure=True,
    )
    assert proc.returncode != 0
    failed = (workspace / "FAILED").read_text().splitlines()
    assert failed == ["run-subsystembenchmarks"]
    assert "vm-boot-log-tail" in proc.stderr
    ssh_calls = [c for c in calls if c.startswith("compute ssh ssb-vm-1234 ")]
    assert len(ssh_calls) == 2
    assert "--ssh-flag=-oConnectTimeout=15" in ssh_calls[0]
    assert "--ssh-flag=-oBatchMode=yes" in ssh_calls[0]


def test_subsystem_ssh_kills_hung_probe_and_records_failure(tmp_path):
    child_pids_file = tmp_path / "child_pids"
    fake_gcloud = f"""
if [[ "$1 $2" == "compute ssh" ]]; then
  "{sys.executable}" -c "import time; time.sleep(60)" &
  echo "$!" >> {child_pids_file}
  wait
  exit 0
fi
if [[ "$1 $2 $3" == "compute instances get-serial-port-output" ]]; then
  echo "ssb-hung-probe-serial-tail"
  exit 0
fi
exit 0
"""
    start = time.monotonic()
    proc, calls, workspace = _run_step_with_fake_gcloud_result(
        tmp_path,
        "run-subsystembenchmarks",
        {"VM_NAME": "ssb-vm-1234", "ZONE": "us-central1-a", "MODE": "nightly"},
        fake_gcloud,
        extra_env={
            "SSH_MAX_ATTEMPTS": "2",
            "SSH_SLEEP_SECONDS": "0",
            "SSH_ATTEMPT_TIMEOUT": "1",
        },
        allow_failure=True,
    )
    elapsed = time.monotonic() - start

    assert proc.returncode == 1
    assert elapsed < 10, f"hung SSH probe took {elapsed:.1f}s"
    assert (workspace / "FAILED").read_text().splitlines() == [
        "run-subsystembenchmarks"
    ]
    assert "ssb-hung-probe-serial-tail" in proc.stderr
    assert sum(c.startswith("compute ssh ssb-vm-1234 ") for c in calls) == 2
    child_pids = [int(p) for p in child_pids_file.read_text().split()]
    assert len(child_pids) == 2
    assert _wait_until_gone(child_pids, timeout_s=5) == []


def test_cloudbuild_worker_steps_do_not_execute_repo_scripts():
    """Preserve the --inline-config trust boundary: never run repo scripts on the worker."""
    cb_text = _cloudbuild_yaml()
    assert "wait_for_ssh.sh" not in cb_text

    doc = yaml.safe_load(cb_text)
    local_script_re = re.compile(
        r"(?:^|[\s;&|!])(?:bash|sh|source|\.|python3?)\s+(?:\./)?(?:cloudbuild|gcsfs)/"
        r"|(?:^|[\s;&|!])\./(?:cloudbuild|gcsfs)/"
    )
    for step in doc["steps"]:
        script = step["args"][-1]
        for raw_line in script.splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "--command=" in line:
                continue
            assert not local_script_re.search(
                line
            ), f"step {step['id']!r} executes repo script on Cloud Build worker: {line}"


def test_setup_sh_retries_transient_apt_and_pip_failures(tmp_path):
    setup_path = os.path.join(
        _REPO_ROOT, "cloudbuild", "subsystembenchmarks", "scripts", "setup.sh"
    )
    fake_home = tmp_path / "home"
    (fake_home / "gcsfs").mkdir(parents=True)
    (fake_home / "ssb_cloudbuild.env").write_text(
        'export GROUP="dataloading/webdataset"\nexport REQUIREMENTS_OVERRIDE=""\n'
    )
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    apt_count = tmp_path / "apt_count"
    pip_count = tmp_path / "pip_count"
    calls = tmp_path / "calls.log"
    (bin_dir / "sleep").write_text("#!/bin/sh\n")
    (bin_dir / "sleep").chmod(0o755)
    (bin_dir / "sudo").write_text(
        f"#!/bin/bash\n"
        f'echo "sudo $*" >> {calls}\n'
        f'if [[ "$*" == *"apt-get install"* ]]; then\n'
        f"  n=$(cat {apt_count} 2>/dev/null || echo 0)\n"
        f"  n=$((n + 1))\n"
        f'  echo "$n" > {apt_count}\n'
        f'  if [[ "$n" -eq 1 ]]; then exit 100; fi\n'
        f"fi\n"
        f"exit 0\n"
    )
    (bin_dir / "sudo").chmod(0o755)
    (bin_dir / "python3").write_text(
        f"#!/bin/bash\n"
        f'if [[ "$1 $2" == "-m venv" ]]; then\n'
        f'  mkdir -p "$3/bin"\n'
        f'  cat > "$3/bin/activate" << "EOF"\n'
        f'export PATH="{bin_dir}:$PATH"\n'
        f"EOF\n"
        f"fi\n"
    )
    (bin_dir / "python3").chmod(0o755)
    (bin_dir / "pip").write_text(
        f"#!/bin/bash\n"
        f'echo "pip($PIP_RETRIES/$PIP_DEFAULT_TIMEOUT) $*" >> {calls}\n'
        f'if [[ "$1" == "list" ]]; then echo "[]"; exit 0; fi\n'
        f'if [[ "$*" == *"-e ."* ]]; then\n'
        f"  n=$(cat {pip_count} 2>/dev/null || echo 0)\n"
        f"  n=$((n + 1))\n"
        f'  echo "$n" > {pip_count}\n'
        f'  if [[ "$n" -eq 1 ]]; then exit 1; fi\n'
        f"fi\n"
        f"exit 0\n"
    )
    (bin_dir / "pip").chmod(0o755)

    proc = subprocess.run(
        ["bash", setup_path],
        env={
            "PATH": f"{bin_dir}:{os.environ['PATH']}",
            "HOME": str(fake_home),
            "SETUP_RETRY_SLEEP_SECONDS": "0",
        },
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    recorded = calls.read_text().splitlines()
    # Both apt-get update and apt-get install ran twice after the first install failed.
    assert sum("apt-get update" in c for c in recorded) == 2
    assert sum("apt-get install" in c for c in recorded) == 2
    # pip install -e . retried once with PIP_RETRIES=5 / PIP_DEFAULT_TIMEOUT=60.
    assert sum("pip(5/60) install -e ." in c for c in recorded) == 2

    setup_text = open(setup_path).read()
    assert "--connect-timeout 15 --max-time 300" in setup_text


def test_setup_sh_retry_exhaustion_preserves_exit_code_backoff_and_redacts_args(
    tmp_path,
):
    setup_path = os.path.join(
        _REPO_ROOT, "cloudbuild", "subsystembenchmarks", "scripts", "setup.sh"
    )
    setup_text = open(setup_path).read()
    retry_fn = setup_text.split("retry() {", 1)[1].split("\n}\n", 1)[0]
    retry_def = "retry() {" + retry_fn + "\n}\n"

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    sleeps = tmp_path / "sleeps.log"
    attempts = tmp_path / "attempts.log"
    (bin_dir / "sleep").write_text(f'#!/bin/sh\necho "$*" >> {sleeps}\n')
    (bin_dir / "sleep").chmod(0o755)
    (bin_dir / "fake_pip").write_text(
        f'#!/bin/sh\necho "attempt" >> {attempts}\nexit 42\n'
    )
    (bin_dir / "fake_pip").chmod(0o755)

    secret = "dummy_secret_token_value"
    script = (
        "set -euo pipefail\n"
        + retry_def
        + f'retry fake_pip install "https://user:{secret}@example.com/pkg.whl"\n'
    )
    proc = subprocess.run(
        ["bash", "-c", script],
        env={
            "PATH": f"{bin_dir}:{os.environ['PATH']}",
            "SETUP_RETRY_ATTEMPTS": "3",
            "SETUP_RETRY_SLEEP_SECONDS": "5",
        },
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 42
    assert len(attempts.read_text().splitlines()) == 3
    assert sleeps.read_text().splitlines() == ["5", "10"]
    assert "Command 'fake_pip' failed" in proc.stderr
    assert secret not in proc.stderr
    assert secret not in proc.stdout


def test_cleanup_leaked_resources_scopes_cache_checks_skips_disabling_and_caps_budget(
    tmp_path,
):
    plain_bkt = "gcsfs-ci-ssb-regional-62b31d50-read-hf-x-11111111"
    ci_bkt = "gcsfs-ci-ssb-ci-62b31d50-read-hf-x-11111112"
    running_rcu_bkt = "gcsfs-ci-ssb-hns_rcu_warm-62b31d50-read-hf-x-22222221"
    disabled_rcu_bkt = "gcsfs-ci-ssb-standard_rcu_z-62b31d50-read-hf-x-22222222"
    disabled_upper_rcu_bkt = (
        "gcsfs-ci-ssb-standard_rcu_cold-62b31d50-read-hf-x-22222223"
    )
    stuck_rcu_bkt = "gcsfs-ci-ssb-hns_rcu_z-62b31d50-read-hf-x-22222224"
    purged_rcu_bkt = "gcsfs-ci-ssb-standard_rcu_warm-62b31d50-read-hf-x-22222225"
    ac_bkt = "gcsfs-ci-ssb-rapid_cache_cold-62b31d50-read-hf-x-33333333"
    disabled_ac_bkt = "gcsfs-ci-ssb-rapid_cache_warm-62b31d50-read-hf-x-33333334"
    fake_gcloud = f"""
case "$*" in
  "auth print-access-token"*)
    echo "fake-token"
    ;;
  "storage buckets list"*)
    echo "gs://{plain_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{ci_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{running_rcu_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{disabled_rcu_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{disabled_upper_rcu_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{stuck_rcu_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{purged_rcu_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{ac_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{disabled_ac_bkt}/ 2026-01-01T00:00:00+00:00"
    ;;
  "storage buckets anywhere-caches list gs://{ac_bkt}"*)
    printf 'us-central1-a\\trunning\\n'
    ;;
  "storage buckets anywhere-caches list gs://{disabled_ac_bkt}"*)
    printf 'us-central1-a\\tdisabled\\n'
    ;;
  "alpha storage buckets rapid-caches list gs://{running_rcu_bkt}"*)
    printf '{running_rcu_bkt}/us-central1-a\\trunning\\n'
    ;;
  "alpha storage buckets rapid-caches list gs://{disabled_rcu_bkt}"*)
    printf '{disabled_rcu_bkt}/us-central1-a\\tdisabled\\n'
    ;;
  "alpha storage buckets rapid-caches list gs://{disabled_upper_rcu_bkt}"*)
    printf '{disabled_upper_rcu_bkt}/us-central1-a\\tDISABLED\\n'
    ;;
  "alpha storage buckets rapid-caches list gs://{stuck_rcu_bkt}"*)
    printf '{stuck_rcu_bkt}/us-central1-a\\tdisabled-other\\n'
    ;;
  "alpha storage buckets rapid-caches list gs://{purged_rcu_bkt}"*)
    ;;
esac
"""
    curl_calls = tmp_path / "curl_calls"
    curl_calls.touch()
    fake_curl = f'#!/bin/bash\necho "$*" >> {curl_calls}\nexit 0\n'

    run1 = tmp_path / "run1"
    run1.mkdir()
    proc, calls, _ = _run_step_with_fake_gcloud_result(
        run1,
        "cleanup-leaked-resources",
        {"RESULTS_BUCKET": "gcsfs-ci-ssb-run-results"},
        fake_gcloud,
        extra_bins={"curl": fake_curl},
    )

    # Plain regional and CI buckets never own caches, so skip cache lookups and delete directly.
    for bkt in (plain_bkt, ci_bkt):
        assert not any(f"anywhere-caches list gs://{bkt}" in c for c in calls)
        assert not any(f"rapid-caches list gs://{bkt}" in c for c in calls)
        assert f"storage rm --recursive gs://{bkt} --quiet" in calls
        assert not any(f"storage buckets delete gs://{bkt}" in c for c in calls)

    # RCU bucket with RUNNING cache: disable, empty objects, log deferral, skip bucket delete.
    assert any(
        f"rapid-caches disable {running_rcu_bkt}/us-central1-a" in c for c in calls
    )
    assert f"storage rm --recursive gs://{running_rcu_bkt}/** --quiet" in calls
    assert not any(f"storage buckets delete gs://{running_rcu_bkt}" in c for c in calls)
    assert "deferring bucket deletion" in proc.stdout
    assert f"rcu:{running_rcu_bkt}/us-central1-a=running" in proc.stdout

    # RCU buckets with disabled/DISABLED cache: do NOT call rapid-caches
    # disable again, empty objects, log deferral, and skip bucket delete.
    for bkt in (disabled_rcu_bkt, disabled_upper_rcu_bkt):
        assert not any(f"rapid-caches disable {bkt}/" in c for c in calls)
        assert f"storage rm --recursive gs://{bkt}/** --quiet" in calls
        assert not any(f"storage buckets delete gs://{bkt}" in c for c in calls)
        assert (
            f"Removed objects from gs://{bkt}; deferring bucket deletion" in proc.stdout
        )

    # RCU bucket with an unrecognized state: still attempt disable and defer bucket delete.
    assert any(
        f"rapid-caches disable {stuck_rcu_bkt}/us-central1-a" in c for c in calls
    )
    assert f"storage rm --recursive gs://{stuck_rcu_bkt}/** --quiet" in calls
    assert not any(f"storage buckets delete gs://{stuck_rcu_bkt}" in c for c in calls)

    # RCU bucket whose cache is no longer listed: delete bucket normally.
    assert any(f"rapid-caches list gs://{purged_rcu_bkt}" in c for c in calls)
    assert f"storage rm --recursive gs://{purged_rcu_bkt} --quiet" in calls

    # Rapid Cache (Anywhere Cache) bucket: triggers anywhere-caches list, disables via
    # bounded fail-fast curl, empties objects, and defers bucket deletion.
    assert any(f"anywhere-caches list gs://{ac_bkt}" in c for c in calls)
    assert not any(f"rapid-caches list gs://{ac_bkt}" in c for c in calls)
    curl_lines = curl_calls.read_text().splitlines()
    assert any(
        f"/b/{ac_bkt}/anywhereCaches/us-central1-a/disable" in c
        and "-fsS" in c
        and "--connect-timeout 15" in c
        and "--max-time 60" in c
        for c in curl_lines
    )
    assert f"storage rm --recursive gs://{ac_bkt}/** --quiet" in calls
    assert not any(f"storage buckets delete gs://{ac_bkt}" in c for c in calls)
    assert (
        f"Removed objects from gs://{ac_bkt}; deferring bucket deletion" in proc.stdout
    )

    # Disabled Anywhere Cache bucket: skips redundant disable curl, still defers delete.
    assert any(f"anywhere-caches list gs://{disabled_ac_bkt}" in c for c in calls)
    assert not any(f"/b/{disabled_ac_bkt}/" in c for c in curl_lines)
    assert f"storage rm --recursive gs://{disabled_ac_bkt}/** --quiet" in calls
    assert not any(f"storage buckets delete gs://{disabled_ac_bkt}" in c for c in calls)

    # Budget=0 stops the bucket loop immediately without removing any bucket.
    run2 = tmp_path / "run2"
    run2.mkdir()
    budget_calls = _run_step_with_fake_gcloud(
        run2,
        "cleanup-leaked-resources",
        {
            "RESULTS_BUCKET": "gcsfs-ci-ssb-run-results",
            "CLEANUP_BUDGET_SECONDS": "0",
        },
        fake_gcloud,
    )
    assert not any("storage rm" in c or "buckets delete" in c for c in budget_calls)


def test_cleanup_leaked_resources_logs_cache_and_delete_warnings(tmp_path):
    list_err_bkt = "gcsfs-ci-ssb-standard_rcu_z-62b31d50-read-hf-x-44444441"
    disable_err_bkt = "gcsfs-ci-ssb-hns_rcu_cold-62b31d50-read-hf-x-44444442"
    ac_disable_err_bkt = "gcsfs-ci-ssb-rapid_cache_cold-62b31d50-read-hf-x-44444445"
    fallback_ok_bkt = "gcsfs-ci-ssb-regional-62b31d50-read-hf-x-44444443"
    both_fail_bkt = "gcsfs-ci-ssb-regional-62b31d50-read-hf-x-44444444"
    fake_gcloud = f"""
case "$*" in
  "storage buckets list"*)
    echo "gs://{list_err_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{disable_err_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{ac_disable_err_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{fallback_ok_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{both_fail_bkt}/ 2026-01-01T00:00:00+00:00"
    ;;
  "storage buckets anywhere-caches list gs://{ac_disable_err_bkt}"*)
    printf 'us-central1-a\\trunning\\n'
    ;;
  "alpha storage buckets rapid-caches list gs://{list_err_bkt}"*)
    echo "ERROR: rapid-caches list PERMISSION_DENIED" >&2
    exit 1
    ;;
  "alpha storage buckets rapid-caches list gs://{disable_err_bkt}"*)
    printf '{disable_err_bkt}/us-central1-a\\trunning\\n'
    ;;
  "alpha storage buckets rapid-caches disable {disable_err_bkt}/us-central1-a"*)
    echo "ERROR: rapid-caches disable PERMISSION_DENIED" >&2
    exit 1
    ;;
  "storage rm --recursive gs://{fallback_ok_bkt} --quiet"*)
    echo "ERROR: rm unmatched objects" >&2
    exit 1
    ;;
  "storage buckets delete gs://{fallback_ok_bkt} --quiet"*)
    exit 0
    ;;
  "storage rm --recursive gs://{both_fail_bkt} --quiet"*)
    echo "ERROR: object delete denied" >&2
    exit 1
    ;;
  "storage buckets delete gs://{both_fail_bkt} --quiet"*)
    echo "ERROR: bucket not empty" >&2
    exit 1
    ;;
esac
"""
    failing_curl = (
        "#!/bin/bash\n"
        'echo "curl: (22) The requested URL returned error: 403" >&2\n'
        "exit 22\n"
    )
    proc, calls, _ = _run_step_with_fake_gcloud_result(
        tmp_path,
        "cleanup-leaked-resources",
        {"RESULTS_BUCKET": "gcsfs-ci-ssb-run-results"},
        fake_gcloud,
        extra_bins={"curl": failing_curl},
    )

    assert (
        f"Warning: could not list Rapid Cache Ultra caches on gs://{list_err_bkt}: "
        "ERROR: rapid-caches list PERMISSION_DENIED" in proc.stdout
    )
    assert (
        f"Warning: could not disable Rapid Cache Ultra cache {disable_err_bkt}/us-central1-a: "
        "ERROR: rapid-caches disable PERMISSION_DENIED" in proc.stdout
    )
    assert (
        f"Warning: could not disable anywhere-cache on gs://{ac_disable_err_bkt} "
        "in zone us-central1-a: curl: (22) The requested URL returned error: 403"
        in proc.stdout
    )
    assert (
        f"Removed objects from gs://{disable_err_bkt}; deferring bucket deletion"
        in proc.stdout
    )
    # Fallback delete succeeds silently when `storage rm --recursive` fails.
    assert f"storage buckets delete gs://{fallback_ok_bkt} --quiet" in calls
    assert f"Warning: could not delete gs://{fallback_ok_bkt}" not in proc.stdout
    # When both `rm` and `buckets delete` fail, both distinct error tails are logged.
    assert (
        f"Warning: could not delete gs://{both_fail_bkt}: "
        "ERROR: bucket not empty (rm: ERROR: object delete denied)" in proc.stdout
    )


def test_cleanup_leaked_resources_prioritizes_cache_free_buckets_under_budget(tmp_path):
    """Cache-free buckets must be reaped before leading deferred cache buckets consume the budget."""
    rcu_cold_1 = "gcsfs-ci-ssb-hns_rcu_cold-62b31d50-read-a-11111111"
    rcu_cold_2 = "gcsfs-ci-ssb-hns_rcu_cold-62b31d50-read-b-11111112"
    rcu_cold_3 = "gcsfs-ci-ssb-hns_rcu_cold-62b31d50-read-c-11111113"
    regional_bkt = "gcsfs-ci-ssb-regional-62b31d50-read-r-22222221"
    rcu_warm_bkt = "gcsfs-ci-ssb-standard_rcu_warm-62b31d50-read-s-33333331"
    zonal_bkt = "gcsfs-ci-ssb-zonal-62b31d50-read-z-44444441"

    clock_file = tmp_path / "clock"
    clock_file.write_text("1770000000\n")
    real_date = shutil.which("date")
    fake_date = (
        f"#!/bin/bash\n"
        f'if [[ "$*" == "+%s" ]]; then\n'
        f"  cat {clock_file}\n"
        f"  exit 0\n"
        f"fi\n"
        f'exec "{real_date}" "$@"\n'
    )
    fake_gcloud = f"""
case "$*" in
  "storage buckets list"*)
    echo "gs://{rcu_cold_1}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{rcu_cold_2}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{rcu_cold_3}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{regional_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{rcu_warm_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{zonal_bkt}/ 2026-01-01T00:00:00+00:00"
    ;;
  "alpha storage buckets rapid-caches list gs://{rcu_cold_1}"*)
    printf '{rcu_cold_1}/us-central1-a\\tdisabled\\n'
    ;;
  "alpha storage buckets rapid-caches list gs://{rcu_cold_2}"*)
    printf '{rcu_cold_2}/us-central1-a\\tdisabled\\n'
    ;;
  "alpha storage buckets rapid-caches list gs://{rcu_cold_3}"*)
    printf '{rcu_cold_3}/us-central1-a\\tdisabled\\n'
    ;;
  "alpha storage buckets rapid-caches list gs://{rcu_warm_bkt}"*)
    printf '{rcu_warm_bkt}/us-central1-a\\trunning\\n'
    ;;
  "storage rm "*)
    now=$(cat {clock_file})
    echo $((now + 2)) > {clock_file}
    ;;
esac
"""
    proc, calls, _ = _run_step_with_fake_gcloud_result(
        tmp_path,
        "cleanup-leaked-resources",
        {
            "RESULTS_BUCKET": "gcsfs-ci-ssb-run-results",
            "CLEANUP_BUDGET_SECONDS": "5",
        },
        fake_gcloud,
        extra_bins={"date": fake_date},
    )

    assert (
        "Reached cleanup time budget (5s); stopping leaked bucket sweep." in proc.stdout
    )
    rm_calls = [c for c in calls if c.startswith("storage rm ")]
    # Budget=5 with +2s per bucket processes 3 buckets total: both cache-free
    # buckets first, then one cache-capable bucket before stopping.
    assert len(rm_calls) == 3, rm_calls
    assert set(rm_calls[:2]) == {
        f"storage rm --recursive gs://{regional_bkt} --quiet",
        f"storage rm --recursive gs://{zonal_bkt} --quiet",
    }
    first_cache_lookup = next(
        i for i, c in enumerate(calls) if "rapid-caches list" in c
    )
    last_tier0_rm = max(
        i
        for i, c in enumerate(calls)
        if c
        in (
            f"storage rm --recursive gs://{regional_bkt} --quiet",
            f"storage rm --recursive gs://{zonal_bkt} --quiet",
        )
    )
    assert last_tier0_rm < first_cache_lookup

    # Intra-tier randomization: cache-capable buckets are shuffled rather than
    # always visited in ascending lexicographical order across runs.
    tier1_bkts = [
        f"gcsfs-ci-ssb-hns_rcu_cold-62b31d50-read-{i:02d}-555555{i:02d}"
        for i in range(10)
    ]
    list_lines = "\n".join(
        f'    echo "gs://{b}/ 2026-01-01T00:00:00+00:00"' for b in tier1_bkts
    )
    shuffle_gcloud = f"""
case "$*" in
  "storage buckets list"*)
{list_lines}
    ;;
esac
"""
    orders = []
    for run_idx in range(2):
        run_dir = tmp_path / f"shuffle_{run_idx}"
        run_dir.mkdir()
        _, run_calls, _ = _run_step_with_fake_gcloud_result(
            run_dir,
            "cleanup-leaked-resources",
            {"RESULTS_BUCKET": "gcsfs-ci-ssb-run-results"},
            shuffle_gcloud,
        )
        orders.append(
            [
                c.split("gs://", 1)[1].split(" ", 1)[0]
                for c in run_calls
                if c.startswith("alpha storage buckets rapid-caches list gs://")
            ]
        )
    assert all(sorted(order) == tier1_bkts for order in orders)
    assert any(order != tier1_bkts for order in orders), orders


def test_cleanup_leaked_resources_disables_ux_progress_and_summarizes_dotted_errors(
    tmp_path,
):
    ux_log = tmp_path / "ux_style.log"
    ac_list_err_bkt = "gcsfs-ci-ssb-rapid_cache_cold-62b31d50-read-x-66666661"
    rcu_list_err_bkt = "gcsfs-ci-ssb-standard_rcu_z-62b31d50-read-x-66666662"
    rcu_disable_err_bkt = "gcsfs-ci-ssb-hns_rcu_cold-62b31d50-read-x-66666663"
    delete_err_bkt = "gcsfs-ci-ssb-regional-62b31d50-read-x-66666664"
    cr_err_bkt = "gcsfs-ci-ssb-zonal-62b31d50-read-x-66666665"

    fake_gcloud = f"""
echo "${{CLOUDSDK_CORE_INTERACTIVE_UX_STYLE:-UNSET}}" >> {ux_log}
case "$*" in
  "storage buckets list"*)
    echo "gs://{ac_list_err_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{rcu_list_err_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{rcu_disable_err_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{delete_err_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{cr_err_bkt}/ 2026-01-01T00:00:00+00:00"
    ;;
  "storage buckets anywhere-caches list gs://{ac_list_err_bkt}"*)
    printf '  \\n..ERROR: (gcloud.storage.buckets.anywhere-caches.list) HTTPError 403: Forbidden.\\n...........\\n' >&2
    exit 1
    ;;
  "alpha storage buckets rapid-caches list gs://{rcu_list_err_bkt}"*)
    printf '  \\n..ERROR: (gcloud.alpha.storage.buckets.rapid-caches.list) PERMISSION_DENIED\\n............\\n' >&2
    exit 1
    ;;
  "alpha storage buckets rapid-caches list gs://{rcu_disable_err_bkt}"*)
    printf '{rcu_disable_err_bkt}/us-central1-a\\trunning\\n'
    ;;
  "alpha storage buckets rapid-caches disable {rcu_disable_err_bkt}/us-central1-a"*)
    printf '%s\\n' '  ' \\
      '...ERROR: (gcloud.alpha.storage.buckets.rapid-caches.disable) HTTPError 404: Cache not found.' \\
      '............' >&2
    exit 1
    ;;
  "storage rm --recursive gs://{delete_err_bkt} --quiet"*)
    printf 'Removing objects:\\n..ERROR: (gcloud.storage.rm) HTTPError 403: AccessDenied.\\n...............\\n' >&2
    exit 1
    ;;
  "storage buckets delete gs://{delete_err_bkt} --quiet"*)
    printf '  \\n..ERROR: (gcloud.storage.buckets.delete) HTTPError 409: Bucket not empty.\\n...............\\n' >&2
    exit 1
    ;;
  "storage rm --recursive gs://{cr_err_bkt} --quiet"*)
    printf '.....\\n' >&2
    exit 1
    ;;
  "storage buckets delete gs://{cr_err_bkt} --quiet"*)
    printf '...\\rERROR: HTTPError 409: Bucket has active lock.\\r.....\\n' >&2
    exit 1
    ;;
esac
"""
    proc, _, _ = _run_step_with_fake_gcloud_result(
        tmp_path,
        "cleanup-leaked-resources",
        {"RESULTS_BUCKET": "gcsfs-ci-ssb-run-results"},
        fake_gcloud,
    )

    ux_values = ux_log.read_text().splitlines()
    assert ux_values and set(ux_values) == {"OFF"}

    assert (
        f"Warning: could not list anywhere-caches on gs://{ac_list_err_bkt}: "
        "ERROR: (gcloud.storage.buckets.anywhere-caches.list) HTTPError 403: Forbidden."
        in proc.stdout
    )
    assert (
        f"Warning: could not list Rapid Cache Ultra caches on gs://{rcu_list_err_bkt}: "
        "ERROR: (gcloud.alpha.storage.buckets.rapid-caches.list) PERMISSION_DENIED"
        in proc.stdout
    )
    assert (
        f"Warning: could not disable Rapid Cache Ultra cache {rcu_disable_err_bkt}/us-central1-a: "
        "ERROR: (gcloud.alpha.storage.buckets.rapid-caches.disable) HTTPError 404: Cache not found."
        in proc.stdout
    )
    assert (
        f"Warning: could not delete gs://{delete_err_bkt}: "
        "ERROR: (gcloud.storage.buckets.delete) HTTPError 409: Bucket not empty. "
        "(rm: ERROR: (gcloud.storage.rm) HTTPError 403: AccessDenied.)" in proc.stdout
    )
    assert (
        f"Warning: could not delete gs://{cr_err_bkt}: "
        "ERROR: HTTPError 409: Bucket has active lock." in proc.stdout
    )
    warning_lines = [
        line for line in proc.stdout.splitlines() if line.startswith("Warning:")
    ]
    assert len(warning_lines) == 5
    for line in warning_lines:
        assert not re.search(r": \.{2,}$", line), line
        assert "..ERROR:" not in line, line


def test_cleanup_leaked_resources_classifies_deferred_object_removal_outcomes(tmp_path):
    ok_bkt = "gcsfs-ci-ssb-hns_rcu_cold-62b31d50-read-ok-77777771"
    empty_bkt = "gcsfs-ci-ssb-standard_rcu_z-62b31d50-read-em-77777772"
    err_bkt = "gcsfs-ci-ssb-rapid_cache_cold-62b31d50-read-er-77777773"

    fake_gcloud = f"""
case "$*" in
  "storage buckets list"*)
    echo "gs://{ok_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{empty_bkt}/ 2026-01-01T00:00:00+00:00"
    echo "gs://{err_bkt}/ 2026-01-01T00:00:00+00:00"
    ;;
  "alpha storage buckets rapid-caches list gs://{ok_bkt}"*)
    printf '{ok_bkt}/us-central1-a\\tdisabled\\n'
    ;;
  "alpha storage buckets rapid-caches list gs://{empty_bkt}"*)
    printf '{empty_bkt}/us-central1-a\\tdisabled\\n'
    ;;
  "storage buckets anywhere-caches list gs://{err_bkt}"*)
    printf 'us-central1-a\\tdisabled\\n'
    ;;
  "storage rm --recursive gs://{ok_bkt}/** --quiet"*)
    exit 0
    ;;
  "storage rm --recursive gs://{empty_bkt}/** --quiet"*)
    printf '%s\\n' \\
      'ERROR: (gcloud.storage.rm) The following URLs matched no objects or files:' \\
      'gs://{empty_bkt}/**' '.....' >&2
    exit 1
    ;;
  "storage rm --recursive gs://{err_bkt}/** --quiet"*)
    printf '  \\n..ERROR: (gcloud.storage.rm) HTTPError 403: AccessDenied.\\n...........\\n' >&2
    exit 1
    ;;
esac
"""
    proc, _, _ = _run_step_with_fake_gcloud_result(
        tmp_path,
        "cleanup-leaked-resources",
        {"RESULTS_BUCKET": "gcsfs-ci-ssb-run-results"},
        fake_gcloud,
    )

    assert (
        f"Removed objects from gs://{ok_bkt}; deferring bucket deletion while cache(s) "
        f"remain listed (rcu:{ok_bkt}/us-central1-a=disabled)" in proc.stdout
    )
    assert f"Warning: could not remove objects from gs://{ok_bkt}" not in proc.stdout

    assert (
        f"No objects remaining in gs://{empty_bkt}; deferring bucket deletion while cache(s) "
        f"remain listed (rcu:{empty_bkt}/us-central1-a=disabled)" in proc.stdout
    )
    assert f"Warning: could not remove objects from gs://{empty_bkt}" not in proc.stdout

    assert (
        f"Warning: could not remove objects from gs://{err_bkt}: "
        "ERROR: (gcloud.storage.rm) HTTPError 403: AccessDenied.; "
        "deferring bucket deletion while cache(s) remain listed (anywhere-cache:us-central1-a=disabled)"
        in proc.stdout
    )
    assert f"Removed objects from gs://{err_bkt}" not in proc.stdout
    assert f"No objects remaining in gs://{err_bkt}" not in proc.stdout
