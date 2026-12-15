"""Torch-free checks for the Ray workload launcher."""

from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
import sys
from pathlib import Path

import pytest

LAUNCHER = Path(__file__).parents[1] / "helm_chart" / "launcher.sh"


def _write_exe(path: Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


DEFAULT_PIP_COLUMNS = (
    "Package            Version      Editable project location\\n"
    "------------------ ------------ -------------------------\\n"
    "torch              2.99.0a0+nv  /opt/pytorch/pytorch\\n"
    "nvidia-nccl-cu13   2.30.7\\n"
    "requests           2.0\\n"
)


def _setup_launcher_env(
    tmp_path: Path,
    *,
    include_nvidia_smi: bool = True,
    hermetic_path: bool = False,
    extra_env: dict[str, str] | None = None,
    columns_output: str = DEFAULT_PIP_COLUMNS,
) -> tuple[dict[str, str], Path, Path]:
    stub_dir = tmp_path / "bin"
    stub_dir.mkdir()
    config_dir = tmp_path / "configs"
    config_dir.mkdir()
    (config_dir / "requirements-cpu.txt").write_text("torch==2.5.0\n", encoding="utf-8")
    (config_dir / "requirements.txt").write_text("ray>=2.40.0\n", encoding="utf-8")

    pip_log = tmp_path / "pip_calls.log"

    _write_exe(
        stub_dir / "pip3",
        f"""#!/bin/bash
if [[ "$1" == "list" && "$2" == "--format=columns" ]]; then
  printf '{columns_output}'
  exit 0
fi
printf '%s\\tPIP_CONSTRAINT=%s\\n' "$*" "${{PIP_CONSTRAINT:-}}" >> "{pip_log}"
""",
    )
    if include_nvidia_smi:
        _write_exe(stub_dir / "nvidia-smi", "#!/bin/bash\nexit 0\n")

    if not hermetic_path:
        path_val = f"{stub_dir}:/usr/bin:/bin"
    else:
        # Hermetic PATH without host binaries (e.g. git, apt-get).
        safe_bin = tmp_path / "safe_bin"
        safe_bin.mkdir()
        for tool in (
            "awk",
            "basename",
            "bash",
            "dirname",
            "grep",
            "mkdir",
            "mktemp",
            "mv",
            "rm",
            "test",
            "touch",
        ):
            resolved = shutil.which(tool)
            if resolved:
                (safe_bin / tool).symlink_to(resolved)
        path_val = f"{stub_dir}:{safe_bin}"

    tmpdir = tmp_path / "tmp"
    ray_tmpdir = tmp_path / "ray_tmp"
    env = {
        "PATH": path_val,
        "HOME": str(tmp_path),
        "TMPDIR": str(tmpdir),
        "RAY_TMPDIR": str(ray_tmpdir),
        "RAY_OBJECT_STORE_MEMORY_BYTES": "1",
        "WORKLOAD_CONFIG_DIR": str(config_dir),
    }
    if extra_env:
        env.update(extra_env)
    return env, pip_log, config_dir


def _run_install_requirements(env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "bash",
            "-c",
            f'source "{LAUNCHER}" && install_workload_requirements',
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def _read_pip_calls(pip_log: Path) -> list[tuple[str, str]]:
    if not pip_log.exists():
        return []
    calls = []
    for line in pip_log.read_text(encoding="utf-8").splitlines():
        argv, _, constraint = line.partition("\tPIP_CONSTRAINT=")
        calls.append((argv, constraint))
    return calls


def test_cpu_installs_cpu_requirements_unchanged(tmp_path):
    env, pip_log, config_dir = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={"ACCELERATOR": "cpu", "USE_GPU": "false"},
    )
    image_pins = Path(env["TMPDIR"]) / "image-pins.txt"
    res = _run_install_requirements(env)
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"

    pip_calls = _read_pip_calls(pip_log)
    assert len(pip_calls) == 2
    assert (
        pip_calls[0][0]
        == f"install --no-cache-dir -r {config_dir}/requirements-cpu.txt"
    )
    assert pip_calls[0][1] == ""
    assert pip_calls[1][0] == f"install --no-cache-dir -r {config_dir}/requirements.txt"
    assert pip_calls[1][1] == ""
    assert not image_pins.exists()


@pytest.mark.parametrize(
    ("extra_env", "include_nvidia_smi"),
    [
        ({"ACCELERATOR": "gpu", "USE_GPU": "true", "REQUIREMENTS": "gcsfs"}, True),
        (
            {
                "ACCELERATOR": "cpu",
                "USE_GPU": "false",
                "SEED_TARGET_ACCELERATOR": "gpu",
            },
            False,
        ),
        ({"USE_GPU": "true"}, True),
    ],
    ids=["gpu", "cpu-seed-for-gpu", "use-gpu-alias"],
)
def test_gpu_or_seed_pins_image_torch_and_skips_cpu_requirements(
    tmp_path, extra_env, include_nvidia_smi
):
    env, pip_log, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=include_nvidia_smi,
        extra_env=extra_env,
    )
    image_pins = Path(env["TMPDIR"]) / "image-pins.txt"
    res = _run_install_requirements(env)
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"

    pip_calls = _read_pip_calls(pip_log)
    assert pip_calls, "expected pip3 install calls"
    for argv, constraint in pip_calls:
        assert "requirements-cpu.txt" not in argv
        assert constraint == str(image_pins)

    assert image_pins.exists(), f"{image_pins} was not written"
    pins = image_pins.read_text(encoding="utf-8").splitlines()
    assert pins == ["torch==2.99.0a0+nv", "nvidia-nccl-cu13==2.30.7"]


@pytest.mark.skipif(
    os.path.exists("/dev/nvidia0"),
    reason="host has /dev/nvidia0 so missing-device path cannot be triggered",
)
def test_gpu_launcher_fails_fast_before_gcloud_download(tmp_path):
    env, pip_log, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={"ACCELERATOR": "gpu"},
    )
    stub_dir = tmp_path / "bin"
    curl_log = tmp_path / "curl.log"
    _write_exe(
        stub_dir / "curl",
        f'#!/bin/bash\necho "$*" >> "{curl_log}"\nexit 0\n',
    )
    # Hermetic PATH without gcloud so a late GPU check would invoke curl.
    safe_bin = tmp_path / "safe_bin_no_gcloud"
    safe_bin.mkdir()
    for tool in ("awk", "basename", "bash", "dirname", "mkdir", "test"):
        resolved = shutil.which(tool)
        if resolved:
            (safe_bin / tool).symlink_to(resolved)
    env["PATH"] = f"{stub_dir}:{safe_bin}"

    res = subprocess.run(
        ["bash", str(LAUNCHER)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode != 0
    assert "no NVIDIA device" in res.stderr
    assert not curl_log.exists(), "launcher attempted gcloud download before GPU check"
    assert _read_pip_calls(pip_log) == []


def test_unknown_accelerator_fails(tmp_path):
    env, pip_log, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={"ACCELERATOR": "xpu"},
    )
    res = _run_install_requirements(env)
    assert res.returncode == 1
    assert "unsupported ACCELERATOR" in res.stderr
    assert _read_pip_calls(pip_log) == []
TPU_COLUMNS = (
    "Package    Version\\n"
    "---------- -----------\\n"
    "torch      2.14.0+cpu\\n"
    "torch-tpu  0.3.0\\n"
    "libtpu     0.0.50\\n"
    "jax        0.11.2\\n"
)


@pytest.mark.parametrize(
    ("tpu_pkg", "columns_output"),
    [
        ("torch-tpu==0.3.0", TPU_COLUMNS),
        (
            "torch_tpu==0.3.0",
            "Package    Version\\n"
            "---------- -----------\\n"
            "torch      2.14.0+cpu\\n"
            "torch_tpu  0.3.0\\n"
            "libtpu     0.0.50\\n"
            "jax        0.11.2\\n",
        ),
    ],
)
def test_tpu_pins_image_tpu_stack_and_skips_cpu_requirements(
    tmp_path, tpu_pkg, columns_output
):
    env, pip_log, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={
            "ACCELERATOR": "tpu",
            "USE_GPU": "false",
            "REQUIREMENTS": "gcsfs",
        },
        columns_output=columns_output,
    )
    image_pins = Path(env["TMPDIR"]) / "image-pins.txt"
    res = _run_install_requirements(env)
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"

    pip_calls = _read_pip_calls(pip_log)
    assert pip_calls, "expected pip3 install calls"
    for argv, constraint in pip_calls:
        assert "requirements-cpu.txt" not in argv
        assert constraint == str(image_pins)

    assert image_pins.exists(), f"{image_pins} was not written"
    pins = image_pins.read_text(encoding="utf-8").splitlines()
    assert pins == ["torch==2.14.0+cpu", tpu_pkg, "libtpu==0.0.50"]
    assert all("jax" not in line for line in pins)


def test_cpu_seed_for_tpu_keeps_image_torch_and_disables_autoload(tmp_path):
    env, pip_log, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={
            "ACCELERATOR": "cpu",
            "USE_GPU": "false",
            "SEED_TARGET_ACCELERATOR": "tpu",
        },
        columns_output=TPU_COLUMNS,
    )
    image_pins = Path(env["TMPDIR"]) / "image-pins.txt"
    res = subprocess.run(
        [
            "bash",
            "-c",
            (
                f'source "{LAUNCHER}" '
                '&& printf "AUTOLOAD=%s\\n" "${TORCH_DEVICE_BACKEND_AUTOLOAD:-}" '
                "&& install_workload_requirements"
            ),
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"
    assert "AUTOLOAD=0\n" in res.stdout

    pip_calls = _read_pip_calls(pip_log)
    assert pip_calls, "expected pip3 install calls"
    for argv, constraint in pip_calls:
        assert "requirements-cpu.txt" not in argv
        assert constraint == str(image_pins)

    assert image_pins.exists(), f"{image_pins} was not written"
    pins = image_pins.read_text(encoding="utf-8").splitlines()
    assert pins == ["torch==2.14.0+cpu", "torch-tpu==0.3.0", "libtpu==0.0.50"]
    assert all("jax" not in line for line in pins)


def test_collect_tpu_slice_env_exports_from_module_output(tmp_path):
    env, _, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={
            "ACCELERATOR": "tpu",
            "USE_GPU": "false",
            "RANKS_PER_NODE": "8",
            "JOB_COMPLETION_INDEX": "1",
            "TPU_TOPOLOGY_HINT": "2,2,2,2",
            "TPU_SLICE_ENV_ATTEMPTS": "2",
            "TPU_SLICE_ENV_RETRY_INTERVAL": "0",
        },
    )
    stub_dir = tmp_path / "bin"
    _write_exe(
        stub_dir / "python3",
        f"""#!/bin/bash
if [[ "${{1:-}}" == "-m" && "${{2:-}}" == "torch.tpu.distributed" ]]; then
  printf 'export TORCH_TPU_TOPOLOGY=2,2,2,2\\n'
  printf 'export TORCH_TPU_SLICEBUILDER_ADDRESSES=a:1,b:2\\n'
  printf 'export MASTER_ADDR=x\\n'
  printf 'export MASTER_PORT=29500\\n'
  printf 'export RANK=8\\n'
  printf 'export NODE_RANK=1\\n'
  printf 'export WORLD_SIZE=16\\n'
  exit 0
fi
exec "{sys.executable}" "$@"
""",
    )
    res = subprocess.run(
        [
            "bash",
            "-c",
            (
                f'source "{LAUNCHER}" && collect_tpu_slice_env && '
                'printf "TOPO=%s\\nADDRS=%s\\nDPH=%s\\n'
                "MASTER_ADDR=%s\\nMASTER_PORT=%s\\nRANK=%s\\n"
                'NODE_RANK=%s\\nWORLD_SIZE=%s\\nWORKER_ID=%s\\n" '
                '"${TORCH_TPU_TOPOLOGY:-}" '
                '"${TORCH_TPU_SLICEBUILDER_ADDRESSES:-}" '
                '"${TORCH_TPU_DEVICES_PER_HOST:-}" '
                '"${MASTER_ADDR-<unset>}" '
                '"${MASTER_PORT-<unset>}" '
                '"${RANK-<unset>}" '
                '"${NODE_RANK-<unset>}" '
                '"${WORLD_SIZE-<unset>}" '
                '"${TPU_WORKER_ID:-}"'
            ),
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"
    assert "TOPO=2,2,2,2\n" in res.stdout
    assert "ADDRS=a:1,b:2\n" in res.stdout
    assert "DPH=8\n" in res.stdout
    assert "MASTER_ADDR=<unset>\n" in res.stdout
    assert "MASTER_PORT=<unset>\n" in res.stdout
    assert "RANK=<unset>\n" in res.stdout
    assert "NODE_RANK=<unset>\n" in res.stdout
    assert "WORLD_SIZE=<unset>\n" in res.stdout
    assert "WORKER_ID=1\n" in res.stdout


def test_collect_tpu_slice_env_fails_without_addresses(tmp_path):
    env, _, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={
            "ACCELERATOR": "tpu",
            "USE_GPU": "false",
            "RANKS_PER_NODE": "8",
            "JOB_COMPLETION_INDEX": "0",
            "TPU_TOPOLOGY_HINT": "2,2,2,2",
            "TPU_SLICE_ENV_ATTEMPTS": "2",
            "TPU_SLICE_ENV_RETRY_INTERVAL": "0",
        },
    )
    stub_dir = tmp_path / "bin"
    _write_exe(
        stub_dir / "python3",
        f"""#!/bin/bash
if [[ "${{1:-}}" == "-m" && "${{2:-}}" == "torch.tpu.distributed" ]]; then
  printf 'export TORCH_TPU_TOPOLOGY=2,2,2,2\\n'
  exit 0
fi
exec "{sys.executable}" "$@"
""",
    )
    res = subprocess.run(
        [
            "bash",
            "-c",
            f'source "{LAUNCHER}" && collect_tpu_slice_env',
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode != 0
    assert "failed to derive the TorchTPU slice environment" in res.stderr


def test_tpu_ray_start_args(tmp_path):
    env, _, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={
            "ACCELERATOR": "tpu",
            "RANKS_PER_NODE": "8",
        },
    )
    res = subprocess.run(
        [
            "bash",
            "-c",
            f'source "{LAUNCHER}" && tpu_ray_start_args',
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"
    assert json.loads(res.stdout.strip()) == {"train_slot": 8, "TPU": 8}


def test_tpu_driver_and_checks_disable_backend_autoload(tmp_path):
    env, _, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={
            "ACCELERATOR": "tpu",
            "USE_GPU": "false",
            "JOB_COMPLETION_INDEX": "0",
            "NNODES": "1",
            "RANKS_PER_NODE": "8",
            "TPU_TOPOLOGY_HINT": "2,2,1,2",
            "TPU_SLICE_ENV_ATTEMPTS": "2",
            "TPU_SLICE_ENV_RETRY_INTERVAL": "0",
            "PYTHON_MAIN": "x.py",
            "MODEL_STAGING_ROOT": str(tmp_path / "staging"),
            "MODEL_ID": str(tmp_path / "local-model"),
        },
        columns_output=TPU_COLUMNS,
    )
    stub_dir = tmp_path / "bin"
    python_log = tmp_path / "python_calls.log"
    ray_log = tmp_path / "ray_calls.log"
    _write_exe(stub_dir / "curl", "#!/bin/bash\nexit 0\n")
    _write_exe(stub_dir / "gcloud", "#!/bin/bash\nexit 0\n")
    _write_exe(
        stub_dir / "ray",
        f"""#!/bin/bash
printf '%s\\tAUTOLOAD=%s\\tTOPO=%s\\tADDRS=%s\\tDPH=%s\\tWORKER_ID=%s\\n' \\
  "$*" \\
  "${{TORCH_DEVICE_BACKEND_AUTOLOAD-<unset>}}" \\
  "${{TORCH_TPU_TOPOLOGY-<unset>}}" \\
  "${{TORCH_TPU_SLICEBUILDER_ADDRESSES-<unset>}}" \\
  "${{TORCH_TPU_DEVICES_PER_HOST-<unset>}}" \\
  "${{TPU_WORKER_ID-<unset>}}" \\
  >> "{ray_log}"
exit 0
""",
    )
    _write_exe(
        stub_dir / "python3",
        f"""#!/bin/bash
if [[ "${{1:-}}" == "-m" ]]; then
  tag="-m ${{2:-}}"
else
  tag="${{1:-}}"
fi
printf '%s\\tAUTOLOAD=%s\\n' "$tag" "${{TORCH_DEVICE_BACKEND_AUTOLOAD-<unset>}}" >> "{python_log}"
if [[ "${{1:-}}" == "-m" && "${{2:-}}" == "torch.tpu.distributed" ]]; then
  printf 'export TORCH_TPU_TOPOLOGY=2,2,1,2\\n'
  printf 'export TORCH_TPU_SLICEBUILDER_ADDRESSES=a:1,b:2\\n'
  exit 0
fi
if [[ "${{1:-}}" == "-" && -n "${{RAW_TPU_ENV:-}}" ]]; then
  exec "{sys.executable}" "$@"
fi
exit 0
""",
    )
    res = subprocess.run(
        ["bash", str(LAUNCHER)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"

    python_calls = python_log.read_text(encoding="utf-8").splitlines()
    assert len(python_calls) == 6, f"expected 6 python3 calls, got: {python_calls}"
    dist_calls = [c for c in python_calls if c.startswith("-m torch.tpu.distributed\t")]
    non_dist_calls = [
        c for c in python_calls if not c.startswith("-m torch.tpu.distributed\t")
    ]
    assert len(dist_calls) == 1
    assert dist_calls[0].endswith("\tAUTOLOAD=<unset>")
    assert len(non_dist_calls) == 5
    for call in non_dist_calls:
        assert call.endswith("\tAUTOLOAD=0"), f"missing AUTOLOAD=0 on: {call}"
    assert any(c == "-c\tAUTOLOAD=0" for c in non_dist_calls)

    ray_calls = ray_log.read_text(encoding="utf-8").splitlines()
    start_calls = [c for c in ray_calls if c.startswith("start --head ")]
    assert len(start_calls) == 1, f"unexpected ray calls: {ray_calls}"
    assert '--resources={"train_slot": 8, "TPU": 8}' in start_calls[0]
    assert "\tAUTOLOAD=<unset>\t" in start_calls[0]
    assert "\tTOPO=2,2,1,2\t" in start_calls[0]
    assert "\tADDRS=a:1,b:2\t" in start_calls[0]
    assert "\tDPH=8\t" in start_calls[0]
    assert start_calls[0].endswith("\tWORKER_ID=0")


def test_cpu_seed_for_tpu_passes_autoload_disabled_to_ray_start(tmp_path):
    env, _, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={
            "ACCELERATOR": "cpu",
            "USE_GPU": "false",
            "SEED_TARGET_ACCELERATOR": "tpu",
            "JOB_COMPLETION_INDEX": "0",
            "NNODES": "1",
            "RANKS_PER_NODE": "1",
            "PYTHON_MAIN": "x.py",
            "MODEL_STAGING_ROOT": str(tmp_path / "staging"),
            "MODEL_ID": str(tmp_path / "local-model"),
        },
        columns_output=TPU_COLUMNS,
    )
    stub_dir = tmp_path / "bin"
    ray_log = tmp_path / "ray_calls.log"
    _write_exe(stub_dir / "curl", "#!/bin/bash\nexit 0\n")
    _write_exe(stub_dir / "gcloud", "#!/bin/bash\nexit 0\n")
    _write_exe(stub_dir / "python3", "#!/bin/bash\nexit 0\n")
    _write_exe(
        stub_dir / "ray",
        f"""#!/bin/bash
printf '%s\\tAUTOLOAD=%s\\n' "$*" "${{TORCH_DEVICE_BACKEND_AUTOLOAD-<unset>}}" >> "{ray_log}"
exit 0
""",
    )
    res = subprocess.run(
        ["bash", str(LAUNCHER)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"

    ray_calls = ray_log.read_text(encoding="utf-8").splitlines()
    start_calls = [c for c in ray_calls if c.startswith("start --head ")]
    assert len(start_calls) == 1
    assert start_calls[0].endswith("\tAUTOLOAD=0")
    assert '--resources={"train_slot": 1}' in start_calls[0]


def _setup_vcs_env(
    tmp_path: Path,
    *,
    requirements: str,
    has_git: bool,
    has_apt_get: bool = True,
    apt_exit_code: int = 0,
) -> tuple[dict[str, str], Path]:
    env, _, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        hermetic_path=True,
        extra_env={
            "ACCELERATOR": "tpu",
            "USE_GPU": "false",
            "REQUIREMENTS": requirements,
        },
        columns_output=TPU_COLUMNS,
    )
    stub_dir = tmp_path / "bin"
    trace_log = tmp_path / "trace.log"

    _write_exe(
        stub_dir / "pip3",
        f"""#!/bin/bash
if [[ "$1" == "list" && "$2" == "--format=columns" ]]; then
  printf '{TPU_COLUMNS}'
  exit 0
fi
printf 'pip3 %s\\n' "$*" >> "{trace_log}"
""",
    )
    if has_git:
        _write_exe(stub_dir / "git", "#!/bin/bash\nexit 0\n")
    if has_apt_get:
        chmod_bin = shutil.which("chmod") or "/bin/chmod"
        _write_exe(
            stub_dir / "apt-get",
            f"""#!/bin/bash
printf 'apt-get %s\\n' "$*" >> "{trace_log}"
if [[ "{apt_exit_code}" -ne 0 ]]; then
  exit {apt_exit_code}
fi
if [[ "$1" == "install" ]]; then
  printf '#!/bin/bash\\nexit 0\\n' > "{stub_dir}/git"
  "{chmod_bin}" +x "{stub_dir}/git"
fi
exit 0
""",
        )
    return env, trace_log


@pytest.mark.parametrize(
    "requirements",
    [
        "git+https://github.com/fsspec/gcsfs.git@main",
        "gcsfs @ git+https://github.com/fsspec/gcsfs.git@main",
        "gcsfs@git+https://github.com/fsspec/gcsfs.git@main",
    ],
)
def test_ray_vcs_requirement_installs_git_when_missing(tmp_path, requirements):
    env, trace_log = _setup_vcs_env(
        tmp_path,
        requirements=requirements,
        has_git=False,
    )
    res = _run_install_requirements(env)
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"

    calls = trace_log.read_text(encoding="utf-8").splitlines()
    apt_update_idx = calls.index("apt-get update -qq")
    apt_install_idx = calls.index(
        "apt-get install -y --no-install-recommends git ca-certificates"
    )
    req_pip_indices = [
        i
        for i, c in enumerate(calls)
        if c.startswith("pip3 install --no-cache-dir ") and requirements in c
    ]
    assert apt_update_idx < apt_install_idx
    assert (
        len(req_pip_indices) == 2
    ), f"expected 2 pip3 install calls for REQUIREMENTS, got: {calls}"
    assert apt_install_idx < min(req_pip_indices), f"apt must precede pip: {calls}"


def test_ray_vcs_requirement_skips_apt_when_git_present(tmp_path):
    env, trace_log = _setup_vcs_env(
        tmp_path,
        requirements="git+https://github.com/fsspec/gcsfs.git@main",
        has_git=True,
    )
    res = _run_install_requirements(env)
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"

    calls = trace_log.read_text(encoding="utf-8").splitlines()
    assert not any(c.startswith("apt-get ") for c in calls), f"unexpected apt: {calls}"
    assert any(
        c == "pip3 install --no-cache-dir git+https://github.com/fsspec/gcsfs.git@main"
        for c in calls
    )


@pytest.mark.parametrize(
    "requirements",
    [
        "gcsfs",
        "https://example.invalid/gcsfs.whl",
        "gcsfs==2026.1.0+git123",
    ],
)
def test_ray_non_vcs_requirement_skips_apt_when_git_missing(tmp_path, requirements):
    env, trace_log = _setup_vcs_env(
        tmp_path,
        requirements=requirements,
        has_git=False,
    )
    res = _run_install_requirements(env)
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"

    calls = trace_log.read_text(encoding="utf-8").splitlines()
    assert not any(c.startswith("apt-get ") for c in calls), f"unexpected apt: {calls}"
    assert any(c == f"pip3 install --no-cache-dir {requirements}" for c in calls)


def test_ray_vcs_requirement_fails_clearly_when_apt_install_fails(tmp_path):
    env, trace_log = _setup_vcs_env(
        tmp_path,
        requirements="git+https://github.com/fsspec/gcsfs.git@main",
        has_git=False,
        has_apt_get=True,
        apt_exit_code=100,
    )
    res = _run_install_requirements(env)
    assert res.returncode != 0
    assert "git" in res.stderr.lower()
    calls = trace_log.read_text(encoding="utf-8").splitlines()
    assert not any(
        "git+https://" in c for c in calls
    ), f"pip should not run after apt failure: {calls}"


def test_ray_vcs_requirement_fails_clearly_when_apt_get_missing(tmp_path):
    env, trace_log = _setup_vcs_env(
        tmp_path,
        requirements="git+https://github.com/fsspec/gcsfs.git@main",
        has_git=False,
        has_apt_get=False,
    )
    res = _run_install_requirements(env)
    assert res.returncode != 0
    assert "git" in res.stderr.lower()
    calls = trace_log.read_text(encoding="utf-8").splitlines()
    assert not any(
        "git+https://" in c for c in calls
    ), f"pip should not run when apt-get is missing: {calls}"
