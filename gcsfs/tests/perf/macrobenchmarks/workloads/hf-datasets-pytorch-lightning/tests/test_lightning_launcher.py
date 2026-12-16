"""Tests for hf-datasets-pytorch-lightning/helm_chart/launcher.sh."""

from __future__ import annotations

import os
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

WORKLOAD_DIR = Path(__file__).resolve().parents[1]
LAUNCHER = WORKLOAD_DIR / "helm_chart" / "launcher.sh"


def _write_exe(path: Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _setup_launcher_env(
    tmp_path: Path,
    *,
    include_nvidia_smi: bool = True,
    extra_env: dict[str, str] | None = None,
) -> tuple[dict[str, str], Path, Path]:
    stub_dir = tmp_path / "bin"
    stub_dir.mkdir()
    config_dir = tmp_path / "configs"
    config_dir.mkdir()
    (config_dir / "requirements.txt").write_text("datasets>=5.2.0\n", encoding="utf-8")

    pip_log = tmp_path / "pip_calls.log"
    torchrun_env_log = tmp_path / "torchrun_env.log"

    _write_exe(
        stub_dir / "pip3",
        f"""#!/bin/bash
if [[ "$1" == "list" && "$2" == "--format=columns" ]]; then
  printf 'Package             Version        Editable project location\\n'
  printf -- '------------------- -------------- -------------------------\\n'
  printf 'torch               2.99.0a0+nv    /opt/pytorch\\n'
  printf 'nvidia-nccl-cu13    2.30.7\\n'
  printf 'requests            2.0\\n'
  exit 0
fi
printf '%s\\tPIP_CONSTRAINT=%s\\n' "$*" "${{PIP_CONSTRAINT:-}}" >> "{pip_log}"
""",
    )
    _write_exe(
        stub_dir / "torchrun",
        f"""#!/bin/bash
printf 'NCCL_DEBUG=%s\\n' "${{NCCL_DEBUG:-}}" > "{torchrun_env_log}"
printf 'LOCAL_MODEL_PATH=%s\\n' "${{LOCAL_MODEL_PATH:-}}" >> "{torchrun_env_log}"
printf 'ARGS=%s\\n' "$*" >> "{torchrun_env_log}"
""",
    )
    for name in ("gcloud", "curl"):
        _write_exe(stub_dir / name, "#!/bin/bash\nexit 0\n")
    if include_nvidia_smi:
        _write_exe(stub_dir / "nvidia-smi", "#!/bin/bash\nexit 0\n")

    if include_nvidia_smi or shutil.which("nvidia-smi") is None:
        path_val = f"{stub_dir}:/usr/bin:/bin"
    else:
        # Hermetic PATH without the host's nvidia-smi binary.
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
            "touch",
        ):
            resolved = shutil.which(tool)
            if resolved:
                (safe_bin / tool).symlink_to(resolved)
        path_val = f"{stub_dir}:{safe_bin}"

    env = {
        "PATH": path_val,
        "HOME": str(tmp_path),
        "TMPDIR": str(tmp_path),
        "JOB_COMPLETION_INDEX": "0",
        "NNODES": "1",
        "MASTER_ADDR": "localhost",
        "MASTER_PORT": "1",
        "PYTHON_MAIN": "x.py",
        "MODEL_ID": str(tmp_path / "local-model"),
        "WORKLOAD_CONFIG_DIR": str(config_dir),
    }
    if extra_env:
        env.update(extra_env)
    return env, pip_log, torchrun_env_log


def _read_pip_calls(pip_log: Path) -> list[tuple[str, str]]:
    if not pip_log.exists():
        return []
    calls = []
    for line in pip_log.read_text(encoding="utf-8").splitlines():
        argv, _, constraint = line.partition("\tPIP_CONSTRAINT=")
        calls.append((argv, constraint))
    return calls


def test_gpu_launcher_pins_image_torch_and_skips_cpu_index(tmp_path):
    image_pins = tmp_path / "image-pins.txt"
    env, pip_log, torchrun_env_log = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=True,
        extra_env={"ACCELERATOR": "gpu", "REQUIREMENTS": "gcsfs"},
    )
    res = subprocess.run(
        ["bash", str(LAUNCHER)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"

    pip_calls = _read_pip_calls(pip_log)
    assert pip_calls, "expected pip3 install calls"
    for argv, constraint in pip_calls:
        assert "download.pytorch.org/whl/cpu" not in argv
        assert constraint == str(image_pins)

    assert image_pins.exists(), f"{image_pins} was not written"
    pins = image_pins.read_text(encoding="utf-8").splitlines()
    assert pins == ["torch==2.99.0a0+nv", "nvidia-nccl-cu13==2.30.7"]
    assert all(" @ " not in line for line in pins)

    torchrun_env = torchrun_env_log.read_text(encoding="utf-8")
    assert "NCCL_DEBUG=WARN" in torchrun_env


def test_cpu_seed_for_gpu_keeps_image_torch(tmp_path):
    image_pins = tmp_path / "image-pins.txt"
    env, pip_log, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={"ACCELERATOR": "cpu", "SEED_TARGET_ACCELERATOR": "gpu"},
    )
    res = subprocess.run(
        ["bash", str(LAUNCHER)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"

    pip_calls = _read_pip_calls(pip_log)
    assert pip_calls, "expected pip3 install calls"
    for argv, constraint in pip_calls:
        assert "download.pytorch.org/whl/cpu" not in argv
        assert constraint == str(image_pins)

    assert image_pins.exists(), f"{image_pins} was not written"
    pins = image_pins.read_text(encoding="utf-8").splitlines()
    assert pins == ["torch==2.99.0a0+nv", "nvidia-nccl-cu13==2.30.7"]


def test_cpu_launcher_installs_cpu_torch_unchanged(tmp_path):
    image_pins = tmp_path / "image-pins.txt"
    env, pip_log, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={"ACCELERATOR": "cpu"},
    )
    res = subprocess.run(
        ["bash", str(LAUNCHER)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"

    pip_calls = _read_pip_calls(pip_log)
    assert pip_calls, "expected pip3 install calls"
    first_argv, first_constraint = pip_calls[0]
    assert (
        first_argv
        == "install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu torch"
    )
    assert first_constraint == ""
    assert (
        pip_calls[1][0]
        == f"install --no-cache-dir -r {env['WORKLOAD_CONFIG_DIR']}/requirements.txt"
    )
    assert not image_pins.exists()


@pytest.mark.skipif(
    os.path.exists("/dev/nvidia0"),
    reason="host has /dev/nvidia0 so missing-device path cannot be triggered",
)
def test_gpu_launcher_fails_without_nvidia_device(tmp_path):
    env, pip_log, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={"ACCELERATOR": "gpu"},
    )
    res = subprocess.run(
        ["bash", str(LAUNCHER)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert res.returncode != 0
    assert "no NVIDIA device" in res.stderr
    assert _read_pip_calls(pip_log) == []


def test_gcs_model_stages_under_model_staging_root_without_host_cache(tmp_path):
    staging_root = tmp_path / "shm"
    env, _, torchrun_env_log = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={
            "ACCELERATOR": "cpu",
            "MODEL_ID": "gs://model-bucket/Llama-3.1-8B",
            "MODEL_STAGING_ROOT": str(staging_root),
        },
    )
    _write_exe(
        tmp_path / "bin" / "gcloud",
        """#!/bin/bash
if [[ "$1" == "storage" && "$2" == "cp" && "$3" == "-r" ]]; then
  src="$4"
  dest="$5"
  name=$(basename "${src%/}")
  mkdir -p "${dest%/}/$name"
  printf '{"model_type":"llama"}\n' > "${dest%/}/$name/config.json"
  exit 0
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
        timeout=60,
    )
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"

    expected_model_dir = staging_root / "Llama-3.1-8B"
    assert (expected_model_dir / "config.json").exists()
    assert (expected_model_dir / ".complete").exists()
    torchrun_env = torchrun_env_log.read_text(encoding="utf-8")
    assert f"LOCAL_MODEL_PATH={expected_model_dir}\n" in torchrun_env


def test_gcs_model_prefers_host_cache_over_model_staging_root(tmp_path):
    host_cache = tmp_path / "host-cache"
    staging_root = tmp_path / "shm"
    env, _, torchrun_env_log = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={
            "ACCELERATOR": "cpu",
            "MODEL_ID": "gs://model-bucket/Llama-3.1-8B",
            "HOST_CACHE_PATH": str(host_cache),
            "MODEL_STAGING_ROOT": str(staging_root),
        },
    )
    _write_exe(
        tmp_path / "bin" / "gcloud",
        """#!/bin/bash
if [[ "$1" == "storage" && "$2" == "cp" && "$3" == "-r" ]]; then
  src="$4"
  dest="$5"
  name=$(basename "${src%/}")
  mkdir -p "${dest%/}/$name"
  printf '{"model_type":"llama"}\n' > "${dest%/}/$name/config.json"
  exit 0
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
        timeout=60,
    )
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"

    expected_model_dir = host_cache / "Llama-3.1-8B"
    assert (expected_model_dir / "config.json").exists()
    assert (expected_model_dir / ".complete").exists()
    assert not staging_root.exists()
    torchrun_env = torchrun_env_log.read_text(encoding="utf-8")
    assert f"LOCAL_MODEL_PATH={expected_model_dir}\n" in torchrun_env
