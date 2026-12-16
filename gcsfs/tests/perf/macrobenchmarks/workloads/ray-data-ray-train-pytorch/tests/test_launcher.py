"""Torch-free checks for the Ray workload launcher."""

from __future__ import annotations

import os
import re
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

LAUNCHER = Path(__file__).parents[1] / "helm_chart" / "launcher.sh"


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
    (config_dir / "requirements-cpu.txt").write_text("torch==2.5.0\n", encoding="utf-8")
    (config_dir / "requirements.txt").write_text("ray>=2.40.0\n", encoding="utf-8")

    pip_log = tmp_path / "pip_calls.log"

    _write_exe(
        stub_dir / "pip3",
        f"""#!/bin/bash
if [[ "$1" == "list" && "$2" == "--format=columns" ]]; then
  printf 'Package            Version      Editable project location\\n'
  printf '------------------ ------------ -------------------------\\n'
  printf 'torch              2.99.0a0+nv  /opt/pytorch/pytorch\\n'
  printf 'nvidia-nccl-cu13   2.30.7\\n'
  printf 'requests           2.0\\n'
  exit 0
fi
printf '%s\\tPIP_CONSTRAINT=%s\\n' "$*" "${{PIP_CONSTRAINT:-}}" >> "{pip_log}"
""",
    )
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


def test_launcher_is_valid_bash():
    subprocess.run(["bash", "-n", str(LAUNCHER)], check=True)


def test_hf_model_download_uses_hf_cli():
    # transformers>=5 pulls huggingface_hub>=1, where `huggingface-cli` is a stub
    # that exits 1, so an HF repo MODEL_ID would fail pod startup.
    code = [
        line
        for line in LAUNCHER.read_text().splitlines()
        if not line.lstrip().startswith("#")
    ]
    assert not any("huggingface-cli" in line for line in code)
    assert any(re.search(r'\bhf download "\$MODEL_ID"', line) for line in code)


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


def test_gpu_skips_cpu_requirements_and_pins_image_torch(tmp_path):
    env, pip_log, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=True,
        extra_env={
            "ACCELERATOR": "gpu",
            "USE_GPU": "true",
            "REQUIREMENTS": "gcsfs",
        },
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


def test_cpu_seed_for_gpu_keeps_image_torch(tmp_path):
    env, pip_log, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={
            "ACCELERATOR": "cpu",
            "USE_GPU": "false",
            "SEED_TARGET_ACCELERATOR": "gpu",
        },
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


def test_use_gpu_standalone_pins_image_torch(tmp_path):
    env, pip_log, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=True,
        extra_env={"USE_GPU": "true"},
    )
    image_pins = Path(env["TMPDIR"]) / "image-pins.txt"
    res = _run_install_requirements(env)
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"

    pip_calls = _read_pip_calls(pip_log)
    assert pip_calls, "expected pip3 install calls"
    for argv, constraint in pip_calls:
        assert "requirements-cpu.txt" not in argv
        assert constraint == str(image_pins)


@pytest.mark.skipif(
    os.path.exists("/dev/nvidia0"),
    reason="host has /dev/nvidia0 so missing-device path cannot be triggered",
)
def test_gpu_without_device_fails(tmp_path):
    env, pip_log, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={"ACCELERATOR": "gpu", "USE_GPU": "true"},
    )
    res = _run_install_requirements(env)
    assert res.returncode != 0
    assert "no NVIDIA device" in res.stderr
    assert _read_pip_calls(pip_log) == []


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


def _run_full_launcher_for_model_staging(
    tmp_path: Path,
    *,
    extra_env: dict[str, str],
) -> tuple[subprocess.CompletedProcess[str], Path]:
    env, _, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={
            "ACCELERATOR": "cpu",
            "USE_GPU": "false",
            "JOB_COMPLETION_INDEX": "0",
            "NNODES": "1",
            "RANKS_PER_NODE": "1",
            "PYTHON_MAIN": "x.py",
            "MODEL_ID": "gs://model-bucket/Llama-3.1-8B",
            **extra_env,
        },
    )
    stub_dir = tmp_path / "bin"
    train_env_log = tmp_path / "train_env.log"
    _write_exe(stub_dir / "curl", "#!/bin/bash\nexit 0\n")
    _write_exe(stub_dir / "ray", "#!/bin/bash\nexit 0\n")
    _write_exe(
        stub_dir / "gcloud",
        """#!/bin/bash
if [[ "$1" == "storage" && "$2" == "cp" && "$3" == "-r" ]]; then
  src="$4"
  dest="$5"
  name=$(basename "${src%/}")
  mkdir -p "${dest%/}/$name"
  printf '{"model_type":"llama"}\\n' > "${dest%/}/$name/config.json"
  exit 0
fi
exit 0
""",
    )
    _write_exe(
        stub_dir / "python3",
        f"""#!/bin/bash
if [[ "${{1:-}}" == "-c" ]]; then
  printf 'LOCAL_MODEL_PATH=%s\\n' "${{LOCAL_MODEL_PATH:-}}" > "{train_env_log}"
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
    return res, train_env_log


def test_gcs_model_stages_under_model_staging_root_without_host_cache(tmp_path):
    staging_root = tmp_path / "shm"
    res, train_env_log = _run_full_launcher_for_model_staging(
        tmp_path,
        extra_env={"MODEL_STAGING_ROOT": str(staging_root)},
    )
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"

    expected_model_dir = staging_root / "models" / "Llama-3.1-8B"
    assert (expected_model_dir / "config.json").exists()
    assert (expected_model_dir / ".complete").exists()
    train_env = train_env_log.read_text(encoding="utf-8")
    assert f"LOCAL_MODEL_PATH={expected_model_dir}\n" in train_env


def test_gcs_model_prefers_host_cache_over_model_staging_root(tmp_path):
    host_cache = tmp_path / "host-cache"
    staging_root = tmp_path / "shm"
    res, train_env_log = _run_full_launcher_for_model_staging(
        tmp_path,
        extra_env={
            "HOST_CACHE_PATH": str(host_cache),
            "MODEL_STAGING_ROOT": str(staging_root),
        },
    )
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"

    expected_model_dir = host_cache / "models" / "Llama-3.1-8B"
    assert (expected_model_dir / "config.json").exists()
    assert (expected_model_dir / ".complete").exists()
    assert not staging_root.exists()
    train_env = train_env_log.read_text(encoding="utf-8")
    assert f"LOCAL_MODEL_PATH={expected_model_dir}\n" in train_env


def test_model_root_falls_back_to_workload_when_unset(tmp_path):
    env, _, _ = _setup_launcher_env(
        tmp_path,
        include_nvidia_smi=False,
        extra_env={
            "ACCELERATOR": "cpu",
            "USE_GPU": "false",
            "JOB_COMPLETION_INDEX": "0",
            "NNODES": "1",
            "RANKS_PER_NODE": "1",
            "PYTHON_MAIN": "x.py",
            "MODEL_ID": "gs://model-bucket/Llama-3.1-8B",
        },
    )
    stub_dir = tmp_path / "bin"
    real_mkdir = shutil.which("mkdir")
    assert real_mkdir is not None
    model_root_log = tmp_path / "model_root.log"
    _write_exe(stub_dir / "curl", "#!/bin/bash\nexit 0\n")
    _write_exe(stub_dir / "gcloud", "#!/bin/bash\nexit 0\n")
    _write_exe(stub_dir / "python3", "#!/bin/bash\nexit 0\n")
    _write_exe(
        stub_dir / "mkdir",
        f"""#!/bin/bash
for arg in "$@"; do
  if [[ "$arg" == /workload/* ]]; then
    printf '%s\\n' "$arg" > "{model_root_log}"
    exit 42
  fi
done
exec "{real_mkdir}" "$@"
""",
    )

    res = subprocess.run(
        ["bash", str(LAUNCHER)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 42, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"
    assert model_root_log.read_text(encoding="utf-8").strip() == "/workload/models"
