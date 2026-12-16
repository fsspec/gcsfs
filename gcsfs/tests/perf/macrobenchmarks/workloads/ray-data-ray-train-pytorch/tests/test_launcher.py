"""Torch-free checks for the Ray workload launcher."""

from __future__ import annotations

import os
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

    tmpdir = tmp_path / "tmp"
    ray_tmpdir = tmp_path / "ray_tmp"
    env = {
        "PATH": f"{stub_dir}:/usr/bin:/bin",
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
