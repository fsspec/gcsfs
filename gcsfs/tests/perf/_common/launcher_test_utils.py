"""Shared hermetic-PATH and CLI-stub helpers for workload ``launcher.sh`` tests."""

from __future__ import annotations

import os
import shlex
import shutil
from pathlib import Path

from gcsfs.tests.perf._common.cloudbuild_helpers import write_exe

_SAFE_TOOLS = (
    "awk",
    "basename",
    "bash",
    "dirname",
    "flock",
    "grep",
    "mkdir",
    "mktemp",
    "mv",
    "rm",
    "sed",
    "sha256sum",
    "tar",
    "test",
    "touch",
)

DEFAULT_PIP_COLUMNS = (
    "Package            Version      Editable project location\\n"
    "------------------ ------------ -------------------------\\n"
    "torch              2.99.0a0+nv  /opt/pytorch/pytorch\\n"
    "nvidia-nccl-cu13   2.30.7\\n"
    "requests           2.0\\n"
)


def build_safe_bin(tmp_path: str | os.PathLike[str]) -> Path:
    """Create ``<tmp_path>/safe_bin`` with symlinks to host POSIX tools.

    ``rm`` is wrapped so attempts to remove ``/var/lib/apt/lists`` (or entries
    beneath it) are silently skipped during hermetic launcher tests.
    """
    safe_bin = Path(tmp_path) / "safe_bin"
    safe_bin.mkdir(parents=True, exist_ok=True)
    for tool in _SAFE_TOOLS:
        resolved = shutil.which(tool)
        if not resolved:
            continue
        dst = safe_bin / tool
        if dst.exists() or dst.is_symlink():
            continue
        if tool == "rm":
            write_exe(
                dst,
                f"""#!/usr/bin/env bash
set -euo pipefail
args=()
end_of_opts=0
has_target=0
for arg in "$@"; do
  if (( ! end_of_opts )); then
    if [[ "$arg" == "--" ]]; then
      end_of_opts=1
      args+=("$arg")
      continue
    elif [[ "$arg" == -* && "$arg" != "-" ]]; then
      args+=("$arg")
      continue
    fi
  fi
  if [[ "$arg" == "/var/lib/apt/lists" || "$arg" == "/var/lib/apt/lists/"* ]]; then
    continue
  fi
  has_target=1
  args+=("$arg")
done
if (( ! has_target )); then
  exit 0
fi
exec {shlex.quote(resolved)} "${{args[@]}}"
""",
            )
        else:
            dst.symlink_to(resolved)
    return safe_bin


def setup_pip_stub(
    bin_dir: str | os.PathLike[str],
    log_path: str | os.PathLike[str],
    *,
    columns_output: str = DEFAULT_PIP_COLUMNS,
) -> Path:
    """Install a ``pip3`` stub recording invocations to ``log_path``.

    Writes ``<argv>\\tPIP_CONSTRAINT=<val>`` lines readable by ``read_pip_calls``.
    """
    log_q = shlex.quote(str(log_path))
    return write_exe(
        Path(bin_dir) / "pip3",
        "#!/usr/bin/env bash\n"
        'if [[ "$1" == "list" && "$2" == "--format=columns" ]]; then\n'
        f"  printf '%b' {shlex.quote(columns_output)}\n"
        "  exit 0\n"
        "fi\n"
        f'printf \'%s\\tPIP_CONSTRAINT=%s\\n\' "$*" "${{PIP_CONSTRAINT:-}}" >> {log_q}\n',
    )


def read_pip_calls(pip_log: str | os.PathLike[str]) -> list[tuple[str, str]]:
    """Parse ``setup_pip_stub`` default log lines into ``(argv, constraint)`` pairs."""
    path = Path(pip_log)
    if not path.exists():
        return []
    calls: list[tuple[str, str]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        argv, _, constraint = line.partition("\tPIP_CONSTRAINT=")
        calls.append((argv, constraint))
    return calls


def make_apt_git_stub(
    bin_dir: str | os.PathLike[str],
    log_path: str | os.PathLike[str],
    *,
    log_prefix: str = "",
    exit_code: int = 0,
) -> Path:
    """Install an ``apt-get`` stub that logs calls and installs a fake ``git``."""
    target_dir = Path(bin_dir)
    chmod_bin = shlex.quote(shutil.which("chmod") or "/bin/chmod")
    git_q = shlex.quote(str(target_dir / "git"))
    log_q = shlex.quote(str(log_path))
    rc = int(exit_code)
    log_stmt = f"printf '%s%s\\n' {shlex.quote(log_prefix)} \"$*\" >> {log_q}"
    return write_exe(
        target_dir / "apt-get",
        "#!/usr/bin/env bash\n"
        f"{log_stmt}\n"
        f"if [[ {rc} -ne 0 ]]; then\n"
        f"  exit {rc}\n"
        "fi\n"
        'if [[ "$1" == "install" ]]; then\n'
        f"  printf '#!/usr/bin/env bash\\nexit 0\\n' > {git_q}\n"
        f"  {chmod_bin} +x {git_q}\n"
        "fi\n"
        "exit 0\n",
    )


__all__ = [
    "DEFAULT_PIP_COLUMNS",
    "build_safe_bin",
    "make_apt_git_stub",
    "read_pip_calls",
    "setup_pip_stub",
    "write_exe",
]
