"""Shared Cloud Build YAML contract and shell-stub helpers for perf tests."""

from __future__ import annotations

import os
import re
import shlex
import sys
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[4]

CLOUDBUILD_BUILTINS = frozenset(
    {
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
)

# Matches escaped `$$`, arbitrary braced `${...}` (including invalid expressions
# like `${_FOO:-default}` or `${foo}` that Cloud Build rejects), and unbraced `$VAR`.
_CLOUDBUILD_SUB_RE = re.compile(r"\$\$|\$(?:\{([^}]*)\}|([A-Z_][A-Z0-9_]*))")


def load_yaml(path: str | os.PathLike[str]) -> Any:
    """Load a YAML file using ``yaml.safe_load``."""
    import yaml

    return yaml.safe_load(Path(path).read_text(encoding="utf-8"))


def render_cloudbuild(
    text: str,
    subs: Mapping[str, object] | Iterable[tuple[str, object]] = (),
) -> str:
    """Perform single-pass Cloud Build substitution expansion on ``text``.

    ``$$`` collapses to a literal ``$`` without re-expanding substituted values.
    Unknown or unescaped substitutions raise ``KeyError``.
    """
    mapping = dict(subs)

    def _replace(match: re.Match[str]) -> str:
        if match.group(0) == "$$":
            return "$"
        name = match.group(1) if match.group(1) is not None else match.group(2)
        if name in mapping:
            return str(mapping[name])
        raise KeyError(
            f"Unescaped or unknown Cloud Build substitution: {match.group(0)}"
        )

    return _CLOUDBUILD_SUB_RE.sub(_replace, text)


def assert_valid_cloudbuild_substitutions(
    doc: Mapping[str, Any],
    *,
    extra_allowed: Iterable[str] = (),
) -> None:
    """Assert every unescaped substitution in substituted Cloud Build fields is known.

    Checks ``name``, ``entrypoint``, ``dir``, ``args``, and ``env`` on each step
    (excluding ``script``, which Cloud Build does not template-substitute), plus
    ``options.pool.name``.
    """
    allowed = (
        set(doc.get("substitutions") or {}) | CLOUDBUILD_BUILTINS | set(extra_allowed)
    )
    fields: list[tuple[str, str]] = []
    for step in doc["steps"]:
        step_id = step.get("id", "<unnamed>")
        for field in ("name", "entrypoint", "dir"):
            if step.get(field) is not None:
                fields.append((f"step {step_id!r} {field}", str(step[field])))
        for arg in step.get("args") or ():
            fields.append((f"step {step_id!r} arg", str(arg)))
        for entry in step.get("env") or ():
            fields.append((f"step {step_id!r} env", str(entry)))
    pool_name = ((doc.get("options") or {}).get("pool") or {}).get("name")
    if pool_name is not None:
        fields.append(("options.pool.name", str(pool_name)))

    for label, text in fields:
        for match in _CLOUDBUILD_SUB_RE.finditer(text):
            name = match.group(1) if match.group(1) is not None else match.group(2)
            if name is not None:
                assert (
                    name in allowed
                ), f"{label} has unknown Cloud Build substitution {match.group(0)!r}"


def assert_valid_cloudbuild_dag(doc: Mapping[str, Any]) -> None:
    """Assert step IDs are present/unique and ``waitFor`` only targets earlier steps."""
    seen: set[str] = set()
    for step in doc["steps"]:
        step_id = step.get("id")
        assert (
            step_id and step_id not in seen
        ), f"duplicate or missing step id: {step_id!r}"
        wait_for = step.get("waitFor")
        if wait_for is not None:
            assert isinstance(
                wait_for, list
            ), f"step {step_id!r} waitFor must be a list, got {type(wait_for).__name__}"
            if "-" in wait_for:
                assert wait_for == [
                    "-"
                ], f"step {step_id!r} waitFor cannot combine '-' with other deps: {wait_for!r}"
            for dep in wait_for:
                if dep != "-":
                    assert dep in seen, (
                        f"step {step_id!r} waits for {dep!r}, "
                        "which is not defined earlier in steps"
                    )
        seen.add(step_id)


def write_exe(path: str | os.PathLike[str], body: str) -> Path:
    """Write ``body`` to ``path`` with mode ``0o755`` and return the ``Path``."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(body, encoding="utf-8")
    target.chmod(0o755)
    return target


def install_bin(tmp_path: str | os.PathLike[str], name: str, body: str) -> Path:
    """Install executable stub ``<tmp_path>/bin/<name>`` and return ``bin_dir``.

    Prepends ``#!/usr/bin/env bash`` when ``body`` does not start with ``#!``.
    """
    bin_dir = Path(tmp_path) / "bin"
    script = body if body.startswith("#!") else f"#!/usr/bin/env bash\n{body}"
    write_exe(bin_dir / name, script)
    return bin_dir


def clean_env(**overrides: str) -> dict[str, str]:
    """Return a minimal environment containing only ``PATH`` plus ``overrides``."""
    return {"PATH": os.environ["PATH"], **overrides}


def install_no_python_stubs(bin_dir: str | os.PathLike[str]) -> Path:
    """Install failing stubs for ``python``, ``python3``, ``pip``, and ``pip3``."""
    target_dir = Path(bin_dir)
    for tool in ("python", "python3", "pip", "pip3"):
        write_exe(
            target_dir / tool,
            "#!/usr/bin/env bash\n"
            f'echo "{tool} is not in the cloud-sdk image" >&2\n'
            "exit 127\n",
        )
    return target_dir


def write_argv_logger(
    bin_dir: str | os.PathLike[str],
    name: str,
    log_path: str | os.PathLike[str],
    *,
    jsonl: bool = False,
    prefix: Sequence[str] = (),
    extra_body: str = "",
) -> Path:
    """Write an executable stub that appends its argv to ``log_path``.

    Does not pre-create ``log_path`` so tests can assert absence when uncalled.
    When ``jsonl`` is True, appends one JSON list per invocation (prefixed by
    ``prefix``); otherwise appends one space-joined line via bash.
    """
    log_str = str(log_path)
    prefix_list = list(prefix)
    tail = (
        extra_body
        if (not extra_body or extra_body.endswith("\n"))
        else f"{extra_body}\n"
    )

    if jsonl:
        if tail:
            raise ValueError("write_argv_logger does not support extra_body with jsonl")
        code = (
            "import json, sys\n"
            f"with open({log_str!r}, 'a', encoding='utf-8') as f:\n"
            f"    f.write(json.dumps({prefix_list!r} + sys.argv[1:]) + '\\n')\n"
        )
        script = (
            "#!/usr/bin/env bash\n"
            f'exec {shlex.quote(sys.executable)} -c {shlex.quote(code)} "$@"\n'
        )
    else:
        if prefix_list:
            raise ValueError("write_argv_logger only supports prefix with jsonl=True")
        script = f"#!/usr/bin/env bash\nprintf '%s\\n' \"$*\" >> {shlex.quote(log_str)}\n{tail}"

    return write_exe(Path(bin_dir) / name, script)


def write_env_file(path: str | os.PathLike[str], values: Mapping[str, object]) -> Path:
    """Write shell-quoted ``export KEY=VALUE`` lines to ``path``."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    content = "".join(
        f"export {key}={shlex.quote(str(value))}\n" for key, value in values.items()
    )
    target.write_text(content, encoding="utf-8")
    return target
