"""Shared Helm binary discovery, chart rendering, and manifest selectors."""

from __future__ import annotations

import os
import shutil
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from gcsfs.tests.perf._common.test_imports import is_ci

EXCLUSIVE_NODE_TERM = {
    "topologyKey": "kubernetes.io/hostname",
    "namespaceSelector": {},
    "labelSelector": {
        "matchLabels": {"gcsfs-macrobench/exclusive-node": "true"},
    },
}

_EXPECTED_API_VERSIONS = {
    "JobSet": "jobset.x-k8s.io/v1alpha2",
    "ConfigMap": "v1",
    "Secret": "v1",
    "Service": "v1",
}


def helm_bin() -> str:
    """Resolve ``helm`` honoring ``HELM_BIN``; fail loudly in CI when absent."""
    import pytest

    env_helm = os.environ.get("HELM_BIN")
    if env_helm:
        resolved = shutil.which(env_helm)
        if not resolved:
            pytest.fail(f"HELM_BIN={env_helm!r} not found or not executable")
        return resolved
    resolved = shutil.which("helm")
    if not resolved:
        if is_ci():
            pytest.fail("helm binary is required in CI (set HELM_BIN or install helm)")
        pytest.skip("helm binary not available")
    return resolved


def render_raw(
    chart_dir: str | os.PathLike[str],
    release: str = "test-rel",
    *,
    values_files: Sequence[str | os.PathLike[str]] = (),
    set_values: Sequence[str] = (),
    set_string: Sequence[str] = (),
    set_literal: Sequence[str] = (),
    set_json: Sequence[str] = (),
    extra_args: Sequence[str] = (),
) -> subprocess.CompletedProcess[str]:
    """Run ``helm template`` in an isolated environment without cluster access.

    Relative ``values_files`` entries found inside ``chart_dir`` resolve against
    ``chart_dir``. Only ``PATH`` is inherited and ``KUBECONFIG`` is pinned to
    ``os.devnull``.
    """
    chart_path = Path(chart_dir)
    cmd = [helm_bin(), "template", release, str(chart_path)]
    for vf in values_files:
        vf_path = Path(vf)
        if not vf_path.is_absolute() and (chart_path / vf_path).exists():
            vf_path = chart_path / vf_path
        cmd.extend(["-f", str(vf_path)])
    for flag, items in (
        ("--set", set_values),
        ("--set-string", set_string),
        ("--set-literal", set_literal),
        ("--set-json", set_json),
    ):
        for value in items:
            cmd.extend([flag, value])
    cmd.extend(extra_args)

    run_env = {"PATH": os.environ.get("PATH", ""), "KUBECONFIG": os.devnull}
    return subprocess.run(cmd, capture_output=True, text=True, timeout=60, env=run_env)


def render(
    chart_dir: str | os.PathLike[str],
    release: str = "test-rel",
    *,
    values_files: Sequence[str | os.PathLike[str]] = (),
    set_values: Sequence[str] = (),
    set_string: Sequence[str] = (),
    set_literal: Sequence[str] = (),
    set_json: Sequence[str] = (),
    extra_args: Sequence[str] = (),
) -> list[dict[str, Any]]:
    """Render a Helm chart, assert success and ``apiVersion``, and return docs."""
    import yaml

    result = render_raw(
        chart_dir,
        release,
        values_files=values_files,
        set_values=set_values,
        set_string=set_string,
        set_literal=set_literal,
        set_json=set_json,
        extra_args=extra_args,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    docs = [doc for doc in yaml.safe_load_all(result.stdout) if doc]
    for doc in docs:
        assert isinstance(
            doc, dict
        ), f"Expected dict document, got {type(doc).__name__}: {doc}"
        api_version = doc.get("apiVersion")
        assert isinstance(api_version, str) and api_version, doc
        expected_api = _EXPECTED_API_VERSIONS.get(doc.get("kind"))
        if expected_api is not None:
            assert api_version == expected_api, doc
    return docs


def jobset(docs: Sequence[dict[str, Any]]) -> dict[str, Any]:
    """Return the sole ``JobSet`` document from rendered manifests."""
    (only,) = [doc for doc in docs if doc.get("kind") == "JobSet"]
    return only


def config_map(docs: Sequence[dict[str, Any]], name_suffix: str) -> dict[str, Any]:
    """Return the sole ``ConfigMap`` whose metadata name ends with ``name_suffix``."""
    (only,) = [
        doc
        for doc in docs
        if doc.get("kind") == "ConfigMap"
        and doc["metadata"]["name"].endswith(name_suffix)
    ]
    return only


def job_spec(js: Mapping[str, Any]) -> dict[str, Any]:
    """Return the first replicated job's ``batch/v1`` Job spec."""
    return js["spec"]["replicatedJobs"][0]["template"]["spec"]


def pod_template(js: Mapping[str, Any]) -> dict[str, Any]:
    """Return the first replicated job's pod template."""
    return job_spec(js)["template"]


def pod_spec(js: Mapping[str, Any]) -> dict[str, Any]:
    """Return the first replicated job's pod spec."""
    return pod_template(js)["spec"]


def container(js: Mapping[str, Any]) -> dict[str, Any]:
    """Return the sole container from a JobSet."""
    (only,) = pod_spec(js)["containers"]
    return only


def container_env(c: Mapping[str, Any]) -> dict[str, str | None]:
    """Map container env var names to their literal ``value`` (or None)."""
    return {entry["name"]: entry.get("value") for entry in c.get("env") or ()}


def required_anti_affinity_terms(ps: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Return required pod anti-affinity terms from a pod spec."""
    affinity = ps.get("affinity") or {}
    return (affinity.get("podAntiAffinity") or {}).get(
        "requiredDuringSchedulingIgnoredDuringExecution"
    ) or []
