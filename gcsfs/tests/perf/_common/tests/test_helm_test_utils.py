"""Tests for gcsfs.tests.perf._common.helm_test_utils."""

import shutil
import subprocess

import pytest

from gcsfs.tests.perf._common import helm_test_utils as htu


@pytest.mark.parametrize("ci_value", ["true", "TRUE", "1", " true "])
def test_helm_bin_fails_in_ci_when_missing(monkeypatch, ci_value):
    monkeypatch.delenv("HELM_BIN", raising=False)
    monkeypatch.setenv("CI", ci_value)
    monkeypatch.setattr(shutil, "which", lambda _cmd: None)
    with pytest.raises(pytest.fail.Exception, match="required in CI"):
        htu.helm_bin()


@pytest.mark.parametrize("ci_value", [None, "", "false", "0", "no"])
def test_helm_bin_skips_locally_when_missing(monkeypatch, ci_value):
    monkeypatch.delenv("HELM_BIN", raising=False)
    if ci_value is None:
        monkeypatch.delenv("CI", raising=False)
    else:
        monkeypatch.setenv("CI", ci_value)
    monkeypatch.setattr(shutil, "which", lambda _cmd: None)
    with pytest.raises(pytest.skip.Exception, match="helm binary not available"):
        htu.helm_bin()


def test_helm_bin_honors_and_validates_env_override(monkeypatch, tmp_path):
    fake_helm = tmp_path / "helm"
    fake_helm.write_text("#!/usr/bin/env bash\nexit 0\n")
    fake_helm.chmod(0o755)
    monkeypatch.setenv("HELM_BIN", str(fake_helm))
    monkeypatch.delenv("CI", raising=False)
    assert htu.helm_bin() == str(fake_helm)

    monkeypatch.setenv("HELM_BIN", str(tmp_path / "missing-helm"))
    with pytest.raises(pytest.fail.Exception, match="HELM_BIN"):
        htu.helm_bin()


@pytest.mark.parametrize(
    "pod_spec",
    [
        {},
        {"affinity": None},
        {"affinity": {"podAntiAffinity": None}},
        {
            "affinity": {
                "podAntiAffinity": {
                    "requiredDuringSchedulingIgnoredDuringExecution": None
                }
            }
        },
    ],
)
def test_required_anti_affinity_terms_handles_missing_or_null(pod_spec):
    assert htu.required_anti_affinity_terms(pod_spec) == []


def test_required_anti_affinity_terms_returns_terms():
    pod_spec = {
        "affinity": {
            "podAntiAffinity": {
                "requiredDuringSchedulingIgnoredDuringExecution": [
                    htu.EXCLUSIVE_NODE_TERM
                ]
            }
        }
    }
    assert htu.required_anti_affinity_terms(pod_spec) == [htu.EXCLUSIVE_NODE_TERM]


def test_render_rejects_non_dict_document(monkeypatch):
    monkeypatch.setattr(
        htu,
        "render_raw",
        lambda *_args, **_kwargs: subprocess.CompletedProcess(
            args=["helm"], returncode=0, stdout="- item\n", stderr=""
        ),
    )
    with pytest.raises(AssertionError, match="Expected dict document, got list"):
        htu.render("chart")
