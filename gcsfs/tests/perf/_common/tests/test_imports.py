"""Tests for gcsfs.tests.perf._common.test_imports."""

import pytest

from gcsfs.tests.perf._common.test_imports import import_optional


@pytest.mark.parametrize("ci_value", ["true", "TRUE", " true ", "1"])
def test_import_optional_fails_in_ci(monkeypatch, ci_value):
    missing_mod = "_gcsfs_nonexistent_optional_dep_xyz"
    monkeypatch.setenv("CI", ci_value)
    with pytest.raises(ModuleNotFoundError):
        import_optional(missing_mod)


@pytest.mark.parametrize("ci_value", [None, "", "false", "0", "no"])
def test_import_optional_skips_locally(monkeypatch, ci_value):
    missing_mod = "_gcsfs_nonexistent_optional_dep_xyz"
    if ci_value is None:
        monkeypatch.delenv("CI", raising=False)
    else:
        monkeypatch.setenv("CI", ci_value)
    with pytest.raises(pytest.skip.Exception):
        import_optional(missing_mod)
