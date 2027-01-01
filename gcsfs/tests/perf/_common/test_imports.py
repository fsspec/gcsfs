"""Import optional test dependencies, failing loudly in CI instead of skipping."""

from __future__ import annotations

import importlib
import os
from types import ModuleType


def is_ci() -> bool:
    """Return True when ``CI`` is explicitly enabled (``true`` or ``1``)."""
    return os.environ.get("CI", "").strip().lower() in ("true", "1")


def import_optional(modname: str) -> ModuleType:
    """Import ``modname``; fail loudly in CI, skip locally."""
    if is_ci():
        return importlib.import_module(modname)
    import pytest

    return pytest.importorskip(modname)
