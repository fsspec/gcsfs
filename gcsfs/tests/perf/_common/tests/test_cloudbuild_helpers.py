"""Unit tests for Cloud Build substitution validation and rendering helpers."""

import pytest

from gcsfs.tests.perf._common.cloudbuild_helpers import (
    assert_valid_cloudbuild_substitutions,
    render_cloudbuild,
)


def test_render_cloudbuild_single_pass_and_unknown_rejection():
    rendered = render_cloudbuild(
        "$$LITERAL ${_A} ${_B}",
        {"_A": "${_B} $$X", "_B": "ok"},
    )
    assert rendered == "$LITERAL ${_B} $$X ok"

    with pytest.raises(KeyError, match=r"\$\{_MISSING\}"):
        render_cloudbuild("${_MISSING}", {})


@pytest.mark.parametrize("bad_arg", ["echo $UNBRACED", "echo ${_FOO:-default}"])
def test_assert_valid_cloudbuild_substitutions_rejects_invalid_forms(bad_arg):
    doc = {
        "substitutions": {"_FOO": "bar"},
        "steps": [{"id": "s1", "name": "bash", "args": ["-c", bad_arg]}],
    }
    with pytest.raises(AssertionError, match="unknown Cloud Build substitution"):
        assert_valid_cloudbuild_substitutions(doc)
