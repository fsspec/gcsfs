"""Tests for .github/workflows/bump-jobset.yml."""

import hashlib
import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[4]
WORKFLOW_PATH = REPO / ".github/workflows/bump-jobset.yml"
TARGET_RELPATHS = (
    "cloudbuild/macrobenchmarks/scripts/lib.sh",
    "cloudbuild/macrobenchmarks/macrobenchmarks-cloudbuild.yaml",
    "cloudbuild/macrobenchmarks/README.md",
)

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")

GH_STUB = r"""#!/usr/bin/env python3
import json, os, sys
with open(os.environ["STUB_LOG"], "a") as f:
    f.write("gh " + " ".join(sys.argv[1:]) + "\n")
if os.environ.get("STUB_GH_JSONL"):
    with open(os.environ["STUB_GH_JSONL"], "a") as f:
        f.write(json.dumps(sys.argv[1:]) + "\n")
if os.environ.get("STUB_GH_FAIL"):
    sys.stderr.write("gh api failure\n")
    sys.exit(1)
args = sys.argv[1:]
if "releases?per_page=100" in " ".join(args):
    sys.stdout.write(open(os.environ["STUB_RELEASES_JSON"]).read())
elif any("/releases/tags/" in a for a in args):
    sys.stdout.write(open(os.environ["STUB_TAG_JSON"]).read())
elif any("/pulls?" in a for a in args):
    sys.stdout.write(os.environ.get("STUB_EXISTING_PR", ""))
elif args[:2] == ["pr", "create"]:
    sys.stdout.write("https://github.com/fsspec/gcsfs/pull/12345\n")
else:
    sys.stderr.write(f"unexpected gh call: {args}\n")
    sys.exit(2)
"""

CURL_STUB = r"""#!/usr/bin/env bash
echo "curl $*" >> "$STUB_LOG"
out=""
while [[ $# -gt 0 ]]; do
  if [[ "$1" == "-o" ]]; then
    out="$2"
    shift 2
    continue
  fi
  shift
done
cp "$STUB_MANIFEST" "$out"
"""


def _load_workflow():
    return yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8"))


def _step_script(name):
    wf = _load_workflow()
    (step,) = [s for s in wf["jobs"]["bump"]["steps"] if s.get("name") == name]
    return step["run"]


def _setup_workspace(
    tmp_path, releases_pages, tag_payload, manifest_bytes=b"kind: JobSet\n"
):
    ws = tmp_path / "repo"
    for rel in TARGET_RELPATHS:
        dst = ws / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPO / rel, dst)

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in {"gh": GH_STUB, "curl": CURL_STUB}.items():
        stub = bin_dir / name
        stub.write_text(body, encoding="utf-8")
        stub.chmod(0o755)

    manifest = tmp_path / "manifests.yaml"
    manifest.write_bytes(manifest_bytes)
    releases_file = tmp_path / "releases.json"
    releases_file.write_text(
        "".join(json.dumps(page) for page in releases_pages), encoding="utf-8"
    )
    tag_file = tmp_path / "tag.json"
    tag_file.write_text(json.dumps(tag_payload), encoding="utf-8")
    gh_out = tmp_path / "github_output"
    gh_out.write_text("", encoding="utf-8")
    log = tmp_path / "calls.log"
    log.write_text("", encoding="utf-8")
    scratch = tmp_path / "tmp"
    scratch.mkdir()

    env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "TMPDIR": str(scratch),
        "GITHUB_OUTPUT": str(gh_out),
        "STUB_LOG": str(log),
        "STUB_MANIFEST": str(manifest),
        "STUB_RELEASES_JSON": str(releases_file),
        "STUB_TAG_JSON": str(tag_file),
    }
    return ws, env, gh_out, log, scratch


def _snapshot(ws):
    return {rel: (ws / rel).read_text(encoding="utf-8") for rel in TARGET_RELPATHS}


def _pinned_version():
    lib = (REPO / "cloudbuild/macrobenchmarks/scripts/lib.sh").read_text(
        encoding="utf-8"
    )
    return re.search(r'^JOBSET_PINNED_VERSION="([^"]+)"', lib, re.M).group(1)


def test_workflow_security_and_structure():
    wf = _load_workflow()
    triggers = wf.get("on", wf.get(True))
    assert set(triggers) == {"schedule", "workflow_dispatch"}
    assert wf["permissions"] == {"contents": "read"}

    bump = wf["jobs"]["bump"]
    assert bump["if"] == "github.repository == 'fsspec/gcsfs'"
    assert isinstance(bump["timeout-minutes"], int) and bump["timeout-minutes"] > 0
    assert bump["permissions"] == {"contents": "write", "pull-requests": "write"}

    for step in bump["steps"]:
        if "uses" in step:
            assert re.search(r"@[0-9a-f]{40}$", step["uses"]), step["uses"]
        if "run" in step:
            assert "github.event." not in step["run"], step["name"]


def test_update_pin_bumps_to_latest_stable_in_same_major(tmp_path):
    current = _pinned_version()
    major = int(current[1:].split(".")[0])
    target = f"v{major}.99.1"
    manifest = b"apiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\n"
    sha = hashlib.sha256(manifest).hexdigest()
    pages = [
        [
            {"tag_name": f"v{major + 1}.0.0", "draft": False, "prerelease": False},
            {"tag_name": f"v{major}.100.0", "draft": True, "prerelease": False},
            {"tag_name": f"v{major}.100.0-rc.1", "draft": False, "prerelease": True},
            {
                "tag_name": f"v{major}.\u0661\u0660\u0660.0",
                "draft": False,
                "prerelease": False,
            },
        ],
        [
            {"tag_name": target, "draft": False, "prerelease": False},
            {"tag_name": current, "draft": False, "prerelease": False},
        ],
    ]
    tag_payload = {
        "tag_name": target,
        "assets": [{"name": "manifests.yaml", "digest": f"sha256:{sha}"}],
    }
    ws, env, gh_out, log, scratch = _setup_workspace(
        tmp_path, pages, tag_payload, manifest
    )

    proc = subprocess.run(
        ["bash", "-c", _step_script("Update the pin")],
        cwd=ws,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert gh_out.read_text(encoding="utf-8").strip() == f"version={target}"
    assert list(scratch.iterdir()) == []

    snap = _snapshot(ws)
    assert f'JOBSET_PINNED_VERSION="{target}"' in snap[TARGET_RELPATHS[0]]
    assert f'JOBSET_PINNED_SHA256="{sha}"' in snap[TARGET_RELPATHS[0]]
    assert f'  _JOBSET_VERSION: "{target}"' in snap[TARGET_RELPATHS[1]]
    assert f"| `_JOBSET_VERSION` | `{target}` |" in snap[TARGET_RELPATHS[2]]

    calls = log.read_text(encoding="utf-8").splitlines()
    assert any(
        f"repos/kubernetes-sigs/jobset/releases/tags/{target}" in c for c in calls
    )
    (curl_call,) = [c for c in calls if c.startswith("curl ")]
    for flag in (
        "--proto =https",
        "--proto-redir =https",
        "--connect-timeout 15",
        "--max-time 60",
        "--retry 3",
        "--retry-max-time 120",
        f"https://github.com/kubernetes-sigs/jobset/releases/download/{target}/manifests.yaml",
    ):
        assert flag in curl_call


def test_update_pin_noop_when_already_latest_in_major(tmp_path):
    current = _pinned_version()
    major = int(current[1:].split(".")[0])
    pages = [
        [
            {"tag_name": f"v{major + 1}.0.0", "draft": False, "prerelease": False},
            {"tag_name": current, "draft": False, "prerelease": False},
        ]
    ]
    ws, env, gh_out, log, _ = _setup_workspace(tmp_path, pages, {})
    before = _snapshot(ws)

    proc = subprocess.run(
        ["bash", "-c", _step_script("Update the pin")],
        cwd=ws,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert gh_out.read_text(encoding="utf-8") == ""
    assert _snapshot(ws) == before
    assert not any(c.startswith("curl ") for c in log.read_text().splitlines())


@pytest.mark.parametrize(
    "assets",
    [
        pytest.param(
            [{"name": "manifests.yaml", "digest": "sha256:" + "0" * 64}],
            id="digest-mismatch",
        ),
        pytest.param([{"name": "manifests.yaml"}], id="missing-digest"),
        pytest.param(
            [{"name": "manifests.yaml", "digest": "sha256:not-hex"}],
            id="malformed-digest",
        ),
        pytest.param(
            [
                {"name": "manifests.yaml", "digest": "sha256:" + "a" * 64},
                {"name": "manifests.yaml", "digest": "sha256:" + "a" * 64},
            ],
            id="duplicate-asset",
        ),
    ],
)
def test_update_pin_rejects_bad_digest_without_modifying_files(tmp_path, assets):
    current = _pinned_version()
    major = int(current[1:].split(".")[0])
    target = f"v{major}.99.2"
    pages = [[{"tag_name": target, "draft": False, "prerelease": False}]]
    ws, env, gh_out, _, scratch = _setup_workspace(
        tmp_path, pages, {"tag_name": target, "assets": assets}
    )
    before = _snapshot(ws)

    proc = subprocess.run(
        ["bash", "-c", _step_script("Update the pin")],
        cwd=ws,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert proc.returncode != 0
    assert gh_out.read_text(encoding="utf-8") == ""
    assert _snapshot(ws) == before
    assert list(scratch.iterdir()) == []


def test_update_pin_fails_when_readme_row_missing(tmp_path):
    current = _pinned_version()
    major = int(current[1:].split(".")[0])
    target = f"v{major}.99.3"
    manifest = b"kind: JobSet\n"
    sha = hashlib.sha256(manifest).hexdigest()
    ws, env, gh_out, _, _ = _setup_workspace(
        tmp_path,
        [[{"tag_name": target, "draft": False, "prerelease": False}]],
        {
            "tag_name": target,
            "assets": [{"name": "manifests.yaml", "digest": f"sha256:{sha}"}],
        },
        manifest,
    )
    (ws / TARGET_RELPATHS[2]).write_text("# unrelated readme\n", encoding="utf-8")

    proc = subprocess.run(
        ["bash", "-c", _step_script("Update the pin")],
        cwd=ws,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert proc.returncode != 0
    assert gh_out.read_text(encoding="utf-8") == ""


def test_open_pr_skips_when_pr_already_exists(tmp_path):
    ws, env, _, log, _ = _setup_workspace(tmp_path, [], {})
    git_stub = tmp_path / "bin" / "git"
    git_stub.write_text('#!/usr/bin/env bash\necho "unexpected git $*" >&2\nexit 9\n')
    git_stub.chmod(0o755)
    env.update(
        {
            "VERSION": "v0.99.1",
            "GITHUB_REPOSITORY": "fsspec/gcsfs",
            "GITHUB_REPOSITORY_OWNER": "fsspec",
            "STUB_EXISTING_PR": "999\n",
        }
    )

    proc = subprocess.run(
        ["bash", "-c", _step_script("Open a pull request")],
        cwd=ws,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "PR #999" in proc.stdout
    (call,) = log.read_text(encoding="utf-8").splitlines()
    assert (
        "repos/fsspec/gcsfs/pulls?head=fsspec:automation/bump-jobset-v0.99.1&state=all"
        in call
    )


def test_open_pr_fails_without_git_calls_when_lookup_fails(tmp_path):
    ws, env, _, _, _ = _setup_workspace(tmp_path, [], {})
    git_stub = tmp_path / "bin" / "git"
    git_stub.write_text('#!/usr/bin/env bash\necho "unexpected git $*" >&2\nexit 9\n')
    git_stub.chmod(0o755)
    env.update(
        {
            "VERSION": "v0.99.1",
            "GITHUB_REPOSITORY": "fsspec/gcsfs",
            "GITHUB_REPOSITORY_OWNER": "fsspec",
            "STUB_GH_FAIL": "1",
        }
    )

    proc = subprocess.run(
        ["bash", "-c", _step_script("Open a pull request")],
        cwd=ws,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert proc.returncode != 0
    assert "unexpected git" not in proc.stderr


def test_open_pr_commits_all_three_files_and_opens_pr(tmp_path):
    ws, env, _, _, _ = _setup_workspace(tmp_path, [], {})
    git_log = tmp_path / "git.jsonl"
    gh_log = tmp_path / "gh.jsonl"
    git_stub = tmp_path / "bin" / "git"
    git_stub.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, sys\n"
        'with open(os.environ["STUB_GIT_JSONL"], "a") as f:\n'
        '    f.write(json.dumps(sys.argv[1:]) + "\\n")\n',
        encoding="utf-8",
    )
    git_stub.chmod(0o755)
    env.update(
        {
            "VERSION": "v0.99.1",
            "GITHUB_REPOSITORY": "fsspec/gcsfs",
            "GITHUB_REPOSITORY_OWNER": "fsspec",
            "STUB_GIT_JSONL": str(git_log),
            "STUB_GH_JSONL": str(gh_log),
        }
    )

    proc = subprocess.run(
        ["bash", "-c", _step_script("Open a pull request")],
        cwd=ws,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    git_calls = [json.loads(line) for line in git_log.read_text().splitlines()]
    assert ["checkout", "-b", "automation/bump-jobset-v0.99.1"] in git_calls
    assert ["add", *TARGET_RELPATHS] in git_calls
    assert ["push", "--force", "origin", "automation/bump-jobset-v0.99.1"] in git_calls

    gh_calls = [json.loads(line) for line in gh_log.read_text().splitlines()]
    assert len(gh_calls) == 2
    pr_create = gh_calls[1]
    assert pr_create[:2] == ["pr", "create"]
    assert pr_create[pr_create.index("--base") + 1] == "main"
    assert pr_create[pr_create.index("--head") + 1] == "automation/bump-jobset-v0.99.1"
    body = pr_create[pr_create.index("--body") + 1]
    assert "kubernetes-sigs/jobset/releases/tag/v0.99.1" in body
    assert "`manifests.yaml`" in body
    assert "`0.x`" in body
    assert "`GITHUB_TOKEN`" in body
