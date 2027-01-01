"""Tests for the control-plane zone fallback in create_cluster.sh and the
matching lookup in cleanup_cluster.sh.

The scripts run for real under bash, with stub ``gcloud``/``kubectl``/``sleep``
executables on PATH that log every call and fail on demand.
"""

import hashlib
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[4]
SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
_LIB_SH_TEXT = (SCRIPTS / "lib.sh").read_text(encoding="utf-8")
PINNED_JOBSET_VERSION = re.search(
    r'^JOBSET_PINNED_VERSION="([^"]+)"',
    _LIB_SH_TEXT,
    re.M,
).group(1)
PINNED_JOBSET_SHA256 = re.search(
    r'^JOBSET_PINNED_SHA256="([^"]+)"',
    _LIB_SH_TEXT,
    re.M,
).group(1)

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")

GCLOUD_STUB = r"""#!/usr/bin/env bash
echo "gcloud $*" >> "$STUB_LOG"
case "$*" in
  "compute zones list"*)
    [ -n "$STUB_ZONES_LIST_FAIL" ] && exit 1
    printf '%s\n' $STUB_ZONES ;;
  "container clusters create"*)
    for z in $STUB_FAIL_ZONES; do
      [[ "$*" == *"--zone=$z "* ]] && exit 1
    done ;;
  "container clusters list"*)
    [ -n "$STUB_LIST_FAIL" ] && exit 1
    [ -n "$STUB_CLUSTER_LOCATIONS" ] && printf '%s\n' $STUB_CLUSTER_LOCATIONS ;;
  "compute firewall-rules list"*)
    [ -n "$STUB_FIREWALLS" ] && printf '%s\n' "$STUB_FIREWALLS" ;;
esac
exit 0
"""


CURL_MANIFEST_STUB = r"""#!/usr/bin/env bash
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
if [[ -n "${STUB_CURL_FAIL:-}" ]]; then
  exit 22
fi
if [[ -n "$out" && -n "${STUB_MANIFEST_FILE:-}" ]]; then
  cp "$STUB_MANIFEST_FILE" "$out"
fi
exit 0
"""


@pytest.fixture
def env(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in {
        "gcloud": GCLOUD_STUB,
        "kubectl": '#!/usr/bin/env bash\necho "kubectl $*" >> "$STUB_LOG"\n',
        "curl": CURL_MANIFEST_STUB,
        "sleep": "#!/usr/bin/env bash\n",
    }.items():
        stub = bin_dir / name
        stub.write_text(body)
        stub.chmod(0o755)

    tmp_dir = tmp_path / "tmp"
    tmp_dir.mkdir()
    manifest = tmp_path / "jobset-manifests.yaml"
    manifest.write_text("apiVersion: v1\nkind: Namespace\nmetadata:\n  name: jobset\n")
    manifest_sha = hashlib.sha256(manifest.read_bytes()).hexdigest()

    build_vars = tmp_path / "build_vars.env"
    build_vars.write_text(
        "export CLUSTER_NAME=test-cluster\n"
        "export NETWORK_NAME=test-net\n"
        "export SUBNET_NAME=test-subnet\n"
        "export REGION=region1\n"
    )
    return {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "TMPDIR": str(tmp_dir),
        "STUB_LOG": str(tmp_path / "calls.log"),
        "STUB_MANIFEST_FILE": str(manifest),
        "FAILED_FILE": str(tmp_path / "FAILED"),
        "BUILD_VARS_FILE": str(build_vars),
        "PROJECT_ID": "test-project",
        "_ZONE": "region1-a",
        "_MACHINE_TYPE": "test-machine",
        "_NODES": "1",
        "_GKE_SERVICE_ACCOUNT": "sa@example.com",
        "_JOBSET_VERSION": PINNED_JOBSET_VERSION,
        "_JOBSET_MANIFEST_SHA256": manifest_sha,
        "STUB_ZONES": "region1-a region1-b region1-c",
    }


def _run(script, env, **overrides):
    env = {**env, **overrides}
    proc = subprocess.run(
        ["bash", str(SCRIPTS / script)],
        cwd=REPO,
        env=env,
        capture_output=True,
        text=True,
    )
    log = Path(env["STUB_LOG"])
    calls = log.read_text().splitlines() if log.exists() else []
    return proc, calls


def _calls(calls, prefix):
    return [c for c in calls if c.startswith(prefix)]


def _failures(env):
    failed = Path(env["FAILED_FILE"])
    return failed.read_text().split() if failed.exists() else []


def _cluster_location(env):
    for line in Path(env["BUILD_VARS_FILE"]).read_text().splitlines():
        if line.startswith("export CLUSTER_LOCATION="):
            return line.split("=", 1)[1]
    return None


def test_create_succeeds_in_preferred_zone(env):
    proc, calls = _run("create_cluster.sh", env)

    assert proc.returncode == 0, proc.stderr
    creates = _calls(calls, "gcloud container clusters create")
    assert len(creates) == 1 and "--zone=region1-a " in creates[0]
    assert not _calls(calls, "gcloud container clusters delete")
    assert _cluster_location(env) == "region1-a"
    assert _failures(env) == []

    (curl_call,) = _calls(calls, "curl ")
    assert "--proto =https" in curl_call
    assert "--proto-redir =https" in curl_call
    assert "--connect-timeout 15" in curl_call
    assert "--max-time 60" in curl_call
    assert "--retry 3" in curl_call
    assert "--retry-max-time 120" in curl_call
    assert f"{PINNED_JOBSET_VERSION}/manifests.yaml" in curl_call
    (apply_call,) = _calls(calls, "kubectl apply --server-side -f ")
    # Applied from verified local temp file, never directly from https://.
    assert "https://" not in apply_call
    (network_call,) = _calls(calls, "gcloud compute networks create")
    assert calls.index(curl_call) < calls.index(network_call)
    assert list(Path(env["TMPDIR"]).iterdir()) == []


@pytest.mark.parametrize(
    ("overrides", "expected_stderr", "expect_curl", "forbid_pinned_word"),
    [
        pytest.param(
            {"_JOBSET_MANIFEST_SHA256": "0" * 64},
            f"SHA-256 mismatch (source: _JOBSET_MANIFEST_SHA256): expected {'0' * 64}, got ",
            True,
            True,
            id="checksum-mismatch",
        ),
        pytest.param(
            {"_JOBSET_VERSION": "v9.9.9", "_JOBSET_MANIFEST_SHA256": ""},
            "has no pinned SHA-256",
            False,
            False,
            id="unpinned-version-without-sha256",
        ),
        pytest.param(
            {"_JOBSET_MANIFEST_SHA256": "not-a-valid-sha256"},
            "64-character hex SHA-256",
            False,
            False,
            id="malformed-sha256",
        ),
        pytest.param(
            # Stub manifest does not match the real pinned digest, proving the
            # script enforces the pinned checksum when the override is empty.
            {"_JOBSET_VERSION": PINNED_JOBSET_VERSION, "_JOBSET_MANIFEST_SHA256": ""},
            f"SHA-256 mismatch (source: pinned): expected {PINNED_JOBSET_SHA256}, got ",
            True,
            False,
            id="pinned-version-mismatch-when-empty",
        ),
    ],
)
def test_create_rejects_invalid_or_mismatched_jobset_manifest(
    env, overrides, expected_stderr, expect_curl, forbid_pinned_word
):
    proc, calls = _run("create_cluster.sh", env, **overrides)

    assert proc.returncode == 1
    if expect_curl:
        assert f"{expected_stderr}{env['_JOBSET_MANIFEST_SHA256']}." in proc.stderr
        assert len(_calls(calls, "curl ")) == 1
    else:
        assert expected_stderr in proc.stderr
        assert _calls(calls, "curl ") == []
    if forbid_pinned_word:
        assert "pinned" not in proc.stderr
    assert _failures(env) == ["create-cluster"]
    assert _calls(calls, "kubectl apply") == []
    assert list(Path(env["TMPDIR"]).iterdir()) == []
    for prefix in (
        "gcloud compute networks create",
        "gcloud container clusters create",
        "gcloud container node-pools create",
    ):
        assert _calls(calls, prefix) == []


def test_create_records_failure_and_cleans_up_tmpdir_when_curl_fails(env):
    proc, calls = _run("create_cluster.sh", env, STUB_CURL_FAIL="1")

    assert proc.returncode == 22
    assert _failures(env) == ["create-cluster"]
    assert _calls(calls, "gcloud compute networks create") == []
    assert _calls(calls, "gcloud container clusters create") == []
    assert _calls(calls, "kubectl apply") == []
    assert list(Path(env["TMPDIR"]).iterdir()) == []


def test_create_falls_back_and_keeps_node_pool_in_preferred_zone(env):
    proc, calls = _run("create_cluster.sh", env, STUB_FAIL_ZONES="region1-a")

    assert proc.returncode == 0, proc.stderr
    creates = _calls(calls, "gcloud container clusters create")
    assert ["--zone=region1-a " in c for c in creates] == [True, False]
    assert "--zone=region1-b " in creates[1]
    deletes = _calls(calls, "gcloud container clusters delete")
    assert len(deletes) == 1 and "--zone=region1-a" in deletes[0]
    (pool,) = _calls(calls, "gcloud container node-pools create")
    assert "--zone=region1-b" in pool and "--node-locations=region1-a" in pool
    (creds,) = _calls(calls, "gcloud container clusters get-credentials")
    assert "--zone=region1-b" in creds
    assert _cluster_location(env) == "region1-b"
    assert _failures(env) == []


def test_create_fallback_ignores_other_regions_matching_substring(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export CLUSTER_NAME=test-cluster\n"
        "export NETWORK_NAME=test-net\n"
        "export SUBNET_NAME=test-subnet\n"
        "export REGION=europe-west1\n"
    )
    proc, calls = _run(
        "create_cluster.sh",
        env,
        _ZONE="europe-west1-a",
        STUB_ZONES="europe-west1-a europe-west10-a europe-west12-b europe-west1-b",
        STUB_FAIL_ZONES="europe-west1-a",
    )

    assert proc.returncode == 0, proc.stderr
    creates = _calls(calls, "gcloud container clusters create")
    assert len(creates) == 2
    assert "--zone=europe-west1-a " in creates[0]
    assert "--zone=europe-west1-b " in creates[1]
    assert not any("europe-west10-a" in c or "europe-west12-b" in c for c in creates)


def test_create_records_failure_once_when_all_zones_fail(env):
    proc, calls = _run(
        "create_cluster.sh", env, STUB_FAIL_ZONES="region1-a region1-b region1-c"
    )

    assert proc.returncode == 1
    assert len(_calls(calls, "gcloud container clusters create")) == 3
    assert not _calls(calls, "gcloud container node-pools create")
    assert _failures(env) == ["create-cluster"]
    assert _cluster_location(env) is None
    assert "could not create test-cluster" in proc.stderr


def test_create_tries_only_preferred_zone_when_zone_list_fails(env):
    proc, calls = _run(
        "create_cluster.sh", env, STUB_ZONES_LIST_FAIL="1", STUB_FAIL_ZONES="region1-a"
    )

    assert proc.returncode == 1
    creates = _calls(calls, "gcloud container clusters create")
    assert len(creates) == 1 and "--zone=region1-a " in creates[0]
    assert _failures(env) == ["create-cluster"]


def test_cleanup_deletes_cluster_in_every_location_found(env):
    proc, calls = _run(
        "cleanup_cluster.sh", env, STUB_CLUSTER_LOCATIONS="region1-a region1-b"
    )

    assert proc.returncode == 0, proc.stderr
    deletes = _calls(calls, "gcloud container clusters delete")
    assert len(deletes) == 2
    assert "--zone=region1-a" in deletes[0] and "--zone=region1-b" in deletes[1]


def test_cleanup_skips_delete_when_no_cluster_found(env):
    proc, calls = _run("cleanup_cluster.sh", env)

    assert proc.returncode == 0, proc.stderr
    assert not _calls(calls, "gcloud container clusters delete")
    assert "No cluster test-cluster found" in proc.stdout


def test_cleanup_falls_back_to_recorded_location_when_lookup_fails(env):
    proc, calls = _run(
        "cleanup_cluster.sh", env, STUB_LIST_FAIL="1", CLUSTER_LOCATION="region1-c"
    )

    assert proc.returncode == 0, proc.stderr
    (delete,) = _calls(calls, "gcloud container clusters delete")
    assert "--zone=region1-c" in delete


def firewall_rule_rows(network, extra_matching_names=()):
    """Return ``(all_rows, non_matching_rows)`` for firewall-rule filter tests."""
    base = "https://www.googleapis.com/compute/v1/projects"
    non_matching_rows = [
        f"fw-bare-prefix\tdev-{network}",
        f"fw-bare-suffix\t{network}-prod",
        f"fw-bare-digit-suffix\t{network}0",
        "fw-bare-default\tdefault",
        f"fw-url-prefix\t{base}/test-project/global/networks/dev-{network}",
        f"fw-url-suffix\t{base}/test-project/global/networks/{network}-prod",
        f"fw-url-digit-suffix\t{base}/test-project/global/networks/{network}0",
        f"fw-url-default\t{base}/other-project/global/networks/default",
        "fw-empty-net\t",
    ]
    all_rows = [
        f"fw-keep-bare\t{network}",
        f"fw-keep-url\t{base}/test-project/global/networks/{network}",
        *(
            f"{name}\t{base}/test-project/global/networks/{network}"
            for name in extra_matching_names
        ),
        *non_matching_rows,
    ]
    return all_rows, non_matching_rows


def test_cleanup_filters_firewall_rules_by_exact_network_and_quotes_array(env):
    Path(env["BUILD_VARS_FILE"]).write_text(
        "export CLUSTER_NAME=test-cluster\n"
        "export NETWORK_NAME=bench-net-12345678\n"
        "export SUBNET_NAME=test-subnet\n"
        "export REGION=region1\n"
    )
    all_rows, non_matching_rows = firewall_rule_rows(
        "bench-net-12345678", extra_matching_names=("pyproject.*",)
    )
    proc, calls = _run("cleanup_cluster.sh", env, STUB_FIREWALLS="\n".join(all_rows))

    assert proc.returncode == 0, proc.stderr
    (fw_list,) = _calls(calls, "gcloud compute firewall-rules list")
    assert "--filter=network~'/networks/bench-net-12345678$'" in fw_list
    assert "--format=value(name,network)" in fw_list
    assert _calls(calls, "gcloud compute firewall-rules delete") == [
        "gcloud compute firewall-rules delete fw-keep-bare fw-keep-url pyproject.* --project=test-project --quiet"
    ]

    Path(env["STUB_LOG"]).unlink()
    proc, calls = _run(
        "cleanup_cluster.sh", env, STUB_FIREWALLS="\n".join(non_matching_rows)
    )

    assert proc.returncode == 0, proc.stderr
    assert _calls(calls, "gcloud compute firewall-rules delete") == []
