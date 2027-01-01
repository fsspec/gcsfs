"""Unit tests for cloudbuild/ingest.sh, ingestion YAMLs, and benchmarks ingest.sql."""

import json
import os
import re
import shutil
import stat
import subprocess
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
INGEST_SCRIPT = REPO_ROOT / "cloudbuild" / "ingest.sh"
EXPECTED_POOL = (
    "projects/${PROJECT_ID}/locations/${LOCATION}/workerPools/cloud-build-worker-pool"
)
DERIVED_COLUMNS = frozenset(
    {"run_date", "build_id", "run_timestamp", "source_uri", "branch_name"}
)

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")

BASE_ENV = {
    "PROJECT_ID": "test-project-101",
    "LOCATION": "us-central1",
    "_INFRA_PREFIX": "my-pfx",
    "_DATASET_NAME": "bench_ds",
}


def _write_exe(path: Path, body: str) -> None:
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)


def _prepare_harness(
    tmp_path: Path,
    *,
    bq_body: str = "exit 0",
    sed_body: str | None = None,
    create_ws: bool = True,
) -> tuple[dict[str, str], Path, Path, Path]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    for tool in ("python", "python3", "pip", "pip3"):
        _write_exe(
            bin_dir / tool,
            f'#!/usr/bin/env bash\necho "{tool} is unavailable" >&2\nexit 99\n',
        )
    bq_log = tmp_path / "bq.log"
    bq_stdin = tmp_path / "bq_stdin.sql"
    _write_exe(
        bin_dir / "bq",
        "#!/usr/bin/env bash\n"
        'printf "%s\\n" "$*" >> "$BQ_LOG"\n'
        'if [[ "${1:-}" == "query" ]]; then cat > "$BQ_STDIN"; fi\n'
        f"{bq_body}\n",
    )
    if sed_body is not None:
        _write_exe(bin_dir / "sed", f"#!/usr/bin/env bash\n{sed_body}\n")

    ws = tmp_path / "ws"
    if create_ws:
        ws.mkdir(exist_ok=True)

    env = {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "WORKSPACE_DIR": str(ws),
        "BQ_LOG": str(bq_log),
        "BQ_STDIN": str(bq_stdin),
        "LC_ALL": "C.UTF-8",
    }
    return env, bq_log, bq_stdin, ws


def _run_ingest(
    tmp_path: Path,
    args: list[str],
    *,
    env_overrides: dict[str, str | None] | None = None,
    bq_body: str = "exit 0",
    sed_body: str | None = None,
    create_ws: bool = True,
    cwd: Path = REPO_ROOT,
) -> tuple[subprocess.CompletedProcess[str], Path, Path, Path]:
    env, bq_log, bq_stdin, ws = _prepare_harness(
        tmp_path, bq_body=bq_body, sed_body=sed_body, create_ws=create_ws
    )
    env.update(BASE_ENV)
    if env_overrides:
        for key, value in env_overrides.items():
            if value is None:
                env.pop(key, None)
            else:
                env[key] = value

    proc = subprocess.run(
        ["bash", str(INGEST_SCRIPT), *args],
        cwd=cwd,
        env=env,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=60,
    )
    return proc, bq_log, bq_stdin, ws


def _write_inputs(
    tmp_path: Path, *, schema_name: str = "schema.json"
) -> tuple[Path, Path]:
    src = tmp_path / "src"
    src.mkdir(exist_ok=True)
    schema = src / schema_name
    schema.write_text('{"sourceUris": ["gs://@INFRA_PREFIX@-res/*.csv"]}\n')
    sql = src / "ingest.sql"
    sql.write_text("SELECT 1 FROM `@PROJECT_ID@.@DATASET_NAME@.staging`;\n")
    return schema, sql


def test_ingest_script_is_executable():
    mode = INGEST_SCRIPT.stat().st_mode
    assert mode & stat.S_IXUSR
    assert mode & stat.S_IXGRP
    assert mode & stat.S_IXOTH


@pytest.mark.parametrize(
    "args",
    [
        [],
        ["--namespace-dataset"],
        ["unknown-action"],
        ["--unknown-flag"],
        ["ensure-dataset", "extra"],
        ["update-staging-table"],
        ["update-staging-table", "a"],
        ["update-staging-table", "a", "b", "c"],
        ["run-ingestion"],
        ["run-ingestion", "a", "b"],
    ],
)
def test_rejects_bad_cli_arguments_before_bq(tmp_path, args):
    proc, bq_log, _, _ = _run_ingest(tmp_path, args)
    assert proc.returncode != 0
    assert "ERROR:" in proc.stderr
    assert not bq_log.exists()


@pytest.mark.parametrize(
    ("overrides", "extra_flags"),
    [
        ({"_INFRA_PREFIX": ""}, []),
        ({"_INFRA_PREFIX": None}, []),
        ({"_DATASET_NAME": ""}, []),
        ({"_DATASET_NAME": None}, []),
        ({"_INFRA_PREFIX": "BadUpper"}, []),
        ({"_INFRA_PREFIX": "bad_under"}, []),
        ({"_INFRA_PREFIX": "-leading"}, []),
        ({"_INFRA_PREFIX": "trailing-"}, []),
        ({"_INFRA_PREFIX": "pfx/evil"}, []),
        ({"_INFRA_PREFIX": "pfx&evil"}, []),
        ({"_INFRA_PREFIX": "pfx;id"}, []),
        ({"_INFRA_PREFIX": "pfx\nevil"}, []),
        ({"_INFRA_PREFIX": "café"}, []),
        ({"_DATASET_NAME": "bad-hyphen"}, []),
        ({"_DATASET_NAME": "bad;ds"}, []),
        ({"_DATASET_NAME": "ds$(id)"}, []),
        ({"_DATASET_NAME": "a/b"}, []),
        ({"_DATASET_NAME": "a.b"}, []),
        ({"_DATASET_NAME": "ds\nevil"}, ["--namespace-dataset"]),
        ({"_DATASET_NAME": "café"}, ["--namespace-dataset"]),
        ({"PROJECT_ID": ""}, []),
        ({"PROJECT_ID": None}, []),
        ({"PROJECT_ID": "-leading-flag"}, []),
        ({"PROJECT_ID": "trailing-"}, []),
        ({"PROJECT_ID": ":leading"}, []),
        ({"PROJECT_ID": "trailing:"}, []),
        ({"PROJECT_ID": ".leading"}, []),
        ({"PROJECT_ID": "foo.bar"}, []),
        ({"PROJECT_ID": "foo:bar"}, []),
        ({"PROJECT_ID": "UPPER"}, []),
        ({"PROJECT_ID": "My-Proj"}, []),
        ({"PROJECT_ID": "a_b"}, []),
        ({"PROJECT_ID": "a:b:c"}, []),
        ({"PROJECT_ID": "a..b:proj"}, []),
        ({"PROJECT_ID": "a.b:c_d"}, []),
        ({"PROJECT_ID": "a.b:C"}, []),
        ({"PROJECT_ID": "a.b:-c"}, []),
        ({"PROJECT_ID": "a.b:c-"}, []),
        ({"PROJECT_ID": "proj/evil"}, []),
        ({"PROJECT_ID": "proj&evil"}, []),
        ({"PROJECT_ID": r"proj\evil"}, []),
        ({"PROJECT_ID": "proj;id"}, []),
        ({"PROJECT_ID": "proj space"}, []),
        ({"PROJECT_ID": "proj\nevil"}, []),
        ({"PROJECT_ID": "café"}, []),
    ],
)
def test_rejects_invalid_env_vars_before_bq(tmp_path, overrides, extra_flags):
    proc, bq_log, _, _ = _run_ingest(
        tmp_path, [*extra_flags, "ensure-dataset"], env_overrides=overrides
    )
    assert proc.returncode != 0
    assert "ERROR:" in proc.stderr
    assert not bq_log.exists()


@pytest.mark.parametrize(
    "bad_location",
    [
        None,
        "",
        "-us-central1",
        "us-central1-",
        "us/central1",
        "us central1",
        "us-central1;id",
        "us_central1",
        "us-central1\nevil",
        "café",
    ],
)
def test_ensure_dataset_rejects_invalid_location_before_bq(tmp_path, bad_location):
    proc, bq_log, _, _ = _run_ingest(
        tmp_path, ["ensure-dataset"], env_overrides={"LOCATION": bad_location}
    )
    assert proc.returncode != 0
    assert "ERROR:" in proc.stderr
    assert not bq_log.exists()


@pytest.mark.parametrize("location", ["us-central1", "US", "EU", "global", "nam4"])
def test_ensure_dataset_accepts_valid_locations(tmp_path, location):
    proc, bq_log, _, _ = _run_ingest(
        tmp_path,
        ["ensure-dataset"],
        env_overrides={"LOCATION": location},
        bq_body='[[ "${1:-}" == "show" ]] && exit 1; exit 0',
    )
    assert proc.returncode == 0, proc.stderr
    assert bq_log.read_text().splitlines() == [
        "show test-project-101:bench_ds",
        f"mk --dataset --location={location} test-project-101:bench_ds",
    ]


def test_ensure_dataset_skips_mk_when_dataset_exists(tmp_path):
    proc, bq_log, _, _ = _run_ingest(tmp_path, ["ensure-dataset"], bq_body="exit 0")
    assert proc.returncode == 0, proc.stderr
    assert bq_log.read_text().splitlines() == ["show test-project-101:bench_ds"]


def test_ensure_dataset_propagates_mk_failure(tmp_path):
    proc, bq_log, _, _ = _run_ingest(
        tmp_path,
        ["ensure-dataset"],
        bq_body='echo "permission denied" >&2; exit 1',
    )
    assert proc.returncode != 0
    assert len(bq_log.read_text().splitlines()) == 2


@pytest.mark.parametrize(
    "project_id", ["a", "example.com:my-proj", "sub.example.com:my-proj-1"]
)
def test_namespace_dataset_and_domain_scoped_project_id(tmp_path, project_id):
    schema, sql = _write_inputs(tmp_path)
    schema_before = schema.read_bytes()
    sql_before = sql.read_bytes()
    overrides = {
        "PROJECT_ID": project_id,
        "_INFRA_PREFIX": "a",
        "_DATASET_NAME": "macro-bench",
    }
    bq_body = '[[ "${1:-}" == "show" ]] && exit 1; exit 0'

    for args in (
        ["--namespace-dataset", "ensure-dataset"],
        ["--namespace-dataset", "update-staging-table", str(schema), "staging_1"],
        ["--namespace-dataset", "run-ingestion", str(sql)],
    ):
        proc, bq_log, bq_stdin, ws = _run_ingest(
            tmp_path, args, env_overrides=overrides, bq_body=bq_body
        )
        assert proc.returncode == 0, f"{args}: {proc.stderr}"

    assert bq_log.read_text().splitlines() == [
        f"show {project_id}:a_macro_bench",
        f"mk --dataset --location=us-central1 {project_id}:a_macro_bench",
        f"--project_id={project_id} rm -f a_macro_bench.staging_1",
        f"--project_id={project_id} mk "
        f"--external_table_definition={ws}/staging_schema.json "
        "a_macro_bench.staging_1",
        f"query --use_legacy_sql=false --project_id={project_id}",
    ]
    assert (ws / "staging_schema.json").read_text() == (
        '{"sourceUris": ["gs://a-res/*.csv"]}\n'
    )
    assert bq_stdin.read_text() == (
        f"SELECT 1 FROM `{project_id}.a_macro_bench.staging`;\n"
    )
    assert schema.read_bytes() == schema_before
    assert sql.read_bytes() == sql_before


@pytest.mark.parametrize(
    "bad_table",
    ["", "a/b", "a b", "a-b", "a.b", "a:b", "a;b", "a$b", "staging\nevil", "café"],
)
def test_update_staging_table_rejects_bad_staging_table(tmp_path, bad_table):
    schema, _ = _write_inputs(tmp_path)
    proc, bq_log, _, _ = _run_ingest(
        tmp_path, ["update-staging-table", str(schema), bad_table]
    )
    assert proc.returncode != 0
    assert "ERROR:" in proc.stderr
    assert not bq_log.exists()


def test_rejects_missing_and_unreadable_input_files(tmp_path):
    missing = tmp_path / "does_not_exist"
    for args in (
        ["update-staging-table", str(missing), "staging"],
        ["run-ingestion", str(missing)],
        ["update-staging-table", str(tmp_path), "staging"],
        ["run-ingestion", str(tmp_path)],
    ):
        proc, bq_log, _, ws = _run_ingest(tmp_path, args)
        assert proc.returncode != 0
        assert "ERROR:" in proc.stderr
        assert not bq_log.exists()
        assert not (ws / "staging_schema.json").exists()
        assert not (ws / "ingest.sql").exists()

    if hasattr(os, "geteuid") and os.geteuid() != 0:
        schema, sql = _write_inputs(tmp_path)
        schema.chmod(0o000)
        sql.chmod(0o000)
        try:
            for args in (
                ["update-staging-table", str(schema), "staging"],
                ["run-ingestion", str(sql)],
            ):
                proc, bq_log, _, _ = _run_ingest(tmp_path, args)
                assert proc.returncode != 0
                assert "ERROR:" in proc.stderr
                assert not bq_log.exists()
        finally:
            schema.chmod(0o644)
            sql.chmod(0o644)


@pytest.mark.parametrize(
    ("create_ws", "env_overrides"),
    [(False, None), (True, {"WORKSPACE_DIR": ""})],
    ids=["missing-dir", "explicit-empty"],
)
def test_rejects_missing_or_empty_workspace_dir(tmp_path, create_ws, env_overrides):
    schema, sql = _write_inputs(tmp_path)
    for args in (
        ["update-staging-table", str(schema), "staging"],
        ["run-ingestion", str(sql)],
    ):
        proc, bq_log, _, ws = _run_ingest(
            tmp_path, args, create_ws=create_ws, env_overrides=env_overrides
        )
        expected = "''" if env_overrides else f"'{ws}'"
        assert proc.returncode != 0
        assert f"workspace directory {expected} does not exist." in proc.stderr
        assert not bq_log.exists()


def test_refuses_in_place_truncation_when_output_equals_input(tmp_path):
    schema, sql = _write_inputs(tmp_path, schema_name="staging_schema.json")
    schema_before = schema.read_bytes()
    sql_before = sql.read_bytes()
    src_dir = str(schema.parent)

    proc, bq_log, _, _ = _run_ingest(
        tmp_path,
        ["update-staging-table", str(schema), "staging"],
        env_overrides={"WORKSPACE_DIR": src_dir},
    )
    assert proc.returncode != 0
    assert "ERROR:" in proc.stderr
    assert schema.read_bytes() == schema_before
    assert not bq_log.exists()

    proc, bq_log, _, _ = _run_ingest(
        tmp_path,
        ["run-ingestion", str(sql)],
        env_overrides={"WORKSPACE_DIR": src_dir},
    )
    assert proc.returncode != 0
    assert "ERROR:" in proc.stderr
    assert sql.read_bytes() == sql_before
    assert not bq_log.exists()


def test_fails_when_placeholders_linger_after_sed(tmp_path):
    schema, sql = _write_inputs(tmp_path)
    # Stub sed echoes stdin unchanged so placeholders survive.
    passthrough_sed = "cat"

    for args, sed_body in (
        (["update-staging-table", str(schema), "staging"], passthrough_sed),
        (["run-ingestion", str(sql)], passthrough_sed),
        (["run-ingestion", str(sql)], 'echo "SELECT 1 FROM @DATASET_NAME@;"'),
    ):
        proc, bq_log, _, _ = _run_ingest(tmp_path, args, sed_body=sed_body)
        assert proc.returncode != 0
        assert "ERROR:" in proc.stderr
        assert not bq_log.exists()


@pytest.mark.parametrize(
    ("schema_name", "sql_name"),
    [("-schema.json", "-ingest.sql"), ("-", "-")],
    ids=["leading-dash", "literal-dash"],
)
def test_handles_leading_dash_input_filenames(tmp_path, schema_name, sql_name):
    src = tmp_path / "src"
    src.mkdir()
    schema = src / schema_name
    schema.write_text('{"sourceUris": ["gs://@INFRA_PREFIX@-res/*.csv"]}\n')
    proc, _, _, ws = _run_ingest(
        tmp_path, ["update-staging-table", schema_name, "staging"], cwd=src
    )
    assert proc.returncode == 0, proc.stderr
    assert "gs://my-pfx-res/*.csv" in (ws / "staging_schema.json").read_text()

    sql = src / sql_name
    sql.write_text("SELECT 1 FROM `@PROJECT_ID@.@DATASET_NAME@.staging`;\n")
    proc, _, bq_stdin, _ = _run_ingest(tmp_path, ["run-ingestion", sql_name], cwd=src)
    assert proc.returncode == 0, proc.stderr
    assert "`test-project-101.bench_ds.staging`" in bq_stdin.read_text()


@pytest.mark.parametrize(
    (
        "suite_dir",
        "yaml_name",
        "schema_name",
        "namespaced",
        "dataset_sub",
        "expected_dataset",
        "staging_table",
        "history_table",
        "expected_uri",
    ),
    [
        (
            "benchmarks",
            "benchmarks-ingestion-cloudbuild.yaml",
            "benchmarks_schema.json",
            False,
            "bench_ds",
            "bench_ds",
            "staging",
            "history",
            "gs://my-pfx-run-results/*.csv",
        ),
        (
            "macrobenchmarks",
            "macrobenchmarks-ingestion-cloudbuild.yaml",
            "macrobenchmarks_schema.json",
            True,
            "macro-bench",
            "my_pfx_macro_bench",
            "staging",
            "history",
            "gs://my-pfx-macrobench-results/branch=*.csv",
        ),
        (
            "subsystembenchmarks",
            "subsystembenchmarks-ingestion-cloudbuild.yaml",
            "subsystembenchmarks_schema.json",
            False,
            "ssb_metrics_1",
            "ssb_metrics_1",
            "staging_subsystem",
            "history_subsystem",
            "gs://my-pfx-run-results/subsystembenchmarks/*.csv",
        ),
    ],
    ids=["benchmarks", "macrobenchmarks", "subsystembenchmarks"],
)
def test_ingestion_cloudbuild_yaml_contract_and_happy_path(
    tmp_path,
    suite_dir,
    yaml_name,
    schema_name,
    namespaced,
    dataset_sub,
    expected_dataset,
    staging_table,
    history_table,
    expected_uri,
):
    base = REPO_ROOT / "cloudbuild" / suite_dir
    cfg = yaml.safe_load((base / yaml_name).read_text(encoding="utf-8"))
    assert cfg["substitutions"] == {"_DATASET_NAME": "", "_INFRA_PREFIX": ""}
    assert cfg["timeout"] == "14400s"
    assert cfg["options"]["logging"] == "CLOUD_LOGGING_ONLY"
    assert cfg["options"]["pool"]["name"] == EXPECTED_POOL

    steps = cfg["steps"]
    assert [s["id"] for s in steps] == [
        "ensure-dataset",
        "update-staging-table",
        "run-ingestion",
    ]
    assert [s["waitFor"] for s in steps] == [
        ["-"],
        ["ensure-dataset"],
        ["update-staging-table"],
    ]

    expected_env = {
        "PROJECT_ID=${PROJECT_ID}",
        "_INFRA_PREFIX=${_INFRA_PREFIX}",
        "_DATASET_NAME=${_DATASET_NAME}",
    }
    subs = {**BASE_ENV, "_DATASET_NAME": dataset_sub}
    tracked_schema = base / schema_name
    tracked_sql = base / "ingest.sql"
    schema_before = tracked_schema.read_bytes()
    sql_before = tracked_sql.read_bytes()

    base_env, bq_log, bq_stdin, ws = _prepare_harness(
        tmp_path, bq_body='[[ "${1:-}" == "show" ]] && exit 1; exit 0'
    )
    for step in steps:
        sid = step["id"]
        assert step["entrypoint"] == "bash", sid
        assert len(step["args"]) == 2 and step["args"][0] == "-c", sid
        step_env = set(step.get("env", []))
        assert expected_env <= step_env, sid
        assert ("LOCATION=${LOCATION}" in step_env) is (sid == "ensure-dataset"), sid
        raw_script = step["args"][1]
        assert "set -euo pipefail" in raw_script, sid
        assert ("--namespace-dataset" in raw_script) is namespaced, sid
        assert "${" not in raw_script, sid
        assert not re.search(r"(?<!\$)\$[A-Z_]", raw_script), sid
        rendered_script = raw_script.replace("$$", "$")
        syntax = subprocess.run(
            ["bash", "-n"],
            input=rendered_script,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert syntax.returncode == 0, f"{sid}: {syntax.stderr}"

        run_env = dict(base_env)
        for entry in step["env"]:
            key, val = entry.split("=", 1)
            run_env[key] = re.sub(r"\$\{(\w+)\}", lambda m: subs[m.group(1)], val)
        proc = subprocess.run(
            ["bash", "-c", rendered_script],
            cwd=REPO_ROOT,
            env=run_env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert proc.returncode == 0, f"{sid}: {proc.stderr}"

    proj = BASE_ENV["PROJECT_ID"]
    assert bq_log.read_text(encoding="utf-8").splitlines() == [
        f"show {proj}:{expected_dataset}",
        f"mk --dataset --location={BASE_ENV['LOCATION']} {proj}:{expected_dataset}",
        f"--project_id={proj} rm -f {expected_dataset}.{staging_table}",
        f"--project_id={proj} mk "
        f"--external_table_definition={ws}/staging_schema.json "
        f"{expected_dataset}.{staging_table}",
        f"query --use_legacy_sql=false --project_id={proj}",
    ]
    assert tracked_schema.read_bytes() == schema_before
    assert tracked_sql.read_bytes() == sql_before

    rendered_schema_text = (ws / "staging_schema.json").read_text(encoding="utf-8")
    assert "@INFRA_PREFIX@" not in rendered_schema_text
    assert json.loads(rendered_schema_text)["sourceUris"] == [expected_uri]

    rendered_sql = bq_stdin.read_text(encoding="utf-8")
    assert "@PROJECT_ID@" not in rendered_sql and "@DATASET_NAME@" not in rendered_sql
    assert f"`{proj}.{expected_dataset}.{history_table}`" in rendered_sql
    assert f"`{proj}.{expected_dataset}.{staging_table}`" in rendered_sql


def test_benchmarks_ingest_sql_excludes_derived_columns_and_uses_not_exists():
    base = REPO_ROOT / "cloudbuild" / "benchmarks"
    schema = json.loads((base / "benchmarks_schema.json").read_text(encoding="utf-8"))
    schema_fields = {field["name"] for field in schema["schema"]["fields"]}
    assert schema_fields.isdisjoint(DERIVED_COLUMNS), schema_fields & DERIVED_COLUMNS

    sql = (base / "ingest.sql").read_text(encoding="utf-8")
    excl_match = re.search(
        r"SET columns_list = \(.*?WHERE table_name = 'staging'\s+"
        r"AND column_name NOT IN \(([^)]+)\)",
        sql,
        re.S,
    )
    assert excl_match is not None, sql
    assert set(re.findall(r"'([^']+)'", excl_match.group(1))) == DERIVED_COLUMNS
    assert (
        "WHERE NOT EXISTS (SELECT 1 FROM `@PROJECT_ID@.@DATASET_NAME@.history` h "
        "WHERE h.source_uri = s._FILE_NAME)"
    ) in sql
    assert "NOT IN (SELECT DISTINCT source_uri" not in sql
