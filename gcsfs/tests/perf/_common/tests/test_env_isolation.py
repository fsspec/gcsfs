"""Verify per-test process env isolation under gcsfs/tests/perf."""

import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[5]
SUBSYSTEM_CONFTEST = "gcsfs.tests.perf.subsystembenchmarks.conftest"
CHECKPOINTING_CONFTEST = "gcsfs.tests.perf.subsystembenchmarks.checkpointing.conftest"


def _run_conftest_probe(tmp_path, test_source, *, env, plugins=(), extra_args=()):
    (tmp_path / "conftest.py").write_text(
        "def pytest_addoption(parser):\n"
        "    parser.addoption('--run-benchmarks', action='store_true', default=False)\n"
    )
    (tmp_path / "test_probe.py").write_text(test_source)
    plugin_args = [
        arg
        for plugin in ("gcsfs.tests.perf.conftest", *plugins, "no:cacheprovider")
        for arg in ("-p", plugin)
    ]
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            *plugin_args,
            "-q",
            str(tmp_path),
            *extra_args,
        ],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )


def test_env_isolation_restores_env_between_tests(tmp_path):
    """Per-test env guard reverts new, modified, deleted, and monkeypatched vars."""
    test_source = (
        "import os\n"
        "import pytest\n"
        "@pytest.fixture(scope='module', autouse=True)\n"
        "def _preexisting():\n"
        "    os.environ['SSB_ENV_ISO_MODIFY_PROBE'] = 'original'\n"
        "    os.environ['SSB_ENV_ISO_DELETE_PROBE'] = 'keep'\n"
        "    yield\n"
        "def test_a_leaks_env():\n"
        "    os.environ['SSB_LEAK_PROBE'] = '1'\n"
        "def test_b_sees_no_leak():\n"
        "    assert 'SSB_LEAK_PROBE' not in os.environ\n"
        "def test_c_mutates_and_deletes_preexisting_env():\n"
        "    os.environ['SSB_ENV_ISO_MODIFY_PROBE'] = 'mutated'\n"
        "    del os.environ['SSB_ENV_ISO_DELETE_PROBE']\n"
        "def test_d_sees_restored_preexisting_env():\n"
        "    assert os.environ.get('SSB_ENV_ISO_MODIFY_PROBE') == 'original'\n"
        "    assert os.environ.get('SSB_ENV_ISO_DELETE_PROBE') == 'keep'\n"
        "def test_e_monkeypatch_after_raw_write(monkeypatch):\n"
        "    os.environ['SSB_MP_PROBE'] = 'raw'\n"
        "    monkeypatch.setenv('SSB_MP_PROBE', 'mp')\n"
        "def test_f_sees_no_monkeypatch_leak():\n"
        "    assert 'SSB_MP_PROBE' not in os.environ\n"
    )
    dropped = {
        "SSB_LEAK_PROBE",
        "SSB_ENV_ISO_MODIFY_PROBE",
        "SSB_ENV_ISO_DELETE_PROBE",
        "SSB_MP_PROBE",
    }
    env = {k: v for k, v in os.environ.items() if k not in dropped}
    proc = _run_conftest_probe(tmp_path, test_source, env=env)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "6 passed" in proc.stdout, proc.stdout


def test_perf_conftest_does_not_import_torch_or_accelerator():
    expected_conftest = (
        REPO_ROOT / "gcsfs" / "tests" / "perf" / "conftest.py"
    ).resolve()
    env = dict(os.environ)
    existing_pypath = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = (
        f"{REPO_ROOT}{os.pathsep}{existing_pypath}"
        if existing_pypath
        else str(REPO_ROOT)
    )
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            "import pathlib, sys, gcsfs.tests.perf.conftest as perf_conftest; "
            "got = pathlib.Path(perf_conftest.__file__).resolve(); "
            "want = pathlib.Path(sys.argv[1]).resolve(); "
            "assert got == want, f'imported wrong conftest: {got} != {want}'; "
            "assert 'torch' not in sys.modules, 'perf conftest imported torch'; "
            "assert 'torch_tpu' not in sys.modules, 'perf conftest imported torch_tpu'; "
            "assert 'gcsfs.tests.perf.subsystembenchmarks._common.accelerator' "
            "not in sys.modules, 'perf conftest eagerly imported accelerator'",
            str(expected_conftest),
        ],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr


def test_env_isolation_skips_real_benchmark_runs(tmp_path):
    """Benchmark sessions (--run-benchmarks) keep main's process env across cases."""
    test_source = (
        "import os\n"
        "def test_a_sets_env():\n"
        "    os.environ['SSB_BENCH_ENV_PROBE'] = '1'\n"
        "def test_b_sees_env():\n"
        "    assert os.environ.get('SSB_BENCH_ENV_PROBE') == '1'\n"
    )
    env = {k: v for k, v in os.environ.items() if k != "SSB_BENCH_ENV_PROBE"}
    isolated = _run_conftest_probe(tmp_path, test_source, env=env)
    assert isolated.returncode == 1, isolated.stdout + isolated.stderr
    assert "FAILED" in isolated.stdout and "test_b_sees_env" in isolated.stdout, (
        isolated.stdout + isolated.stderr
    )

    benchmark = _run_conftest_probe(
        tmp_path, test_source, env=env, extra_args=("--run-benchmarks",)
    )
    assert benchmark.returncode == 0, benchmark.stdout + benchmark.stderr


def test_env_guard_tolerates_fixtureless_tests_skipped_in_setup(tmp_path):
    """A skipif test with no fixtures (e.g. the CUDA-only tests on CPU CI) must
    skip cleanly, not error from registering the guard after a failed setup."""
    test_source = (
        "import os\n"
        "import pytest\n"
        "@pytest.mark.skipif(True, reason='skipped in setup')\n"
        "def test_a_skipped():\n"
        "    pass\n"
        "def test_b_leaks_env():\n"
        "    os.environ['SSB_SKIP_GUARD_PROBE'] = '1'\n"
        "def test_c_sees_no_leak():\n"
        "    assert 'SSB_SKIP_GUARD_PROBE' not in os.environ\n"
    )
    env = {k: v for k, v in os.environ.items() if k != "SSB_SKIP_GUARD_PROBE"}
    proc = _run_conftest_probe(
        tmp_path,
        test_source,
        env=env,
        extra_args=("-W", "error::pluggy.PluggyTeardownRaisedWarning"),
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "2 passed, 1 skipped" in proc.stdout, proc.stdout


@pytest.fixture
def require_psutil():
    pytest.importorskip("psutil")


def _clean_subsystem_env(**overrides):
    env = {k: v for k, v in os.environ.items() if not k.startswith("GCSFS_SUBSYSTEM_")}
    env.update(overrides)
    return env


def test_checkpointing_conftest_skips_under_run_benchmarks(tmp_path, require_psutil):
    """Under --run-benchmarks, checkpointing conftest leaves device/nodes/cache untouched."""
    env = _clean_subsystem_env(
        GCSFS_SUBSYSTEM_DEVICE="cuda",
        GCSFS_SUBSYSTEM_NODES="2",
        GCSFS_SUBSYSTEM_MODEL_CACHE_DIR="/custom/model/cache",
    )
    test_source = (
        "import os\n"
        "def test_benchmark_env_unchanged():\n"
        "    assert os.environ.get('GCSFS_SUBSYSTEM_DEVICE') == 'cuda'\n"
        "    assert os.environ.get('GCSFS_SUBSYSTEM_NODES') == '2'\n"
        "    assert os.environ.get('GCSFS_SUBSYSTEM_MODEL_CACHE_DIR') == '/custom/model/cache'\n"
    )
    proc = _run_conftest_probe(
        tmp_path,
        test_source,
        plugins=(SUBSYSTEM_CONFTEST, CHECKPOINTING_CONFTEST),
        env=env,
        extra_args=("--run-benchmarks",),
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr


def test_checkpointing_conftest_pins_cpu_and_persists_session_cache(
    tmp_path, require_psutil
):
    """In infra mode, device is pinned to cpu, nodes unset, and session cache persists."""
    env = _clean_subsystem_env(
        GCSFS_SUBSYSTEM_DEVICE="cuda",
        GCSFS_SUBSYSTEM_NODES="2",
    )
    test_source = (
        "import os\n"
        "SEEN = []\n"
        "def test_1_infra_env_and_cache():\n"
        "    assert os.environ.get('GCSFS_SUBSYSTEM_DEVICE') == 'cpu'\n"
        "    assert 'GCSFS_SUBSYSTEM_NODES' not in os.environ\n"
        "    cache = os.environ.get('GCSFS_SUBSYSTEM_MODEL_CACHE_DIR')\n"
        "    assert cache and os.path.isdir(cache)\n"
        "    SEEN.append(cache)\n"
        "def test_2_session_cache_persists():\n"
        "    assert os.environ.get('GCSFS_SUBSYSTEM_DEVICE') == 'cpu'\n"
        "    assert 'GCSFS_SUBSYSTEM_NODES' not in os.environ\n"
        "    assert os.environ.get('GCSFS_SUBSYSTEM_MODEL_CACHE_DIR') == SEEN[0]\n"
    )
    proc = _run_conftest_probe(
        tmp_path,
        test_source,
        plugins=(SUBSYSTEM_CONFTEST, CHECKPOINTING_CONFTEST),
        env=env,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr


def test_subsystem_conftest_scrubs_session_before_module_fixtures_and_skips_in_benchmarks(
    tmp_path, require_psutil
):
    """Session-scoped subsystem conftest cleans GCSFS_SUBSYSTEM_* before module fixtures
    in infra mode and is a no-op under --run-benchmarks."""
    dirty = _clean_subsystem_env(
        GCSFS_SUBSYSTEM_DEVICE="cuda",
        GCSFS_SUBSYSTEM_BUCKET_TYPE="hns",
        GCSFS_SUBSYSTEM_SWEEP_AXES="workers",
        GCSFS_SUBSYSTEM_CONFIG="configs.ci.yaml",
        GCSFS_SUBSYSTEM_NODES="4",
        GCSFS_SUBSYSTEM_CASES="bogus-case",
    )
    infra_src = (
        "import os\n"
        "import pytest\n"
        "@pytest.fixture(scope='module')\n"
        "def mod_env():\n"
        "    return {\n"
        "        k: os.environ.get(k)\n"
        "        for k in (\n"
        "            'GCSFS_SUBSYSTEM_DEVICE',\n"
        "            'GCSFS_SUBSYSTEM_BUCKET_TYPE',\n"
        "            'GCSFS_SUBSYSTEM_SWEEP_AXES',\n"
        "            'GCSFS_SUBSYSTEM_CONFIG',\n"
        "            'GCSFS_SUBSYSTEM_NODES',\n"
        "            'GCSFS_SUBSYSTEM_CASES',\n"
        "        )\n"
        "    }\n"
        "def test_clean(mod_env):\n"
        "    assert mod_env['GCSFS_SUBSYSTEM_DEVICE'] == 'cpu'\n"
        "    for k, v in mod_env.items():\n"
        "        if k != 'GCSFS_SUBSYSTEM_DEVICE':\n"
        "            assert v is None, (k, v)\n"
    )
    infra_dir = tmp_path / "infra"
    infra_dir.mkdir()
    infra = _run_conftest_probe(
        infra_dir, infra_src, plugins=(SUBSYSTEM_CONFTEST,), env=dirty
    )
    assert infra.returncode == 0, infra.stdout + infra.stderr

    bench_env = {k: v for k, v in dirty.items() if k != "GCSFS_SUBSYSTEM_CASES"}
    bench_src = (
        "import os\n"
        "def test_preserved():\n"
        "    assert os.environ.get('GCSFS_SUBSYSTEM_DEVICE') == 'cuda'\n"
        "    assert os.environ.get('GCSFS_SUBSYSTEM_BUCKET_TYPE') == 'hns'\n"
        "    assert os.environ.get('GCSFS_SUBSYSTEM_SWEEP_AXES') == 'workers'\n"
        "    assert os.environ.get('GCSFS_SUBSYSTEM_CONFIG') == 'configs.ci.yaml'\n"
        "    assert os.environ.get('GCSFS_SUBSYSTEM_NODES') == '4'\n"
    )
    bench_dir = tmp_path / "bench"
    bench_dir.mkdir()
    bench = _run_conftest_probe(
        bench_dir,
        bench_src,
        plugins=(SUBSYSTEM_CONFTEST,),
        env=bench_env,
        extra_args=("--run-benchmarks",),
    )
    assert bench.returncode == 0, bench.stdout + bench.stderr
