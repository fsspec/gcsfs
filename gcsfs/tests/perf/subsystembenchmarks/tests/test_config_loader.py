"""The generic one-factor expansion in _common: family-agnostic, so the future checkpoint
family reuses the validated mechanics instead of copy-pasting the read configurator."""

import dataclasses

import pytest

from gcsfs.tests.perf.subsystembenchmarks._common.config_loader import (
    OneFactorConfigurator,
    describe_case,
    require_int_min,
)


@dataclasses.dataclass
class _P:
    name: str
    bucket_name: str
    framework: str
    sweep_axis: str
    color: str
    size: int

    def benchmark_name(self):
        return f"case-{self.color}-{self.size}"


class _C(OneFactorConfigurator):
    FRAMEWORK = "fake"
    PARAMS_CLASS = _P
    RUN_LEVEL_KEYS = ("size",)

    def shared_keys(self, scenario, common_config):
        return {"size": common_config.get("size", 1)}


_YAML = """
common:
  size: 3
  baseline:
    color: "red"
scenarios:
  - name: "s"
    variants:
      - {axis: "color", color: "blue"}
"""

_YAML_TWO_AXES = _YAML.replace(
    '- {axis: "color", color: "blue"}',
    '- {axis: "color", color: "blue"}\n      - {axis: "shade", color: "green"}',
)


def _configurator(tmp_path, text=_YAML):
    (tmp_path / "configs.yaml").write_text(text)
    return _C(str(tmp_path / "configs.py"))


def test_baseline_plus_variant_with_sweep_axis(tmp_path):
    cases = _configurator(tmp_path).generate_cases()
    assert [(c.name, c.sweep_axis) for c in cases] == [
        ("case-red-3", "baseline"),
        ("case-blue-3", "color"),
    ]
    assert all(c.framework == "fake" for c in cases)


def test_variant_without_axis_is_rejected(tmp_path):
    # `axis:` used to be a stripped comment; now it is data (the sweep_axis column), so a
    # variant that omits it must fail instead of silently publishing an unlabeled case.
    text = _YAML.replace('{axis: "color", color: "blue"}', '{color: "blue"}')
    with pytest.raises(ValueError, match="axis"):
        _configurator(tmp_path, text).generate_cases()


def test_duplicate_ids_are_rejected(tmp_path):
    text = _YAML.replace('{axis: "color", color: "blue"}', '{axis: "noop", size: 3}')
    # size is run-level here, so use a truly id-invisible no-op instead:
    text = text.replace('{axis: "noop", size: 3}', '{axis: "noop", color: "red"}')
    with pytest.raises(ValueError, match="share the benchmark id"):
        _configurator(tmp_path, text).generate_cases()


def test_run_level_key_override_is_rejected(tmp_path):
    text = _YAML.replace('{axis: "color", color: "blue"}', '{axis: "size", size: 9}')
    with pytest.raises(ValueError, match="run-level"):
        _configurator(tmp_path, text).generate_cases()


def test_unknown_key_is_rejected(tmp_path):
    text = _YAML.replace(
        '{axis: "color", color: "blue"}', '{axis: "color", colour: "blue"}'
    )
    with pytest.raises(ValueError, match="unknown key"):
        _configurator(tmp_path, text).generate_cases()


def test_baseline_clashing_with_shared_keys_is_rejected(tmp_path):
    text = _YAML.replace('color: "red"', 'color: "red"\n    size: 5')
    with pytest.raises(ValueError, match="size"):
        _configurator(tmp_path, text).generate_cases()


_YAML_DISABLED_SHADE = _YAML_TWO_AXES.replace(
    '{axis: "shade", color: "green"}', '{axis: "shade", color: "green", enabled: false}'
)


def test_disabled_variant_is_skipped_unless_explicitly_included(tmp_path):
    configurator = _configurator(tmp_path, _YAML_DISABLED_SHADE)
    assert [c.sweep_axis for c in configurator.generate_cases()] == [
        "baseline",
        "color",
    ]
    assert [
        c.sweep_axis for c in configurator.generate_cases(include_disabled=True)
    ] == [
        "baseline",
        "color",
        "shade",
    ]


def test_disabled_variant_is_still_validated(tmp_path):
    # A disabled variant must not rot silently: re-enabling it later should just work.
    text = _YAML_DISABLED_SHADE.replace('color: "green"', 'colour: "green"')
    with pytest.raises(ValueError, match="unknown key"):
        _configurator(tmp_path, text).generate_cases()


def test_disabled_variant_still_counts_toward_duplicate_ids(tmp_path):
    text = _YAML_DISABLED_SHADE.replace('color: "green"', 'color: "blue"')
    with pytest.raises(ValueError, match="share the benchmark id"):
        _configurator(tmp_path, text).generate_cases()


def test_non_boolean_enabled_is_rejected(tmp_path):
    text = _YAML.replace(
        '{axis: "color", color: "blue"}',
        '{axis: "color", color: "blue", enabled: "no"}',
    )
    with pytest.raises(ValueError, match="enabled: must be true or false"):
        _configurator(tmp_path, text).generate_cases()


@pytest.mark.parametrize(
    ("requested", "expected"),
    [
        ("baseline", [("case-red-3", "baseline")]),
        ("color", [("case-red-3", "baseline"), ("case-blue-3", "color")]),
        (
            "shade color shade",
            [
                ("case-red-3", "baseline"),
                ("case-blue-3", "color"),
                ("case-green-3", "shade"),
            ],
        ),
    ],
)
def test_sweep_axis_filter_includes_baseline_and_preserves_case_order(
    tmp_path, monkeypatch, requested, expected
):
    monkeypatch.setenv("GCSFS_SUBSYSTEM_SWEEP_AXES", requested)
    cases = _configurator(tmp_path, _YAML_TWO_AXES).generate_cases()
    assert [(case.name, case.sweep_axis) for case in cases] == expected


def test_empty_sweep_axis_filter_runs_all_cases(tmp_path, monkeypatch):
    monkeypatch.delenv("GCSFS_SUBSYSTEM_SWEEP_AXES", raising=False)
    cases = _configurator(tmp_path, _YAML_TWO_AXES).generate_cases()
    assert [case.sweep_axis for case in cases] == ["baseline", "color", "shade"]


def test_unknown_sweep_axis_is_rejected(tmp_path, monkeypatch):
    monkeypatch.setenv("GCSFS_SUBSYSTEM_SWEEP_AXES", "workers")
    with pytest.raises(
        ValueError, match=r"unknown sweep axis.*workers.*baseline.*color"
    ):
        _configurator(tmp_path).generate_cases()


def test_describe_case_formats_name_or_falls_back_to_sweep_axis():
    p = _P("c", "b", "fake", "baseline", "red", 2)
    assert describe_case(p) == "'case-red-2'"

    class _BrokenP(_P):
        def benchmark_name(self):
            raise KeyError("bad")

    broken = _BrokenP("c", "b", "fake", "bad_axis", "red", 2)
    assert describe_case(broken) == "on sweep_axis 'bad_axis'"


def test_require_int_min_validates_type_and_bound():
    p = _P("c", "b", "fake", "baseline", "red", 2)
    assert require_int_min(p, "size", 2, "custom") is None

    with pytest.raises(ValueError, match=r"size must be >= 3, got 2 for case custom"):
        require_int_min(p, "size", 3, "custom")

    for bad in (True, False, 2.0, "2", None):
        p_bad = _P("c", "b", "fake", "baseline", "red", bad)
        with pytest.raises(
            ValueError, match=r"size must be an int \(not bool\).*for case custom"
        ):
            require_int_min(p_bad, "size", 0, "custom")


def test_config_defaults_to_configs_yaml(tmp_path, monkeypatch):
    monkeypatch.delenv("GCSFS_SUBSYSTEM_CONFIG", raising=False)
    cases = _configurator(tmp_path).generate_cases()
    assert cases[0].name == "case-red-3"


def test_config_env_var_selects_alternate_file(tmp_path, monkeypatch):
    (tmp_path / "configs.yaml").write_text(_YAML)
    (tmp_path / "configs.ci.yaml").write_text(
        _YAML.replace('color: "red"', 'color: "green"')
    )
    monkeypatch.setenv("GCSFS_SUBSYSTEM_CONFIG", "configs.ci.yaml")
    cases = _C(str(tmp_path / "configs.py")).generate_cases()
    assert cases[0].name == "case-green-3"


def test_config_env_var_missing_file_names_the_path(tmp_path, monkeypatch):
    monkeypatch.setenv("GCSFS_SUBSYSTEM_CONFIG", "configs.missing.yaml")
    with pytest.raises(FileNotFoundError, match="configs.missing.yaml"):
        _configurator(tmp_path).generate_cases()


def test_empty_scenarios_do_not_fail_sweep_axis_validation(tmp_path, monkeypatch):
    monkeypatch.setenv("GCSFS_SUBSYSTEM_SWEEP_AXES", "color")
    empty_yaml = "common:\n  size: 3\n  baseline:\n    color: 'red'\nscenarios: []\n"
    assert _configurator(tmp_path, empty_yaml).generate_cases() == []


def test_null_variants_treated_as_empty(tmp_path):
    yaml_text = (
        "common:\n  size: 3\n  baseline:\n    color: 'red'\n"
        "scenarios:\n  - name: 's'\n    variants: null\n"
    )
    cases = _configurator(tmp_path, yaml_text).generate_cases()
    assert [(c.name, c.sweep_axis) for c in cases] == [("case-red-3", "baseline")]


@pytest.mark.parametrize(
    "raw_variants", ["false", "0", "''", "{}", "'color'", "123", "true"]
)
def test_non_list_variants_are_rejected(tmp_path, raw_variants):
    yaml_text = (
        "common:\n  size: 3\n  baseline:\n    color: 'red'\n"
        f"scenarios:\n  - name: 's'\n    variants: {raw_variants}\n"
    )
    with pytest.raises(ValueError, match="variants: must be a list or null"):
        _configurator(tmp_path, yaml_text).generate_cases()


@pytest.mark.parametrize(
    ("s1_enabled", "s2_enabled", "include_disabled"),
    [
        (True, True, False),
        (False, True, False),
        (True, False, False),
        (False, False, False),
        (False, False, True),
    ],
)
def test_cross_scenario_duplicate_ids_are_rejected_including_disabled(
    tmp_path, s1_enabled, s2_enabled, include_disabled
):
    @dataclasses.dataclass
    class _ScenarioP:
        name: str
        bucket_name: str
        framework: str
        sweep_axis: str
        scenario: str
        alias: str = ""

        def benchmark_name(self):
            return self.alias or f"base-{self.scenario}"

    class _ScenarioC(OneFactorConfigurator):
        FRAMEWORK = "fake"
        PARAMS_CLASS = _ScenarioP

        def shared_keys(self, scenario, common_config):
            return {"scenario": scenario["name"]}

    yaml_text = (
        "common:\n  baseline: {}\n"
        "scenarios:\n"
        "  - name: 's1'\n"
        "    variants:\n"
        f"      - {{axis: 'a', alias: 'dup', enabled: {str(s1_enabled).lower()}}}\n"
        "  - name: 's2'\n"
        "    variants:\n"
        f"      - {{axis: 'a', alias: 'dup', enabled: {str(s2_enabled).lower()}}}\n"
    )
    (tmp_path / "configs.yaml").write_text(yaml_text)
    with pytest.raises(ValueError, match="share the benchmark id 'dup'"):
        _ScenarioC(str(tmp_path / "configs.py")).generate_cases(
            include_disabled=include_disabled
        )
