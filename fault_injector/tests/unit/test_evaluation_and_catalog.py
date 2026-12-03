"""Unit tests: signal evaluation, scenario catalogue, configuration guards, CLI parser."""

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

import inject  # noqa: E402
from dbb_faults import config  # noqa: E402
from dbb_faults.evaluation import evaluate_signals, signal_matches  # noqa: E402
from dbb_faults.scenarios import ScenarioError, load_catalog  # noqa: E402

A_SCHEMA = {"dataset": "bronze.plant1_generation", "check": "schema", "column": None, "severity": "critical"}
A_NULL = {"dataset": "bronze.plant1_generation", "check": "null_rate", "column": "DC_POWER", "severity": "high"}
A_OTHER = {"dataset": "bronze.plant2_weather", "check": "range", "column": "IRRADIATION", "severity": "medium"}


def test_signal_matching_uses_only_given_keys():
    assert signal_matches({"dataset": "bronze.plant1_generation", "check": "schema"}, A_SCHEMA)
    assert signal_matches({"check": "null_rate", "column": "dc_power"}, A_NULL)   # column case-insensitive
    assert not signal_matches({"check": "null_rate", "severity": "critical"}, A_NULL)


def test_detected_partial_missed():
    exp = [{"dataset": "bronze.plant1_generation", "check": "schema"},
           {"dataset": "bronze.plant1_generation", "check": "null_rate", "column": "DC_POWER"}]
    assert evaluate_signals(exp, [A_SCHEMA, A_NULL])["verdict"] == "DETECTED"
    r = evaluate_signals(exp, [A_SCHEMA])
    assert r["verdict"] == "PARTIAL" and r["recall"] == 0.5 and len(r["missing"]) == 1
    assert evaluate_signals(exp, [])["verdict"] == "MISSED"
    assert evaluate_signals([], [A_SCHEMA])["verdict"] == "NO_EXPECTATION"


def test_blast_radius_flags_unrelated_anomalies():
    r = evaluate_signals([{"check": "schema"}], [A_SCHEMA, A_OTHER],
                         blast_radius={"bronze.plant1_generation", "silver.plant1_generation"})
    assert r["outside_blast_radius"] == [A_OTHER]
    assert r["additional_anomalies"] == [A_OTHER]


def test_catalog_loads_and_covers_every_fault_type():
    catalog = load_catalog()
    assert len(catalog) >= 6
    types = {s.fault["type"] for s in catalog.values()}
    assert types == {"schema_drift", "null_injection", "duplicate_records",
                     "out_of_range", "type_corruption", "volume_drop"}
    for s in catalog.values():
        assert s.expected_root and s.expected_root.startswith("bronze.")
        for sig in s.expected_bronze:
            assert sig["dataset"].startswith("bronze.")


def test_catalog_datasets_and_checks_exist_in_data_quality_rules():
    import yaml

    rules = yaml.safe_load((config.DOCUMENTS_DIR / "data_quality" / "config" / "rules.yaml").read_text())
    names = {d["name"] for d in rules["datasets"]}
    checks = {r["check"] for r in rules["rules"]}
    for s in load_catalog().values():
        for sig in s.all_expected():
            assert sig["dataset"] in names, sig
            assert sig["check"] in checks, sig


def test_catalog_validation_errors(tmp_path):
    bad = tmp_path / "s.yaml"
    bad.write_text("scenarios:\n  x:\n    fault: {type: teleport, dataset: bronze.plant1_weather}\n")
    with pytest.raises(ScenarioError):
        load_catalog(bad)
    bad.write_text("scenarios:\n  x:\n    fault: {type: volume_drop, dataset: bronze.plant1_weather}\n"
                   "    expected: {bronze: [{dataset: a.b, check: row_count, colour: red}]}\n")
    with pytest.raises(ScenarioError, match="unknown keys"):
        load_catalog(bad)


def test_db_config_fail_closed():
    with pytest.raises(config.ConfigError, match="DB_HOST"):
        config.build_db_config({})
    cfg = config.build_db_config({"DB_HOST": "h", "DB_NAME": "n", "DB_USER": "u", "DB_PASSWORD": "p"})
    assert cfg["port"] == 5432 and cfg["application_name"] == "data_black_box_fault_injector"
    with pytest.raises(config.ConfigError):
        config.build_db_config({"DB_HOST": "h", "DB_NAME": "n", "DB_USER": "u", "DB_PASSWORD": "p",
                                "DB_PORT": "99999"})


def test_database_allow_list():
    config.assert_database_allowed("bronze_db_incident_it_20261201", {})
    with pytest.raises(config.ConfigError, match="allow-list"):
        config.assert_database_allowed("production", {})
    config.assert_database_allowed("staging", {"FAULT_INJECTOR_ALLOWED_DBS": "staging, other"})


def test_cli_parser_accepts_json_after_subcommand():
    args = inject.build_parser().parse_args(["status", "--json"])
    assert args.json is True
    args = inject.build_parser().parse_args(["--json", "inject", "volume_drop", "--dataset",
                                             "bronze.plant1_weather", "--count", "3", "--dry-run"])
    assert args.json and args.count == 3 and args.dry_run


def test_cli_list_runs_without_database(capsys):
    assert inject.main(["list"]) == 0
    assert "schema_drift" in capsys.readouterr().out
