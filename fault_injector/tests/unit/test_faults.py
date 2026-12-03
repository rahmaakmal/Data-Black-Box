"""Unit tests: fault specs, pure mutations, selection filters (no database)."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from dbb_faults.faults import (  # noqa: E402
    DATASETS, FAULT_TYPES, FaultSpec, FaultSpecError, mutate_record,
    selection_filter, target_row_count,
)

GEN = {"DATE_TIME": "15-05-2020 12:00", "PLANT_ID": "4135001", "SOURCE_KEY": "1BY6WEcLGh8j5v7",
       "DC_POWER": "1234.5", "AC_POWER": "120.25", "DAILY_YIELD": "500", "TOTAL_YIELD": "6259559"}
WEA = {"DATE_TIME": "2020-05-15 12:00:00", "PLANT_ID": "4135001", "SOURCE_KEY": "HmiyD2TTLFNqkNe",
       "AMBIENT_TEMPERATURE": "31.2", "MODULE_TEMPERATURE": "50.1", "IRRADIATION": "0.8"}


def spec(ft, ds="bronze.plant1_generation", **kw):
    return FaultSpec(fault_type=ft, dataset=ds, **kw).resolved()


def test_exactly_six_fault_types():
    assert set(FAULT_TYPES) == {"schema_drift", "null_injection", "duplicate_records",
                                "out_of_range", "type_corruption", "volume_drop"}


def test_datasets_match_data_quality_names():
    assert set(DATASETS) == {"bronze.plant1_generation", "bronze.plant2_generation",
                             "bronze.plant1_weather", "bronze.plant2_weather"}


def test_defaults_applied():
    s = spec("schema_drift")
    assert s.field == "DC_POWER" and s.new_field == "DC_POWER_V2" and s.pct == 10.0
    w = spec("out_of_range", "bronze.plant2_weather")
    assert w.field == "IRRADIATION" and w.multiplier == 10.0
    g = spec("out_of_range")
    assert g.field == "DC_POWER" and g.multiplier == -1.0
    t = spec("type_corruption")
    assert t.value == "N/A"


@pytest.mark.parametrize("kwargs, msg", [
    ({"fault_type": "nope"}, "Unknown fault type"),
    ({"dataset": "silver.plant1_generation"}, "Unknown dataset"),
    ({"pct": 0}, "pct must be"),
    ({"pct": 101}, "pct must be"),
    ({"pct": 80}, "safety cap"),
    ({"pct": 5, "count": 3}, "either pct or count"),
    ({"count": 0}, "positive integer"),
    ({"field": "IRRADIATION"}, "does not exist"),
    ({"new_field": "AC_POWER"}, "existing field"),
    ({"new_field": "bad name!"}, "simple identifier"),
    ({"mode": "ftp"}, "mode must be"),
])
def test_invalid_specs(kwargs, msg):
    base = {"fault_type": "schema_drift", "dataset": "bronze.plant1_generation"}
    base.update(kwargs)
    with pytest.raises(FaultSpecError, match=msg):
        FaultSpec(**base).resolved()


def test_force_allows_large_pct():
    assert FaultSpec("volume_drop", "bronze.plant1_weather", pct=100).resolved(force=True).pct == 100


def test_volume_drop_not_possible_through_kafka():
    with pytest.raises(FaultSpecError, match="Kafka"):
        spec("volume_drop", mode="kafka")


def test_out_of_range_needs_numeric_field():
    with pytest.raises(FaultSpecError, match="numeric field"):
        spec("out_of_range", field="SOURCE_KEY")


def test_type_corruption_rejects_numeric_text():
    with pytest.raises(FaultSpecError, match="non-numeric"):
        spec("type_corruption", value="12.5")


def test_schema_drift_renames_field_and_keeps_value():
    out = mutate_record(GEN, spec("schema_drift", new_field="DC_POWER_KW"))
    assert "DC_POWER" not in out and out["DC_POWER_KW"] == "1234.5"
    assert GEN["DC_POWER"] == "1234.5", "input must not be mutated"


def test_null_injection():
    assert mutate_record(WEA, spec("null_injection", "bronze.plant1_weather"))["AMBIENT_TEMPERATURE"] is None


def test_type_corruption_sets_text():
    assert mutate_record(GEN, spec("type_corruption", value="ERR"))["AC_POWER"] == "ERR"


def test_out_of_range_multiplier_and_value():
    assert mutate_record(WEA, spec("out_of_range", "bronze.plant1_weather"))["IRRADIATION"] == "8"
    assert mutate_record(GEN, spec("out_of_range"))["DC_POWER"] == "-1234.5"
    assert mutate_record(GEN, spec("out_of_range", value=99999))["DC_POWER"] == "99999"


def test_out_of_range_on_non_numeric_raises():
    bad = dict(GEN, DC_POWER="N/A")
    with pytest.raises(FaultSpecError):
        mutate_record(bad, spec("out_of_range"))


def test_duplicate_returns_identical_copy():
    out = mutate_record(GEN, spec("duplicate_records"))
    assert out == GEN and out is not GEN


def test_volume_drop_has_no_mutation():
    with pytest.raises(FaultSpecError):
        mutate_record(GEN, spec("volume_drop"))


def test_target_row_count():
    s = spec("null_injection", pct=10)
    assert target_row_count(68778, s) == 6878
    assert target_row_count(3, s) == 1
    assert target_row_count(0, s) == 0
    assert target_row_count(10, spec("null_injection", count=50)) == 10


def test_selection_filter_only_picks_changeable_rows():
    sql, args = selection_filter(spec("out_of_range", "bronze.plant1_weather"))
    assert "<> 0" in sql and args == ["IRRADIATION", "IRRADIATION"]
    sql, args = selection_filter(spec("duplicate_records", source_key="abc"))
    assert args == ["abc"]
    sql, args = selection_filter(spec("schema_drift"))
    assert "?" in sql and args == ["DC_POWER", "DC_POWER"]


def test_params_are_serialisable():
    p = spec("schema_drift", new_field="X_KW").to_params()
    assert p == {"pct": 10.0, "field": "DC_POWER", "new_field": "X_KW", "seed": "dbb"}
