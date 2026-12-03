"""Fault catalogue: the six controlled fault types and their pure mutation logic.

Every fault targets one *logical* Bronze dataset, using exactly the dataset
names from Hana's ``data_quality/config/rules.yaml`` (for example
``bronze.plant1_generation``), so the injected fault, the Data Quality
anomaly, Sara's incident and the Grafana panels all speak the same language.

The functions in this module never touch the database; they are fully
unit-testable. ``injector.py`` applies them to selected Bronze rows.
"""

from __future__ import annotations

import copy
import math
import re
from dataclasses import asdict, dataclass, field
from typing import Any

# Logical Bronze datasets -> (Kafka topic, record kind). Mirrors rules.yaml.
DATASETS: dict[str, tuple[str, str]] = {
    "bronze.plant1_generation": ("solar-plant-1-generation", "generation"),
    "bronze.plant2_generation": ("solar-plant-2-generation", "generation"),
    "bronze.plant1_weather": ("solar-plant-1-weather", "weather"),
    "bronze.plant2_weather": ("solar-plant-2-weather", "weather"),
}

FIELDS: dict[str, tuple[str, ...]] = {
    "generation": ("DATE_TIME", "PLANT_ID", "SOURCE_KEY", "DC_POWER",
                   "AC_POWER", "DAILY_YIELD", "TOTAL_YIELD"),
    "weather": ("DATE_TIME", "PLANT_ID", "SOURCE_KEY", "AMBIENT_TEMPERATURE",
                "MODULE_TEMPERATURE", "IRRADIATION"),
}

NUMERIC_FIELDS: dict[str, tuple[str, ...]] = {
    "generation": ("DC_POWER", "AC_POWER", "DAILY_YIELD", "TOTAL_YIELD"),
    "weather": ("AMBIENT_TEMPERATURE", "MODULE_TEMPERATURE", "IRRADIATION"),
}

# Same numeric pattern as Hana's collector.py, so "non-numeric" means the same thing.
NUM_RE = r"^-?[0-9]+(\.[0-9]+)?([eE][-+]?[0-9]+)?$"
_NUM = re.compile(NUM_RE)
_FIELD_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")


class FaultSpecError(ValueError):
    """Raised when a fault specification is invalid."""


@dataclass(frozen=True)
class FaultType:
    name: str
    action: str                 # updated | inserted | deleted
    needs_field: bool
    kafka_supported: bool
    title: str
    story: str
    defaults: dict[str, Any] = field(default_factory=dict)


FAULT_TYPES: dict[str, FaultType] = {
    "schema_drift": FaultType(
        name="schema_drift", action="updated", needs_field=True, kafka_supported=True,
        title="Schema drift (renamed field)",
        story="The upstream API renames a field (e.g. DC_POWER -> DC_POWER_KW). "
              "Bronze schema check fails, the old field becomes NULL, and the ETL "
              "quarantines the rows.",
        defaults={"pct": 10.0, "field": {"generation": "DC_POWER", "weather": "IRRADIATION"}},
    ),
    "null_injection": FaultType(
        name="null_injection", action="updated", needs_field=True, kafka_supported=True,
        title="NULL injection",
        story="A sensor or API starts sending null for a measurement. Bronze null-rate "
              "check fails and the ETL quarantines the rows (invalid_<field>).",
        defaults={"pct": 15.0, "field": {"generation": "AC_POWER", "weather": "AMBIENT_TEMPERATURE"}},
    ),
    "duplicate_records": FaultType(
        name="duplicate_records", action="inserted", needs_field=False, kafka_supported=True,
        title="Duplicate records (replay)",
        story="A producer retry replays messages. Bronze duplicate-key check fails and "
              "the ETL quarantines the superseded copies.",
        defaults={"pct": 5.0},
    ),
    "out_of_range": FaultType(
        name="out_of_range", action="updated", needs_field=True, kafka_supported=True,
        title="Out-of-range values (calibration fault)",
        story="A sensor calibration error multiplies readings. Range and drift checks "
              "fail; the values are NOT rejected by the ETL, so they flow into Silver "
              "and distort Gold (the 'wrong dashboard' case).",
        # Generation: negate DC_POWER (rules: min 0, ETL rejects negatives).
        # Weather: IRRADIATION x10 (rules: max 1.5, ETL lets it through).
        defaults={"pct": 5.0, "field": {"generation": "DC_POWER", "weather": "IRRADIATION"},
                  "multiplier": {"generation": -1.0, "weather": 10.0}},
    ),
    "type_corruption": FaultType(
        name="type_corruption", action="updated", needs_field=True, kafka_supported=True,
        title="Type corruption (text in numeric field)",
        story="The source sends text such as 'N/A' in a numeric field. Bronze data-type "
              "check fails and the ETL quarantines the rows.",
        defaults={"pct": 3.0, "field": {"generation": "AC_POWER", "weather": "MODULE_TEMPERATURE"},
                  "value": "N/A"},
    ),
    "volume_drop": FaultType(
        name="volume_drop", action="deleted", needs_field=False, kafka_supported=False,
        title="Volume drop (missing data / partial load)",
        story="Part of a load never arrives (or an inverter goes offline). Row-count "
              "check fails against the baseline; dropping a whole inverter also breaks "
              "the Gold 22-inverter rule and makes the ETL refuse to publish.",
        defaults={"pct": 30.0},
    ),
}


@dataclass
class FaultSpec:
    fault_type: str
    dataset: str
    pct: float | None = None
    count: int | None = None
    field: str | None = None
    new_field: str | None = None
    value: Any = None
    multiplier: float | None = None
    source_key: str | None = None
    seed: str = "dbb"
    mode: str = "db"

    # ------------------------------------------------------------------ helpers
    @property
    def topic(self) -> str:
        return DATASETS[self.dataset][0]

    @property
    def kind(self) -> str:
        return DATASETS[self.dataset][1]

    @property
    def definition(self) -> FaultType:
        return FAULT_TYPES[self.fault_type]

    def to_params(self) -> dict:
        data = asdict(self)
        return {k: v for k, v in data.items()
                if v is not None and k not in ("fault_type", "dataset", "mode")}

    # --------------------------------------------------------------- validation
    def resolved(self, force: bool = False) -> "FaultSpec":
        """Return a copy with defaults applied and every argument validated."""
        if self.fault_type not in FAULT_TYPES:
            raise FaultSpecError(
                f"Unknown fault type '{self.fault_type}'. Choose one of {sorted(FAULT_TYPES)}.")
        if self.dataset not in DATASETS:
            raise FaultSpecError(
                f"Unknown dataset '{self.dataset}'. Choose one of {sorted(DATASETS)}.")
        spec = copy.deepcopy(self)
        ft = spec.definition

        if spec.mode not in ("db", "kafka"):
            raise FaultSpecError("mode must be 'db' or 'kafka'.")
        if spec.mode == "kafka" and not ft.kafka_supported:
            raise FaultSpecError(f"{spec.fault_type} cannot be injected through Kafka "
                                 "(deleting data is only possible in db mode).")

        if spec.count is not None and spec.pct is not None:
            raise FaultSpecError("Give either pct or count, not both.")
        if spec.count is None and spec.pct is None:
            spec.pct = float(ft.defaults.get("pct", 5.0))
        if spec.count is not None:
            if int(spec.count) != spec.count or spec.count < 1:
                raise FaultSpecError("count must be a positive integer.")
            spec.count = int(spec.count)
        if spec.pct is not None:
            spec.pct = float(spec.pct)
            if not (0 < spec.pct <= 100) or math.isnan(spec.pct):
                raise FaultSpecError("pct must be > 0 and <= 100.")
            from .config import MAX_PCT_WITHOUT_FORCE
            if spec.pct > MAX_PCT_WITHOUT_FORCE and not force:
                raise FaultSpecError(
                    f"pct {spec.pct} exceeds the {MAX_PCT_WITHOUT_FORCE}% safety cap; use --force.")

        if ft.needs_field:
            if spec.field is None:
                spec.field = ft.defaults["field"][spec.kind]
            if spec.field not in FIELDS[spec.kind]:
                raise FaultSpecError(
                    f"Field '{spec.field}' does not exist in {spec.kind} records "
                    f"({', '.join(FIELDS[spec.kind])}).")
        elif spec.field is not None:
            raise FaultSpecError(f"{spec.fault_type} does not take a field.")

        if spec.fault_type in ("out_of_range", "type_corruption") and \
                spec.field not in NUMERIC_FIELDS[spec.kind]:
            raise FaultSpecError(f"{spec.fault_type} needs a numeric field: "
                                 f"{', '.join(NUMERIC_FIELDS[spec.kind])}.")

        if spec.fault_type == "schema_drift":
            if spec.new_field is None:
                spec.new_field = f"{spec.field}_V2"
            if not _FIELD_NAME.fullmatch(spec.new_field):
                raise FaultSpecError("new_field must be a simple identifier.")
            if spec.new_field in FIELDS[spec.kind]:
                raise FaultSpecError("new_field must not be an existing field name.")
        elif spec.new_field is not None:
            raise FaultSpecError("new_field is only valid for schema_drift.")

        if spec.fault_type == "out_of_range":
            if spec.value is None and spec.multiplier is None:
                spec.multiplier = float(ft.defaults["multiplier"][spec.kind])
            if spec.value is not None and spec.multiplier is not None:
                raise FaultSpecError("out_of_range takes value or multiplier, not both.")
            if spec.multiplier is not None:
                spec.multiplier = float(spec.multiplier)
                if spec.multiplier in (0.0, 1.0) or math.isnan(spec.multiplier):
                    raise FaultSpecError("multiplier must change the value (not 0 or 1).")
            if spec.value is not None:
                try:
                    spec.value = float(spec.value)
                except (TypeError, ValueError) as exc:
                    raise FaultSpecError("out_of_range value must be numeric.") from exc
        elif spec.fault_type == "type_corruption":
            if spec.value is None:
                spec.value = ft.defaults["value"]
            spec.value = str(spec.value)
            if _NUM.fullmatch(spec.value):
                raise FaultSpecError("type_corruption value must be non-numeric text.")
            if spec.multiplier is not None:
                raise FaultSpecError("multiplier is only valid for out_of_range.")
        else:
            if spec.value is not None or spec.multiplier is not None:
                raise FaultSpecError(f"{spec.fault_type} does not take value/multiplier.")

        if spec.source_key is not None:
            spec.source_key = str(spec.source_key).strip()
            if not spec.source_key:
                raise FaultSpecError("source_key must not be empty.")
        spec.seed = str(spec.seed or "dbb")
        return spec


# --------------------------------------------------------------------------
# Pure record mutations (dict in -> new dict out)
# --------------------------------------------------------------------------

def _format_number(value: float) -> str:
    """Keep the textual style of the source CSV (strings, no scientific noise)."""
    if value == int(value) and abs(value) < 1e15:
        return str(int(value))
    return repr(float(value))


def mutate_record(record: dict, spec: FaultSpec) -> dict:
    """Return the corrupted copy of one Bronze JSON record for update-type faults.

    Duplicate records return an identical copy (the duplication is the fault).
    Volume drop has no mutated record (the row is deleted).
    """
    if not isinstance(record, dict):
        raise FaultSpecError("Bronze record_data must be a JSON object.")
    out = dict(record)
    ft = spec.fault_type

    if ft == "schema_drift":
        if spec.field not in out:
            raise FaultSpecError(f"Record has no field {spec.field}.")
        out[spec.new_field] = out.pop(spec.field)
    elif ft == "null_injection":
        out[spec.field] = None
    elif ft == "type_corruption":
        out[spec.field] = spec.value
    elif ft == "out_of_range":
        if spec.value is not None:
            out[spec.field] = _format_number(spec.value)
        else:
            raw = out.get(spec.field)
            text = "" if raw is None else str(raw).strip()
            if not _NUM.fullmatch(text):
                raise FaultSpecError(f"{spec.field}={raw!r} is not numeric; cannot multiply.")
            out[spec.field] = _format_number(float(text) * spec.multiplier)
    elif ft == "duplicate_records":
        pass
    elif ft == "volume_drop":
        raise FaultSpecError("volume_drop deletes rows; there is no mutated record.")
    else:  # pragma: no cover - guarded by FaultSpec.resolved
        raise FaultSpecError(f"Unsupported fault type {ft}.")
    return out


def selection_filter(spec: FaultSpec) -> tuple[str, list]:
    """Extra SQL predicate on bronze_records so only rows the fault can change are picked."""
    conds: list[str] = []
    args: list[Any] = []
    if spec.source_key:
        conds.append("record_data->>'SOURCE_KEY' = %s")
        args.append(spec.source_key)
    if spec.fault_type in ("schema_drift", "null_injection", "type_corruption"):
        conds.append("record_data ? %s AND record_data->>%s IS NOT NULL")
        args.extend([spec.field, spec.field])
    if spec.fault_type == "out_of_range":
        conds.append(f"(record_data->>%s) ~ '{NUM_RE}'")
        args.append(spec.field)
        if spec.multiplier is not None:
            # Multiplying zero changes nothing; pick rows with a real reading.
            conds.append(f"(record_data->>%s)::double precision <> 0")
            args.append(spec.field)
    return (" AND ".join(conds) if conds else "TRUE"), args


def target_row_count(total: int, spec: FaultSpec) -> int:
    """How many rows to corrupt. Always at least one when rows exist."""
    if total <= 0:
        return 0
    if spec.count is not None:
        return min(spec.count, total)
    return max(1, min(total, math.ceil(total * spec.pct / 100.0)))


def describe_fault_types() -> list[dict]:
    return [
        {"fault_type": ft.name, "title": ft.title, "action": ft.action,
         "kafka_supported": ft.kafka_supported, "story": ft.story,
         "defaults": ft.defaults}
        for ft in FAULT_TYPES.values()
    ]
