"""Scenario catalogue loader and validator (config/scenarios.yaml)."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from .config import DEFAULT_SCENARIOS
from .faults import FAULT_TYPES, FaultSpec

VALID_LAYERS = ("bronze", "silver", "gold", "all")
VALID_ETL = ("publishes", "publishes_with_rejections", "refuses_to_publish")
SIGNAL_KEYS = {"dataset", "check", "column", "severity"}


class ScenarioError(ValueError):
    pass


@dataclass
class Scenario:
    name: str
    title: str
    story: str
    fault: dict
    dq_layer: str = "all"
    expected_bronze: list[dict] = field(default_factory=list)
    expected_after_etl: list[dict] = field(default_factory=list)
    etl_expectation: str | None = None
    expected_root: str | None = None
    story_ar: str | None = None

    def fault_spec(self) -> FaultSpec:
        f = dict(self.fault)
        return FaultSpec(
            fault_type=f.pop("type"), dataset=f.pop("dataset"),
            pct=f.pop("pct", None), count=f.pop("count", None),
            field=f.pop("field", None), new_field=f.pop("new_field", None),
            value=f.pop("value", None), multiplier=f.pop("multiplier", None),
            source_key=f.pop("source_key", None), seed=f.pop("seed", "dbb"),
            mode=f.pop("mode", "db"),
        )

    def all_expected(self) -> list[dict]:
        return ([{**s, "phase": "bronze"} for s in self.expected_bronze]
                + [{**s, "phase": "after_etl"} for s in self.expected_after_etl])


def _signals(raw: Any, where: str) -> list[dict]:
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ScenarioError(f"{where} must be a list.")
    out = []
    for i, item in enumerate(raw, 1):
        if not isinstance(item, dict) or "dataset" not in item or "check" not in item:
            raise ScenarioError(f"{where}[{i}] needs at least dataset and check.")
        unknown = set(item) - SIGNAL_KEYS
        if unknown:
            raise ScenarioError(f"{where}[{i}] has unknown keys {sorted(unknown)}.")
        out.append(dict(item))
    return out


def load_catalog(path: Path | str | None = None) -> dict[str, Scenario]:
    path = Path(path or DEFAULT_SCENARIOS)
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(doc, dict) or not isinstance(doc.get("scenarios"), dict):
        raise ScenarioError("scenarios.yaml must contain a 'scenarios' mapping.")
    catalog: dict[str, Scenario] = {}
    for name, body in doc["scenarios"].items():
        if not isinstance(body, dict):
            raise ScenarioError(f"Scenario {name} must be a mapping.")
        expected = body.get("expected") or {}
        sc = Scenario(
            name=name,
            title=str(body.get("title") or name),
            story=str(body.get("story") or ""),
            story_ar=body.get("story_ar"),
            fault=dict(body.get("fault") or {}),
            dq_layer=str(body.get("dq_layer", "all")),
            expected_bronze=_signals(expected.get("bronze"), f"{name}.expected.bronze"),
            expected_after_etl=_signals(expected.get("after_etl"), f"{name}.expected.after_etl"),
            etl_expectation=body.get("etl_expectation"),
            expected_root=body.get("expected_root"),
        )
        if sc.fault.get("type") not in FAULT_TYPES:
            raise ScenarioError(f"Scenario {name}: unknown fault type {sc.fault.get('type')}.")
        if sc.dq_layer not in VALID_LAYERS:
            raise ScenarioError(f"Scenario {name}: dq_layer must be one of {VALID_LAYERS}.")
        if sc.etl_expectation is not None and sc.etl_expectation not in VALID_ETL:
            raise ScenarioError(f"Scenario {name}: etl_expectation must be one of {VALID_ETL}.")
        sc.fault_spec().resolved(force=True)   # validates every fault argument
        catalog[name] = sc
    return catalog
