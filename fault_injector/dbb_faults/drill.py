"""End-to-end fault drill: inject -> detect -> (incident/RCA/impact) -> reset -> recover.

One drill answers the project's core question for a known, controlled fault:
*did the Data Black Box notice it, point at the right dataset, and go back to
healthy once the fault was removed?*
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from . import evaluation as ev
from . import injector, pipeline
from .config import DEFAULT_EVIDENCE_DIR
from .scenarios import Scenario


@dataclass
class DrillOptions:
    with_incidents: bool = True
    with_etl: bool = False
    etl_command: str | None = None
    keep_fault: bool = False
    live_alerts: bool = False
    resolve_incidents: bool = True
    evidence_dir: Path = DEFAULT_EVIDENCE_DIR
    actor: str = "fault_injector"
    allow_active_faults: bool = False


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def clean_baseline_runs(conn, dataset_name: str) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('obs.dataset_runs') IS NOT NULL")
        if not cur.fetchone()[0]:
            conn.commit()
            return 0
        cur.execute(
            """
            SELECT count(DISTINCT r.run_id)
            FROM obs.dataset_runs r JOIN obs.datasets d ON d.dataset_id = r.dataset_id
            WHERE d.name = %s AND r.status = 'clean' AND r.run_id NOT LIKE 'fault-%%'
            """,
            (dataset_name,),
        )
        n = cur.fetchone()[0]
    conn.commit()
    return int(n)


def latest_baseline_anomalies(conn, dataset_names: set[str]) -> list[dict]:
    """Return anomalies from the latest non-fault DQ run per dataset."""
    if not dataset_names:
        return []
    columns = ("dataset", "check", "column", "severity", "expected", "actual")
    with conn.cursor() as cur:
        cur.execute(
            """
            WITH latest AS (
                SELECT DISTINCT ON (r.dataset_id)
                       r.dataset_id, r.run_id
                FROM obs.dataset_runs r
                WHERE r.dataset_id IN (
                    SELECT dataset_id FROM obs.datasets WHERE name = ANY(%s)
                )
                  AND r.run_id NOT LIKE 'fault-%%'
                ORDER BY r.dataset_id, r.finished_at DESC NULLS LAST
            )
            SELECT d.name, a.check_type, a.column_name, a.severity,
                   a.expected, a.actual
            FROM latest l
            JOIN obs.datasets d ON d.dataset_id = l.dataset_id
            JOIN obs.anomalies a
              ON a.run_id = l.run_id AND a.dataset_id = l.dataset_id
            """,
            (list(dataset_names),),
        )
        return [dict(zip(columns, row)) for row in cur.fetchall()]


def _anomaly_signature(a: dict) -> tuple:
    keys = ("dataset", "check", "column", "severity", "expected", "actual")
    return tuple(str(a.get(k) or "").strip().lower() for k in keys)


def _incident_ids(result: dict | None) -> list[int]:
    if not result:
        return []
    return [int(i) for i in (result.get("ingestion") or {}).get("incident_ids") or []]


def _root_verdict(expected_root: str | None, incident_result: dict | None) -> dict:
    if not expected_root or not incident_result:
        return {"expected_root": expected_root, "verdict": "NOT_EVALUATED"}
    roots = []
    for inc in incident_result.get("incidents") or []:
        for key in ("root_dataset", "impact_root_dataset", "rca_incident_dataset"):
            if inc.get(key):
                roots.append(inc[key])
        roots.extend(c["dataset"] for c in inc.get("rca_candidates") or [] if c.get("dataset"))
    hit = expected_root in roots
    return {"expected_root": expected_root, "observed_roots": sorted(set(roots)),
            "verdict": "CORRECT" if hit else "NOT_FOUND"}


def run_drill(conn_factory: Callable[[], Any], scenario: Scenario,
              opts: DrillOptions, log: Callable[[str], None] = print) -> dict:
    spec = scenario.fault_spec().resolved(force=True)
    report: dict[str, Any] = {
        "scenario": scenario.name, "title": scenario.title, "story": scenario.story,
        "started_at": _now(), "fault": None, "steps": {}, "verdict": "FAILED",
    }
    t0 = time.monotonic()
    if not scenario.expected_bronze and not opts.with_etl:
        # Only observable through the ETL (e.g. inverter_outage): do not inject.
        report.update(verdict="SKIPPED_NEEDS_ETL", finished_at=_now(), duration_seconds=0.0,
                      note="This scenario is only observable through the ETL; rerun with --with-etl.")
        return report
    conn = conn_factory()
    fault_key = None
    try:
        # ---------------------------------------------------------- preflight
        active = injector.active_faults(conn)
        if active and not opts.allow_active_faults:
            raise injector.InjectionError(
                f"{len(active)} fault(s) still active ({', '.join(a['fault_key'] for a in active)}). "
                "Reset them first: python inject.py reset --all")
        baseline = clean_baseline_runs(conn, spec.dataset)
        report["steps"]["preflight"] = {
            "active_faults": len(active), "clean_baseline_runs": baseline,
            "baseline_ready": baseline >= 3,
            "note": None if baseline >= 3 else
            "Fewer than 3 clean DQ runs: drift and row-count-change checks are inactive.",
        }

        radius = ev.blast_radius(conn, spec.dataset)
        baseline_anomalies = latest_baseline_anomalies(conn, radius)

        # ------------------------------------------------------------- inject
        expected_all = scenario.all_expected()
        inj = injector.inject(conn, spec, actor=opts.actor, scenario=scenario.name,
                              expected_signals=expected_all)
        fault_key = inj["fault_key"]
        report["fault"] = inj
        log(f"[inject] {fault_key}: {inj['affected_rows']} rows of {spec.dataset} ({spec.fault_type})")

        # ------------------------------------------------------------- detect
        dq = pipeline.run_data_quality(scenario.dq_layer, fault_key)
        anomalies = ev.fetch_run_anomalies(conn, fault_key)
        detection = ev.evaluate_signals(scenario.expected_bronze, anomalies, radius)
        report["steps"]["detect"] = {"run_id": fault_key, "dq_status": dq.get("status"),
                                     "engine_ok": dq.get("engine_ok"),
                                     "anomalies": dq.get("anomalies"), **detection}
        log(f"[detect] {detection['verdict']}: {detection['found_count']}/"
            f"{detection['expected_count']} expected signals, {len(anomalies)} anomalies")

        incident_result = None
        if opts.with_incidents and anomalies:
            incident_result = pipeline.run_incident_intelligence(
                fault_key, recipient=None if opts.live_alerts else "dbb_fault_drill")
            report["steps"]["incidents"] = incident_result
            report["steps"]["root_cause"] = _root_verdict(scenario.expected_root, incident_result)
            log(f"[incident] {len(_incident_ids(incident_result))} incident(s); root cause "
                f"{report['steps']['root_cause']['verdict']}")

        # ------------------------------------------------ optional ETL stage
        etl_changed_outputs = False
        if opts.with_etl:
            etl = pipeline.run_etl(opts.etl_command)
            etl_changed_outputs = etl["published"]
            etl_stage: dict[str, Any] = {"etl": etl}
            if scenario.etl_expectation:
                ok = (etl["published"] if scenario.etl_expectation != "refuses_to_publish"
                      else etl.get("refused_by_quality_gate", False))
                etl_stage["etl_expectation"] = scenario.etl_expectation
                etl_stage["etl_behaviour_as_expected"] = ok
            if etl["published"]:
                run_etl_id = f"{fault_key}-etl"
                dq2 = pipeline.run_data_quality("all", run_etl_id)
                anomalies2 = ev.fetch_run_anomalies(conn, run_etl_id)
                etl_stage["dq"] = {"run_id": run_etl_id, "dq_status": dq2.get("status"),
                                   **ev.evaluate_signals(scenario.expected_after_etl,
                                                         anomalies2, radius)}
                if opts.with_incidents and anomalies2:
                    inc2 = pipeline.run_incident_intelligence(
                        run_etl_id, recipient=None if opts.live_alerts else "dbb_fault_drill")
                    etl_stage["incidents"] = inc2
                    incident_result = {
                        "ingestion": {"incident_ids": sorted(set(
                            _incident_ids(incident_result) + _incident_ids(inc2)))},
                        "incidents": (incident_result or {}).get("incidents", [])
                        + inc2.get("incidents", []),
                    }
            report["steps"]["after_etl"] = etl_stage
            log(f"[etl] published={etl['published']}"
                + (f", downstream {etl_stage['dq']['verdict']}" if "dq" in etl_stage else ""))

        # -------------------------------------------------------------- reset
        if opts.keep_fault:
            report["steps"]["reset"] = {"skipped": True,
                                        "note": f"Fault left active. Reset with: python inject.py reset {fault_key}"}
            report["verdict"] = "KEPT_ACTIVE"
            return report

        rs = injector.reset(conn, fault_key, actor=opts.actor)
        report["steps"]["reset"] = rs
        log(f"[reset] {rs['status']}: {rs['rows_restored_now']} rows restored")

        if etl_changed_outputs:
            report["steps"]["restore_etl"] = pipeline.run_etl(opts.etl_command)

        # ----------------------------------------------------------- recovery
        rec_id = f"{fault_key}-recovery"
        dq3 = pipeline.run_data_quality(scenario.dq_layer if not opts.with_etl else "all", rec_id)
        rec_anoms = [a for a in ev.fetch_run_anomalies(conn, rec_id) if a["dataset"] in radius]
        baseline_signatures = {_anomaly_signature(a) for a in baseline_anomalies}
        new_rec_anoms = [a for a in rec_anoms
                         if _anomaly_signature(a) not in baseline_signatures]
        recovered = dq3.get("engine_ok") and not new_rec_anoms and rs["status"] == "reset"
        report["steps"]["recovery"] = {
            "run_id": rec_id, "dq_status": dq3.get("status"),
            "anomalies_in_blast_radius": rec_anoms,
            "preexisting_baseline_anomalies": baseline_anomalies,
            "new_anomalies_in_blast_radius": new_rec_anoms,
            "verdict": "RECOVERED" if recovered else "NOT_RECOVERED",
        }
        log(f"[recovery] {report['steps']['recovery']['verdict']}")

        if opts.resolve_incidents and recovered:
            ids = _incident_ids(incident_result)
            if ids:
                report["steps"]["resolve_incidents"] = pipeline.resolve_incidents(ids, fault_key)

        # ------------------------------------------------------------ verdict
        detect_verdict = report["steps"]["detect"]["verdict"]
        etl_ok = True
        if "after_etl" in report["steps"]:
            st = report["steps"]["after_etl"]
            if st.get("etl_behaviour_as_expected") is False:
                etl_ok = False
            if "dq" in st and scenario.expected_after_etl and st["dq"]["verdict"] != "DETECTED":
                etl_ok = False
        if detect_verdict == "NO_EXPECTATION":
            # Nothing is expected at Bronze: the ETL gate is the detector.
            detect_ok = (report["steps"].get("after_etl") or {}).get("etl_behaviour_as_expected") is True
        else:
            detect_ok = detect_verdict == "DETECTED"
        report["verdict"] = "PASS" if (detect_ok and etl_ok and recovered) else "FAIL"
        return report

    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
        if fault_key and not opts.keep_fault:
            # Never leave a broken drill's fault behind.
            try:
                conn.rollback()
                report["steps"]["emergency_reset"] = injector.reset(conn, fault_key, actor=opts.actor)
            except Exception as reset_exc:   # pragma: no cover - reported to the user
                report["steps"]["emergency_reset"] = {"error": f"{type(reset_exc).__name__}: {reset_exc}"}
        return report
    finally:
        report["finished_at"] = _now()
        report["duration_seconds"] = round(time.monotonic() - t0, 1)
        if fault_key:
            try:
                ev.record_evaluation(conn, fault_key, {
                    "verdict": report["verdict"],
                    "detection": (report["steps"].get("detect") or {}).get("verdict"),
                    "root_cause": (report["steps"].get("root_cause") or {}).get("verdict"),
                    "recovery": (report["steps"].get("recovery") or {}).get("verdict"),
                    "error": report.get("error"),
                })
            except Exception:
                conn.rollback()
        conn.close()
        write_evidence(report, opts.evidence_dir)


def write_evidence(report: dict, evidence_dir: Path) -> Path:
    evidence_dir = Path(evidence_dir)
    evidence_dir.mkdir(parents=True, exist_ok=True)
    key = (report.get("fault") or {}).get("fault_key") or f"failed-{int(time.time())}"
    path = evidence_dir / f"drill_{report['scenario']}_{key}.json"
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    report["evidence_file"] = str(path)
    return path
