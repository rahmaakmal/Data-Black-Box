"""Glue to the other team modules, called exactly the way Airflow calls them.

* Hana  - ``data_quality/runner.py --layer <l> --run-id <id> --json``
* Sara  - ``incidents.service.ingest_run`` + RCA + impact + report (+ lifecycle)
* Arwa  - optional ETL command (``DBB_ETL_COMMAND``), e.g. a spark-submit wrapper

Each integration runs in a child process with the same DB_* environment, so a
failure in one module can never leave the injector's own connection in a bad state.
"""

from __future__ import annotations

import json
import os
import shlex
import subprocess
import sys
from pathlib import Path

from .config import DOCUMENTS_DIR

DQ_MARKER = "SUMMARY_JSON "
II_MARKER = "__DBB_FAULT_INCIDENTS__"


class IntegrationError(RuntimeError):
    """A teammate module could not be executed."""


def data_quality_dir() -> Path:
    return Path(os.getenv("DATA_QUALITY_PATH") or DOCUMENTS_DIR / "data_quality")


def incident_src_dir() -> Path:
    return Path(os.getenv("INCIDENT_INTELLIGENCE_PATH")
                or DOCUMENTS_DIR / "incident_intelligence" / "src")


def run_data_quality(layer: str, run_id: str, timeout: int = 900) -> dict:
    """Run Hana's engine. Returns its SUMMARY_JSON (status clean|anomalies|failed)."""
    dq = data_quality_dir()
    if not (dq / "runner.py").is_file():
        raise IntegrationError(f"Data Quality runner not found in {dq}")
    proc = subprocess.run(
        [sys.executable, "-B", str(dq / "runner.py"), "--layer", layer,
         "--run-id", run_id, "--json"],
        cwd=str(dq), env={**os.environ, "PYTHONUNBUFFERED": "1"},
        capture_output=True, text=True, timeout=timeout, check=False,
    )
    lines = [l[len(DQ_MARKER):] for l in proc.stdout.splitlines() if l.startswith(DQ_MARKER)]
    if not lines:
        tail = "\n".join((proc.stderr or proc.stdout or "").splitlines()[-20:])
        raise IntegrationError(f"Data Quality produced no summary (exit {proc.returncode}):\n{tail}")
    summary = json.loads(lines[-1])
    summary["exit_code"] = proc.returncode
    # The engine's 'failed' status also covers high/critical anomalies; only
    # 'errors' or skipped required tables mean the engine itself broke.
    summary["engine_ok"] = not summary.get("errors") and not summary.get("skipped_required")
    return summary


_INCIDENT_CODE = r'''
import json, os, sys
sys.path.insert(0, os.environ["DBB_II_SRC"])
from incidents import service as incident_service

recipient = os.environ.get("DBB_FAULT_RECIPIENT")
if recipient:
    # Keep fault drills out of the real 'operations' Telegram queue unless asked.
    _orig = incident_service.enqueue_incident_created
    def _isolated(cur, **kwargs):
        kwargs["recipient_key"] = recipient
        return _orig(cur, **kwargs)
    incident_service.enqueue_incident_created = _isolated

from rca.service import analyze_and_persist_incident
from impact.analyzer import calculate_incident_impact
from impact.physical_verifier import verify_incident_physical_impact
from incidents.report import build_incident_report

run_id = os.environ["DBB_FAULT_RUN_ID"]
ingestion = incident_service.ingest_run(run_id, actor="data_black_box:fault_injector")
results = []
for incident_id in ingestion.get("incident_ids") or []:
    iid = int(incident_id)
    item = {"incident_id": iid}
    try:
        rca = analyze_and_persist_incident(iid, run_id)
        analysis = (rca or {}).get("analysis") or {}
        cands = analysis.get("root_cause_candidates") or []
        item["rca_status"] = (rca or {}).get("status")
        item["rca_incident_dataset"] = (analysis.get("incident") or {}).get("dataset_name") \
            if isinstance(analysis.get("incident"), dict) else None
        item["rca_candidates"] = [
            {"dataset": c.get("dataset_name"), "score": c.get("evidence_score"),
             "rank": c.get("evidence_rank")} for c in cands[:5]]
    except Exception as exc:
        item["rca_error"] = f"{type(exc).__name__}: {exc}"
    try:
        impact = calculate_incident_impact(iid)
        item["impact_root_dataset"] = impact.get("root_dataset_name")
        item["impacted_datasets"] = [d.get("dataset_name") for d in impact.get("impacted_datasets") or []]
    except Exception as exc:
        item["impact_error"] = f"{type(exc).__name__}: {exc}"
    try:
        verify_incident_physical_impact(iid)
    except Exception as exc:
        item["physical_verification_error"] = f"{type(exc).__name__}: {exc}"
    try:
        report = build_incident_report(iid)
        inc = report.get("incident") or {}
        root = report.get("root_dataset") or {}
        item["title"] = inc.get("title")
        item["severity"] = inc.get("severity")
        item["evidence_score"] = inc.get("evidence_score")
        item["root_dataset"] = root.get("dataset_name") if isinstance(root, dict) else None
    except Exception as exc:
        item["report_error"] = f"{type(exc).__name__}: {exc}"
    results.append(item)

print("__DBB_FAULT_INCIDENTS__" + json.dumps({"ingestion": ingestion, "incidents": results}, default=str))
'''


def run_incident_intelligence(run_id: str, recipient: str | None = "dbb_fault_drill",
                              timeout: int = 900) -> dict:
    """Ingest the run into Sara's incident system and run RCA/impact/report."""
    src = incident_src_dir()
    if not (src / "incidents" / "service.py").is_file():
        raise IntegrationError(f"Incident Intelligence not found in {src}")
    env = {**os.environ, "DBB_II_SRC": str(src), "DBB_FAULT_RUN_ID": run_id,
           "PYTHONPATH": str(src), "PYTHONUNBUFFERED": "1"}
    if recipient:
        env["DBB_FAULT_RECIPIENT"] = recipient
    else:
        env.pop("DBB_FAULT_RECIPIENT", None)
    proc = subprocess.run([sys.executable, "-B", "-c", _INCIDENT_CODE], cwd=str(src), env=env,
                          capture_output=True, text=True, timeout=timeout, check=False)
    lines = [l[len(II_MARKER):] for l in proc.stdout.splitlines() if l.startswith(II_MARKER)]
    if proc.returncode != 0 or not lines:
        tail = "\n".join((proc.stderr or proc.stdout or "").splitlines()[-25:])
        raise IntegrationError(f"Incident Intelligence failed (exit {proc.returncode}):\n{tail}")
    return json.loads(lines[-1])


_RESOLVE_CODE = r'''
import json, os, sys
sys.path.insert(0, os.environ["DBB_II_SRC"])
from incidents.lifecycle import transition_incident_status
out = []
for iid in json.loads(os.environ["DBB_INCIDENT_IDS"]):
    try:
        r = transition_incident_status(int(iid), "resolved", "data_black_box:fault_injector",
                                       os.environ["DBB_RESOLVE_REASON"])
        out.append({"incident_id": iid, "status": "resolved"})
    except Exception as exc:
        out.append({"incident_id": iid, "error": f"{type(exc).__name__}: {exc}"})
print("__DBB_RESOLVE__" + json.dumps(out, default=str))
'''


def resolve_incidents(incident_ids: list[int], fault_key: str, timeout: int = 300) -> list[dict]:
    """Close drill incidents after reset so they do not stay open on dashboards."""
    if not incident_ids:
        return []
    src = incident_src_dir()
    env = {**os.environ, "DBB_II_SRC": str(src), "PYTHONPATH": str(src),
           "DBB_INCIDENT_IDS": json.dumps(incident_ids),
           "DBB_RESOLVE_REASON": f"Fault drill {fault_key} reset and recovery verified"}
    proc = subprocess.run([sys.executable, "-B", "-c", _RESOLVE_CODE], cwd=str(src), env=env,
                          capture_output=True, text=True, timeout=timeout, check=False)
    lines = [l[len("__DBB_RESOLVE__"):] for l in proc.stdout.splitlines()
             if l.startswith("__DBB_RESOLVE__")]
    if not lines:
        tail = "\n".join((proc.stderr or proc.stdout or "").splitlines()[-15:])
        raise IntegrationError(f"Incident resolution failed:\n{tail}")
    return json.loads(lines[-1])


def run_etl(command: str | None = None, timeout: int = 3600) -> dict:
    """Run the Silver/Gold ETL through a configured command (DBB_ETL_COMMAND)."""
    command = command or os.getenv("DBB_ETL_COMMAND")
    if not command:
        raise IntegrationError("No ETL command configured (set DBB_ETL_COMMAND or --etl-command).")
    proc = subprocess.run(shlex.split(command), capture_output=True, text=True,
                          timeout=timeout, check=False)
    tail = "\n".join((proc.stdout + "\n" + proc.stderr).strip().splitlines()[-15:])
    pw = os.getenv("DB_PASSWORD") or os.getenv("POSTGRES_PASSWORD")
    if pw:
        tail = tail.replace(pw, "[REDACTED]")
    output = proc.stdout + "\n" + proc.stderr
    return {"command": command, "exit_code": proc.returncode,
            "published": proc.returncode == 0,
            # silver_gold_etl_solar.py raises "... refusing --write" when its QA gate fails.
            "refused_by_quality_gate": proc.returncode != 0 and "refusing --write" in output,
            "log_tail": tail}
