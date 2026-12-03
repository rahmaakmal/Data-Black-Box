import argparse
import json
import sys
import uuid
from pathlib import Path

import yaml
from psycopg2.extras import Json

from db import get_conn
from collector import collect, table_exists, col_expr, num_expr, from_where, column_type
from baseline import get_baseline
from checks import CHECKS

BASE = Path(__file__).resolve().parent


class Ctx:
    def __init__(self, cur, ds, dataset_id, rule_id, rule, run_id, metrics):
        self.cur, self.ds, self.dataset_id = cur, ds, dataset_id
        self.rule_id, self.run_id, self.metrics = rule_id, run_id, metrics
        self.column = rule["column"]
        self.params = rule["params"]
        self.severity = rule["severity"]
        self.check = rule["check"]

    def metric(self, name, column=None):
        return self.metrics.get((name, column))

    def baseline(self, name, column):
        return get_baseline(self.cur, self.dataset_id, name, column, self.run_id)

    def col_expr(self, c):
        return col_expr(self.ds, c)

    def num_expr(self, c):
        return num_expr(self.ds, c)

    def from_where(self):
        return from_where(self.ds)

    def column_type(self, table, column):
        return column_type(self.cur, table, column)

    def anomaly(self, expected, actual, message, details=None):
        return {"run_id": self.run_id, "dataset_id": self.dataset_id,
                "rule_id": self.rule_id, "check_type": self.check,
                "column_name": self.column, "expected": expected, "actual": actual,
                "severity": self.severity, "message": message,
                "details": Json(details or {})}


SCHEMA_LOCK_KEY = 727_001   # arbitrary application-wide key for the obs DDL lock


def init_schema(conn):
    """Create/upgrade the obs schema. A transaction-level advisory lock serialises concurrent runners
    (e.g. parallel Airflow tasks on a fresh database), which otherwise collide on CREATE ... IF NOT EXISTS."""
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEMA_LOCK_KEY,))
        cur.execute((BASE / "sql" / "001_obs_schema.sql").read_text(encoding="utf-8"))
    conn.commit()    # releases the lock


def upsert_dataset(cur, ds):
    cur.execute("""
        INSERT INTO obs.datasets (name, layer, source_table, topic_filter, key_columns)
        VALUES (%s,%s,%s,%s,%s)
        ON CONFLICT (name) DO UPDATE SET layer=EXCLUDED.layer,
            source_table=EXCLUDED.source_table, topic_filter=EXCLUDED.topic_filter,
            key_columns=EXCLUDED.key_columns
        RETURNING dataset_id""",
        (ds["name"], ds["layer"], ds["source_table"], ds.get("topic_filter"), ds.get("key_columns")))
    return cur.fetchone()[0]


def upsert_rule(cur, dataset_id, rule):
    cur.execute("""
        INSERT INTO obs.check_rules (dataset_id, check_type, column_name, params, severity, enabled)
        VALUES (%s,%s,%s,%s,%s,%s)
        ON CONFLICT (dataset_id, check_type, (COALESCE(column_name, '')))
        DO UPDATE SET params=EXCLUDED.params, severity=EXCLUDED.severity, enabled=EXCLUDED.enabled
        RETURNING rule_id""",
        (dataset_id, rule["check"], rule["column"], Json(rule["params"]),
         rule["severity"], rule.get("enabled", True)))
    return cur.fetchone()[0]


def expand_rules(cfg):
    out = {}
    for r in cfg.get("rules", []):
        names = r.get("datasets") or [r["dataset"]]
        cols = r.get("columns") or [r.get("column")]
        for n in names:
            for c in cols:
                out.setdefault(n, []).append({
                    "check": r["check"], "column": c,
                    "params": r.get("params", {}),
                    "severity": r.get("severity", "medium"),
                    "enabled": r.get("enabled", True)})
    return out


def insert_anomaly(cur, a):
    cur.execute("""
        INSERT INTO obs.anomalies (run_id, dataset_id, rule_id, check_type, column_name,
            expected, actual, severity, message, details)
        VALUES (%(run_id)s,%(dataset_id)s,%(rule_id)s,%(check_type)s,%(column_name)s,
                %(expected)s,%(actual)s,%(severity)s,%(message)s,%(details)s)""", a)


def _record_dataset_error(cur, dataset_id, run_id, message):
    """Persist a dataset-level engine failure, including pre-check failures."""
    cur.execute("DELETE FROM obs.dataset_metrics WHERE dataset_id=%s AND run_id=%s", (dataset_id, run_id))
    cur.execute("DELETE FROM obs.anomalies WHERE dataset_id=%s AND run_id=%s", (dataset_id, run_id))
    cur.execute("""
        INSERT INTO obs.dataset_runs (run_id, dataset_id, status, anomaly_count, error_count)
        VALUES (%s,%s,'error',0,1)
        ON CONFLICT (run_id, dataset_id) DO UPDATE SET
            status='error', anomaly_count=0,
            error_count=1, finished_at=now()
    """, (run_id, dataset_id))
    print(f"  [DATASET ERROR] {message}")


def _schema_rules_after_failure(conn, cur, ds, dataset_id, run_id, rules):
    """Metrics could not be collected (typically a missing/renamed column). The schema rules need no
    metrics, so run them anyway: the contract violation then reaches obs.anomalies (and Sara) instead of
    only showing up as an engine error. The dataset stays recorded as 'error'."""
    found = 0
    for rule in rules:
        if rule["check"] != "schema" or not rule.get("enabled", True):
            continue
        try:
            rule_id = upsert_rule(cur, dataset_id, rule)
            ctx = Ctx(cur, ds, dataset_id, rule_id, rule, run_id, {})
            anomalies = CHECKS["schema"](ctx)
            for a in anomalies:
                insert_anomaly(cur, a)
            conn.commit()
            for a in anomalies:
                found += 1
                print(f"  [ANOMALY] {ds['name']} | {a['check_type']} | {a['column_name']} | {a['message']}")
        except Exception as exc:
            conn.rollback()
            print(f"  [ERROR] schema rule after metrics failure on {ds['name']}: {exc}")
    if found:
        try:
            cur.execute("UPDATE obs.dataset_runs SET anomaly_count=%s WHERE run_id=%s AND dataset_id=%s",
                        (found, run_id, dataset_id))
            conn.commit()
        except Exception:
            conn.rollback()
    return found


def run_checks(layer: str, run_id: str, rules_file=None) -> dict:
    """Run configured checks and return an Airflow-friendly summary.
    status: clean | anomalies | failed. Exit mapping: 0 | 1 | 2.
    """
    path = Path(rules_file) if rules_file else BASE / "config" / "rules.yaml"
    cfg = yaml.safe_load(path.read_text(encoding="utf-8"))
    rules_by_ds = expand_rules(cfg)
    conn = get_conn()
    res = {"run_id": run_id, "anomalies": 0, "errors": 0,
           "skipped_required": [], "skipped_optional": [], "datasets": {}}
    try:
        init_schema(conn)
        with conn.cursor() as cur:
            for ds in cfg["datasets"]:
                if layer != "all" and ds["layer"] != layer:
                    continue
                required = ds.get("required", True)
                dataset_id = None
                if not table_exists(cur, ds["source_table"]):
                    if required:
                        try:
                            dataset_id = upsert_dataset(cur, ds)
                            _record_dataset_error(cur, dataset_id, run_id,
                                                  f"required table {ds['source_table']} does not exist")
                            conn.commit()
                        except Exception:
                            conn.rollback()
                        res["skipped_required"].append(ds["name"])
                        res["errors"] += 1
                        res["datasets"][ds["name"]] = {"anomalies": 0, "errors": 1, "status": "error"}
                        print(f"[MISSING] {ds['name']}: required table {ds['source_table']} does not exist")
                    else:
                        res["skipped_optional"].append(ds["name"])
                        print(f"[skip] {ds['name']}: optional table {ds['source_table']} does not exist")
                    continue

                found, errs = 0, 0
                try:
                    dataset_id = upsert_dataset(cur, ds)
                    # Re-running the same run_id replaces prior measurements and outcomes.
                    cur.execute("DELETE FROM obs.dataset_metrics WHERE dataset_id=%s AND run_id=%s",
                                (dataset_id, run_id))
                    cur.execute("DELETE FROM obs.anomalies WHERE dataset_id=%s AND run_id=%s",
                                (dataset_id, run_id))
                    cur.execute("DELETE FROM obs.dataset_runs WHERE dataset_id=%s AND run_id=%s",
                                (dataset_id, run_id))
                    # Bronze extraction requires record_data to be JSONB. Fail explicitly
                    # before using JSON operators if the physical source type has drifted.
                    if ds["layer"] == "bronze" and ds.get("expected_types", {}).get("record_data") == "jsonb":
                        physical_type = column_type(cur, ds["source_table"], "record_data")
                        if physical_type is None or physical_type[1] != "jsonb":
                            actual_type = physical_type[0] if physical_type else "missing column"
                            raise RuntimeError(f"{ds['source_table']}.record_data must be JSONB; actual={actual_type}")
                    metrics = collect(cur, ds, dataset_id, run_id)
                    conn.commit()
                except Exception as exc:
                    conn.rollback()
                    try:
                        dataset_id = upsert_dataset(cur, ds)
                        _record_dataset_error(cur, dataset_id, run_id, f"metrics collection failed: {exc}")
                        conn.commit()
                    except Exception as persist_exc:
                        conn.rollback()
                        print(f"  [FATAL] could not persist metrics failure: {persist_exc}")
                    res["errors"] += 1
                    n_schema = _schema_rules_after_failure(conn, cur, ds, dataset_id, run_id,
                                                           rules_by_ds.get(ds["name"], []))
                    res["anomalies"] += n_schema
                    res["datasets"][ds["name"]] = {"anomalies": n_schema, "errors": 1, "status": "error"}
                    print(f"  [ERROR] metrics collection failed on {ds['name']}: {exc}")
                    continue

                for rule in rules_by_ds.get(ds["name"], []):
                    try:
                        rule_id = upsert_rule(cur, dataset_id, rule)
                        if not rule.get("enabled", True):
                            conn.commit()
                            continue
                        ctx = Ctx(cur, ds, dataset_id, rule_id, rule, run_id, metrics)
                        anomalies = CHECKS[rule["check"]](ctx)
                        for a in anomalies:
                            insert_anomaly(cur, a)
                        conn.commit()
                        for a in anomalies:
                            found += 1
                            print(f"  [ANOMALY] {ds['name']} | {a['check_type']} | "
                                  f"{a['column_name']} | {a['message']}")
                    except Exception as exc:
                        conn.rollback()
                        errs += 1
                        print(f"  [ERROR] rule {rule['check']}/{rule['column']} on {ds['name']}: {exc}")

                status = "error" if errs else ("anomaly" if found else "clean")
                cur.execute("""INSERT INTO obs.dataset_runs
                               (run_id, dataset_id, status, anomaly_count, error_count)
                               VALUES (%s,%s,%s,%s,%s)
                               ON CONFLICT (run_id, dataset_id) DO UPDATE SET
                                 status=EXCLUDED.status, anomaly_count=EXCLUDED.anomaly_count,
                                 error_count=EXCLUDED.error_count, finished_at=now()""",
                            (run_id, dataset_id, status, found, errs))
                conn.commit()
                print(f"[{ds['name']}] {found} anomalies" + (f", {errs} errors" if errs else ""))
                res["anomalies"] += found
                res["errors"] += errs
                res["datasets"][ds["name"]] = {"anomalies": found, "errors": errs, "status": status}
        blocking_anomalies = 0
        with conn.cursor() as cur:
            cur.execute("""
                SELECT count(*)
                FROM obs.anomalies
                WHERE run_id = %s
                  AND lower(severity) IN ('critical', 'high')
            """, (run_id,))
            blocking_anomalies = cur.fetchone()[0]

    finally:
        conn.close()
    res["blocking_anomalies"] = blocking_anomalies
    failed = (
        res["errors"] > 0
        or bool(res["skipped_required"])
        or blocking_anomalies > 0
    )
    res["status"] = "failed" if failed else ("anomalies" if res["anomalies"] else "clean")
    return res


def run_quality_checks(layer: str, run_id: str) -> int:
    """Backward-compatible wrapper: returns the number of anomalies.
    Raises RuntimeError if the engine itself failed (so a broken run is never reported as clean)."""
    res = run_checks(layer, run_id)
    if res["status"] == "failed":
        raise RuntimeError(f"quality run failed: {res['errors']} errors, "
                           f"missing required tables: {res['skipped_required']}")
    return res["anomalies"]


EXIT_CODES = {"clean": 0, "anomalies": 1, "failed": 2}

if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Exit codes: 0 clean, 1 anomalies found, 2 engine failed")
    p.add_argument("--layer", required=True, choices=["bronze", "silver", "gold", "all"])
    p.add_argument("--run-id", default=str(uuid.uuid4()))
    p.add_argument("--rules-file", default=None, help="alternative rules YAML (for testing)")
    p.add_argument("--json", action="store_true", help="print the final summary as one JSON line")
    a = p.parse_args()
    try:
        res = run_checks(a.layer, a.run_id, a.rules_file)
    except Exception as exc:                       # DB down, bad YAML, ...
        res = {"run_id": a.run_id, "status": "failed", "anomalies": 0, "errors": 1,
               "skipped_required": [], "skipped_optional": [], "datasets": {},
               "fatal": str(exc)}
        print(f"[FATAL] {exc}")
    print(f"{res['anomalies']} anomalies found | {res['errors']} errors | "
          f"missing required: {len(res['skipped_required'])} | status={res['status']}")
    if a.json:
        print("SUMMARY_JSON " + json.dumps(res))
    sys.exit(EXIT_CODES[res["status"]])

