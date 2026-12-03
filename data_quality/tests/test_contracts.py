import sys
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml
import types

# The unit tests use fake cursors and do not require a live PostgreSQL driver.
psycopg2_stub = types.ModuleType("psycopg2")
psycopg2_stub.connect = lambda **kwargs: None
extras_stub = types.ModuleType("psycopg2.extras")
extras_stub.Json = lambda value: value
extras_stub.execute_values = lambda *args, **kwargs: None
psycopg2_stub.extras = extras_stub
sys.modules.setdefault("psycopg2", psycopg2_stub)
sys.modules.setdefault("psycopg2.extras", extras_stub)

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import collector
from checks import check_conditional_null, check_row_count, check_schema
from runner import expand_rules, _record_dataset_error, init_schema, SCHEMA_LOCK_KEY, _schema_rules_after_failure


class FakeCursor:
    def __init__(self, answers):
        self.answers = list(answers)
        self.queries = []

    def execute(self, query, args=None):
        self.queries.append((query, args))

    def fetchone(self):
        return self.answers.pop(0)


class FakeCtx:
    def __init__(self, params=None, metric_value=None):
        self.params = params or {}
        self.column = "yield_per_irradiation"
        self.metric_value = metric_value
        self.cur = FakeCursor([(2,)])
        self.ds = {"layer": "gold", "source_table": "gold.daily_plant_performance"}

    def metric(self, name, column=None):
        return self.metric_value

    def baseline(self, name, column):
        return None

    def anomaly(self, expected, actual, message, details=None):
        return {"expected": expected, "actual": actual, "message": message, "details": details}

    def from_where(self):
        return "gold.daily_plant_performance WHERE TRUE", []


def _noop_execute_values(cur, query, rows):
    cur.executed_values = list(rows)


class EngineContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cfg = yaml.safe_load((ROOT / "config" / "rules.yaml").read_text())

    def test_all_required_datasets_have_minimum_row_rule(self):
        by_name = {}
        for rule in self.cfg["rules"]:
            if rule["check"] == "row_count":
                for name in rule.get("datasets", [rule.get("dataset")]):
                    by_name[name] = rule.get("params", {})
        for ds in self.cfg["datasets"]:
            if ds.get("allow_empty", False):
                self.assertNotIn("min_rows", by_name.get(ds["name"], {}), ds["name"])
            else:
                self.assertGreaterEqual(by_name[ds["name"]].get("min_rows", 0), 1, ds["name"])

    def test_rejected_records_table_is_required_but_may_be_empty(self):
        rejected = [d for d in self.cfg["datasets"] if d["name"].startswith("silver.rejected_")]
        self.assertEqual(len(rejected), 4)
        for ds in rejected:
            self.assertTrue(ds.get("required", True), ds["name"])      # the ETL always writes the table
            self.assertTrue(ds.get("allow_empty"), ds["name"])         # 0 rows is the healthy state

    def test_rejected_records_contract_matches_the_spark_etl(self):
        # Columns/types written by quarantine() in silver_gold_etl_solar.py (verified on a real Spark run).
        expected = {"source_table": "text", "bronze_id": "bigint", "topic": "text",
                    "raw_record": "text", "reject_reason": "text", "rejected_at": "timestamp"}
        schemas = {}
        for rule in self.cfg["rules"]:
            if rule["check"] == "schema":
                for name in rule.get("datasets", [rule.get("dataset")]):
                    schemas[name] = rule["params"]["expected_columns"]
        for ds in [d for d in self.cfg["datasets"] if d["name"].startswith("silver.rejected_")]:
            self.assertEqual(ds["expected_types"], expected, ds["name"])
            self.assertEqual(list(schemas[ds["name"]]), list(expected), ds["name"])

    def test_empty_required_dataset_is_anomaly(self):
        ctx = FakeCtx({"min_rows": 1}, metric_value=0)
        anomalies = check_row_count(ctx)
        self.assertEqual(len(anomalies), 1)
        self.assertIn("too few rows", anomalies[0]["message"])

    def test_composite_duplicates_use_native_group_by(self):
        ds = {"layer": "silver", "source_table": "silver.t", "key_columns": ["plant_id", "event_time"]}
        cur = FakeCursor([(3,), (1,)])
        with patch.object(collector, "execute_values", _noop_execute_values):
            metrics = collector.collect(cur, ds, 1, "test-run")
        self.assertEqual(metrics[("duplicate_count", None)], 1.0)
        duplicate_sql = cur.queries[1][0]
        self.assertIn("GROUP BY \"plant_id\", \"event_time\"", duplicate_sql)
        self.assertNotIn("chr(31)", duplicate_sql)

    def test_yield_ratio_null_policy_is_conditional(self):
        ctx = FakeCtx({"allow_null_when": "avg_irradiation IS NULL OR avg_irradiation <= 0"})
        anomalies = check_conditional_null(ctx)
        self.assertEqual(len(anomalies), 1)
        self.assertIn("NOT (avg_irradiation IS NULL OR avg_irradiation <= 0)", ctx.cur.queries[0][0])

    def test_bronze_record_data_must_be_jsonb(self):
        bronze = [d for d in self.cfg["datasets"] if d["layer"] == "bronze"]
        self.assertTrue(all(d["expected_types"].get("record_data") == "jsonb" for d in bronze))

    def test_silver_and_gold_have_physical_type_contracts(self):
        typed = [d for d in self.cfg["datasets"] if d["layer"] in ("silver", "gold")]
        self.assertTrue(all(d.get("expected_types") for d in typed))
        schemas = {}
        for rule in self.cfg["rules"]:
            if rule["check"] == "schema":
                for name in rule.get("datasets", [rule.get("dataset")]):
                    schemas[name] = set(rule["params"]["expected_columns"])
        for ds in typed:
            self.assertTrue(set(ds["expected_types"]).issubset(schemas[ds["name"]]), ds["name"])

    def test_key_columns_exist_in_each_dataset_contract(self):
        for ds in self.cfg["datasets"]:
            self.assertTrue(set(ds.get("key_columns", [])).issubset(set(ds.get("columns", []))), ds["name"])

    def test_schema_check_detects_wrong_physical_type(self):
        class SchemaCursor(FakeCursor):
            def fetchall(self):
                return [("plant_id",), ("event_date",), ("total_daily_yield",)]
        class SchemaCtx(FakeCtx):
            def __init__(self):
                super().__init__({"expected_columns": ["plant_id", "event_date", "total_daily_yield"]})
                self.ds = {"layer": "gold", "source_table": "gold.daily_generation",
                           "expected_types": {"total_daily_yield": "double precision"}}
                self.cur = SchemaCursor([])
            def column_type(self, table, column):
                return ("text", "text")
        anomalies = check_schema(SchemaCtx())
        self.assertEqual(len(anomalies), 1)
        self.assertIn("Column type mismatch", anomalies[0]["message"])

    def test_dataset_engine_failure_is_persisted_as_error(self):
        cur = FakeCursor([])
        _record_dataset_error(cur, 12, "missing-table-test", "required table is missing")
        statements = "\n".join(query for query, _ in cur.queries)
        self.assertIn("DELETE FROM obs.dataset_metrics", statements)
        self.assertIn("INSERT INTO obs.dataset_runs", statements)
        self.assertIn("'error'", statements)

    def test_yaml_is_source_of_truth_for_enabled_rules(self):
        expanded = expand_rules({"rules": [{"dataset": "x", "check": "row_count", "enabled": False}]})
        self.assertFalse(expanded["x"][0]["enabled"])

    def test_freshness_is_disabled_for_the_static_dataset(self):
        fresh = [r for r in self.cfg["rules"] if r["check"] == "freshness"]
        self.assertTrue(fresh)
        self.assertTrue(all(r.get("enabled") is False for r in fresh))

    def test_schema_ddl_runs_under_an_advisory_lock(self):
        class Conn:
            def __init__(self): self.cur = FakeCursor([]); self.committed = False
            def cursor(self):
                outer = self
                class CM:
                    def __enter__(s): return outer.cur
                    def __exit__(s, *a): return False
                return CM()
            def commit(self): self.committed = True
        conn = Conn()
        init_schema(conn)
        self.assertIn("pg_advisory_xact_lock", conn.cur.queries[0][0])
        self.assertEqual(conn.cur.queries[0][1], (SCHEMA_LOCK_KEY,))
        self.assertIn("CREATE SCHEMA", conn.cur.queries[1][0])
        self.assertTrue(conn.committed)

    def test_schema_rules_still_run_when_metrics_collection_fails(self):
        seen = []
        class Cur(FakeCursor):
            def fetchone(self): return (1,)
        class Conn:
            def commit(self): pass
            def rollback(self): pass
        rules = [{"check": "schema", "column": None, "params": {"expected_columns": ["a"]}, "severity": "critical"},
                 {"check": "row_count", "column": None, "params": {}, "severity": "high"}]
        ds = {"layer": "silver", "name": "silver.x", "source_table": "silver.x"}
        with patch("runner.upsert_rule", return_value=7), \
             patch("runner.insert_anomaly", side_effect=lambda cur, a: seen.append(a)), \
             patch.dict("runner.CHECKS", {"schema": lambda ctx: [ctx.anomaly("e", "a", "Schema drift. missing=['dc_power']")]}):
            n = _schema_rules_after_failure(Conn(), Cur([]), ds, 1, "run-x", rules)
        self.assertEqual(n, 1)                       # only the schema rule ran
        self.assertEqual(seen[0]["check_type"], "schema")


if __name__ == "__main__":
    unittest.main(verbosity=2)
