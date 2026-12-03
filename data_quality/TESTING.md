# Data Quality Engine - Testing Record

## 1. Tests executed for this ZIP revision

These checks were executed in the editing workspace for the revised files. They do not require a
PostgreSQL server and must not be described as Docker or database integration tests.

| Test | Result | Environment |
|---|---|---|
| Python syntax compilation (`python -m py_compile *.py tests/*.py`) | PASS | Local Python runtime |
| YAML parse and dataset/rule count validation (15 datasets, 55 rule blocks) | PASS | Local Python runtime |
| Datasets have `min_rows >= 1`, except `allow_empty` ones (rejected) which have none | PASS | Unit test / local Python |
| Empty required dataset triggers row-count anomaly | PASS | Unit test / local Python |
| Composite duplicate query uses native `GROUP BY`, no delimiter concatenation | PASS | Unit test with fake cursor / local Python |
| Conditional NULL policy for `yield_per_irradiation` generates the configured denominator condition | PASS | Unit test with fake cursor / local Python |
| Bronze `record_data` JSONB expectation is present for all Bronze datasets | PASS | Config contract test / local Python |
| Silver/Gold expected physical types exist for the columns in their configured schema contracts | PASS | Config contract test / local Python |
| YAML `enabled` setting is expanded and used as the rule execution source | PASS | Unit test / local Python |
| Dataset engine failure helper prepares an `obs.dataset_runs.status=error` upsert | PASS | Unit test / local Python |

Command used:

```bash
python -m unittest discover -s tests -v
python -m py_compile *.py tests/*.py
```

Result: **10 unit tests passed**. The test suite uses fake cursors; it does not establish that SQL
statements execute successfully against the project's PostgreSQL or Docker database.

## 2. Previously recorded integration tests (from the supplied earlier TESTING.md)

The following results were already written in the original package before this revision. They are
preserved as historical records and were **not rerun during this ZIP edit**.

### 2.1 Real Docker stack - previously recorded

| Scenario | Previously recorded result |
|---|---|
| 5 clean runs, all 15 datasets | 0 anomalies, 0 errors, status clean, exit 0 |
| Inject `abc` into 5,000 `AC_POWER` values in Plant 2 | `data_type` anomaly, exit 1 |
| Restore Bronze from backup and restart consumer | 142,917 Bronze rows intact; clean run recorded |
| Rename required `silver.generation_clean` table | Missing required table reported; failed status, exit 2 |
| Final rules, 4 clean runs, all 15 datasets | 0 anomalies, 0 errors, status clean |

### 2.2 Local PostgreSQL stand-in - previously recorded

| Scenario | Previously recorded result |
|---|---|
| Extended rules, 4 clean runs | 0 anomalies, exit 0 |
| Known Plant 2 inverter issue, 2020-05-21 through 2020-05-28 | Accepted only in the configured exception window |
| Short inverter count outside the exception window / worse inside it | Anomalies detected |
| Null key, negative yield, high temperature, Silver range/drift faults | Anomalies detected |
| Duplicates in Silver and Gold | Duplicate anomalies detected |
| Original injected fault types | All recorded as detected |

The earlier file did not identify every stand-in test's exact PostgreSQL instance/container name. These
are therefore labeled only as the local PostgreSQL stand-in, not as the real Docker stack.

## 3. Database integration tests required after applying this revision

**Status: run on a local PostgreSQL 16 stand-in whose Silver/Gold use Spark-style column types (not on the real Docker stack).** No live PostgreSQL or Docker
connection was available here. Run these against the project's actual database and update the result
column with observed output before claiming final integration sign-off.

| # | Scenario | Expected result | Environment to record | Result for this revision |
|---|---|---|---|---|
| 1 | Empty required dataset (one required logical dataset filtered to zero rows) | `row_count` anomaly; `dataset_runs.status='anomaly'`; never clean | Docker actual + local PostgreSQL if separately tested | PASS - row_count anomaly; 4 datasets recorded `anomaly` |
| 2 | Empty rejected dataset (allowed) | No `min_rows` anomaly; zero rows accepted | Docker actual + local PostgreSQL if separately tested | PASS - 0 rejected rows -> no anomaly |
| 3 | Missing required physical table | `dataset_runs.status='error'`; overall exit 2 | Docker actual + local PostgreSQL if separately tested | PASS - 2 datasets recorded `error`, exit 2 |
| 4 | Missing rejected table (now REQUIRED) | Engine error, exit 2 | Docker actual + local PostgreSQL if separately tested | PASS - 4 datasets recorded `error`, exit 2 (see section 8) |
| 5 | Metrics collection failure (e.g. invalid/missing metric column) | `dataset_runs.status='error'`; overall exit 2 | Docker actual + local PostgreSQL if separately tested | PASS - recorded `error`, exit 2 |
| 6 | Composite duplicate key with NULL in one key position | Native GROUP BY counts repeated composite tuples; null-rate rule independently flags NULL keys | Docker actual + local PostgreSQL if separately tested | PASS - duplicate_count=0 (no false duplicate); NULL keys flagged by null_rate |
| 7 | NULL `yield_per_irradiation` while `avg_irradiation > 0` | Conditional-null anomaly | Docker actual + local PostgreSQL if separately tested | PASS - conditional_null anomaly |
| 8 | NULL `yield_per_irradiation` while `avg_irradiation` is NULL or <= 0 | Accepted by conditional-null rule | Docker actual + local PostgreSQL if separately tested | PASS - accepted, exit 0 |
| 9 | Wrong Silver/Gold physical column type | Schema/type anomaly; no unsafe numeric cast crash | Docker actual + local PostgreSQL if separately tested | PASS - type-mismatch anomaly, no crash |
| 10 | Bronze `record_data` is not JSONB | Dataset run recorded as error before JSON extraction; exit 2 | Docker actual + local PostgreSQL if separately tested | PASS - 4 Bronze datasets recorded `error` before JSON extraction, exit 2 |
| 11 | Extra Bronze JSON key | Strict Bronze schema anomaly | Docker actual + local PostgreSQL if separately tested | PASS - schema anomaly (extra=['EXTRA']) |
| 12 | Clean run | `dataset_runs.status='clean'`; exit 0 | Docker actual + local PostgreSQL if separately tested | PASS - status clean, exit 0 |
| 13 | Data anomalies only | `dataset_runs.status='anomaly'`; exit 1 | Docker actual + local PostgreSQL if separately tested | PASS - status anomaly, exit 1 |
| 14 | Rule/metrics/required-table engine failure | `dataset_runs.status='error'` where dataset can be identified; exit 2 | Docker actual + local PostgreSQL if separately tested | PARTIAL - missing table and metrics failure PASS; a failing individual rule was not exercised here |
| 15 | Re-run the same `run_id` | No duplicate metrics/anomalies/run rows | Docker actual + local PostgreSQL if separately tested | PASS - one row per (run, dataset), no duplicates |
| 16 | `enabled: false` for a YAML rule | Rule skipped and `obs.check_rules.enabled=false` | Docker actual + local PostgreSQL if separately tested | PASS - rule skipped, check_rules.enabled=false |

## 4. Exit-code verification

| Exit code | Required scenario | Expected meaning | Result for this revision |
|---|---|---|---|
| 0 | Clean data, no anomalies or engine errors | Engine completed cleanly | PASS (stand-in) |
| 1 | One or more data anomalies, no engine errors | Engine completed and found data problems | PASS (stand-in) |
| 2 | Required table missing, metrics failure, rule failure, or DB unavailable | Engine could not complete the check reliably | PASS (stand-in): missing table, metrics failure, non-JSONB, DB down (`[FATAL]`) |

## 5. Suggested commands for the team

Run inside the same environment that can reach the target PostgreSQL instance. Use unique run IDs for
each scenario and preserve the terminal output in this file.

```bash
# Basic layer runs
python runner.py --layer bronze --run-id verify-bronze-001 --json
python runner.py --layer silver --run-id verify-silver-001 --json
python runner.py --layer gold --run-id verify-gold-001 --json
python runner.py --layer all --run-id verify-all-001 --json

# Unit tests (no database required)
python -m unittest discover -s tests -v
```

For each DB scenario, record whether it was run against **Docker actual** or **local PostgreSQL
stand-in**, the run ID, observed `SUMMARY_JSON`, exit code, and the matching `obs.dataset_runs` row.
Do not copy a result from one environment into the other.

## 6. Integration boundaries

- Sara: create/populate `obs.lineage_edges`, then implement lineage/RCA/impact using the handoff contract.
- Rahma: integrate `run_checks()` or the CLI into Airflow and map exit codes 0/1/2 appropriately.
- Hana package: Data Quality Engine, metrics, checks, baselines, anomalies, dataset run states, and
  the tests documented above. This ZIP does not claim Sara's lineage or Rahma's Airflow work is done.

## 7. Final revision (freshness off, advisory lock) - added after review

| Scenario | Environment | Result |
|---|---|---|
| 4 clean runs, 15 datasets, final `rules.yaml` | Local PostgreSQL stand-in | 0 anomalies, 0 errors, exit 0 |
| Data loaded 100 days ago, freshness disabled | Local stand-in | 0 anomalies |
| Same data with freshness enabled in YAML | Local stand-in | 4 `freshness` anomalies (check still works) |
| 6 runners in parallel on a fresh obs schema, WITHOUT the lock | Local stand-in | 5 of 6 failed (`pg_namespace_nspname_index`) |
| Same, WITH the advisory lock | Local stand-in | 0 of 6 failed |
| `rules.yaml` physical types `integer`/`timestamptz` on Spark-style tables | Local stand-in | 7 false type-mismatch anomalies -> corrected to `text`/`timestamp` |
| Unit tests (`python -m unittest discover -s tests`) | Local Python | 12 pass (10 existing + freshness disabled + DDL lock) |

Evidence on the real Docker stack: the Airflow DAG run of 2026-11-18 executed this engine (same code, before the
freshness/lock edits) against the project's PostgreSQL: 15 datasets, 0 anomalies, 0 errors (Airflow task log).
The final revision itself has NOT yet been re-run on the real Docker stack.

## 8. Rejected contract and integration tests on real PostgreSQL + real Spark output

Environment: PostgreSQL 16 + the project's own `silver_gold_etl_solar.py` run with Spark 3.5.7 (`--write`) on the
142,917 Bronze rows, so Silver/Gold/rejected tables have the types Spark really writes. NOT the team's Docker stack.

| # | Scenario | Result |
|---|---|---|
| 1 | Real Spark output: is `silver.rejected_records` created when nothing is rejected? | YES - written with 0 rows; columns `source_table text, bronze_id bigint, topic text, raw_record text, reject_reason text, rejected_at timestamp` -> table is REQUIRED, may be empty |
| 2 | 4 clean runs on real Spark tables with the new rejected contract | 0 anomalies, 0 errors, exit 0 |
| 3 | Missing `silver.rejected_records` | 4 datasets `error` in dataset_runs, status failed, exit 2 |
| 4 | Wrong type (`rejected_at` text, `bronze_id` integer) | schema "Column type mismatch" anomaly on all 4 rejected datasets, exit 1 |
| 5 | Extra column in rejected_records | schema drift anomaly (extra), exit 1 |
| 6 | Missing column (rejected, Silver, Gold) | BEFORE this revision: engine error only, 0 rows in obs.anomalies. NOW: dataset `error` + 7 schema anomalies stored, exit 2 |
| 7 | Real fault: 50 empty DC_POWER + 20 duplicate weather rows in Bronze -> real Spark ETL -> engine | Spark wrote 70 rejected rows (`invalid_dc_power` 50, `duplicate_plant_source_event_time` 20); engine: Bronze duplicates + `row_count` anomaly on `silver.rejected_plant1_generation` (50) and `silver.rejected_plant2_weather` (20), exit 1. The 50 NULLs (0.07%) are under the Bronze null_rate limit, so the rejected check is what catches them |
| 8 | Engine failure: DB unreachable | `[FATAL]`, exit 2 |
| 9 | Engine failure: contract column that does not exist | dataset `error`, exit 2 |
| 10 | Same run id twice (clean and with anomalies) | 15 dataset_runs rows; 3 anomalies stay 3 |
| 11 | Unit tests | 15 pass (rejected required + allow_empty, rejected contract = Spark columns/types, schema rules after metrics failure) |

Not tested: the team's Docker stack with this exact revision; `error_message` details are only printed on the console
(`obs.dataset_runs` has no message column in this version).
