# Hana - Data Quality Engine

Measures the configured logical datasets across Bronze, Silver, and Gold, collects metrics,
compares them with clean-run baselines, and stores findings in `obs.anomalies`.

- Sara owns creation and population of `obs.lineage_edges` and the lineage/RCA/impact work.
- Rahma owns the Airflow integration and orchestration.
- This package provides the Data Quality Engine and its handoff contract only; it does not create
  `obs.lineage_edges` and does not contain an Airflow DAG.

## Run

```bash
pip install -r requirements.txt
python runner.py --layer bronze --run-id bronze-001
python runner.py --layer silver --run-id silver-001
python runner.py --layer gold --run-id gold-001
python runner.py --layer all --run-id full-001 --json
```

Exit codes: **0** = clean, **1** = anomalies found, **2** = engine failed (DB unavailable,
required table missing, metrics collection failed, or a check could not execute).
A required table missing or metrics collection failure is recorded in `obs.dataset_runs` with
`status='error'`; it is not silently skipped. A required dataset with zero rows is an anomaly,
not a clean run. The quarantine table `silver.rejected_records` is required (see below) but is allowed to be empty.

From Python (for Rahma's Airflow task):

```python
from runner import run_checks
result = run_checks("all", run_id)
# result.status: clean | anomalies | failed
```

`run_quality_checks(layer, run_id)` remains as a compatibility wrapper: it returns the anomaly
count and raises `RuntimeError` when the engine fails. In Airflow, exit 2 / `failed` means task
failure; exit 1 / `anomalies` means the engine ran and found data problems.

Use run IDs beginning with `fault-` for injected tests; those runs are excluded from baselines.
Run at least 3 clean runs before drift and row-count-change checks can learn a baseline.
Re-running the same run ID replaces its metrics, anomalies, and dataset-run result.

## Required datasets and `silver.rejected_records`

All datasets are required by default: a missing table fails the run (exit 2) and is recorded in `obs.dataset_runs`.
`optional` datasets (`required: false`) would only be skipped, but none are configured now.

`silver.rejected_records` **is required**: Arwa's Spark ETL always writes it (0 rows when nothing is rejected;
verified on a real Spark run), so its absence after the ETL means the ETL did not complete, and the
Silver + Rejected = Bronze guarantee cannot be checked. It may be **empty** (`allow_empty: true`): 0 rows is
the healthy state, so it has no `min_rows` rule; any rejected row raises a `row_count` anomaly per topic.

Its contract (physical columns written by `quarantine()` in the ETL), checked by a `schema` rule and
`expected_types`: `source_table text, bronze_id bigint, topic text, raw_record text, reject_reason text,
rejected_at timestamp`.

If a column is dropped/renamed, metrics cannot be collected for that dataset. The dataset is recorded as `error`
(exit 2), and the `schema` rules still run, so the missing column is also stored in `obs.anomalies`.

## Checks and policies

Configured in `config/rules.yaml`:

- `row_count`: `min_rows` prevents an empty required dataset from being marked clean; baseline
  change and maximum-row limits remain supported.
- `null_rate`: compares each configured column's NULL percentage with its limit.
- `conditional_null`: `yield_per_irradiation` may be NULL only when `avg_irradiation` is NULL or
  zero/non-positive; when irradiation is positive, a NULL ratio is anomalous.
- `freshness`: measures hours since the latest `ingested_at`, not the age of the Kaggle observation.
- `schema`: Bronze JSON keys are strict (missing and extra keys are reported); Silver/Gold physical
  columns and configured PostgreSQL types are checked as well.
- `duplicates`: groups by the native composite key columns. PostgreSQL groups NULL key values
  together; key-column NULL-rate rules independently report missing key values.
- `range`, `distribution_drift`, `data_type`: value bounds, baseline drift, and non-numeric values
  in Bronze numeric fields.

`obs.check_rules.enabled` mirrors the optional `enabled` property in YAML. YAML is the source of
truth: changing a rule's `enabled` value in `config/rules.yaml` controls execution, and the database
column is updated to reflect that setting. No independent database-side rule toggle is promised.

## Schema and type contracts

- Bronze `record_data` is required to be PostgreSQL `JSONB`; the runner checks this before using
  JSON operators. A mismatch is recorded as a dataset engine error.
- Silver/Gold expected physical types are declared under each dataset's `expected_types` in YAML.
  A mismatch is reported by the schema check as an anomaly. These expected types are the engine's
  contract and must be compared with the actual CREATE TABLE / Spark output schema when integrating.
  The ZIP supplied for this revision did not include Arwa's DDL, so the declarations are explicit
  expectations, not a claim that the live Silver/Gold database was inspected in this session.
- `key_columns` are declared per logical dataset in YAML and copied to `obs.datasets`. They reflect
  the current project configuration; Sara/Rahma should use the same names. Their uniqueness against
  the final ETL output should be confirmed against Arwa's DDL/data before production sign-off.

## Freshness and static Kaggle data

The `freshness` rules exist but are **disabled** (`enabled: false` in YAML). The Kaggle data is static (2020),
so "age" can only mean time since it was loaded (limit 720 h = 30 days); left on, every run would raise a
false "stale" alarm about a month after loading. Set `enabled: true` for a live pipeline (tested: with it
on, 100-day-old data raises `freshness` anomalies on all four Bronze datasets).

## Concurrency

The obs schema DDL runs under a PostgreSQL advisory lock (`pg_advisory_xact_lock`). Without it, several
runners starting at once on a fresh database collide (5 of 6 failed in testing); with it, 0 of 6 failed.

## Baselines

Only runs whose `obs.dataset_runs.status` is `clean` contribute to baselines. Runs with anomalies,
errors, or `fault-*` IDs do not. At least 3 clean runs are required before drift and row-count
change checks become active. If upgrading an older `obs` schema with metrics but no matching
`dataset_runs` rows, perform 3 new clean runs to seed the baseline.

## Observability tables

`obs.datasets`, `obs.dataset_metrics`, `obs.check_rules`, `obs.anomalies`, and `obs.dataset_runs`.
The schema is initialized by `runner.py` on the first run. `obs.dataset_runs` has one row per
(run_id, dataset_id) with status `clean`, `anomaly`, or `error`.

## Known source-data exception

Plant 2 (`plant_id=4136001`) has 18 inverters instead of 22 on 2020-05-21 through 2020-05-28.
The `gold.daily_generation.inverter_count` range rule permits 18 only in that exact window.
A smaller count inside the window, or a count below 22 outside it, remains an anomaly.

## Environment variables

- Local: `DB_HOST=localhost`, `DB_PORT=5434`, `DB_NAME=bronze_db`, `DB_USER=shahd`, `DB_PASSWORD`.
- Inside Docker: `DB_HOST=postgres`, `DB_PORT=5432`.
- The password must match the project's Docker Compose / `.env` configuration. The previous
  local-review default is retained for the supplied local review setup.

## Testing

See `TESTING.md` for the exact distinction between tests historically recorded on the Docker stack,
local PostgreSQL stand-in tests, tests executed for this revision, and integration tests still to run.
