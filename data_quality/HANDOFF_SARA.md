# Handoff: Hana Data Quality Engine -> Sara (Lineage / RCA / Impact)

## Ownership boundary

Hana's package creates/updates the Data Quality Engine observability tables and writes dataset
metrics, check rules, anomalies, and dataset run statuses. **Sara owns `obs.lineage_edges`** and
its population, lineage traversal, root-cause analysis, and impact analysis. Hana does not create
or populate `obs.lineage_edges`.

Rahma owns the Airflow integration/orchestration. This package exposes `run_checks()` and exit
codes for that integration but does not implement the DAG.

## What Sara reads

- `obs.anomalies`: one row per failed check (`anomaly_id`, `run_id`, `dataset_id`, `rule_id`,
  `check_type`, `column_name`, `expected`, `actual`, `severity`, `message`, `details`, `detected_at`,
  `status`).
- `obs.datasets`: `dataset_id`, `name`, `layer`, `source_table`, `topic_filter`, `key_columns`.
- `obs.dataset_metrics`: collected measurements for evidence and comparison.
- `obs.check_rules`: configured rule parameters and severity; `enabled` mirrors the YAML setting.
- `obs.dataset_runs`: one row per `(run_id, dataset_id)` with `clean`, `anomaly`, or `error` status,
  anomaly count, and error count.

Join `anomalies.dataset_id = datasets.dataset_id`. Anomalies with the same `run_id` belong to the
same quality run. `fault-*` run IDs are injected test scenarios and are excluded from baselines.

## Logical datasets

| Dataset name | Physical table | Filter |
|---|---|---|
| `bronze.plant1_generation` | `bronze.bronze_records` | `topic = solar-plant-1-generation` |
| `bronze.plant2_generation` | `bronze.bronze_records` | `topic = solar-plant-2-generation` |
| `bronze.plant1_weather` | `bronze.bronze_records` | `topic = solar-plant-1-weather` |
| `bronze.plant2_weather` | `bronze.bronze_records` | `topic = solar-plant-2-weather` |
| `silver.plant1_generation` | `silver.generation_clean` | same topic |
| `silver.plant2_generation` | `silver.generation_clean` | same topic |
| `silver.plant1_weather` | `silver.weather_clean` | same topic |
| `silver.plant2_weather` | `silver.weather_clean` | same topic |
| `silver.rejected_plant1_generation` | `silver.rejected_records` | same topic; table required, may be empty |
| `silver.rejected_plant2_generation` | `silver.rejected_records` | same topic; table required, may be empty |
| `silver.rejected_plant1_weather` | `silver.rejected_records` | same topic; table required, may be empty |
| `silver.rejected_plant2_weather` | `silver.rejected_records` | same topic; table required, may be empty |
| `gold.daily_generation` | `gold.daily_generation` | none |
| `gold.daily_weather` | `gold.daily_weather` | none |
| `gold.daily_plant_performance` | `gold.daily_plant_performance` | none |

## Lineage input file

`config/lineage.yaml` contains the 14 source-to-target edge definitions derived from the current
project dataset names. It is a data handoff only. Sara should use it to populate her
`obs.lineage_edges` table according to her own table schema. Hana's runner does not execute it.

Expected flow:

- Bronze generation/weather -> corresponding Silver clean dataset.
- Bronze generation/weather -> corresponding Silver rejected dataset for quarantined rows.
- Silver generation -> `gold.daily_generation`.
- Silver weather -> `gold.daily_weather`.
- Both Gold daily tables -> `gold.daily_plant_performance`.

## Run status and error semantics

- `clean`: all enabled checks ran and found no anomalies/errors.
- `anomaly`: the engine ran successfully and recorded one or more data anomalies.
- `error`: a required physical table was missing, metrics could not be collected, or a check failed.
- `silver.rejected_records` is always written by the Spark ETL, so it is required (it may be empty). A missing table is an engine error (exit 2); rejected rows raise `row_count` anomalies per topic, with reasons in `silver.rejected_records.reject_reason`.
- If a column disappears from a table, that dataset is recorded as `error` in `obs.dataset_runs` and a `schema` anomaly (missing column) is written to `obs.anomalies`.
- An empty required dataset is not clean: `min_rows: 1` raises a row-count anomaly.

CLI exit codes: `0 clean`, `1 anomalies`, `2 engine failed`. A missing required table and metrics
collection failure are both recorded in `obs.dataset_runs` with `status='error'` before the run
returns. Rahma should treat exit 2 as a failed Airflow task and exit 1 as a successful check task
that found data-quality issues.

## Key columns and type contract

Current key columns are declared in `config/rules.yaml` and persisted to `obs.datasets.key_columns`.
Duplicate detection uses native `GROUP BY` over those columns; NULLs are grouped together, while
separate null-rate checks report missing key values. Please align the key definitions with the final
ETL output before sign-off.

Silver/Gold PostgreSQL expected types are declared in YAML and checked by the schema rule. The
archive supplied for this revision did not contain Arwa's CREATE TABLE statements; therefore the
configured types should be compared with the actual ETL DDL before final integration.

## Baseline behavior

Only `clean` dataset runs contribute to baselines. A dataset needs 3 or more clean runs before drift
and row-count-change checks become active. A run with anomalies/errors never becomes baseline data.
