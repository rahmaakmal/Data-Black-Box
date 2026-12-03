# Drill evidence — recorded 2026-12-02

Local PostgreSQL 16 replica: full Kaggle dataset (142,917 Bronze rows) loaded with
Shahd's Bronze DDL, Arwa's Spark ETL (`--write`), Hana's DQ engine (3 clean baseline
runs), Sara's migrations 002–007, lineage (14 edges) and services.

| Folder | What | Result |
|---|---|---|
| `db_only/` | `python inject.py run-all` (Bronze fault → DQ → incident/RCA/impact → reset → recovery) | 7/7 PASS (inverter_outage skipped: needs ETL) |
| `with_etl/` | `python inject.py run-all --with-etl` (+ real Spark ETL on the faulty data, DQ after ETL, ETL republish after reset) | 8/8 PASS |
| `airflow_dag_test/` | `airflow dags test dbb_fault_injection_drill` (sensor_nulls; irradiation_calibration keep_fault) | PASS / KEPT_ACTIVE |

Each JSON contains the fault parameters, a before/after sample of corrupted rows,
every DQ summary, matched/missing expected signals, incidents with RCA candidates and
impacted datasets, reset notes and the recovery run.
