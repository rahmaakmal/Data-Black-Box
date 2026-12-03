# Handoff — Menna (Fault Injector + Grafana)

## Delivered

| Deliverable | Where |
|---|---|
| `inject.py` CLI, 6 fault types + reset, db & kafka modes | `fault_injector/` |
| Fault ledger + exact per-row backup | `fault_injector/sql/001_fault_injection_ledger.sql` → `obs.fault_injections`, `obs.fault_injection_rows` |
| Scenario catalogue (8 scenarios) + drill runner with expected-vs-detected scoring | `fault_injector/config/scenarios.yaml`, `SCENARIOS.md` |
| Airflow DAGs `dbb_fault_injection_drill`, `dbb_fault_reset_all` | `AirflowSetup/dags/dbb_fault_injection_scenarios.py` |
| Grafana stack: Data Health / Incidents / Lineage (Node Graph) / Solar Production | `grafana/` |
| Read-only Grafana role + 7 reporting views | `grafana/sql/` |
| Tests: 52 injector (38 unit + 14 integration), 73 dashboard (8 static + 65 live SQL) | `fault_injector/tests`, `grafana/tests` |
| Drill evidence (JSON) | `fault_injector/evidence/` |

## Changes to other members' files (minimal, reviewed)

* `AirflowSetup/docker-compose.yaml` (Rahma): airflow-worker gets one read-only volume
  `${FAULT_INJECTOR_HOST_PATH:-../fault_injector}:/opt/airflow/fault_injector:ro` and two
  env vars (`FAULT_INJECTOR_PATH`, `FAULT_INJECTOR_EVIDENCE_DIR`). Backup:
  `docker-compose.yaml.pre_fault_injector_20261202T230000.bak`.
* `AirflowSetup/.env.example`: added `FAULT_INJECTOR_HOST_PATH=../fault_injector`.
* No code of Shahd, Arwa, Hana or Sara was modified. The injector calls their modules
  through their public entry points (`runner.py --json`, `ingest_run`, RCA/impact/report,
  `transition_incident_status`).

## Per teammate

* **Shahd (Bronze):** faults only touch `bronze.bronze_records` through the ledger; `--mode kafka`
  uses your topics and producer settings, and reset finds rows by `(topic, kafka_partition, kafka_offset)`
  that your consumer stores.
* **Arwa (ETL):** `--with-etl` runs your job (`DBB_ETL_COMMAND`). Verified behaviours: publishes with
  rejections (schema/null/duplicate/negative/type), publishes bad-but-positive irradiation, refuses
  to publish when an inverter disappears. Note for local runs: `spark-submit` needs the JDBC jar on
  the driver class path (`--driver-class-path`), because `ensure_schemas` uses `Class.forName`.
* **Hana (DQ):** all scenario expectations use your dataset/check names (unit test enforces it).
  Fault run ids start with `fault-` so your baselines ignore them. See findings F1, F3, F4 in SCENARIOS.md.
* **Sara (Incidents):** drills ingest with actor `data_black_box:fault_injector`, isolate alerts to
  recipient `dbb_fault_drill` unless `--live-alerts`, and resolve drill incidents through your lifecycle
  after recovery (status history trigger records it). RCA/impact pointed at the right root in every scenario.
  See finding F2.
* **Rahma (Airflow/E2E):** two new DAGs; `reset_fault` uses `trigger_rule=all_done` so a failed drill
  never leaves data broken. DAG files parse with Airflow 3.4 (`DagBag`: 0 import errors) and run green with `airflow dags test`.

## Known limits

* Grafana JSON was validated statically and every query executed against PostgreSQL as the
  read-only role, but the dashboards were not rendered in a live Grafana container here
  (no Docker daemon in the build environment). Open them once and adjust panel sizes to taste.
* The DAGs were executed with `airflow dags test` (Airflow 3.4, local metadata DB) against the full
  local replica: `dbb_fault_injection_drill` (sensor_nulls → 7/7 tasks success, PASS; irradiation_calibration
  with keep_fault → KEPT_ACTIVE) and `dbb_fault_reset_all` (success, 0 active faults). Only the Docker-socket
  password lookup was replaced for that test; it is the same lookup `data_black_box_pipeline` already uses.
  Not yet run inside the team's Docker stack.
