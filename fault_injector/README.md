# Fault Injector — Data Black Box

**Owner:** Menna (Fault Injector + Grafana) · **Writes:** `bronze.bronze_records` (controlled, reversible), `obs.fault_injections`, `obs.fault_injection_rows`
**Uses:** Hana's Data Quality runner, Sara's Incident Intelligence, Arwa's ETL (optional), Rahma's Airflow

A *black box* is only worth having if it records the crash. This module causes
controlled crashes: it breaks the Bronze layer on purpose, in a way that can be
undone exactly, and then checks that the rest of the system noticed —
Data Quality anomaly → incident → root cause → impact → alert → dashboard.

> **ملخص بالعربي:** الـFault Injector بيبوّظ داتا الـBronze عن قصد (6 أنواع أعطال)
> بطريقة متسجّلة ومضمونة الرجوع 100%. بعد كل عطل بيشغّل الـData Quality بتاعة هنا،
> والـIncident/RCA/Impact بتوع سارة، ويقارن اللي اتكشف باللي *المفروض* يتكشف
> (Scenario catalog)، وبعدين يرجّع الداتا زي ما كانت بالظبط ويتأكد إن السيستم رجع سليم.
> كل ده بيظهر على Grafana (Data Health / Incidents / Lineage / Solar Production).

---

## 1. The six fault types

All faults target one **logical Bronze dataset** using Hana's names
(`bronze.plant1_generation`, `bronze.plant2_generation`, `bronze.plant1_weather`,
`bronze.plant2_weather`), so faults, anomalies, incidents and dashboards share one vocabulary.

| Fault | What it does to Bronze | Real-world story | Caught by (DQ check) | ETL reaction |
|---|---|---|---|---|
| `schema_drift` | renames a JSON field (`DC_POWER` → `DC_POWER_KW`) | API changed its contract | `schema` (critical) + `null_rate` (high) | quarantines rows (`invalid_dc_power`) |
| `null_injection` | sets a measurement to JSON `null` | sensor/API sends nulls | `null_rate` (high) | quarantines rows |
| `duplicate_records` | inserts exact copies of rows | producer retry / replay | `duplicates` (medium) | keeps 1 row per key, quarantines the rest |
| `out_of_range` | multiplies (or sets) a reading | calibration error, sign bug | `range` (+ `distribution_drift`) | negatives rejected; too-large values **pass into Silver/Gold** |
| `type_corruption` | puts text (`N/A`) in a numeric field | source format bug | `data_type` (high) | casts to NULL, quarantines |
| `volume_drop` | deletes rows (backed up) | partial load, inverter offline | `row_count` vs baseline (high) | publishes less data, or refuses to publish if an inverter disappears |

Two modes:

* `--mode db` (default): changes `bronze.bronze_records` directly, in one transaction.
* `--mode kafka`: publishes the corrupted records to the real Kafka topic so they travel
  through Shahd's consumer like real bad messages. The injector stores the
  `(topic, partition, offset)` Kafka returns, so reset can remove exactly those rows.
  (`volume_drop` is db-only — you cannot "un-send" data through Kafka.)

## 2. Safety model

| Guarantee | How |
|---|---|
| Never touches the wrong database | `current_database()` must be in `FAULT_INJECTOR_ALLOWED_DBS` (default: `bronze_db_incident_it_20261201,bronze_db`) |
| Exact undo | every touched row is backed up in `obs.fault_injection_rows` (full row: id, payload, `ingested_at`, Kafka partition/offset); deleted rows are re-inserted **with their original id** |
| Atomic | Bronze change + ledger rows commit in one transaction (or nothing) |
| Reset never destroys newer data | a row is restored only if it still holds the injected value; otherwise it is reported and left alone (`--force` to override) |
| No overlapping faults | a Bronze row can belong to only one unrestored fault (unique partial index) |
| No concurrent chaos | inject and reset share a PostgreSQL advisory lock |
| Bounded blast | > 50 % of a dataset requires `--force`; non-interactive inject requires `--yes` |
| Baselines stay clean | fault keys start with `fault-`, which Hana's baseline logic excludes |
| Drills don't spam operations | by default drill incidents' alerts go to recipient `dbb_fault_drill`, not `operations` (`--live-alerts` to demo Telegram) |

Verified by integration tests: for **every** fault type, inject → reset gives a
byte-identical `bronze.bronze_records` (md5 over id, payload, timestamp and offsets).

## 3. Install & configure

```bash
pip install -r fault_injector/requirements.txt
export DB_HOST=localhost DB_PORT=5434 DB_NAME=bronze_db_incident_it_20261201 DB_USER=shahd DB_PASSWORD=...
python fault_injector/inject.py init        # creates the ledger tables (idempotent)
```

Same variable names as `data_quality` and `incident_intelligence`. Optional:
`FAULT_INJECTOR_ALLOWED_DBS`, `KAFKA_SERVER` (kafka mode), `DATA_QUALITY_PATH`,
`INCIDENT_INTELLIGENCE_PATH`, `DBB_ETL_COMMAND` (for `--with-etl`), `FAULT_INJECTOR_ACTOR`.

## 4. CLI

```bash
cd fault_injector
python inject.py list                       # fault types
python inject.py scenarios                  # scenario catalogue

# one fault, by hand
python inject.py inject schema_drift --dataset bronze.plant1_generation \
       --field DC_POWER --new-field DC_POWER_KW --pct 10 --dry-run      # preview
python inject.py inject schema_drift --dataset bronze.plant1_generation \
       --field DC_POWER --new-field DC_POWER_KW --pct 10 --yes          # apply
python ../data_quality/runner.py --layer all --run-id <fault_key>       # Hana's checks
python inject.py evaluate <fault_key>       # expected vs detected
python inject.py status
python inject.py reset <fault_key>          # or: reset --all

# full drills (inject -> DQ -> incident/RCA/impact -> reset -> recovery DQ -> resolve)
python inject.py run-scenario api_schema_change
python inject.py run-scenario irradiation_calibration --keep     # demo: leave it broken
python inject.py run-all                                         # every scenario
DBB_ETL_COMMAND="bash run_etl.sh" python inject.py run-all --with-etl   # + Silver/Gold propagation
```

Other options: `--count N`, `--source-key <inverter>`, `--seed`, `--value`, `--multiplier`,
`--mode kafka`, `--json`, `--no-incidents`, `--no-resolve`, `--live-alerts`, `--evidence-dir`.

Exit codes: `0` ok/PASS, `1` drill FAIL or partial reset, `2` error.

## 5. Scenario catalogue (`config/scenarios.yaml`)

Each scenario is a **contract** between Menna, Hana and Sara: the fault, the
anomalies DQ must raise at Bronze, the anomalies expected after the ETL re-runs,
how the ETL must behave, and the dataset RCA must blame. Details in [SCENARIOS.md](SCENARIOS.md).

| Scenario | Fault | Expected at Bronze | Expected after ETL | ETL |
|---|---|---|---|---|
| `api_schema_change` | schema_drift 10 % plant1 gen | schema (critical), null_rate DC_POWER | rejected_plant1_generation row_count | publishes with rejections |
| `sensor_nulls` | null_injection 15 % plant2 weather | null_rate AMBIENT_TEMPERATURE | rejected_plant2_weather row_count | publishes with rejections |
| `producer_replay` | duplicate_records 5 % plant2 gen | duplicates | rejected_plant2_generation row_count | publishes with rejections |
| `irradiation_calibration` | out_of_range ×10 5 % plant1 weather | range + drift IRRADIATION | **silver.plant1_weather range** (bad values reached Silver) | publishes |
| `negative_power` | out_of_range ×-1 5 % plant2 gen | range DC_POWER | rejected_plant2_generation row_count | publishes with rejections |
| `text_in_numeric` | type_corruption 3 % plant1 gen | data_type AC_POWER | rejected_plant1_generation row_count | publishes with rejections |
| `partial_load` | volume_drop 30 % plant1 weather | row_count | silver.plant1_weather row_count | publishes |
| `inverter_outage` | volume_drop of one inverter | — (documented gap) | — | **refuses to publish** |

A drill's verdict is **PASS** only if every expected signal was detected, the ETL
behaved as declared (with `--with-etl`), the fault was fully reset, and a recovery
DQ run shows no anomaly in the fault's blast radius (target + downstream lineage).

## 6. Airflow

`AirflowSetup/dags/dbb_fault_injection_scenarios.py` adds two DAGs (the worker mounts
this folder read-only at `/opt/airflow/fault_injector`):

* **`dbb_fault_injection_drill`** — params `scenario`, `with_incidents`, `live_alerts`, `keep_fault`.
  Tasks: `preflight → inject_fault → detect_with_data_quality → incident_rca_impact →
  reset_fault (trigger_rule=all_done: always cleans up) → verify_recovery → drill_report`.
* **`dbb_fault_reset_all`** — emergency/end-of-demo reset.

**Presentation demo** (fault → ETL → dashboards):
1. trigger `dbb_fault_injection_drill` with `scenario=irradiation_calibration`, `keep_fault=true`, `live_alerts=true`
2. trigger `data_black_box_pipeline` (ETL publishes the bad irradiation into Gold, DQ + incidents run)
3. open Grafana: 01 shows red datasets, 02 the incident + RCA + Telegram alert, 03 the blast radius, 04 the *Gold data trust* banner turns red and the irradiation spike is visible
4. trigger `dbb_fault_reset_all`, then `data_black_box_pipeline` again → everything green

## 7. Tests

```bash
python -m pytest fault_injector/tests/unit -q                       # 38 tests, no DB
createdb dbb_fault_injector_test
FAULT_INJECTOR_TEST_DB=dbb_fault_injector_test DB_HOST=... DB_USER=... DB_PASSWORD=... \
    python -m pytest fault_injector/tests -q                         # + 14 integration tests
```

Integration tests build their own synthetic `bronze.bronze_records` and therefore
refuse to run unless `FAULT_INJECTOR_TEST_DB` names a disposable database.

## 8. Files

```
fault_injector/
├── inject.py                     CLI
├── dbb_faults/
│   ├── faults.py                 6 fault types, validation, pure mutations
│   ├── injector.py               inject / reset / status (ledger, guards, kafka)
│   ├── evaluation.py             expected-vs-detected, blast radius
│   ├── pipeline.py               calls Hana's runner, Sara's services, the ETL
│   ├── drill.py                  end-to-end drill + evidence
│   ├── scenarios.py              catalogue loader/validator
│   └── config.py                 DB config (fail-closed), allow-list, paths
├── config/scenarios.yaml         scenario catalogue
├── sql/001_fault_injection_ledger.sql
├── tests/unit, tests/integration
├── evidence/                     drill reports recorded on 2026-12-02
├── SCENARIOS.md                  catalogue explained, findings
└── HANDOFF.md                    what each teammate gets / should know
```
