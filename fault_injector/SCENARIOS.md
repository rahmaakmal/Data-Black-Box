# Fault scenarios — what breaks, what must be detected, what we learned

Source of truth: [`config/scenarios.yaml`](config/scenarios.yaml). Numbers below are
from the full Kaggle dataset (142,917 Bronze rows) on 2026‑12‑02.

## How a drill reads

```
inject (Bronze)            run_id = fault-<type>-<id>
  └─ DQ run (Hana)         expected.bronze checked against obs.anomalies
      └─ incidents (Sara)  ingest_run → RCA → impact → physical verification → report
  └─ [--with-etl] ETL      etl_expectation checked; DQ run <fault>-etl → expected.after_etl
reset                      exact restore from obs.fault_injection_rows
  └─ [--with-etl] ETL again (republish clean Silver/Gold)
  └─ DQ run <fault>-recovery  no anomaly allowed in the blast radius
  └─ drill incidents resolved through Sara's lifecycle (audit trail kept)
```

## Scenarios

### 1. `api_schema_change` — the project's headline story
*API changes the data shape → NULLs → ETL quarantines rows → dashboards built on less data.*
`DC_POWER` renamed to `DC_POWER_KW` in 10 % of Plant 1 generation (6,878 rows).
* Bronze: `schema` **critical** (`extra=['DC_POWER_KW']`), `null_rate DC_POWER` **high** (0.100 > 0.05)
* ETL: reconciliation still balanced — Silver 61,900 + Rejected 6,878 = Bronze 68,778 → publishes
* After ETL: `silver.rejected_plant1_generation row_count` **high** (6,878 > 0)
* RCA/impact: root `bronze.plant1_generation`; impact → silver.plant1_generation, rejected, gold.daily_generation, gold.daily_plant_performance

### 2. `sensor_nulls`
15 % `AMBIENT_TEMPERATURE` = null in Plant 2 weather (489 rows) → `null_rate` high; ETL quarantines → `silver.rejected_plant2_weather row_count`.

### 3. `producer_replay`
5 % of Plant 2 generation re-sent (3,385 copies) → `duplicates` medium. ETL keeps the
latest copy per (plant, inverter, timestamp) and quarantines the older one → rejected row_count.

### 4. `irradiation_calibration` — silent dashboard corruption
×10 on 5 % of non-zero Plant 1 irradiation readings (160 rows). Values are positive,
so **the ETL accepts them**: they reach Silver and inflate Gold `avg_irradiation` /
`yield_per_irradiation`. Caught by `range` and `distribution_drift` at Bronze and again
by `range` at `silver.plant1_weather`. This is the "dashboard became wrong" case; in
Grafana 04 the irradiation spike and the red trust banner appear together.

### 5. `negative_power`
Sign flip on 5 % of non-zero Plant 2 DC_POWER → `range` (min 0); ETL rejects negatives.
Note: `distribution_drift` does *not* fire (the average moves < 25 %), which is the
intended tolerance of the drift rule.

### 6. `text_in_numeric`
`'N/A'` in 3 % of Plant 1 AC_POWER → `data_type` high. `null_rate` correctly stays
quiet (the value is present, just not numeric).

### 7. `partial_load`
30 % of Plant 1 weather deleted (955 rows) → `row_count` high vs the learned baseline
(requires ≥ 3 clean DQ runs). After the ETL, `silver.plant1_weather row_count` also fires.

### 8. `inverter_outage` — detection gap found by the injector
All rows of inverter `1BY6WEcLGh8j5v7` removed (~4.5 % of Plant 1 generation).
* No Bronze rule fires: 4.5 % is inside the 20 % row-count tolerance and Bronze rules
  do not know about inverters.
* The ETL's 22-inverter gate **refuses to publish** ("ETL failed") — good — but in the
  current DAG that only fails the Airflow task; no anomaly or incident is created.
* Run only with `--with-etl` (otherwise reported as `SKIPPED_NEEDS_ETL`).

## Findings to share with the team

| # | Finding | Owner | Suggested fix |
|---|---|---|---|
| F1 | A missing inverter is invisible at Bronze (`inverter_outage`) | Hana | add a Bronze check on `count(DISTINCT SOURCE_KEY)` per topic (generation: 22) |
| F2 | ETL refusal does not become an incident | Rahma / Sara | on `publish_etl` failure, record an `obs.etl_execution_runs` row with `failed` and raise an incident from it |
| F3 | Inflated but positive values outside irradiation/DC power (e.g. `DAILY_YIELD ×10`) would pass every rule and reach Gold | Hana | add `distribution_drift` on Gold `total_daily_yield` / Silver `daily_yield` |
| F4 | `distribution_drift` uses a 25 % fallback because the static dataset gives a std of 0 across clean runs | Hana | expected for static data; document for the presentation |
