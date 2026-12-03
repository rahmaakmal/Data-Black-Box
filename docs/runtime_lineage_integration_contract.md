# Runtime Lineage Integration Contract

**Project:** Data Black Box — Solar Plants
**Owner:** Sara — Person 4
**Status:** Draft — awaiting ETL and Airflow integration agreement

## 1. Purpose

Define a reliable correlation contract across Airflow orchestration,
Spark ETL execution, and Data Quality observations.

The contract distinguishes evidence that a dataset was checked from
evidence that an ETL operation actually produced or published it.

## 2. Verified Current Architecture

### Airflow

- Obtains the orchestration identifier from `context["run_id"]`.
- Invokes Spark without `--write`.
- Retrieves the Spark JSON QA report.
- Passes the Airflow run ID to `run_checks("all", run_id=run_id)`.

### Spark ETL

- Generates its QA report before the write decision.
- Returns without publishing when `write` is false.
- Generates a UUID inside the write branch.
- Uses that UUID to identify staging table names.
- Does not currently receive the Airflow run ID.
- Does not currently include the generated staging UUID in its QA report.

### Data Quality

- Uses the Airflow run ID as its `run_id`.
- Records one result per dataset in `obs.dataset_runs`.
- Stores anomaly and metric evidence separately.

## 3. Identifier Contract

| Identifier | Owner | Meaning |
|---|---|---|
| airflow_run_id | Airflow | One orchestration run |
| etl_execution_id | Spark ETL | One ETL invocation |
| dq_run_id | Data Quality | One quality-check run |

Current verified behavior:

`dq_run_id = airflow_run_id`

The ETL identifier is not currently correlated with the Airflow identifier.

The identifiers must remain distinct. Do not use an Airflow run ID
as a staging-table suffix.

## 4. Proposed ETL Execution Report

The following is a proposed integration contract, not the current
report format:

- schema_version
- airflow_dag_id
- airflow_run_id
- etl_execution_id
- execution_mode: dry_run or publish
- execution_status: success or failed
- started_at_utc
- finished_at_utc
- published: boolean
- outputs: list of dataset names, row counts, and output status
- checks: existing ETL QA checks

The report must distinguish validation from publication.

A successful dry run must never be represented as a published dataset.

## 5. Dataset Outputs

The current ETL declares six outputs:

### Silver
- silver.generation_clean
- silver.weather_clean
- silver.rejected_records

### Gold
- gold.daily_generation
- gold.daily_weather
- gold.daily_plant_performance

These names must be reconciled with the shared dataset registry
before runtime events are persisted.

## 6. Runtime Evidence Semantics

The existing Sara runtime module reads `obs.dataset_runs`
and compares both endpoints of each logical edge under one run ID.

Its states mean:

- observed: both endpoints have Data Quality run records
- partial: only one endpoint has a Data Quality run record
- not_observed: neither endpoint has a Data Quality run record

These states describe Data Quality evidence presence only.

They do not establish ETL execution, data production, or publication.

Actual execution lineage requires correlated ETL execution evidence.

## 7. Ownership and Integration Boundaries

Sara:
- Runtime lineage model and queries
- Runtime execution evidence ingestion
- RCA and evidence scoring
- Impact analysis
- Incident lifecycle and audit history
- Incident reporting and notification outbox

Hana:
- Data Quality engine
- Dataset runs, metrics, rules, and anomaly evidence

Arwa:
- Silver/Gold ETL execution and publication contract

Rahma:
- Airflow orchestration and propagation of the orchestration ID

Changes to shared ETL, Airflow, or Data Quality files require
coordination with their owners.

## 8. Safety and Migration Policy

- Do not enable `--write` as part of a lineage test.
- Do not create synthetic production run records.
- Do not modify existing Data Quality tables without an agreed migration.
- Runtime read operations must use read-only transactions.
- New Sara-owned schema changes must be versioned and tested.
- A failed or partial ETL execution must not be reported as a successful publish.

## 9. Implementation Sequence

1. Confirm the report and identifier contract with Arwa and Rahma.
2. Preserve the existing Data Quality run identifier.
3. Add ETL execution correlation without changing staging semantics.
4. Persist Sara-owned execution events.
5. Derive runtime lineage from actual execution evidence.
6. Test dry-run, successful publish, and failed publish paths.
7. Integrate RCA, evidence scoring, and impact analysis.

## 10. Current Completion Boundary

Logical lineage is implemented and tested.

The current runtime module provides read-only Data Quality
run-presence evidence.

Full ETL runtime lineage is not yet complete.
