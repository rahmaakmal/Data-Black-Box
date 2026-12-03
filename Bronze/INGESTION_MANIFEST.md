# Shahd — Ingestion Manifest

## Purpose
This manifest gives Rahma the expected source-record count for each Kafka topic so the Airflow/integration checks can compare per-topic counts rather than relying only on a grand total.

## Expected records by topic

| Source CSV | Kafka topic | Expected records |
|---|---|---:|
| `Plant_1_Generation_Data.csv` | `solar-plant-1-generation` | 68,778 |
| `Plant_1_Weather_Sensor_Data.csv` | `solar-plant-1-weather` | 3,182 |
| `Plant_2_Generation_Data.csv` | `solar-plant-2-generation` | 67,698 |
| `Plant_2_Weather_Sensor_Data.csv` | `solar-plant-2-weather` | 3,259 |
| **Total** | **4 topics** | **142,917** |

## Reference-count source and method

- The reference source is the four original CSV files stored in this submission's `data/` directory.
- Counts were obtained by reading each CSV with its first row treated as the header and counting the remaining data rows (`csv.DictReader` semantics).
- Therefore, the header row is not included in the expected record count.
- The counts above were independently recounted from the CSV files in this submission and match the row counts in the integration validation report dated 2026-11-14.

## Important interpretation

These are **expected source-record counts**, not a claim that a fresh Kafka/Bronze deployment has currently ingested these records. A test run with `TEST_LIMIT=2` sends only two records from each CSV (eight records total). A full source run uses `TEST_LIMIT=0` and should be performed only in an approved, fresh ingestion environment.

## Handoff to Rahma

Use the topic-to-count mapping above as the expected-count reference for per-topic ingestion validation. Compare each topic independently; do not validate only against the total of 142,917.

## Scope ownership

This manifest documents Shahd's Data Generator, Kafka ingestion, and Bronze Layer handoff. Spark Silver/Gold ETL and other teammates' work are outside this Shahd-only package.
