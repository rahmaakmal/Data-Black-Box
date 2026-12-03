# Arwa — Silver & Gold ETL handoff

This package contains only the Silver/Gold work and supporting files. Merge with the latest upstream Bronze implementation and Airflow separately.

## Runtime
Apache Spark 3.5.7, PostgreSQL JDBC driver included. Set POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER, POSTGRES_PASSWORD in the execution environment. Bronze input: bronze.bronze_records (id, topic, record_data, ingested_at). Confirm compatibility with the latest Bronze implementation.

Run in Spark environment with the JDBC driver on the classpath:

    spark-submit silver_gold_etl_solar.py --write --report-path final_validation.json

Without --write, the job is a dry run. Optional --execution-date YYYY-MM-DD. Run sql/final_validation.sql after a successful full write.

## Verification status
The included historical report (2026-11-14) records 142917 Bronze rows, balanced reconciliation, no duplicate Silver keys, eight inverter-count findings (18 rather than 22), and zero plant-days without weather. It is not proof that the latest corrected atomic publish ran successfully. The corrected Python file passes syntax parsing; live execution, rollback failure testing, and compatibility with the latest Bronze and downstream quality rules remain to be confirmed. The schema CSV describes the previously observed PostgreSQL schema; verify after the latest run. No upstream source code, database backup or Airflow implementation is included.
