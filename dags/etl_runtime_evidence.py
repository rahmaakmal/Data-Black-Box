
"""Transactional ETL publication evidence for Data Black Box."""

import json
import uuid
import psycopg2


DATASET_SPECS = (
    ("bronze.plant1_generation", "source", "bronze.bronze_records", "topic", "solar-plant-1-generation", "4135001", "solar-plant-1-generation"),
    ("bronze.plant2_generation", "source", "bronze.bronze_records", "topic", "solar-plant-2-generation", "4136001", "solar-plant-2-generation"),
    ("bronze.plant1_weather", "source", "bronze.bronze_records", "topic", "solar-plant-1-weather", "4135001", "solar-plant-1-weather"),
    ("bronze.plant2_weather", "source", "bronze.bronze_records", "topic", "solar-plant-2-weather", "4136001", "solar-plant-2-weather"),

    ("silver.plant1_generation", "output", "silver.generation_clean", "plant_id", "4135001", "4135001", "solar-plant-1-generation"),
    ("silver.plant2_generation", "output", "silver.generation_clean", "plant_id", "4136001", "4136001", "solar-plant-2-generation"),
    ("silver.plant1_weather", "output", "silver.weather_clean", "plant_id", "4135001", "4135001", "solar-plant-1-weather"),
    ("silver.plant2_weather", "output", "silver.weather_clean", "plant_id", "4136001", "4136001", "solar-plant-2-weather"),

    ("silver.rejected_plant1_generation", "output", "silver.rejected_records", "topic", "solar-plant-1-generation", "4135001", "solar-plant-1-generation"),
    ("silver.rejected_plant2_generation", "output", "silver.rejected_records", "topic", "solar-plant-2-generation", "4136001", "solar-plant-2-generation"),
    ("silver.rejected_plant1_weather", "output", "silver.rejected_records", "topic", "solar-plant-1-weather", "4135001", "solar-plant-1-weather"),
    ("silver.rejected_plant2_weather", "output", "silver.rejected_records", "topic", "solar-plant-2-weather", "4136001", "solar-plant-2-weather"),

    ("gold.daily_generation", "output", "gold.daily_generation", None, None, None, None),
    ("gold.daily_weather", "output", "gold.daily_weather", None, None, None, None),
    ("gold.daily_plant_performance", "output", "gold.daily_plant_performance", None, None, None, None),
)

ALLOWED_TABLES = {row[2] for row in DATASET_SPECS}
OUTPUT_TABLES = {
    row[2] for row in DATASET_SPECS if row[1] == "output"
}
REQUIRED_CHECKS = (
    "bronze_reconciliation_passed",
    "no_duplicate_silver_keys_passed",
    "inverter_count_check_passed",
    "known_expected_inverter_exceptions_complete",
)


def validate_mapping():
    names = [row[0] for row in DATASET_SPECS]
    assert len(names) == 15 and len(set(names)) == 15
    assert sum(row[1] == "source" for row in DATASET_SPECS) == 4
    assert sum(row[1] == "output" for row in DATASET_SPECS) == 11
    assert len(OUTPUT_TABLES) == 6
    assert len(ALLOWED_TABLES) == 7
    return True


def _guard(conn, target_database):
    with conn.cursor() as cur:
        cur.execute("SELECT current_database()")
        actual = cur.fetchone()[0]
        if actual != target_database:
            raise RuntimeError(
                "ETL evidence database safety guard rejected connection."
            )


def persist_etl_execution_evidence(
    config, etl, report, target_database, started_at=None
):
    """Atomically attest one successful Airflow-orchestrated ETL publication."""

    validate_mapping()

    run_id = etl.get("run_id")
    if not isinstance(run_id, str) or not run_id.strip():
        raise RuntimeError("ETL evidence requires a valid Airflow run ID.")

    if etl.get("database") != target_database:
        raise RuntimeError("ETL evidence target database mismatch.")

    before = int(etl["bronze_rows_before"])
    after = int(etl["bronze_rows_after"])
    if before != after:
        raise RuntimeError("Bronze row count changed during ETL publication.")

    published_tables = etl.get("published_tables")
    if not isinstance(published_tables, dict):
        raise RuntimeError("ETL output table counts are missing.")

    if set(published_tables) != OUTPUT_TABLES:
        raise RuntimeError("ETL must report exactly six published physical tables.")

    report_checks = report.get("checks")
    if not isinstance(report_checks, dict):
        raise RuntimeError("ETL QA report is missing checks.")

    required_checks = etl.get("required_checks", {})
    for key in REQUIRED_CHECKS:
        if report_checks.get(key) is not True or required_checks.get(key) is not True:
            raise RuntimeError("Required ETL check is not verified: " + key)

    topics = report.get("by_topic")
    if not isinstance(topics, list):
        raise RuntimeError("ETL report has no by_topic breakdown.")

    topic_index = {item.get("topic"): item for item in topics}
    expected_topics = {
        row[6] for row in DATASET_SPECS if row[6] is not None
    }

    if len(topic_index) != len(topics) or set(topic_index) != expected_topics:
        raise RuntimeError("ETL topic breakdown does not match dataset mapping.")

    names = [row[0] for row in DATASET_SPECS]

    execution_id = str(
        uuid.uuid5(uuid.NAMESPACE_URL, "data-black-box-etl:" + run_id)
    )

    conn = psycopg2.connect(**config)

    try:
        with conn:
            _guard(conn, target_database)

            with conn.cursor() as cur:
                cur.execute(
                    "SELECT dataset_id, name FROM obs.datasets WHERE name = ANY(%s)",
                    (names,),
                )
                ids = {
                    name: int(dataset_id)
                    for dataset_id, name in cur.fetchall()
                }

                if set(ids) != set(names):
                    missing = sorted(set(names) - set(ids))
                    raise RuntimeError(
                        "Dataset registry missing: " + ", ".join(missing)
                    )

                records = []
                source_total = 0
                output_totals = {}

                for name, role, table, filter_col, filter_value, plant_id, topic in DATASET_SPECS:
                    if table not in ALLOWED_TABLES:
                        raise RuntimeError("Unapproved physical table in mapping.")

                    if filter_col == "topic":
                        cur.execute(
                            f"SELECT COUNT(*) FROM {table} WHERE topic = %s",
                            (filter_value,),
                        )
                    elif filter_col == "plant_id":
                        cur.execute(
                            f"SELECT COUNT(*) FROM {table} WHERE plant_id = %s",
                            (filter_value,),
                        )
                    else:
                        cur.execute(f"SELECT COUNT(*) FROM {table}")

                    actual = int(cur.fetchone()[0])
                    topic_data = topic_index.get(topic) if topic else None

                    if role == "source":
                        expected = int(topic_data["bronze_rows"])
                        source_total += actual
                    elif table in (
                        "silver.generation_clean",
                        "silver.weather_clean",
                    ):
                        expected = int(topic_data["silver_rows"])
                        output_totals[table] = (
                            output_totals.get(table, 0) + actual
                        )
                    elif table == "silver.rejected_records":
                        expected = int(topic_data["rejected_rows"])
                        output_totals[table] = (
                            output_totals.get(table, 0) + actual
                        )
                    else:
                        expected = int(published_tables[table])
                        output_totals[table] = actual

                    if actual != expected:
                        raise RuntimeError(
                            f"Row count mismatch for {name}: "
                            f"database={actual}, report={expected}"
                        )

                    records.append((
                        execution_id,
                        ids[name],
                        role,
                        "read" if role == "source" else "published",
                        table,
                        plant_id,
                        topic,
                        actual,
                    ))

                if source_total != before:
                    raise RuntimeError(
                        "Bronze topic counts do not reconcile to total Bronze."
                    )

                if set(output_totals) != OUTPUT_TABLES:
                    raise RuntimeError(
                        "Evidence does not cover all six output tables."
                    )

                for table in OUTPUT_TABLES:
                    if output_totals[table] != int(published_tables[table]):
                        raise RuntimeError(
                            "Output datasets do not reconcile: " + table
                        )

                if len(records) != 15:
                    raise RuntimeError("Expected exactly 15 dataset evidence rows.")

                audit_checks = {
                    "dataset_registry_complete": True,
                    "dataset_evidence_count": 15,
                    "source_dataset_count": 4,
                    "published_dataset_count": 11,
                    "bronze_rows_reconciled": True,
                    "output_counts_reconciled": True,
                    "etl_required_checks": {
                        key: report_checks[key] for key in REQUIRED_CHECKS
                    },
                    "execution_id_issuer": "airflow_post_publish_attestation",
                    "timestamp_semantics": (
                        "started_at is Airflow DAG run start when available; "
                        "finished_at is evidence verification time."
                    ),
                }

                cur.execute(
                    """
                    INSERT INTO obs.etl_execution_runs (
                        etl_execution_id,
                        airflow_dag_id,
                        airflow_run_id,
                        target_database,
                        execution_mode,
                        execution_status,
                        published,
                        started_at,
                        finished_at,
                        bronze_rows_before,
                        bronze_rows_after,
                        etl_report_path,
                        checks,
                        error_message
                    )
                    VALUES (
                        %s, %s, %s, %s, 'publish', 'succeeded',
                        TRUE, COALESCE(%s, CURRENT_TIMESTAMP),
                        CURRENT_TIMESTAMP, %s, %s, %s, %s::jsonb, NULL
                    )
                    ON CONFLICT (airflow_dag_id, airflow_run_id)
                    DO UPDATE SET
                        target_database = EXCLUDED.target_database,
                        execution_mode = EXCLUDED.execution_mode,
                        execution_status = 'succeeded',
                        published = TRUE,
                        finished_at = CURRENT_TIMESTAMP,
                        bronze_rows_before = EXCLUDED.bronze_rows_before,
                        bronze_rows_after = EXCLUDED.bronze_rows_after,
                        etl_report_path = EXCLUDED.etl_report_path,
                        checks = EXCLUDED.checks,
                        error_message = NULL
                    RETURNING etl_execution_id
                    """,
                    (
                        execution_id,
                        "data_black_box_pipeline",
                        run_id,
                        target_database,
                        started_at,
                        before,
                        after,
                        str(etl["report_path"]),
                        json.dumps(audit_checks, default=str),
                    ),
                )

                persisted_id = str(cur.fetchone()[0])

                # Idempotent retry: replace this execution's dataset evidence
                # within the same transaction.
                cur.execute(
                    """
                    DELETE FROM obs.etl_execution_datasets
                    WHERE etl_execution_id = %s
                    """,
                    (persisted_id,),
                )

                cur.executemany(
                    """
                    INSERT INTO obs.etl_execution_datasets (
                        etl_execution_id,
                        dataset_id,
                        dataset_role,
                        evidence_status,
                        physical_table,
                        plant_id,
                        source_topic,
                        row_count
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    [
                        (persisted_id,) + row[1:]
                        for row in records
                    ],
                )

    finally:
        conn.close()

    return {
        "run_id": run_id,
        "etl_execution_id": persisted_id,
        "database": target_database,
        "execution_status": "succeeded",
        "published": True,
        "dataset_evidence_records": 15,
        "source_datasets": 4,
        "published_datasets": 11,
        "source_rows_reconciled": source_total,
    }
