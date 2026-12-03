from datetime import datetime
import json
import ntpath
import re
import logging
import os
from pathlib import Path
import subprocess
import sys
import uuid

import psycopg2
from airflow.sdk import dag, task, get_current_context
from airflow.exceptions import AirflowException

sys.path.insert(0, str(Path(__file__).resolve().parent))
from etl_runtime_evidence import persist_etl_execution_evidence


TARGET_DB = "bronze_db_incident_it_20261201"
ETL_WORKER_PATH = Path("/opt/airflow/ETL")
REPORTS_PATH = ETL_WORKER_PATH / "reports"

EXPECTED_TABLES = (
    "silver.generation_clean",
    "silver.weather_clean",
    "silver.rejected_records",
    "gold.daily_generation",
    "gold.daily_weather",
    "gold.daily_plant_performance",
)

REQUIRED_CHECKS = (
    "bronze_reconciliation_passed",
    "no_duplicate_silver_keys_passed",
    "inverter_count_check_passed",
    "known_expected_inverter_exceptions_complete",
)


def get_project_db():
    import docker

    client = docker.from_env()
    try:
        pg = client.containers.get(
            os.environ["PROJECT_POSTGRES_CONTAINER"]
        )
        pg.reload()

        container_env = {}
        entries = (pg.attrs.get("Config") or {}).get("Env") or []
        for item in entries:
            if "=" in item:
                key, value = item.split("=", 1)
                container_env[key] = value

        password = (
            container_env.get("POSTGRES_PASSWORD")
            or container_env.get("DB_PASSWORD")
        )
        if not password:
            raise AirflowException(
                "Project PostgreSQL password was not available."
            )

        if os.environ.get("PROJECT_POSTGRES_DB") != TARGET_DB:
            raise AirflowException(
                "Database safety guard rejected the requested database."
            )

        config = {
            "host": os.environ["PROJECT_POSTGRES_HOST"],
            "port": int(os.environ.get("PROJECT_POSTGRES_PORT", "5432")),
            "dbname": TARGET_DB,
            "user": os.environ.get("PROJECT_POSTGRES_USER", "shahd"),
            "password": password,
            "connect_timeout": 15,
        }
        return client, config

    except Exception:
        client.close()
        raise


def read_table_counts(config):
    counts = {}
    with psycopg2.connect(**config) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT current_database()")
            if cur.fetchone()[0] != TARGET_DB:
                raise AirflowException("Connected database safety check failed.")

            cur.execute("SELECT COUNT(*) FROM bronze.bronze_records")
            bronze_count = int(cur.fetchone()[0])

            for table in EXPECTED_TABLES:
                cur.execute(f"SELECT COUNT(*) FROM {table}")
                counts[table] = int(cur.fetchone()[0])

    return bronze_count, counts


def run_child(code, cwd, env, password, timeout=1200):
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )

    if result.returncode:
        details = (result.stderr or result.stdout or "No output").splitlines()
        details = "\n".join(details[-60:])
        if password:
            details = details.replace(password, "[REDACTED]")
        raise AirflowException(
            f"Integration subprocess failed ({result.returncode}):\n{details}"
        )

    marker = "__DBB_RESULT__"
    values = [
        line[len(marker):]
        for line in result.stdout.splitlines()
        if line.startswith(marker)
    ]
    if not values:
        raise AirflowException("Integration subprocess returned no result.")

    return json.loads(values[-1])


@dag(
    dag_id="data_black_box_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["data-black-box", "etl", "data-quality", "incident-intelligence"],
)
def data_black_box_pipeline():

    @task
    def publish_etl():
        run_id = str(get_current_context()["run_id"])
        client, config = get_project_db()
        container = None

        try:
            host_etl = Path(os.environ["ETL_DOCKER_HOST_PATH"])
            host_script = host_etl / "silver_gold_etl_solar.py"
            host_jar = host_etl / "jars/postgresql-42.7.14.jar"
            host_reports = host_etl / "reports"

            # Docker bind sources are resolved by the Docker host,
            # not by the Airflow Worker container.
            if not (host_etl.is_absolute() or ntpath.isabs(str(host_etl))):
                raise AirflowException(
                    "ETL_DOCKER_HOST_PATH must be an absolute Docker-host path."
                )

            if not (ETL_WORKER_PATH / "silver_gold_etl_solar.py").is_file():
                raise AirflowException("ETL script is not mounted in the worker.")
            if not (ETL_WORKER_PATH / "jars/postgresql-42.7.14.jar").is_file():
                raise AirflowException("JDBC JAR is not mounted in the worker.")

            REPORTS_PATH.mkdir(parents=True, exist_ok=True)

            bronze_before, _ = read_table_counts(config)
            if bronze_before <= 0:
                raise AirflowException("Test Bronze source is empty.")

            report_name = "airflow_etl_" + uuid.uuid4().hex[:12] + ".json"
            worker_report = REPORTS_PATH / report_name

            container = client.containers.run(
                image=os.environ.get("SPARK_IMAGE", "apache/spark:3.5.7"),
                command=[
                    "/opt/spark/bin/spark-submit",
                    "--master", "local[*]",
                    "--jars", "/opt/spark/jars/postgresql-42.7.14.jar",
                    "/app/silver_gold_etl_solar.py",
                    "--write",
                    "--report-path", "/app/reports/" + report_name,
                ],
                name="data-black-box-airflow-" + uuid.uuid4().hex[:12],
                group_add=["0"],
                environment={
                    "POSTGRES_HOST": config["host"],
                    "POSTGRES_PORT": str(config["port"]),
                    "POSTGRES_DB": TARGET_DB,
                    "POSTGRES_USER": config["user"],
                    "POSTGRES_PASSWORD": config["password"],
                },
                volumes={
                    str(host_script): {
                        "bind": "/app/silver_gold_etl_solar.py",
                        "mode": "ro",
                    },
                    str(host_reports): {
                        "bind": "/app/reports",
                        "mode": "rw",
                    },
                    str(host_jar): {
                        "bind": "/opt/spark/jars/postgresql-42.7.14.jar",
                        "mode": "ro",
                    },
                },
                network=os.environ["PROJECT_POSTGRES_NETWORK"],
                working_dir="/app",
                detach=True,
            )

            result = container.wait(timeout=2400)
            if int(result.get("StatusCode", -1)) != 0:
                logs = container.logs(tail=100).decode("utf-8", errors="replace")
                logs = logs.replace(config["password"], "[REDACTED]")
                raise AirflowException("Spark publish failed:\n" + logs[-10000:])

            if not worker_report.is_file():
                raise AirflowException("Spark completed without an ETL report.")

            report = json.loads(worker_report.read_text(encoding="utf-8"))
            checks = report.get("checks")
            if not isinstance(checks, dict):
                raise AirflowException("ETL report is missing its checks object.")

            failed = [key for key in REQUIRED_CHECKS if checks.get(key) is not True]
            if failed:
                raise AirflowException(
                    "Required ETL checks failed: " + ", ".join(failed)
                )

            bronze_after, counts = read_table_counts(config)
            if bronze_after != bronze_before:
                raise AirflowException("Bronze source row count changed.")

            required_nonempty = (
                "silver.generation_clean",
                "silver.weather_clean",
                "gold.daily_generation",
                "gold.daily_weather",
                "gold.daily_plant_performance",
            )
            empty = [t for t in required_nonempty if counts[t] <= 0]
            if empty:
                raise AirflowException("Published tables are empty: " + ", ".join(empty))

            output = {
                "run_id": run_id,
                "database": TARGET_DB,
                "bronze_rows_before": bronze_before,
                "bronze_rows_after": bronze_after,
                "published_tables": counts,
                "report_path": str(worker_report),
                "required_checks": {k: checks[k] for k in REQUIRED_CHECKS},
            }
            logging.info("ETL atomic publish verified: %s", output)
            return output

        finally:
            if container is not None:
                try:
                    container.remove(force=True)
                except Exception:
                    logging.warning("Could not remove temporary Spark container.")
            client.close()

    @task
    def apply_sara_migrations(dq):
        run_id = str(get_current_context()["run_id"])
        if dq.get("run_id") != run_id:
            raise AirflowException("Migration task received a different run ID.")

        migration_dir = Path("/opt/airflow/incident_intelligence/sql")
        migration_files = [
            "002_create_lineage_edges.sql",
            "003_incident_schema.sql",
            "004_incident_status_history.sql",
            "005_notification_outbox.sql",
            "006_rca_assessments.sql",
            "007_etl_execution_evidence.sql",
        ]
        required_datasets = (
            "bronze.bronze_records",
            "silver.generation_clean",
            "silver.weather_clean",
            "silver.rejected_records",
            "gold.daily_generation",
            "gold.daily_weather",
            "gold.daily_plant_performance",
        )

        client, config = get_project_db()
        applied, skipped = [], []
        conn = None
        try:
            conn = psycopg2.connect(**config)
            with conn.cursor() as cur:
                cur.execute("SELECT current_database()")
                if cur.fetchone()[0] != TARGET_DB:
                    raise AirflowException("Migration database safety check failed.")

                cur.execute("CREATE SCHEMA IF NOT EXISTS obs")
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS obs.schema_migrations (
                        filename TEXT PRIMARY KEY,
                        applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
                    )
                """)
            conn.commit()

            with conn.cursor() as cur:
                cur.execute("SELECT DISTINCT source_table FROM obs.datasets")
                registered = {row[0] for row in cur.fetchall()}

            missing = sorted(set(required_datasets) - registered)
            if missing:
                raise AirflowException(
                    "Data Quality did not register required lineage datasets: "
                    + ", ".join(missing)
                )

            for filename in migration_files:
                sql_path = migration_dir / filename
                if not sql_path.is_file():
                    raise AirflowException(f"Missing Sara migration: {filename}")

                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT 1 FROM obs.schema_migrations WHERE filename = %s",
                        (filename,),
                    )
                    if cur.fetchone():
                        skipped.append(filename)
                        continue

                    sql = sql_path.read_text(encoding="utf-8")
                    sql = re.sub(
                        r"(?im)^\s*(BEGIN|COMMIT)\s*;\s*$",
                        "",
                        sql,
                    )
                    cur.execute(sql)
                    cur.execute(
                        "INSERT INTO obs.schema_migrations (filename) VALUES (%s)",
                        (filename,),
                    )
                conn.commit()
                applied.append(filename)

            return {
                "run_id": run_id,
                "database": TARGET_DB,
                "applied": applied,
                "skipped": skipped,
                "status": "success",
            }

        except Exception:
            if conn:
                conn.rollback()
            raise
        finally:
            if conn:
                conn.close()
            client.close()

    @task
    def load_lineage(migrations):
        run_id = str(get_current_context()["run_id"])
        if migrations.get("run_id") != run_id or migrations.get("status") != "success":
            raise AirflowException("Lineage requires successful Sara migrations.")

        client, config = get_project_db()
        try:
            env = os.environ.copy()
            env.update({
                "DB_HOST": config["host"],
                "DB_PORT": str(config["port"]),
                "DB_NAME": TARGET_DB,
                "DB_USER": config["user"],
                "DB_PASSWORD": config["password"],
                "PYTHONUNBUFFERED": "1",
            })
            code = (
                "import json\n"
                "from pathlib import Path\n"
                "from lineage.loader import load_lineage\n"
                "r = load_lineage(Path('/opt/airflow/data_quality/config/lineage.yaml'))\n"
                "print('__DBB_RESULT__' + json.dumps(r, default=str))\n"
            )
            result = run_child(
                code,
                Path("/opt/airflow/incident_intelligence/src"),
                env,
                config["password"],
            )
            result["run_id"] = run_id
            logging.info("Sara lineage loaded: %s", result)
            return result
        finally:
            client.close()

    @task
    def record_etl_execution_evidence(etl, migrations):
        context = get_current_context()
        run_id = str(context["run_id"])

        if etl.get("run_id") != run_id:
            raise AirflowException("ETL evidence task received a different run ID.")
        if migrations.get("run_id") != run_id or migrations.get("status") != "success":
            raise AirflowException("Sara migrations have not completed successfully.")

        report_path = Path(etl["report_path"])
        if not report_path.is_file():
            raise AirflowException("Verified ETL report is missing.")

        report = json.loads(report_path.read_text(encoding="utf-8"))
        dag_run = context.get("dag_run")
        started_at = getattr(dag_run, "start_date", None)

        client, config = get_project_db()
        try:
            result = persist_etl_execution_evidence(
                config, etl, report, TARGET_DB, started_at
            )
            logging.info("ETL execution evidence persisted: %s", result)
            return result
        finally:
            client.close()

    @task
    def run_data_quality(etl):
        run_id = str(get_current_context()["run_id"])
        if etl.get("run_id") != run_id:
            raise AirflowException("ETL run ID mismatch.")

        client, config = get_project_db()
        try:
            env = os.environ.copy()
            env.update({
                "DB_HOST": config["host"],
                "DB_PORT": str(config["port"]),
                "DB_NAME": TARGET_DB,
                "DB_USER": config["user"],
                "DB_PASSWORD": config["password"],
                "AIRFLOW_RUN_ID": run_id,
                "PYTHONUNBUFFERED": "1",
            })

            code = (
                "import json\n"
                "import os\n"
                "from runner import run_checks\n"
                "r = run_checks('all', run_id=os.environ['AIRFLOW_RUN_ID'])\n"
                "print('__DBB_RESULT__' + json.dumps(r, default=str))\n"
            )
            result = run_child(
                code, Path("/opt/airflow/data_quality"), env, config["password"]
            )

            status = result.get("status")
            if status not in {"clean", "anomalies", "failed"}:
                raise AirflowException("Unexpected Data Quality status.")

            def count(value):
                if isinstance(value, (list, tuple, set)):
                    return len(value)
                try:
                    return max(0, int(value or 0))
                except (TypeError, ValueError):
                    return 0

            summary = {
                "run_id": run_id,
                "status": status,
                "errors": count(result.get("errors")),
                "skipped_required": count(result.get("skipped_required")),
                "anomalies": count(result.get("anomalies")),
                "blocking_anomalies": count(result.get("blocking_anomalies")),
            }
            logging.info("Data Quality result: %s", summary)
            return summary

        finally:
            client.close()

    @task
    def process_incidents(etl, dq, execution_evidence, lineage_result):
        run_id = str(get_current_context()["run_id"])
        if etl.get("run_id") != run_id or dq.get("run_id") != run_id:
            raise AirflowException("Pipeline run ID consistency check failed.")
        if (
            lineage_result.get("run_id") != run_id
            or lineage_result.get("configured_edges") != 14
        ):
            raise AirflowException("Verified lineage loading is missing or inconsistent.")
        if (
            execution_evidence.get("run_id") != run_id
            or execution_evidence.get("published") is not True
            or execution_evidence.get("execution_status") != "succeeded"
        ):
            raise AirflowException("Verified ETL execution evidence is missing or inconsistent.")

        client, config = get_project_db()
        try:
            env = os.environ.copy()
            env.update({
                "DB_HOST": config["host"],
                "DB_PORT": str(config["port"]),
                "DB_NAME": TARGET_DB,
                "DB_USER": config["user"],
                "DB_PASSWORD": config["password"],
                "AIRFLOW_RUN_ID": run_id,
                "AIRFLOW_ETL_EVIDENCE": json.dumps(etl),
                "AIRFLOW_ETL_EXECUTION_EVIDENCE": json.dumps(execution_evidence),
                "AIRFLOW_LINEAGE_LOAD_RESULT": json.dumps(lineage_result),
                "AIRFLOW_REPORT_DIR": str(REPORTS_PATH),
                "INCIDENT_INTELLIGENCE_PATH": "/opt/airflow/incident_intelligence/src",
                "PYTHONUNBUFFERED": "1",
            })

            code = r'''
import hashlib
import json
import re
import os
from pathlib import Path
from lineage.runtime import get_runtime_lineage
from incidents.service import ingest_run
from rca.service import analyze_and_persist_incident
from impact.analyzer import calculate_incident_impact
from impact.physical_verifier import verify_incident_physical_impact
from incidents.report import build_incident_report

run_id = os.environ["AIRFLOW_RUN_ID"]
etl = json.loads(os.environ["AIRFLOW_ETL_EVIDENCE"])
etl_execution_evidence = json.loads(os.environ["AIRFLOW_ETL_EXECUTION_EVIDENCE"])
report = json.loads(Path(etl["report_path"]).read_text(encoding="utf-8"))

lineage = get_runtime_lineage(run_id)
ingestion = ingest_run(run_id)
incident_results = []

for incident_id in ingestion.get("incident_ids") or []:
    iid = int(incident_id)
    incident_results.append({
        "incident_id": iid,
        "rca": analyze_and_persist_incident(iid, run_id),
        "impact": calculate_incident_impact(iid),
        "physical_verification": verify_incident_physical_impact(iid),
        "report": build_incident_report(iid),
    })

bundle = {
    "run_id": run_id,
    "database": etl["database"],
    "etl_execution_and_publish": etl,
    "etl_execution_evidence": etl_execution_evidence,
    "lineage_load": json.loads(os.environ["AIRFLOW_LINEAGE_LOAD_RESULT"]),
    "etl_publish_report": report,
    "data_quality_runtime_lineage": lineage,
    "incident_ingestion": ingestion,
    "incident_processing": incident_results,
    "notification_delivery_performed": False,
}

key = hashlib.sha256(run_id.encode()).hexdigest()[:12]
path = Path(os.environ["AIRFLOW_REPORT_DIR"]) / f"airflow_evidence_{key}.json"
path.write_text(
    json.dumps(bundle, ensure_ascii=False, indent=2, default=str),
    encoding="utf-8",
)

result = {
    "run_id": run_id,
    "etl_execution_evidence": etl_execution_evidence,
    "runtime_lineage_summary": lineage.get("summary", {}),
    "incidents_created": ingestion.get("incidents_created", 0),
    "existing_incidents_reused": ingestion.get("existing_incidents_reused", 0),
    "incident_ids": ingestion.get("incident_ids", []),
    "notifications_enqueued": ingestion.get("notifications_enqueued", 0),
    "incident_count_processed": len(incident_results),
    "evidence_bundle": str(path),
}
print("__DBB_RESULT__" + json.dumps(result, default=str))
'''
            result = run_child(
                code,
                Path("/opt/airflow/incident_intelligence/src"),
                env,
                config["password"],
            )
            logging.info("Incident Intelligence result: %s", result)
            logging.info(
                "Outbox records may be created; notification delivery was not run."
            )
            return result

        finally:
            client.close()

    @task
    def acceptance_gate(etl, dq, incidents):
        run_id = str(get_current_context()["run_id"])
        if any(x.get("run_id") != run_id for x in (etl, dq, incidents)):
            raise AirflowException("Final run ID consistency check failed.")

        if dq.get("errors", 0) or dq.get("skipped_required", 0):
            raise AirflowException(
                "Data Quality engine errors or skipped required checks detected."
            )

        execution_evidence = incidents.get("etl_execution_evidence", {})
        if (
            execution_evidence.get("run_id") != run_id
            or execution_evidence.get("published") is not True
            or execution_evidence.get("execution_status") != "succeeded"
            or execution_evidence.get("dataset_evidence_records") != 15
        ):
            raise AirflowException("ETL runtime evidence acceptance check failed.")

        result = {
            "run_id": run_id,
            "database": TARGET_DB,
            "etl_publish": "verified",
            "data_quality_status": dq["status"],
            "incident_processing": "completed",
            "incident_count": incidents["incident_count_processed"],
            "evidence_bundle": incidents["evidence_bundle"],
            "etl_execution_evidence": execution_evidence,
        }
        logging.info("DATA BLACK BOX PIPELINE RESULT: %s", result)
        return result

    etl_result = publish_etl()
    dq_result = run_data_quality(etl_result)
    migrations_result = apply_sara_migrations(dq_result)
    etl_execution_evidence = record_etl_execution_evidence(
        etl_result, migrations_result
    )
    lineage_result = load_lineage(migrations_result)
    incident_result = process_incidents(
        etl_result, dq_result, etl_execution_evidence, lineage_result
    )
    acceptance_gate(etl_result, dq_result, incident_result)


data_black_box_pipeline()



