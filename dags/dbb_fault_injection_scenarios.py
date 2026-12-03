import os
import subprocess
from datetime import datetime
from pathlib import Path

from airflow.sdk import dag, task
from airflow.exceptions import AirflowException


TARGET_DB = "bronze_db_incident_it_20261201"
INJECTOR_DIR = "/opt/airflow/fault_injector"
INJECTOR_SCRIPT = "/opt/airflow/fault_injector/inject.py"
EVIDENCE_DIR = "/opt/airflow/logs/fault_injector_evidence"


def check_test_database():
    db_name = os.environ.get("DB_NAME", "")
    allowed = os.environ.get("FAULT_INJECTOR_ALLOWED_DBS", "")
    allowed_dbs = {
        item.strip()
        for item in allowed.replace(";", ",").split(",")
        if item.strip()
    }

    if db_name != TARGET_DB:
        raise AirflowException(
            f"Safety stop: DB_NAME must be {TARGET_DB}; got {db_name!r}"
        )

    if TARGET_DB not in allowed_dbs:
        raise AirflowException(
            "Safety stop: test database is not in FAULT_INJECTOR_ALLOWED_DBS"
        )


def run_injector(arguments):
    check_test_database()
    Path(EVIDENCE_DIR).mkdir(parents=True, exist_ok=True)

    command = [
        "python",
        INJECTOR_SCRIPT,
        *arguments,
    ]

    subprocess.run(
        command,
        cwd=INJECTOR_DIR,
        env=os.environ.copy(),
        check=True,
    )


@dag(
    dag_id="dbb_fault_injection_drill",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["data-black-box", "fault-injection", "manual"],
)
def fault_injection_drill():

    @task
    def safety_check():
        check_test_database()

    @task
    def run_sensor_nulls():
        run_injector([
            "run-scenario",
            "sensor_nulls",
            "--evidence-dir",
            EVIDENCE_DIR,
        ])

    safety_check() >> run_sensor_nulls()


@dag(
    dag_id="dbb_fault_reset_all",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["data-black-box", "fault-injection", "recovery", "manual"],
)
def fault_reset_all():

    @task
    def safety_check():
        check_test_database()

    @task
    def reset_faults():
        run_injector(["reset", "--all"])

    safety_check() >> reset_faults()


dbb_fault_injection_drill = fault_injection_drill()
dbb_fault_reset_all = fault_reset_all()
