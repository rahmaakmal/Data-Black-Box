"""Connection settings and safety guards for the Fault Injector.

Fail-closed, like the Data Quality and Bronze packages: no default password
and no default database. The injector also refuses to touch any database
that is not on an explicit allow-list, because it deliberately corrupts data.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path

PACKAGE_DIR = Path(__file__).resolve().parent
PROJECT_DIR = PACKAGE_DIR.parent                      # .../fault_injector
DOCUMENTS_DIR = PROJECT_DIR.parent                    # .../Documents
LEDGER_SQL = PROJECT_DIR / "sql" / "001_fault_injection_ledger.sql"
DEFAULT_SCENARIOS = PROJECT_DIR / "config" / "scenarios.yaml"
DEFAULT_EVIDENCE_DIR = PROJECT_DIR / "evidence"

# Databases the team uses for integration and testing. Production-like
# targets must be added explicitly through FAULT_INJECTOR_ALLOWED_DBS.
DEFAULT_ALLOWED_DBS = ("bronze_db_incident_it_20261201", "bronze_db")

# Never corrupt more than this share of a dataset unless --force is given.
MAX_PCT_WITHOUT_FORCE = 50.0

# Advisory-lock key shared by inject and reset (different from Hana's 727_001).
INJECTOR_LOCK_KEY = 727_501

BRONZE_TABLE = "bronze.bronze_records"


class ConfigError(RuntimeError):
    """Raised for missing or unsafe configuration."""


def _required(environ: Mapping[str, str], name: str) -> str:
    value = environ.get(name)
    if value is None or not value.strip():
        raise ConfigError(f"{name} environment variable is required.")
    return value.strip()


def build_db_config(environ: Mapping[str, str] | None = None) -> dict:
    """Same variable names as Hana's and Sara's modules (DB_HOST, DB_PORT, ...)."""
    source = os.environ if environ is None else environ
    try:
        port = int(source.get("DB_PORT", "5432"))
    except (TypeError, ValueError) as exc:
        raise ConfigError("DB_PORT must be an integer.") from exc
    if not 1 <= port <= 65535:
        raise ConfigError("DB_PORT must be between 1 and 65535.")

    return {
        "host": _required(source, "DB_HOST"),
        "port": port,
        "dbname": _required(source, "DB_NAME"),
        "user": _required(source, "DB_USER"),
        "password": _required(source, "DB_PASSWORD"),
        "connect_timeout": 10,
        "application_name": "data_black_box_fault_injector",
    }


def allowed_databases(environ: Mapping[str, str] | None = None) -> tuple[str, ...]:
    source = os.environ if environ is None else environ
    raw = source.get("FAULT_INJECTOR_ALLOWED_DBS")
    if raw is None or not raw.strip():
        return DEFAULT_ALLOWED_DBS
    values = tuple(v.strip() for v in raw.split(",") if v.strip())
    if not values:
        raise ConfigError("FAULT_INJECTOR_ALLOWED_DBS is set but empty.")
    return values


def assert_database_allowed(current_db: str, environ: Mapping[str, str] | None = None) -> None:
    allowed = allowed_databases(environ)
    if current_db not in allowed:
        raise ConfigError(
            f"Safety guard: database '{current_db}' is not in the fault-injection "
            f"allow-list {list(allowed)}. Set FAULT_INJECTOR_ALLOWED_DBS to opt in."
        )


def connect(environ: Mapping[str, str] | None = None):
    """Open a connection and verify the target database is allowed."""
    import psycopg2

    conn = psycopg2.connect(**build_db_config(environ))
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT current_database()")
            assert_database_allowed(cur.fetchone()[0], environ)
        conn.commit()
    except Exception:
        conn.close()
        raise
    return conn


def ensure_ledger(conn) -> None:
    """Create the ledger tables (idempotent) under the injector advisory lock."""
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (INJECTOR_LOCK_KEY,))
        cur.execute(LEDGER_SQL.read_text(encoding="utf-8"))
    conn.commit()


def actor_name(environ: Mapping[str, str] | None = None) -> str:
    source = os.environ if environ is None else environ
    return (
        source.get("FAULT_INJECTOR_ACTOR")
        or source.get("AIRFLOW_CTX_DAG_ID")
        or source.get("USER")
        or "fault_injector"
    )
