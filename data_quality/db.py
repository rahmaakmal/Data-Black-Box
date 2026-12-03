"""Fail-closed PostgreSQL connection factory for Data Quality."""

import os

import psycopg2


def _required_env(name: str) -> str:
    value = os.getenv(name)
    if value is None or not value.strip():
        raise RuntimeError(f"{name} environment variable is required.")
    return value.strip()


def get_conn():
    """Connect only to an explicitly configured PostgreSQL target."""
    try:
        port = int(os.getenv("DB_PORT", "5434"))
    except ValueError as exc:
        raise RuntimeError("DB_PORT must be an integer.") from exc

    if not 1 <= port <= 65535:
        raise RuntimeError("DB_PORT must be between 1 and 65535.")

    return psycopg2.connect(
        host=_required_env("DB_HOST"),
        port=port,
        dbname=_required_env("DB_NAME"),
        user=_required_env("DB_USER"),
        password=_required_env("DB_PASSWORD"),
        connect_timeout=10,
        application_name="data_black_box_data_quality",
    )
