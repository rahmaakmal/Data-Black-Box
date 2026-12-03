"""Validated PostgreSQL configuration for the Bronze consumer."""

import os
from collections.abc import Mapping


def _required_env(environ: Mapping[str, str], name: str) -> str:
    value = environ.get(name)
    if value is None or not value.strip():
        raise RuntimeError(f"{name} environment variable is required.")
    return value.strip()


def build_db_config(environ: Mapping[str, str] | None = None) -> dict:
    """Build connection settings without implicit database or credential fallbacks."""
    source = os.environ if environ is None else environ

    try:
        port = int(source.get("DB_PORT", "5433"))
    except (TypeError, ValueError) as exc:
        raise RuntimeError("DB_PORT must be an integer.") from exc

    if not 1 <= port <= 65535:
        raise RuntimeError("DB_PORT must be between 1 and 65535.")

    return {
        "host": _required_env(source, "DB_HOST"),
        "port": port,
        "dbname": _required_env(source, "DB_NAME"),
        "user": _required_env(source, "DB_USER"),
        "password": _required_env(source, "DB_PASSWORD"),
        "connect_timeout": 10,
        "application_name": "data_black_box_bronze_consumer",
    }
