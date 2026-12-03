"""Integration tests against a real, DISPOSABLE PostgreSQL database.

They create bronze.bronze_records (Shahd's DDL) with synthetic rows, so they must
never point at the team database. Opt in explicitly:

    createdb dbb_fault_injector_test
    FAULT_INJECTOR_TEST_DB=dbb_fault_injector_test DB_HOST=... DB_USER=... DB_PASSWORD=... \
        python -m pytest fault_injector/tests/integration -q

The core property checked for every fault type: inject changes Bronze, reset
restores a byte-identical table (same ids, payloads, timestamps, Kafka offsets).
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from dbb_faults import config, injector  # noqa: E402
from dbb_faults.faults import FaultSpec  # noqa: E402

TEST_DB = os.getenv("FAULT_INJECTOR_TEST_DB")
pytestmark = pytest.mark.skipif(
    not TEST_DB or not all(os.getenv(v) for v in ("DB_HOST", "DB_USER", "DB_PASSWORD")),
    reason="set FAULT_INJECTOR_TEST_DB and DB_HOST/DB_USER/DB_PASSWORD to run")

ROWS_PER_TOPIC = 200
BRONZE_DDL = """
CREATE SCHEMA IF NOT EXISTS bronze;
DROP TABLE IF EXISTS bronze.bronze_records;
CREATE TABLE bronze.bronze_records (
    id BIGSERIAL PRIMARY KEY,
    topic TEXT NOT NULL,
    record_data JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    kafka_partition INTEGER,
    kafka_offset BIGINT
);
CREATE UNIQUE INDEX bronze_records_kafka_message_unique
    ON bronze.bronze_records (topic, kafka_partition, kafka_offset)
    WHERE kafka_partition IS NOT NULL AND kafka_offset IS NOT NULL;
DROP TABLE IF EXISTS obs.fault_injection_rows;
DROP TABLE IF EXISTS obs.fault_injections;
"""

CHECKSUM_SQL = """
SELECT count(*), md5(string_agg(
    id || '|' || topic || '|' || record_data::text || '|' || ingested_at::text || '|'
    || COALESCE(kafka_partition::text, '-') || '|' || COALESCE(kafka_offset::text, '-'),
    E'\\n' ORDER BY id))
FROM bronze.bronze_records
"""


@pytest.fixture()
def env(monkeypatch):
    monkeypatch.setenv("DB_NAME", TEST_DB)
    monkeypatch.setenv("FAULT_INJECTOR_ALLOWED_DBS", TEST_DB)
    return os.environ


@pytest.fixture()
def conn(env):
    import psycopg2
    from psycopg2.extras import Json, execute_values

    c = config.connect()
    with c.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS obs")
        cur.execute(BRONZE_DDL)
        rows = []
        for t_i, topic in enumerate(("solar-plant-1-generation", "solar-plant-2-generation")):
            for i in range(ROWS_PER_TOPIC):
                rows.append((topic, Json({
                    "DATE_TIME": f"2020-05-{15 + i // 96:02d} {(i % 96) // 4:02d}:{(i % 4) * 15:02d}:00",
                    "PLANT_ID": f"413{5 + t_i}001", "SOURCE_KEY": f"INV{i % 4}",
                    "DC_POWER": str(0 if i % 3 == 0 else 100 + i), "AC_POWER": str(10 + i),
                    "DAILY_YIELD": str(i), "TOTAL_YIELD": str(1000000 + i)}), 0, i))
        for t_i, topic in enumerate(("solar-plant-1-weather", "solar-plant-2-weather")):
            for i in range(ROWS_PER_TOPIC):
                rows.append((topic, Json({
                    "DATE_TIME": f"2020-05-{15 + i // 96:02d} {(i % 96) // 4:02d}:{(i % 4) * 15:02d}:00",
                    "PLANT_ID": f"413{5 + t_i}001", "SOURCE_KEY": "WS1",
                    "AMBIENT_TEMPERATURE": str(25 + i / 100), "MODULE_TEMPERATURE": str(30 + i / 50),
                    "IRRADIATION": str(0 if i % 2 else round(0.1 + i / 400, 4))}), 0, i))
        execute_values(cur, "INSERT INTO bronze.bronze_records (topic, record_data, kafka_partition, "
                            "kafka_offset) VALUES %s", rows)
    c.commit()
    config.ensure_ledger(c)
    yield c
    c.close()


def checksum(conn):
    with conn.cursor() as cur:
        cur.execute(CHECKSUM_SQL)
        out = cur.fetchone()
    conn.commit()
    return out


def ledger(conn, key):
    with conn.cursor() as cur:
        cur.execute("SELECT status, affected_rows FROM obs.fault_injections WHERE fault_key=%s", (key,))
        out = cur.fetchone()
    conn.commit()
    return out


SCENARIOS = [
    ("schema_drift", "bronze.plant1_generation", {"new_field": "DC_POWER_KW"}),
    ("null_injection", "bronze.plant2_weather", {}),
    ("duplicate_records", "bronze.plant2_generation", {}),
    ("out_of_range", "bronze.plant1_weather", {}),
    ("out_of_range", "bronze.plant2_generation", {"value": -5}),
    ("type_corruption", "bronze.plant1_generation", {}),
    ("volume_drop", "bronze.plant1_weather", {}),
]


@pytest.mark.parametrize("ft, ds, extra", SCENARIOS, ids=[f"{s[0]}:{s[1]}" for s in SCENARIOS])
def test_inject_then_reset_restores_identical_bronze(conn, ft, ds, extra):
    before = checksum(conn)
    spec = FaultSpec(ft, ds, pct=10, **extra).resolved()
    res = injector.inject(conn, spec, actor="pytest")
    assert res["affected_rows"] == 20
    during = checksum(conn)
    assert during != before
    if ft == "duplicate_records":
        assert during[0] == before[0] + 20
    elif ft == "volume_drop":
        assert during[0] == before[0] - 20
    else:
        assert during[0] == before[0]
    assert ledger(conn, res["fault_key"]) == ("active", 20)

    rs = injector.reset(conn, res["fault_key"], actor="pytest")
    assert rs["status"] == "reset" and rs["rows_restored_now"] == 20
    assert checksum(conn) == before
    assert ledger(conn, res["fault_key"])[0] == "reset"
    # idempotent
    assert injector.reset(conn, res["fault_key"], actor="pytest")["rows_restored_now"] == 0


def test_dry_run_changes_nothing(conn):
    before = checksum(conn)
    res = injector.inject(conn, FaultSpec("volume_drop", "bronze.plant1_weather", pct=30).resolved(),
                          actor="pytest", dry_run=True)
    assert res["status"] == "dry_run" and res["selected_rows"] == 60
    assert checksum(conn) == before
    assert injector.fault_status(conn) == []


def test_same_seed_selects_same_rows(conn):
    spec = FaultSpec("null_injection", "bronze.plant1_generation", pct=10, seed="x").resolved()
    a = injector.inject(conn, spec, actor="pytest", dry_run=True)["sample"]
    b = injector.inject(conn, spec, actor="pytest", dry_run=True)["sample"]
    assert [s["bronze_id"] for s in a] == [s["bronze_id"] for s in b]


def test_two_active_faults_never_share_rows_and_both_reset(conn):
    before = checksum(conn)
    s1 = FaultSpec("null_injection", "bronze.plant1_generation", pct=40).resolved()
    s2 = FaultSpec("type_corruption", "bronze.plant1_generation", pct=40).resolved()
    k1 = injector.inject(conn, s1, actor="pytest")["fault_key"]
    k2 = injector.inject(conn, s2, actor="pytest")["fault_key"]
    with conn.cursor() as cur:
        cur.execute("SELECT count(*), count(DISTINCT bronze_id) FROM obs.fault_injection_rows "
                    "WHERE restored = FALSE")
        total, distinct = cur.fetchone()
    conn.commit()
    assert total == distinct == 160
    assert len(injector.active_faults(conn)) == 2
    injector.reset(conn, k1, actor="pytest")       # reset order does not matter
    injector.reset(conn, k2, actor="pytest")
    assert checksum(conn) == before
    assert injector.active_faults(conn) == []


def test_reset_does_not_overwrite_later_changes_unless_forced(conn):
    spec = FaultSpec("null_injection", "bronze.plant1_generation", count=5).resolved()
    key = injector.inject(conn, spec, actor="pytest")["fault_key"]
    with conn.cursor() as cur:
        cur.execute("SELECT bronze_id FROM obs.fault_injection_rows r JOIN obs.fault_injections f "
                    "USING (fault_id) WHERE f.fault_key=%s ORDER BY row_id LIMIT 1", (key,))
        victim = cur.fetchone()[0]
        cur.execute("UPDATE bronze.bronze_records SET record_data = record_data || "
                    "'{\"AC_POWER\": \"777\"}' WHERE id = %s", (victim,))
    conn.commit()
    rs = injector.reset(conn, key, actor="pytest")
    assert rs["status"] == "reset_partial" and rs["rows_still_pending"] == 1
    assert ledger(conn, key)[0] == "reset_partial"
    with conn.cursor() as cur:
        cur.execute("SELECT record_data->>'AC_POWER' FROM bronze.bronze_records WHERE id=%s", (victim,))
        assert cur.fetchone()[0] == "777"
    conn.commit()
    rs = injector.reset(conn, key, actor="pytest", force=True)
    assert rs["status"] == "reset" and rs["rows_restored_now"] == 1


def test_kafka_mode_reset_by_offsets(conn):
    """Simulate Kafka + Shahd's consumer: the injector only knows (topic, partition, offset)."""
    before = checksum(conn)
    sent = []

    def fake_sender(topic, record):
        sent.append((topic, record))
        return 0, 10_000 + len(sent)

    spec = FaultSpec("schema_drift", "bronze.plant2_generation", count=3, mode="kafka").resolved()
    key = injector.inject(conn, spec, actor="pytest", kafka_sender=fake_sender)["fault_key"]
    assert len(sent) == 3 and checksum(conn) == before      # nothing consumed yet

    rs = injector.reset(conn, key, actor="pytest")
    assert rs["status"] == "reset_partial" and rs["rows_still_pending"] == 3

    from psycopg2.extras import Json
    with conn.cursor() as cur:                            # the consumer catches up
        for i, (topic, rec) in enumerate(sent, 1):
            cur.execute("INSERT INTO bronze.bronze_records (topic, record_data, kafka_partition, "
                        "kafka_offset) VALUES (%s, %s, 0, %s)", (topic, Json(rec), 10_000 + i))
    conn.commit()
    assert checksum(conn)[0] == before[0] + 3
    rs = injector.reset(conn, key, actor="pytest")
    assert rs["status"] == "reset" and rs["rows_restored_now"] == 3
    assert checksum(conn)[0] == before[0]


def test_no_eligible_rows_commits_nothing(conn):
    spec = FaultSpec("volume_drop", "bronze.plant1_generation", pct=10, source_key="NOPE").resolved()
    with pytest.raises(injector.InjectionError):
        injector.inject(conn, spec, actor="pytest")
    assert injector.fault_status(conn) == []


def test_allow_list_blocks_other_databases(env, monkeypatch):
    monkeypatch.setenv("FAULT_INJECTOR_ALLOWED_DBS", "some_other_db")
    with pytest.raises(config.ConfigError, match="allow-list"):
        config.connect()
