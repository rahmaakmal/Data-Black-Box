"""Apply and reset controlled faults on ``bronze.bronze_records``.

Guarantees
----------
* Atomic: the Bronze change and its ledger/backup rows commit in ONE transaction.
* Exactly reversible: every touched row is backed up in ``obs.fault_injection_rows``.
* Guarded reset: a row is restored only if it still holds the injected value, so
  reset never overwrites data that somebody else changed afterwards.
* Never overlaps: rows that belong to another active fault are not selected.
* Serialised: inject and reset take the same PostgreSQL advisory lock.
"""

from __future__ import annotations

import json
import os
import uuid
from typing import Any, Callable

from psycopg2.extras import Json, RealDictCursor

from .config import BRONZE_TABLE, INJECTOR_LOCK_KEY
from .faults import FaultSpec, mutate_record, selection_filter, target_row_count


class InjectionError(RuntimeError):
    """Raised when a fault cannot be applied safely."""


def new_fault_key(fault_type: str) -> str:
    # Starts with 'fault-' so Hana's baselines ignore the run (baseline.py).
    return f"fault-{fault_type.replace('_', '-')}-{uuid.uuid4().hex[:10]}"


def _row_snapshot(row: dict) -> dict:
    return {
        "id": row["id"],
        "topic": row["topic"],
        "record_data": row["record_data"],
        "ingested_at": row["ingested_at"].isoformat() if row["ingested_at"] else None,
        "kafka_partition": row["kafka_partition"],
        "kafka_offset": row["kafka_offset"],
    }


def select_rows(cur, spec: FaultSpec, lock: bool = True) -> tuple[int, list[dict]]:
    """Deterministically pick the rows to corrupt (same seed -> same rows)."""
    extra_sql, extra_args = selection_filter(spec)
    base = f"""
        FROM {BRONZE_TABLE} AS b
        WHERE b.topic = %s
          AND {extra_sql}
          AND NOT EXISTS (
              SELECT 1 FROM obs.fault_injection_rows AS r
              WHERE r.bronze_id = b.id AND r.restored = FALSE)
    """
    args = [spec.topic, *extra_args]

    # Percentages are relative to the whole logical dataset (topic [+ inverter]),
    # not only to eligible rows, so "10%" means 10% of what DQ measures.
    if spec.source_key:
        cur.execute(f"SELECT count(*) FROM {BRONZE_TABLE} WHERE topic = %s "
                    "AND record_data->>'SOURCE_KEY' = %s", (spec.topic, spec.source_key))
    else:
        cur.execute(f"SELECT count(*) FROM {BRONZE_TABLE} WHERE topic = %s", (spec.topic,))
    dataset_total = cur.fetchone()["count"]
    n = target_row_count(dataset_total, spec)
    if n == 0:
        return dataset_total, []

    cur.execute(
        f"""
        SELECT b.id, b.topic, b.record_data, b.ingested_at,
               b.kafka_partition, b.kafka_offset
        {base}
        ORDER BY md5(b.id::text || %s), b.id
        LIMIT %s
        {"FOR UPDATE OF b" if lock else ""}
        """,
        (*args, spec.seed, n),
    )
    return dataset_total, list(cur.fetchall())


def _insert_ledger(cur, fault_key, spec, scenario, expected, actor, notes) -> int:
    cur.execute(
        """
        INSERT INTO obs.fault_injections
            (fault_key, scenario, fault_type, dataset_name, topic, mode,
             params, expected_signals, injected_by, notes)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        RETURNING fault_id
        """,
        (fault_key, scenario, spec.fault_type, spec.dataset, spec.topic, spec.mode,
         Json(spec.to_params()), Json(expected or []), actor, notes),
    )
    return cur.fetchone()["fault_id"]


def inject(conn, spec: FaultSpec, *, actor: str, scenario: str | None = None,
           expected_signals: list | None = None, dry_run: bool = False,
           notes: str | None = None, fault_key: str | None = None,
           kafka_sender: Callable[[str, dict], tuple[int, int]] | None = None) -> dict:
    """Apply one fault. Returns a JSON-serialisable summary.

    ``kafka_sender(topic, record) -> (partition, offset)`` is required in kafka mode.
    """
    fault_key = fault_key or new_fault_key(spec.fault_type)
    ft = spec.definition
    summary: dict[str, Any] = {
        "fault_key": fault_key, "fault_type": spec.fault_type, "dataset": spec.dataset,
        "topic": spec.topic, "mode": spec.mode, "params": spec.to_params(),
        "scenario": scenario, "dry_run": dry_run,
    }
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (INJECTOR_LOCK_KEY,))
            dataset_total, rows = select_rows(cur, spec, lock=not dry_run)
            summary["dataset_rows"] = dataset_total
            summary["selected_rows"] = len(rows)
            if not rows:
                raise InjectionError(
                    f"No eligible rows in {spec.dataset} for {spec.fault_type} "
                    "(empty dataset, filter too narrow, or rows already under another fault).")

            mutated = [] if ft.action == "deleted" else [mutate_record(r["record_data"], spec)
                                                          for r in rows]
            summary["sample"] = [
                {"bronze_id": r["id"], "before": r["record_data"],
                 "after": (mutated[i] if mutated else None)}
                for i, r in enumerate(rows[:3])
            ]
            if dry_run:
                conn.rollback()
                summary["status"] = "dry_run"
                return summary

            fault_id = _insert_ledger(cur, fault_key, spec, scenario,
                                      expected_signals, actor, notes)
            summary["fault_id"] = fault_id

            if spec.mode == "kafka":
                if kafka_sender is None:
                    raise InjectionError("kafka mode requires a Kafka sender.")
                # Messages are sent before commit; if commit fails we still know the
                # coordinates from the exception context, so record them first.
                for record in mutated:
                    partition, offset = kafka_sender(spec.topic, record)
                    cur.execute(
                        """
                        INSERT INTO obs.fault_injection_rows
                            (fault_id, action, kafka_topic, kafka_partition, kafka_offset,
                             injected_record)
                        VALUES (%s, 'inserted', %s, %s, %s, %s)
                        """,
                        (fault_id, spec.topic, partition, offset, Json(record)),
                    )
            elif ft.action == "updated":
                for row, record in zip(rows, mutated):
                    cur.execute(
                        f"UPDATE {BRONZE_TABLE} SET record_data = %s WHERE id = %s",
                        (Json(record), row["id"]),
                    )
                    if cur.rowcount != 1:
                        raise InjectionError(f"Bronze row {row['id']} disappeared during injection.")
                    cur.execute(
                        """
                        INSERT INTO obs.fault_injection_rows
                            (fault_id, action, bronze_id, original_row, injected_record)
                        VALUES (%s, 'updated', %s, %s, %s)
                        """,
                        (fault_id, row["id"], Json(_row_snapshot(row)), Json(record)),
                    )
            elif ft.action == "inserted":
                for row, record in zip(rows, mutated):
                    # No Kafka coordinates: the replay bypasses the unique
                    # (topic, partition, offset) index exactly like a re-sent message
                    # with a new offset would land as a new row.
                    cur.execute(
                        f"""
                        INSERT INTO {BRONZE_TABLE} (topic, record_data)
                        VALUES (%s, %s) RETURNING id
                        """,
                        (row["topic"], Json(record)),
                    )
                    new_id = cur.fetchone()["id"]
                    cur.execute(
                        """
                        INSERT INTO obs.fault_injection_rows
                            (fault_id, action, bronze_id, original_row, injected_record, restore_note)
                        VALUES (%s, 'inserted', %s, NULL, %s, %s)
                        """,
                        (fault_id, new_id, Json(record), f"copy of bronze id {row['id']}"),
                    )
            elif ft.action == "deleted":
                for row in rows:
                    cur.execute(
                        """
                        INSERT INTO obs.fault_injection_rows
                            (fault_id, action, bronze_id, original_row)
                        VALUES (%s, 'deleted', %s, %s)
                        """,
                        (fault_id, row["id"], Json(_row_snapshot(row))),
                    )
                    cur.execute(f"DELETE FROM {BRONZE_TABLE} WHERE id = %s", (row["id"],))
                    if cur.rowcount != 1:
                        raise InjectionError(f"Bronze row {row['id']} disappeared during injection.")

            cur.execute(
                "UPDATE obs.fault_injections SET affected_rows = %s WHERE fault_id = %s",
                (len(rows), fault_id),
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    summary["affected_rows"] = len(rows)
    summary["status"] = "active"
    return summary


# --------------------------------------------------------------------------
# Reset
# --------------------------------------------------------------------------

def _restore_row(cur, row: dict, force: bool) -> tuple[bool, str]:
    action = row["action"]
    original = row["original_row"]
    injected = row["injected_record"]

    if action == "updated":
        cur.execute(f"SELECT record_data FROM {BRONZE_TABLE} WHERE id = %s FOR UPDATE",
                    (row["bronze_id"],))
        current = cur.fetchone()
        if current is None:
            if not force:
                return False, "row missing; not recreated (use --force to re-insert)"
            _reinsert(cur, original)
            return True, "row was missing; re-inserted from backup (forced)"
        if current["record_data"] == original["record_data"]:
            return True, "already original"
        if current["record_data"] != injected and not force:
            return False, "row changed after injection; left untouched (use --force)"
        cur.execute(f"UPDATE {BRONZE_TABLE} SET record_data = %s WHERE id = %s",
                    (Json(original["record_data"]), row["bronze_id"]))
        return True, "restored" if current["record_data"] == injected else "restored (forced)"

    if action == "deleted":
        cur.execute(f"SELECT record_data FROM {BRONZE_TABLE} WHERE id = %s",
                    (row["bronze_id"],))
        current = cur.fetchone()
        if current is not None:
            if current["record_data"] == original["record_data"]:
                return True, "already present"
            return False, "a different row now uses this id; left untouched"
        _reinsert(cur, original)
        return True, "re-inserted with original id"

    if action == "inserted":
        if row["bronze_id"] is not None:
            cur.execute(f"SELECT record_data FROM {BRONZE_TABLE} WHERE id = %s FOR UPDATE",
                        (row["bronze_id"],))
            current = cur.fetchone()
            if current is None:
                return True, "already removed"
            if current["record_data"] != injected and not force:
                return False, "inserted row changed after injection; left untouched"
            cur.execute(f"DELETE FROM {BRONZE_TABLE} WHERE id = %s", (row["bronze_id"],))
            return True, "removed injected row"
        # kafka mode: locate the row the consumer wrote for that message
        cur.execute(
            f"""
            SELECT id, record_data FROM {BRONZE_TABLE}
            WHERE topic = %s AND kafka_partition = %s AND kafka_offset = %s
            FOR UPDATE
            """,
            (row["kafka_topic"], row["kafka_partition"], row["kafka_offset"]),
        )
        current = cur.fetchone()
        if current is None:
            if force:
                return True, "message never reached Bronze; marked restored (forced)"
            return False, "message not consumed into Bronze yet; retry reset later"
        if current["record_data"] != injected and not force:
            return False, "consumed row differs from the injected message; left untouched"
        cur.execute(f"DELETE FROM {BRONZE_TABLE} WHERE id = %s", (current["id"],))
        return True, f"removed consumed Kafka message (bronze id {current['id']})"

    return False, f"unknown action {action}"


def _reinsert(cur, original: dict) -> None:
    cur.execute(
        f"""
        INSERT INTO {BRONZE_TABLE}
            (id, topic, record_data, ingested_at, kafka_partition, kafka_offset)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (original["id"], original["topic"], Json(original["record_data"]),
         original["ingested_at"], original["kafka_partition"], original["kafka_offset"]),
    )


def reset(conn, fault_key: str, *, actor: str, force: bool = False) -> dict:
    """Undo one fault. Idempotent: resetting an already reset fault is a no-op."""
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (INJECTOR_LOCK_KEY,))
            cur.execute("SELECT * FROM obs.fault_injections WHERE fault_key = %s FOR UPDATE",
                        (fault_key,))
            fault = cur.fetchone()
            if fault is None:
                raise InjectionError(f"Unknown fault: {fault_key}")

            cur.execute(
                """
                SELECT * FROM obs.fault_injection_rows
                WHERE fault_id = %s AND restored = FALSE
                ORDER BY row_id
                """,
                (fault["fault_id"],),
            )
            rows = cur.fetchall()
            restored, pending, notes = 0, 0, {}
            for row in rows:
                ok, note = _restore_row(cur, row, force)
                notes[note] = notes.get(note, 0) + 1
                if ok:
                    restored += 1
                    cur.execute(
                        """
                        UPDATE obs.fault_injection_rows
                        SET restored = TRUE, restore_note = %s
                        WHERE row_id = %s
                        """,
                        (note, row["row_id"]),
                    )
                else:
                    pending += 1
                    cur.execute("UPDATE obs.fault_injection_rows SET restore_note = %s "
                                "WHERE row_id = %s", (note, row["row_id"]))

            status = "reset" if pending == 0 else "reset_partial"
            summary = {
                "fault_key": fault_key, "previous_status": fault["status"],
                "status": status, "rows_restored_now": restored,
                "rows_still_pending": pending, "notes": notes,
            }
            cur.execute(
                """
                UPDATE obs.fault_injections
                SET status = %s,
                    reset_at = COALESCE(reset_at, now()),
                    reset_by = %s,
                    reset_summary = %s
                WHERE fault_id = %s
                """,
                (status, actor, Json(summary), fault["fault_id"]),
            )
            # Keep reset_at consistent with the CHECK when a partial reset is retried.
            if status == "reset" and fault["status"] == "reset_partial":
                cur.execute("UPDATE obs.fault_injections SET reset_at = now() WHERE fault_id = %s",
                            (fault["fault_id"],))
        conn.commit()
        return summary
    except Exception:
        conn.rollback()
        raise


def active_faults(conn) -> list[dict]:
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            """
            SELECT fault_key, scenario, fault_type, dataset_name, mode, status,
                   affected_rows, injected_by, injected_at
            FROM obs.fault_injections
            WHERE status IN ('active', 'reset_partial')
            ORDER BY injected_at
            """
        )
        rows = cur.fetchall()
    conn.commit()
    return [dict(r) for r in rows]


def reset_all(conn, *, actor: str, force: bool = False) -> list[dict]:
    return [reset(conn, f["fault_key"], actor=actor, force=force)
            for f in active_faults(conn)]


def fault_status(conn, limit: int = 20) -> list[dict]:
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            """
            SELECT fault_key, scenario, fault_type, dataset_name, mode, status,
                   affected_rows, injected_by, injected_at, reset_at,
                   evaluation->>'verdict' AS verdict
            FROM obs.fault_injections
            ORDER BY injected_at DESC
            LIMIT %s
            """,
            (limit,),
        )
        rows = cur.fetchall()
    conn.commit()
    return [dict(r) for r in rows]


def make_kafka_sender(bootstrap: str | None = None):
    """Build a sender that returns the (partition, offset) Kafka assigned.

    Uses the same producer settings as Shahd's data_generator.py.
    """
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=[bootstrap or os.getenv("KAFKA_SERVER", "localhost:29092")],
        value_serializer=lambda data: json.dumps(data, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=5,
    )

    def send(topic: str, record: dict) -> tuple[int, int]:
        meta = producer.send(topic, value=record).get(timeout=30)
        return meta.partition, meta.offset

    send.close = producer.close  # type: ignore[attr-defined]
    return send
