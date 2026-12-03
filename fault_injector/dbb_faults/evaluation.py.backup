"""Compare what the Data Black Box *detected* with what the fault *should* cause.

A scenario declares expected signals such as::

    - {dataset: bronze.plant1_generation, check: schema, severity: critical}
    - {dataset: bronze.plant1_generation, check: null_rate, column: DC_POWER}

Matching is on the keys that are given (dataset / check / column / severity).
The verdict:

* ``DETECTED``  - every expected signal was found;
* ``PARTIAL``   - some expected signals were found;
* ``MISSED``    - none of them were found.

Anomalies outside the fault's blast radius (the target dataset and everything
downstream of it in ``obs.lineage_edges``) are reported as ``outside_blast_radius``;
a healthy system should keep that list empty.
"""

from __future__ import annotations

from typing import Any, Iterable

from psycopg2.extras import RealDictCursor

MATCH_KEYS = ("dataset", "check", "column", "severity")


def signal_matches(expected: dict, anomaly: dict) -> bool:
    for key in MATCH_KEYS:
        want = expected.get(key)
        if want is None:
            continue
        got = anomaly.get(key)
        if key == "column":
            if (got or "").lower() != str(want).lower():
                return False
        elif str(got).lower() != str(want).lower():
            return False
    return True


def evaluate_signals(expected: Iterable[dict], anomalies: list[dict],
                     blast_radius: set[str] | None = None) -> dict:
    expected = list(expected or [])
    found, missing = [], []
    used: set[int] = set()
    for exp in expected:
        hit = next((i for i, a in enumerate(anomalies) if signal_matches(exp, a)), None)
        if hit is None:
            missing.append(exp)
        else:
            used.add(hit)
            found.append({"expected": exp, "anomaly": anomalies[hit]})

    unexpected = [a for i, a in enumerate(anomalies)
                  if i not in used and not any(signal_matches(e, a) for e in expected)]
    outside = []
    if blast_radius is not None:
        outside = [a for a in anomalies if a.get("dataset") not in blast_radius]

    if not expected:
        verdict = "NO_EXPECTATION"
    elif not missing:
        verdict = "DETECTED"
    elif found:
        verdict = "PARTIAL"
    else:
        verdict = "MISSED"

    return {
        "verdict": verdict,
        "expected_count": len(expected),
        "found_count": len(found),
        "recall": round(len(found) / len(expected), 3) if expected else None,
        "found": found,
        "missing": missing,
        "additional_anomalies": unexpected,
        "outside_blast_radius": outside,
        "anomaly_total": len(anomalies),
    }


def fetch_run_anomalies(conn, run_id: str) -> list[dict]:
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            """
            SELECT d.name AS dataset, a.check_type AS check, a.column_name AS column,
                   a.severity, a.expected, a.actual, a.message, a.anomaly_id
            FROM obs.anomalies a
            JOIN obs.datasets d ON d.dataset_id = a.dataset_id
            WHERE a.run_id = %s
            ORDER BY a.anomaly_id
            """,
            (run_id,),
        )
        rows = [dict(r) for r in cur.fetchall()]
    conn.commit()
    return rows


def blast_radius(conn, dataset_name: str) -> set[str]:
    """The dataset itself plus everything downstream through obs.lineage_edges.

    Falls back to the dataset alone if Sara's lineage table is not deployed.
    """
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('obs.lineage_edges') IS NOT NULL")
        if not cur.fetchone()[0]:
            conn.commit()
            return {dataset_name}
        cur.execute(
            """
            WITH RECURSIVE down AS (
                SELECT d.dataset_id, d.name FROM obs.datasets d WHERE d.name = %s
                UNION
                SELECT t.dataset_id, t.name
                FROM down
                JOIN obs.lineage_edges e ON e.source_dataset_id = down.dataset_id
                JOIN obs.datasets t ON t.dataset_id = e.target_dataset_id
            )
            SELECT name FROM down
            """,
            (dataset_name,),
        )
        names = {r[0] for r in cur.fetchall()}
    conn.commit()
    return names or {dataset_name}


def record_evaluation(conn, fault_key: str, evaluation: dict[str, Any]) -> None:
    from psycopg2.extras import Json

    with conn.cursor() as cur:
        cur.execute(
            "UPDATE obs.fault_injections SET evaluation = %s WHERE fault_key = %s",
            (Json(evaluation), fault_key),
        )
    conn.commit()
