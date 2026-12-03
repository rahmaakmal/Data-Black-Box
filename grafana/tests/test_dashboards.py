"""Tests for the Grafana dashboards (owner: Menna).

Static tests always run: valid JSON, unique ids, grid layout, datasource uid,
generator and committed JSON in sync, Node Graph frame contract.

Live SQL tests run when DB_HOST/DB_NAME/DB_USER/DB_PASSWORD are set: every
panel, variable and annotation query is executed against PostgreSQL after
Grafana-style macro/variable substitution. Use the grafana_reader role to
prove the read-only grants are sufficient:

    DB_USER=grafana_reader DB_PASSWORD=... python -m pytest grafana/tests -q
"""

from __future__ import annotations

import json
import os
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import build_dashboards  # noqa: E402

DASH_DIR = ROOT / "dashboards"
FILES = sorted(DASH_DIR.glob("*.json"))


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def all_panels(dash):
    for p in dash["panels"]:
        yield p
        for child in p.get("panels", []):
            yield child


def test_four_dashboards_exist():
    names = {f.name for f in FILES}
    assert names == set(build_dashboards.BUILDERS), names


def test_committed_json_matches_generator():
    built = build_dashboards.build_all()
    for name, dash in built.items():
        assert load(DASH_DIR / name) == json.loads(json.dumps(dash)), \
            f"{name} is stale: run python grafana/build_dashboards.py"


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_structure(path):
    dash = load(path)
    assert dash["uid"].startswith("dbb-")
    assert dash["schemaVersion"] >= 36
    ids = [p["id"] for p in all_panels(dash)]
    assert len(ids) == len(set(ids)), "duplicate panel ids"
    for p in all_panels(dash):
        g = p["gridPos"]
        assert 0 <= g["x"] and g["x"] + g["w"] <= 24, (p["title"], g)
        if p["type"] == "row":
            continue
        assert p["datasource"]["uid"] == "dbb-postgres"
        assert p["targets"], p["title"]
        for t in p["targets"]:
            assert t["rawSql"].strip(), p["title"]
            assert t["datasource"]["uid"] == "dbb-postgres"


def test_node_graph_contract():
    dash = load(DASH_DIR / "03_lineage.json")
    graphs = [p for p in dash["panels"] if p["type"] == "nodeGraph"]
    assert len(graphs) == 2
    for g in graphs:
        refs = {t["refId"] for t in g["targets"]}
        assert refs == {"nodes", "edges"}


def test_titles_unique_per_dashboard():
    for f in FILES:
        titles = [p["title"] for p in load(f)["panels"] if p["type"] != "row"]
        assert len(titles) == len(set(titles)), f.name


# ---------------------------------------------------------------- live SQL

LIVE = all(os.getenv(v) for v in ("DB_HOST", "DB_NAME", "DB_USER", "DB_PASSWORD"))
TIME_RANGES = {
    "dbb-solar-production": ("2020-05-14T00:00:00Z", "2020-06-19T00:00:00Z"),
}
DEFAULT_RANGE = ("2000-01-01T00:00:00Z", "2100-01-01T00:00:00Z")


def _conn():
    import psycopg2
    return psycopg2.connect(host=os.environ["DB_HOST"], port=int(os.getenv("DB_PORT", "5432")),
                            dbname=os.environ["DB_NAME"], user=os.environ["DB_USER"],
                            password=os.environ["DB_PASSWORD"])


def _quoted(values):
    return ",".join("'" + str(v).replace("'", "''") + "'" for v in values)


def variable_values(cur):
    cur.execute("SELECT DISTINCT layer FROM obs.datasets")
    layers = [r[0] for r in cur.fetchall()]
    cur.execute("SELECT name FROM obs.datasets")
    datasets = [r[0] for r in cur.fetchall()]
    cur.execute("SELECT max(incident_id) FROM obs.incidents")
    incident = cur.fetchone()[0]
    cur.execute("SELECT DISTINCT plant_id FROM gold.daily_generation")
    plants = [r[0] for r in cur.fetchall()]
    return {
        "layer": _quoted(layers), "dataset": _quoted(datasets), "plant": _quoted(plants),
        "status": _quoted(["open", "acknowledged", "investigating", "resolved", "suppressed"]),
        "origin": _quoted(["pipeline", "drill"]),
        "incident": "" if incident is None else str(incident),
        "run_scope": "all",
    }


def substitute(sql: str, values: dict, time_from: str, time_to: str) -> str:
    sql = re.sub(r"\$__timeFilter\(([^)]+)\)",
                 lambda m: f"{m.group(1)} BETWEEN '{time_from}' AND '{time_to}'", sql)
    sql = sql.replace("$__timeFrom()", f"'{time_from}'").replace("$__timeTo()", f"'{time_to}'")
    for name, val in values.items():
        sql = sql.replace(f"${{{name}:sqlstring}}", val if val else "''")
        sql = sql.replace(f"${{{name}:raw}}", val)
        sql = sql.replace(f"${{{name}}}", val.strip("'") if name == "run_scope" else val)
        sql = sql.replace(f"${name}", val)
    assert "$" not in sql.replace("$$", ""), f"unsubstituted macro in: {sql}"
    return sql


def live_queries():
    for f in FILES:
        dash = load(f)
        for p in all_panels(dash):
            for t in p.get("targets", []):
                yield f.name, dash["uid"], p["title"], t["refId"], t["rawSql"]
        for v in dash["templating"]["list"]:
            if v["type"] == "query":
                yield f.name, dash["uid"], f"variable {v['name']}", "var", v["query"]
        for a in dash["annotations"]["list"]:
            if "target" in a:
                yield f.name, dash["uid"], f"annotation {a['name']}", "ann", a["target"]["rawSql"]


@pytest.mark.skipif(not LIVE, reason="set DB_* to run panel SQL against PostgreSQL")
@pytest.mark.parametrize("item", list(live_queries()), ids=lambda i: f"{i[0]}::{i[2]}::{i[3]}")
def test_panel_sql_executes(item):
    fname, uid, title, ref, sql = item
    t_from, t_to = TIME_RANGES.get(uid, DEFAULT_RANGE)
    conn = _conn()
    try:
        conn.set_session(readonly=True)
        with conn.cursor() as cur:
            values = variable_values(cur)
            cur.execute(substitute(sql, values, t_from, t_to))
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description]
        if ref == "nodes":
            assert {"id", "title"} <= set(cols)
        if ref == "edges":
            assert {"id", "source", "target"} <= set(cols)
        if title.startswith("annotation"):
            assert {"time", "timeend", "text", "tags"} <= set(cols)
        print(f"{fname} | {title} | {ref}: {len(rows)} rows")
    finally:
        conn.close()
