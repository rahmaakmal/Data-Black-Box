from psycopg2.extras import execute_values

NUM_RE = r"^-?[0-9]+(\.[0-9]+)?([eE][-+]?[0-9]+)?$"


def col_expr(ds, name):
    """Bronze values live in JSONB; Silver/Gold values are physical columns."""
    if ds["layer"] == "bronze":
        return f"NULLIF(record_data->>'{name}', '')"
    return f'"{name}"'


def num_expr(ds, name):
    """Cast numeric-looking values safely; invalid text becomes NULL, not an SQL error."""
    c = col_expr(ds, name)
    return f"(CASE WHEN ({c})::text ~ '{NUM_RE}' THEN ({c})::text::double precision END)"


def from_where(ds):
    conds, args = [], []
    if ds.get("topic_filter"):
        conds.append("topic = %s")
        args.append(ds["topic_filter"])
    if ds.get("where"):
        conds.append(f"({ds['where']})")
    where = " AND ".join(conds) if conds else "TRUE"
    return f"{ds['source_table']} WHERE {where}", args


def table_exists(cur, table):
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (table,))
    return cur.fetchone()[0]


def column_type(cur, table, column):
    schema, name = table.split(".", 1)
    cur.execute("""
        SELECT data_type, udt_name
        FROM information_schema.columns
        WHERE table_schema=%s AND table_name=%s AND column_name=%s
    """, (schema, name, column))
    return cur.fetchone()


def _f(v):
    return float(v) if v is not None else None


def collect(cur, ds, dataset_id, run_id):
    src, args = from_where(ds)
    m = {}

    cur.execute(f"SELECT count(*) FROM {src}", args)
    total = cur.fetchone()[0]
    m[("row_count", None)] = float(total)

    for c in ds.get("columns", []):
        e = col_expr(ds, c)
        cur.execute(f"SELECT count(*) FROM {src} AND {e} IS NULL", args)
        nulls = cur.fetchone()[0]
        m[("null_count", c)] = float(nulls)
        m[("null_rate", c)] = nulls / total if total else 0.0

    for c in ds.get("numeric_columns", []):
        if ds["layer"] == "bronze":
            raw = col_expr(ds, c)
            cur.execute(f"SELECT count(*) FROM {src} AND {raw} IS NOT NULL "
                        f"AND NOT (({raw})::text ~ '{NUM_RE}')", args)
            bad = cur.fetchone()[0]
            m[("non_numeric_count", c)] = float(bad)
            m[("non_numeric_rate", c)] = bad / total if total else 0.0
        e = num_expr(ds, c)
        cur.execute(f"SELECT min({e}), max({e}), avg({e}), stddev({e}) FROM {src}", args)
        mn, mx, av, sd = cur.fetchone()
        for name, v in (("min", mn), ("max", mx), ("avg", av), ("stddev", sd)):
            m[(name, c)] = _f(v)

    keys = ds.get("key_columns") or []
    if keys:
        # GROUP BY compares each key column as a native value. PostgreSQL groups NULLs
        # together, avoiding delimiter collisions and preserving composite-key semantics.
        key_sql = ", ".join(col_expr(ds, k) for k in keys)
        cur.execute(f"""
            SELECT COALESCE(SUM(duplicate_rows), 0)
            FROM (
                SELECT count(*) - 1 AS duplicate_rows
                FROM {src}
                GROUP BY {key_sql}
                HAVING count(*) > 1
            ) duplicate_groups
        """, args)
        m[("duplicate_count", None)] = float(cur.fetchone()[0])

    fc = ds.get("freshness_col")
    if fc and total:
        cur.execute(f"SELECT EXTRACT(EPOCH FROM now() - max({fc}))/3600 FROM {src}", args)
        m[("age_hours", None)] = _f(cur.fetchone()[0])

    rows = [(dataset_id, run_id, name, col, val) for (name, col), val in m.items()]
    if rows:
        execute_values(cur, """INSERT INTO obs.dataset_metrics
            (dataset_id, run_id, metric_name, column_name, metric_value) VALUES %s""", rows)
    return m
