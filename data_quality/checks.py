from baseline import is_deviation
from collector import from_where, col_expr


def check_row_count(ctx):
    v = ctx.metric("row_count")
    mn = ctx.params.get("min_rows")
    mx = ctx.params.get("max_rows")
    if mn is not None and v < mn:
        return [ctx.anomaly(f">= {mn}", str(int(v)),
                            f"Required dataset has too few rows ({int(v)} < {mn})")]
    if mx is not None and v > mx:
        return [ctx.anomaly(f"<= {mx}", str(int(v)), f"Row count {int(v)} exceeds {mx}")]
    pct = ctx.params.get("max_change_pct")
    if pct is not None:
        base = ctx.baseline("row_count", None)
        if base and base[0] > 0:
            ch = abs(v - base[0]) / base[0] * 100
            if ch > pct:
                return [ctx.anomaly(f"~{base[0]:.0f}", str(int(v)),
                                    f"Row count changed {ch:.1f}% vs baseline")]
    return []


def check_null_rate(ctx):
    v = ctx.metric("null_rate", ctx.column)
    if v is not None and v > ctx.params["max_null_rate"]:
        return [ctx.anomaly(f"<= {ctx.params['max_null_rate']}", f"{v:.3f}",
                            f"Null rate high in {ctx.column}")]
    return []


def check_conditional_null(ctx):
    """NULL is permitted only when the configured denominator condition holds."""
    src, args = ctx.from_where()
    value_col = col_expr(ctx.ds, ctx.column)
    allowed = ctx.params["allow_null_when"]
    ctx.cur.execute(f"SELECT count(*) FROM {src} AND {value_col} IS NULL AND NOT ({allowed})", args)
    invalid = ctx.cur.fetchone()[0]
    if invalid:
        return [ctx.anomaly("NULL only when denominator is NULL or zero",
                            f"{invalid} invalid NULL rows",
                            f"Unexpected NULL values in {ctx.column}",
                            {"allowed_null_condition": allowed})]
    return []


def check_freshness(ctx):
    age = ctx.metric("age_hours")
    if age is not None and age > ctx.params["max_age_hours"]:
        return [ctx.anomaly(f"<= {ctx.params['max_age_hours']}h", f"{age:.1f}h", "Data is stale")]
    return []


def check_schema(ctx):
    ds = ctx.ds
    src, args = ctx.from_where()
    if ds["layer"] == "bronze":
        ctx.cur.execute(f"SELECT DISTINCT jsonb_object_keys(record_data) FROM {src} AND jsonb_typeof(record_data)='object'", args)
        actual = {r[0] for r in ctx.cur.fetchall()}
    else:
        schema, table = ds["source_table"].split(".")
        ctx.cur.execute("SELECT column_name FROM information_schema.columns "
                        "WHERE table_schema=%s AND table_name=%s", (schema, table))
        actual = {r[0] for r in ctx.cur.fetchall()}

    expected = set(ctx.params["expected_columns"])
    missing, extra = expected - actual, actual - expected
    problems = []
    if missing or (extra and not ctx.params.get("allow_extra_columns", False)):
        problems.append(f"Schema drift. missing={sorted(missing)} extra={sorted(extra)}")

    # Also validate the physical PostgreSQL types declared for this dataset.
    expected_types = ds.get("expected_types", {})
    type_mismatches = {}
    for col, expected_type in expected_types.items():
        actual_type = ctx.column_type(ds["source_table"], col)
        if actual_type is None:
            type_mismatches[col] = {"expected": expected_type, "actual": "missing"}
            continue
        data_type, udt_name = actual_type
        actual_norm = (udt_name or data_type).lower()
        aliases = {
            "jsonb": {"jsonb"}, "text": {"text", "varchar", "bpchar"}, "integer": {"int4", "integer"},
            "bigint": {"int8", "bigint"}, "double precision": {"float8", "double precision"},
            "timestamp": {"timestamp", "timestamp without time zone"},
            "timestamptz": {"timestamptz", "timestamp with time zone"},
            "date": {"date"},
        }
        accepted = aliases.get(expected_type.lower(), {expected_type.lower()})
        if actual_norm not in accepted and data_type.lower() not in accepted:
            type_mismatches[col] = {"expected": expected_type, "actual": data_type}

    if type_mismatches:
        problems.append(f"Column type mismatch: {type_mismatches}")
    if problems:
        return [ctx.anomaly(str(sorted(expected)), str(sorted(actual)), "; ".join(problems),
                            {"missing": sorted(missing), "extra": sorted(extra),
                             "type_mismatches": type_mismatches})]
    return []


def check_duplicates(ctx):
    d = ctx.metric("duplicate_count")
    lim = ctx.params.get("max_duplicates", 0)
    if d is not None and d > lim:
        return [ctx.anomaly(str(lim), str(int(d)), "Duplicate keys found")]
    return []


def _range_conds(e, p):
    conds = []
    if "min" in p:
        conds.append(f"{e} < {float(p['min'])}")
    if "max" in p:
        conds.append(f"{e} > {float(p['max'])}")
    return conds


def check_range(ctx):
    """Range check with narrowly scoped documented exceptions."""
    e = ctx.num_expr(ctx.column)
    src, args = ctx.from_where()
    exceptions = ctx.params.get("exceptions", [])
    out = []
    general = _range_conds(e, ctx.params)
    if general:
        where = f"({' OR '.join(general)})"
        for ex in exceptions:
            where += f" AND NOT ({ex['where']})"
        ctx.cur.execute(f"SELECT count(*) FROM {src} AND {where}", args)
        bad = ctx.cur.fetchone()[0]
        if bad > ctx.params.get("max_violations", 0):
            out.append(ctx.anomaly(str({k: v for k, v in ctx.params.items() if k in ("min", "max")}),
                                   f"{bad} rows out of range", f"Out-of-range values in {ctx.column}"))
    for ex in exceptions:
        conds = _range_conds(e, ex)
        if not conds:
            continue
        ctx.cur.execute(f"SELECT count(*) FROM {src} AND ({ex['where']}) AND ({' OR '.join(conds)})", args)
        bad = ctx.cur.fetchone()[0]
        if bad:
            out.append(ctx.anomaly(str({k: v for k, v in ex.items() if k in ("min", "max")}),
                                   f"{bad} rows out of range",
                                   f"Known-issue window in {ctx.column} got worse than documented",
                                   {"exception": ex.get("note", ex["where"]) }))
    return out



def check_required_rows(ctx):
    """Require each configured key combination to exist exactly once."""
    expected_rows = ctx.params.get("expected_rows")

    if not isinstance(expected_rows, list) or not expected_rows:
        raise ValueError("required_rows needs a non-empty expected_rows list.")

    src, base_args = ctx.from_where()
    anomalies = []

    for index, expected_row in enumerate(expected_rows, start=1):
        if not isinstance(expected_row, dict) or not expected_row:
            raise ValueError(
                f"expected_rows item #{index} must be a non-empty mapping."
            )

        predicates = []
        values = []

        for column, value in expected_row.items():
            valid_identifier = (
                isinstance(column, str)
                and bool(column)
                and column.isascii()
                and (column[0].isalpha() or column[0] == "_")
                and all(char.isalnum() or char == "_" for char in column)
            )
            if not valid_identifier:
                raise ValueError(
                    f"Invalid expected_rows column name: {column!r}"
                )

            predicates.append(f'"{column}" IS NOT DISTINCT FROM %s')
            values.append(value)

        query = (
            f"SELECT count(*) FROM {src} "
            f"AND ({' AND '.join(predicates)})"
        )
        ctx.cur.execute(query, list(base_args) + values)
        matching_rows = int(ctx.cur.fetchone()[0])

        if matching_rows != 1:
            anomalies.append(
                ctx.anomaly(
                    "exactly one matching row",
                    f"{matching_rows} matching rows",
                    (
                        "Required row is missing"
                        if matching_rows == 0
                        else "Required row is duplicated"
                    ),
                    {
                        "expected_row": expected_row,
                        "matching_rows": matching_rows,
                    },
                )
            )

    return anomalies


def check_data_type(ctx):
    """Bronze values present in JSON but not numeric."""
    v = ctx.metric("non_numeric_rate", ctx.column)
    lim = ctx.params.get("max_non_numeric_rate", 0)
    if v is not None and v > lim:
        n = int(ctx.metric("non_numeric_count", ctx.column) or 0)
        return [ctx.anomaly(f"<= {lim}", f"{v:.3f}",
                            f"{n} non-numeric values in {ctx.column}", {"non_numeric_count": n})]
    return []


def check_drift(ctx):
    metric = ctx.params.get("metric", "avg")
    base = ctx.baseline(metric, ctx.column)
    v = ctx.metric(metric, ctx.column)
    if not base or v is None:
        return []
    if is_deviation(v, base, ctx.params.get("z_threshold", 3), ctx.params.get("fallback_pct", 25)):
        return [ctx.anomaly(f"{base[0]:.3f}±{base[1]:.3f}", f"{v:.3f}",
                            f"{metric} of {ctx.column} drifted from baseline")]
    return []


CHECKS = {
    "row_count": check_row_count, "null_rate": check_null_rate,
    "conditional_null": check_conditional_null,
    "freshness": check_freshness, "schema": check_schema,
    "duplicates": check_duplicates, "range": check_range,
    "required_rows": check_required_rows,
    "distribution_drift": check_drift, "data_type": check_data_type,
}
