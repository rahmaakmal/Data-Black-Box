import statistics


def get_baseline(cur, dataset_id, metric, column, exclude_run, n=10):
    cur.execute("""
        SELECT m.metric_value FROM obs.dataset_metrics m
        JOIN obs.dataset_runs r ON r.run_id = m.run_id AND r.dataset_id = m.dataset_id
        WHERE m.dataset_id=%s AND m.metric_name=%s
          AND m.column_name IS NOT DISTINCT FROM %s
          AND m.run_id <> %s AND m.metric_value IS NOT NULL
          AND r.status = 'clean'                -- never learn from a run that had anomalies/errors
          AND m.run_id NOT LIKE 'fault-%%'
        ORDER BY m.measured_at DESC LIMIT %s
    """, (dataset_id, metric, column, exclude_run, n))
    vals = [r[0] for r in cur.fetchall()]
    if len(vals) < 3:
        return None  # not enough history -> no false alarms
    return statistics.mean(vals), statistics.stdev(vals)


def is_deviation(current, baseline, z=3, fallback_pct=25, min_pct=5):
    """Flag only if BOTH the z-score is high AND the relative change is real.
    min_pct protects against near-zero std when history is almost constant."""
    mean, std = baseline
    if mean == 0:
        return abs(current) > 1e-9
    pct = abs(current - mean) / abs(mean) * 100
    if std > 0 and std / abs(mean) > 1e-6:
        return abs(current - mean) / std > z and pct > min_pct
    return pct > fallback_pct
