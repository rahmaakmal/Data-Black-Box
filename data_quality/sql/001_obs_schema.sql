CREATE SCHEMA IF NOT EXISTS obs;

CREATE TABLE IF NOT EXISTS obs.datasets (
    dataset_id    SERIAL PRIMARY KEY,
    name          TEXT UNIQUE NOT NULL,
    layer         TEXT NOT NULL CHECK (layer IN ('bronze','silver','gold')),
    source_table  TEXT NOT NULL,
    topic_filter  TEXT,
    key_columns   TEXT[],
    created_at    TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS obs.dataset_metrics (
    metric_id     BIGSERIAL PRIMARY KEY,
    dataset_id    INT REFERENCES obs.datasets(dataset_id),
    run_id        TEXT NOT NULL,
    measured_at   TIMESTAMPTZ DEFAULT now(),
    metric_name   TEXT NOT NULL,
    column_name   TEXT,
    metric_value  DOUBLE PRECISION
);
CREATE INDEX IF NOT EXISTS idx_metrics_lookup
    ON obs.dataset_metrics (dataset_id, metric_name, column_name, measured_at DESC);

CREATE TABLE IF NOT EXISTS obs.check_rules (
    rule_id      SERIAL PRIMARY KEY,
    dataset_id   INT REFERENCES obs.datasets(dataset_id),
    check_type   TEXT NOT NULL,
    column_name  TEXT,
    params       JSONB NOT NULL DEFAULT '{}',
    severity     TEXT NOT NULL DEFAULT 'medium'
                 CHECK (severity IN ('low','medium','high','critical')),
    enabled      BOOLEAN DEFAULT TRUE -- mirrored from config/rules.yaml; YAML is the source of truth
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_rule
    ON obs.check_rules (dataset_id, check_type, (COALESCE(column_name, '')));

CREATE TABLE IF NOT EXISTS obs.anomalies (
    anomaly_id   BIGSERIAL PRIMARY KEY,
    run_id       TEXT NOT NULL,
    dataset_id   INT REFERENCES obs.datasets(dataset_id),
    rule_id      INT REFERENCES obs.check_rules(rule_id),
    check_type   TEXT NOT NULL,
    column_name  TEXT,
    expected     TEXT,
    actual       TEXT,
    severity     TEXT NOT NULL,
    message      TEXT,
    details      JSONB,
    detected_at  TIMESTAMPTZ DEFAULT now(),
    status       TEXT DEFAULT 'open'
);

-- One row per (run, dataset): clean/anomaly/error. Baseline only learns from clean rows.
-- Missing required tables and metrics collection failures must be recorded as error.
CREATE TABLE IF NOT EXISTS obs.dataset_runs (
    run_id         TEXT NOT NULL,
    dataset_id     INT REFERENCES obs.datasets(dataset_id),
    status         TEXT NOT NULL CHECK (status IN ('clean','anomaly','error')),
    anomaly_count  INT NOT NULL DEFAULT 0,
    error_count    INT NOT NULL DEFAULT 0,
    finished_at    TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (run_id, dataset_id)
);
