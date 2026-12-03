-- Data Black Box
-- Sara: ETL execution evidence and runtime lineage
-- Migration: 007
-- Scope: ETL execution audit and per-dataset execution evidence.

CREATE TABLE obs.etl_execution_runs (
    etl_execution_id UUID PRIMARY KEY,

    airflow_dag_id TEXT NOT NULL,
    airflow_run_id TEXT NOT NULL,

    target_database TEXT NOT NULL,

    execution_mode TEXT NOT NULL
        CHECK (execution_mode IN ('publish', 'dry_run')),

    execution_status TEXT NOT NULL
        CHECK (execution_status IN ('running', 'succeeded', 'failed')),

    published BOOLEAN,

    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,

    bronze_rows_before BIGINT
        CHECK (bronze_rows_before IS NULL OR bronze_rows_before >= 0),

    bronze_rows_after BIGINT
        CHECK (bronze_rows_after IS NULL OR bronze_rows_after >= 0),

    etl_report_path TEXT,

    checks JSONB NOT NULL DEFAULT '{}'::jsonb,

    error_message TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uq_etl_execution_airflow_run
        UNIQUE (airflow_dag_id, airflow_run_id),

    CONSTRAINT ck_etl_execution_timestamps
        CHECK (
            (execution_status = 'running' AND finished_at IS NULL)
            OR
            (
                execution_status IN ('succeeded', 'failed')
                AND finished_at IS NOT NULL
                AND finished_at >= started_at
            )
        ),

    CONSTRAINT ck_etl_execution_success_published
        CHECK (
            execution_status <> 'succeeded'
            OR published IS TRUE
        ),

    CONSTRAINT ck_etl_execution_failure_unknown
        CHECK (
            execution_status <> 'failed'
            OR published IS NULL
        )
);

COMMENT ON TABLE obs.etl_execution_runs IS
    'Auditable ETL execution records correlated to Airflow DAG runs.';

COMMENT ON COLUMN obs.etl_execution_runs.published IS
    'TRUE only after verified publication; NULL means publication is not verified.';

CREATE INDEX idx_etl_execution_runs_airflow_run
    ON obs.etl_execution_runs (airflow_run_id);

CREATE INDEX idx_etl_execution_runs_status
    ON obs.etl_execution_runs (execution_status, started_at DESC);


CREATE TABLE obs.etl_execution_datasets (
    etl_execution_id UUID NOT NULL
        REFERENCES obs.etl_execution_runs (etl_execution_id)
        ON DELETE CASCADE,

    dataset_id INTEGER NOT NULL
        REFERENCES obs.datasets (dataset_id)
        ON DELETE RESTRICT,

    dataset_role TEXT NOT NULL
        CHECK (dataset_role IN ('source', 'output')),

    evidence_status TEXT NOT NULL
        CHECK (evidence_status IN ('read', 'published')),

    physical_table TEXT NOT NULL,

    plant_id TEXT,

    source_topic TEXT,

    row_count BIGINT NOT NULL
        CHECK (row_count >= 0),

    recorded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT pk_etl_execution_datasets
        PRIMARY KEY (etl_execution_id, dataset_id),

    CONSTRAINT ck_etl_dataset_evidence_role
        CHECK (
            (dataset_role = 'source' AND evidence_status = 'read')
            OR
            (dataset_role = 'output' AND evidence_status = 'published')
        )
);

COMMENT ON TABLE obs.etl_execution_datasets IS
    'Per-dataset source and publication evidence for an ETL execution.';

CREATE INDEX idx_etl_execution_datasets_dataset
    ON obs.etl_execution_datasets (dataset_id, etl_execution_id);
