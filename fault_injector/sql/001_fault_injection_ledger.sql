-- Data Black Box
-- Owner: Menna (Fault Injector)
-- Migration: fault_injector/001_fault_injection_ledger
--
-- Ledger of every controlled fault that the Fault Injector applies to the
-- Bronze layer, plus a per-row backup so each fault can be reset exactly.
--
-- * Idempotent: safe to run on every injector start (CREATE ... IF NOT EXISTS).
-- * Does not modify any table owned by another team member.
-- * fault_key doubles as the Data Quality run_id. It always starts with
--   'fault-' so Hana's baseline logic excludes it (baseline.py: NOT LIKE 'fault-%').

CREATE SCHEMA IF NOT EXISTS obs;

CREATE TABLE IF NOT EXISTS obs.fault_injections (
    fault_id          BIGSERIAL PRIMARY KEY,
    fault_key         TEXT        NOT NULL UNIQUE,
    scenario          TEXT,
    fault_type        TEXT        NOT NULL,
    dataset_name      TEXT        NOT NULL,
    topic             TEXT        NOT NULL,
    mode              TEXT        NOT NULL DEFAULT 'db',
    params            JSONB       NOT NULL DEFAULT '{}'::jsonb,
    expected_signals  JSONB       NOT NULL DEFAULT '[]'::jsonb,
    status            TEXT        NOT NULL DEFAULT 'active',
    affected_rows     INTEGER     NOT NULL DEFAULT 0,
    injected_by       TEXT        NOT NULL,
    injected_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    reset_by          TEXT,
    reset_at          TIMESTAMPTZ,
    reset_summary     JSONB,
    evaluation        JSONB,
    notes             TEXT,

    CONSTRAINT ck_fault_key_prefix   CHECK (fault_key LIKE 'fault-%'),
    CONSTRAINT ck_fault_type         CHECK (fault_type IN (
        'schema_drift', 'null_injection', 'duplicate_records',
        'out_of_range', 'type_corruption', 'volume_drop')),
    CONSTRAINT ck_fault_mode         CHECK (mode IN ('db', 'kafka')),
    CONSTRAINT ck_fault_status       CHECK (status IN (
        'active', 'reset', 'reset_partial')),
    CONSTRAINT ck_fault_affected     CHECK (affected_rows >= 0),
    CONSTRAINT ck_fault_params       CHECK (jsonb_typeof(params) = 'object'),
    CONSTRAINT ck_fault_signals      CHECK (jsonb_typeof(expected_signals) = 'array'),
    CONSTRAINT ck_fault_reset_time   CHECK (
        (status = 'active' AND reset_at IS NULL)
        OR (status <> 'active' AND reset_at IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS idx_fault_injections_status
    ON obs.fault_injections (status, injected_at DESC);

CREATE INDEX IF NOT EXISTS idx_fault_injections_time
    ON obs.fault_injections (injected_at DESC);


-- One row per Bronze record touched by a fault.
--   updated  -> original_row holds the full row before the change
--   deleted  -> original_row holds the full row so it can be re-inserted with its id
--   inserted -> bronze_id is the new row (db mode) or NULL until the consumer
--               writes it (kafka mode, located by topic/partition/offset)
CREATE TABLE IF NOT EXISTS obs.fault_injection_rows (
    row_id            BIGSERIAL PRIMARY KEY,
    fault_id          BIGINT      NOT NULL
                      REFERENCES obs.fault_injections (fault_id) ON DELETE RESTRICT,
    action            TEXT        NOT NULL,
    bronze_id         BIGINT,
    kafka_topic       TEXT,
    kafka_partition   INTEGER,
    kafka_offset      BIGINT,
    original_row      JSONB,
    injected_record   JSONB,
    restored          BOOLEAN     NOT NULL DEFAULT FALSE,
    restore_note      TEXT,

    CONSTRAINT ck_fault_row_action CHECK (action IN ('updated', 'deleted', 'inserted')),
    CONSTRAINT ck_fault_row_backup CHECK (
        action = 'inserted' OR (original_row IS NOT NULL AND bronze_id IS NOT NULL)),
    CONSTRAINT ck_fault_row_locator CHECK (
        bronze_id IS NOT NULL
        OR (kafka_topic IS NOT NULL AND kafka_partition IS NOT NULL AND kafka_offset IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS idx_fault_rows_fault
    ON obs.fault_injection_rows (fault_id);

-- A Bronze row may belong to at most one unrestored fault at a time, so two
-- active faults can never fight over the same record during reset.
CREATE UNIQUE INDEX IF NOT EXISTS uq_fault_rows_active_bronze
    ON obs.fault_injection_rows (bronze_id)
    WHERE bronze_id IS NOT NULL AND restored = FALSE;

COMMENT ON TABLE obs.fault_injections IS
    'Controlled faults applied by the Fault Injector (Menna). fault_key is also the DQ run_id.';
COMMENT ON TABLE obs.fault_injection_rows IS
    'Exact per-row backup used to reset each injected fault.';
