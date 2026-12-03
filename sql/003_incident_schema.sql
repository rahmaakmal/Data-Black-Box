-- Data Black Box
-- Migration: 003_incident_schema
-- Owner: Sara
-- Version: 2
--
-- Creates incident lifecycle, anomaly evidence snapshots, and impact snapshots.
-- Does not modify Hana's existing observability tables.
--
-- Important integration contract:
-- Hana deletes and recreates obs.anomalies rows when a run_id is replayed.
-- Therefore anomaly evidence is snapshotted here, and anomaly_id uses
-- ON DELETE SET NULL so Hana's replay is never blocked.

BEGIN;

CREATE TABLE IF NOT EXISTS obs.incidents (
    incident_id BIGSERIAL,

    fingerprint CHAR(64) NOT NULL,
    fingerprint_version SMALLINT NOT NULL DEFAULT 1,

    title TEXT NOT NULL,
    description TEXT,

    severity TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open',

    root_dataset_id INTEGER,

    evidence_score NUMERIC(5,2),

    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- Number of distinct quality runs contributing evidence.
    occurrence_count BIGINT NOT NULL DEFAULT 1,

    details JSONB NOT NULL DEFAULT '{}'::jsonb,

    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at TIMESTAMPTZ,

    CONSTRAINT pk_incidents
        PRIMARY KEY (incident_id),

    CONSTRAINT ck_incidents_fingerprint
        CHECK (fingerprint ~ '^[0-9a-f]{64}$'),

    CONSTRAINT ck_incidents_fingerprint_version
        CHECK (fingerprint_version > 0),

    CONSTRAINT ck_incidents_title_nonempty
        CHECK (length(btrim(title)) > 0),

    CONSTRAINT ck_incidents_severity
        CHECK (severity IN ('low', 'medium', 'high', 'critical')),

    CONSTRAINT ck_incidents_status
        CHECK (status IN (
            'open',
            'acknowledged',
            'investigating',
            'resolved',
            'suppressed'
        )),

    CONSTRAINT ck_incidents_evidence_score
        CHECK (
            evidence_score IS NULL
            OR evidence_score BETWEEN 0 AND 100
        ),

    CONSTRAINT ck_incidents_occurrence_count
        CHECK (occurrence_count > 0),

    CONSTRAINT ck_incidents_time_order
        CHECK (last_seen_at >= first_seen_at),

    CONSTRAINT ck_incidents_details_object
        CHECK (jsonb_typeof(details) = 'object'),

    CONSTRAINT ck_incidents_resolution_timestamp
        CHECK (
            (status = 'resolved' AND resolved_at IS NOT NULL)
            OR
            (status <> 'resolved' AND resolved_at IS NULL)
        ),

    CONSTRAINT fk_incidents_root_dataset
        FOREIGN KEY (root_dataset_id)
        REFERENCES obs.datasets(dataset_id)
        ON DELETE RESTRICT
);

-- Suppressed incidents remain deduplicated but do not generate parallel active incidents.
-- Resolved incidents remain in history and permit a future new incident with the same fingerprint.
CREATE UNIQUE INDEX IF NOT EXISTS uq_incidents_active_fingerprint
    ON obs.incidents (fingerprint_version, fingerprint)
    WHERE status IN (
        'open',
        'acknowledged',
        'investigating',
        'suppressed'
    );

CREATE INDEX IF NOT EXISTS idx_incidents_status_severity
    ON obs.incidents (status, severity, last_seen_at DESC);

CREATE INDEX IF NOT EXISTS idx_incidents_root_dataset
    ON obs.incidents (root_dataset_id);

CREATE INDEX IF NOT EXISTS idx_incidents_last_seen
    ON obs.incidents (last_seen_at DESC);


CREATE TABLE IF NOT EXISTS obs.incident_anomalies (
    incident_anomaly_id BIGSERIAL,

    incident_id BIGINT NOT NULL,

    -- Nullable live reference: Hana may delete/recreate this row on run replay.
    anomaly_id BIGINT,

    -- Stable SHA-256 key generated from the logical source event, not anomaly_id.
    event_key CHAR(64) NOT NULL,

    -- Immutable source identity and evidence snapshot.
    source_run_id TEXT NOT NULL,
    source_dataset_id INTEGER NOT NULL,
    source_rule_id INTEGER,

    check_type TEXT NOT NULL,
    column_name TEXT,

    expected TEXT,
    actual TEXT,
    severity TEXT NOT NULL,
    message TEXT,

    details JSONB NOT NULL DEFAULT '{}'::jsonb,
    detected_at TIMESTAMPTZ NOT NULL,

    relationship_type TEXT NOT NULL DEFAULT 'supporting',
    is_current BOOLEAN NOT NULL DEFAULT TRUE,

    first_linked_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_linked_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT pk_incident_anomalies
        PRIMARY KEY (incident_anomaly_id),

    CONSTRAINT uq_incident_anomalies_event_key
        UNIQUE (event_key),

    CONSTRAINT ck_incident_anomalies_event_key
        CHECK (event_key ~ '^[0-9a-f]{64}$'),

    CONSTRAINT ck_incident_anomalies_run_id
        CHECK (length(btrim(source_run_id)) > 0),

    CONSTRAINT ck_incident_anomalies_check_type
        CHECK (length(btrim(check_type)) > 0),

    CONSTRAINT ck_incident_anomalies_severity
        CHECK (severity IN ('low', 'medium', 'high', 'critical')),

    CONSTRAINT ck_incident_anomalies_details_object
        CHECK (jsonb_typeof(details) = 'object'),

    CONSTRAINT ck_incident_anomalies_relationship
        CHECK (relationship_type IN (
            'root_candidate',
            'supporting',
            'related'
        )),

    CONSTRAINT ck_incident_anomalies_link_time
        CHECK (last_linked_at >= first_linked_at),

    CONSTRAINT fk_incident_anomalies_incident
        FOREIGN KEY (incident_id)
        REFERENCES obs.incidents(incident_id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_incident_anomalies_live_anomaly
        FOREIGN KEY (anomaly_id)
        REFERENCES obs.anomalies(anomaly_id)
        ON DELETE SET NULL,

    CONSTRAINT fk_incident_anomalies_dataset
        FOREIGN KEY (source_dataset_id)
        REFERENCES obs.datasets(dataset_id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_incident_anomalies_rule
        FOREIGN KEY (source_rule_id)
        REFERENCES obs.check_rules(rule_id)
        ON DELETE SET NULL
);

-- A live anomaly can be associated with only one incident.
-- Historical snapshots remain after anomaly_id becomes NULL.
CREATE UNIQUE INDEX IF NOT EXISTS uq_incident_anomalies_live_anomaly
    ON obs.incident_anomalies (anomaly_id)
    WHERE anomaly_id IS NOT NULL;

-- At most one CURRENT root candidate per incident.
-- Old root evidence can remain in history with is_current = false.
CREATE UNIQUE INDEX IF NOT EXISTS uq_incident_root_candidate_current
    ON obs.incident_anomalies (incident_id)
    WHERE relationship_type = 'root_candidate'
      AND is_current = TRUE;

CREATE INDEX IF NOT EXISTS idx_incident_anomalies_current
    ON obs.incident_anomalies (incident_id, is_current, detected_at DESC);

CREATE INDEX IF NOT EXISTS idx_incident_anomalies_run_dataset
    ON obs.incident_anomalies (source_run_id, source_dataset_id);

CREATE INDEX IF NOT EXISTS idx_incident_anomalies_dataset
    ON obs.incident_anomalies (source_dataset_id, check_type, column_name);


CREATE TABLE IF NOT EXISTS obs.incident_impact (
    incident_id BIGINT NOT NULL,
    dataset_id INTEGER NOT NULL,

    -- Depth 0 is the root dataset; downstream datasets have depth >= 1.
    impact_depth INTEGER NOT NULL,

    -- Canonical shortest lineage path from the root to this dataset.
    lineage_path JSONB NOT NULL DEFAULT '[]'::jsonb,

    physical_status TEXT NOT NULL DEFAULT 'unknown',
    impact_reason TEXT,

    calculated_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT pk_incident_impact
        PRIMARY KEY (incident_id, dataset_id),

    CONSTRAINT ck_incident_impact_depth
        CHECK (impact_depth >= 0),

    CONSTRAINT ck_incident_impact_path
        CHECK (jsonb_typeof(lineage_path) = 'array'),

    CONSTRAINT ck_incident_impact_physical_status
        CHECK (physical_status IN ('present', 'missing', 'unknown')),

    CONSTRAINT fk_incident_impact_incident
        FOREIGN KEY (incident_id)
        REFERENCES obs.incidents(incident_id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_incident_impact_dataset
        FOREIGN KEY (dataset_id)
        REFERENCES obs.datasets(dataset_id)
        ON DELETE RESTRICT
);

CREATE INDEX IF NOT EXISTS idx_incident_impact_dataset
    ON obs.incident_impact (dataset_id);

COMMENT ON TABLE obs.incidents IS
    'Incident lifecycle and deduplication state. Evidence is stored in incident_anomalies.';

COMMENT ON TABLE obs.incident_anomalies IS
    'Anomaly evidence snapshots retained across Hana run replays. anomaly_id is a nullable live reference.';

COMMENT ON TABLE obs.incident_impact IS
    'Snapshot of downstream logical datasets affected by an incident through lineage.';

COMMENT ON COLUMN obs.incidents.occurrence_count IS
    'Count of distinct quality runs contributing evidence, not raw anomaly rows.';

COMMENT ON COLUMN obs.incident_anomalies.event_key IS
    'Stable SHA-256 idempotency key for one logical anomaly event within a quality run.';

COMMIT;
