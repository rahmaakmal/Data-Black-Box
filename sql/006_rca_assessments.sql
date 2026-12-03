
BEGIN;

CREATE TABLE obs.incident_rca_assessments (
    assessment_id BIGSERIAL,

    incident_id BIGINT NOT NULL,
    root_dataset_id INTEGER NOT NULL,

    run_id TEXT NOT NULL,

    engine_version TEXT NOT NULL,
    scoring_version TEXT NOT NULL,

    assessment_fingerprint CHAR(64) NOT NULL,

    analysis_result JSONB NOT NULL,

    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT pk_incident_rca_assessments
        PRIMARY KEY (assessment_id),

    CONSTRAINT fk_rca_assessment_incident
        FOREIGN KEY (incident_id)
        REFERENCES obs.incidents(incident_id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_rca_assessment_root_dataset
        FOREIGN KEY (root_dataset_id)
        REFERENCES obs.datasets(dataset_id)
        ON DELETE RESTRICT,

    CONSTRAINT ck_rca_assessment_run_id
        CHECK (length(btrim(run_id)) > 0),

    CONSTRAINT ck_rca_assessment_engine_version
        CHECK (length(btrim(engine_version)) > 0),

    CONSTRAINT ck_rca_assessment_scoring_version
        CHECK (length(btrim(scoring_version)) > 0),

    CONSTRAINT ck_rca_assessment_fingerprint
        CHECK (assessment_fingerprint ~ '^[0-9a-f]{64}$'),

    CONSTRAINT ck_rca_assessment_result_object
        CHECK (jsonb_typeof(analysis_result) = 'object'),

    CONSTRAINT uq_rca_assessment_identity
        UNIQUE (
            incident_id,
            run_id,
            engine_version,
            scoring_version,
            assessment_fingerprint
        )
);


CREATE TABLE obs.incident_rca_candidates (
    candidate_id BIGSERIAL,

    assessment_id BIGINT NOT NULL,
    dataset_id INTEGER NOT NULL,

    dataset_name TEXT NOT NULL,

    evidence_classification TEXT NOT NULL,
    run_status TEXT NOT NULL,

    depth INTEGER NOT NULL,
    lineage_path JSONB NOT NULL,

    run_anomaly_count INTEGER NOT NULL,
    run_error_count INTEGER NOT NULL,
    live_anomaly_count INTEGER NOT NULL,

    max_severity TEXT,
    check_types TEXT[] NOT NULL,

    evidence_score NUMERIC(5,2) NOT NULL,
    evidence_rank INTEGER NOT NULL,

    score_components JSONB NOT NULL,

    CONSTRAINT pk_incident_rca_candidates
        PRIMARY KEY (candidate_id),

    CONSTRAINT fk_rca_candidate_assessment
        FOREIGN KEY (assessment_id)
        REFERENCES obs.incident_rca_assessments(assessment_id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_rca_candidate_dataset
        FOREIGN KEY (dataset_id)
        REFERENCES obs.datasets(dataset_id)
        ON DELETE RESTRICT,

    CONSTRAINT ck_rca_candidate_dataset_name
        CHECK (length(btrim(dataset_name)) > 0),

    CONSTRAINT ck_rca_candidate_classification
        CHECK (
            evidence_classification IN (
                'anomaly_candidate',
                'anomaly_candidate_with_run_error'
            )
        ),

    CONSTRAINT ck_rca_candidate_run_status
        CHECK (run_status IN ('anomaly', 'error')),

    CONSTRAINT ck_rca_candidate_depth
        CHECK (depth > 0),

    CONSTRAINT ck_rca_candidate_path
        CHECK (jsonb_typeof(lineage_path) = 'array'),

    CONSTRAINT ck_rca_candidate_counts
        CHECK (
            run_anomaly_count >= 0
            AND run_error_count >= 0
            AND live_anomaly_count > 0
        ),

    CONSTRAINT ck_rca_candidate_severity
        CHECK (
            max_severity IS NULL
            OR max_severity IN ('low', 'medium', 'high', 'critical')
        ),

    CONSTRAINT ck_rca_candidate_checks
        CHECK (cardinality(check_types) > 0),

    CONSTRAINT ck_rca_candidate_score
        CHECK (evidence_score BETWEEN 0 AND 100),

    CONSTRAINT ck_rca_candidate_rank
        CHECK (evidence_rank > 0),

    CONSTRAINT ck_rca_candidate_components
        CHECK (jsonb_typeof(score_components) = 'object'),

    CONSTRAINT uq_rca_candidate_dataset
        UNIQUE (assessment_id, dataset_id)
);


CREATE TABLE obs.incident_rca_candidate_evidence (
    candidate_id BIGINT NOT NULL,
    incident_anomaly_id BIGINT NOT NULL,

    linked_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT pk_rca_candidate_evidence
        PRIMARY KEY (candidate_id, incident_anomaly_id),

    CONSTRAINT fk_rca_candidate_evidence_candidate
        FOREIGN KEY (candidate_id)
        REFERENCES obs.incident_rca_candidates(candidate_id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_rca_candidate_evidence_snapshot
        FOREIGN KEY (incident_anomaly_id)
        REFERENCES obs.incident_anomalies(incident_anomaly_id)
        ON DELETE RESTRICT
);


CREATE INDEX idx_rca_assessments_incident_created
    ON obs.incident_rca_assessments (
        incident_id,
        created_at DESC
    );

CREATE INDEX idx_rca_assessments_run
    ON obs.incident_rca_assessments(run_id);

CREATE INDEX idx_rca_candidates_assessment_score
    ON obs.incident_rca_candidates (
        assessment_id,
        evidence_score DESC,
        evidence_rank
    );

CREATE INDEX idx_rca_candidate_evidence_snapshot
    ON obs.incident_rca_candidate_evidence(incident_anomaly_id);


COMMENT ON TABLE obs.incident_rca_assessments IS
    'Auditable RCA assessment snapshots, versioned by engine, scoring model, and evidence fingerprint.';

COMMENT ON TABLE obs.incident_rca_candidates IS
    'Scored upstream RCA candidates belonging to one assessment.';

COMMENT ON TABLE obs.incident_rca_candidate_evidence IS
    'Links RCA candidates to original evidence snapshots without transferring evidence ownership.';

COMMIT;
