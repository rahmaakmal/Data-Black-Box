-- Data Black Box
-- Sara: Data Lineage Edges
-- Links logical datasets through their dataset_id values.

CREATE TABLE IF NOT EXISTS obs.lineage_edges (
    edge_id BIGSERIAL,
    source_dataset_id INTEGER NOT NULL,
    target_dataset_id INTEGER NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT pk_lineage_edges
        PRIMARY KEY (edge_id),

    CONSTRAINT fk_lineage_source_dataset
        FOREIGN KEY (source_dataset_id)
        REFERENCES obs.datasets (dataset_id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_lineage_target_dataset
        FOREIGN KEY (target_dataset_id)
        REFERENCES obs.datasets (dataset_id)
        ON DELETE RESTRICT,

    CONSTRAINT uq_lineage_source_target
        UNIQUE (source_dataset_id, target_dataset_id),

    CONSTRAINT ck_lineage_no_self_edge
        CHECK (source_dataset_id <> target_dataset_id)
);

-- Supports efficient reverse-impact traversal.
CREATE INDEX IF NOT EXISTS idx_lineage_edges_target
    ON obs.lineage_edges (target_dataset_id);

COMMENT ON TABLE obs.lineage_edges IS
    'Directed lineage relationships between logical datasets.';

COMMENT ON COLUMN obs.lineage_edges.source_dataset_id IS
    'The upstream dataset identifier.';

COMMENT ON COLUMN obs.lineage_edges.target_dataset_id IS
    'The downstream dataset identifier.';
