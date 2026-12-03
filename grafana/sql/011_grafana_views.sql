-- Data Black Box - reporting views used by the Grafana dashboards (owner: Menna)
--
-- Read-only views over the tables of Hana (obs.datasets, dataset_runs, anomalies,
-- dataset_metrics), Sara (lineage, incidents, RCA, impact, outbox) and Menna
-- (fault_injections). They change no data and can be re-run at any time.
--
-- Apply after: data_quality/sql/001, incident_intelligence/sql/002..007 and
-- fault_injector/sql/001 (python fault_injector/inject.py init).

\set ON_ERROR_STOP on

-- 1. Latest Data Quality status of every logical dataset ---------------------
CREATE OR REPLACE VIEW obs.v_dataset_latest_status AS
SELECT DISTINCT ON (d.dataset_id)
    d.dataset_id,
    d.name,
    d.layer,
    d.source_table,
    d.topic_filter,
    r.run_id                                   AS last_run_id,
    COALESCE(r.status, 'never_run')            AS status,
    CASE COALESCE(r.status, 'never_run')
        WHEN 'clean' THEN 0 WHEN 'anomaly' THEN 1 WHEN 'error' THEN 2 ELSE 3 END
                                               AS status_code,
    COALESCE(r.anomaly_count, 0)               AS anomaly_count,
    COALESCE(r.error_count, 0)                 AS error_count,
    r.finished_at                              AS last_checked_at,
    (r.run_id LIKE 'fault-%')                  AS last_run_is_drill
FROM obs.datasets d
LEFT JOIN obs.dataset_runs r ON r.dataset_id = d.dataset_id
ORDER BY d.dataset_id, r.finished_at DESC NULLS LAST;

COMMENT ON VIEW obs.v_dataset_latest_status IS
    'Grafana: latest DQ outcome per logical dataset (status_code 0 clean, 1 anomaly, 2 error, 3 never run).';


-- 2. One row per Data Quality run --------------------------------------------
CREATE OR REPLACE VIEW obs.v_run_summary AS
SELECT
    r.run_id,
    max(r.finished_at)                                         AS finished_at,
    count(*)                                                   AS datasets_checked,
    count(*) FILTER (WHERE r.status = 'clean')                 AS datasets_clean,
    count(*) FILTER (WHERE r.status = 'anomaly')               AS datasets_anomaly,
    count(*) FILTER (WHERE r.status = 'error')                 AS datasets_error,
    sum(r.anomaly_count)                                       AS anomalies,
    sum(r.error_count)                                         AS errors,
    CASE WHEN r.run_id LIKE 'fault-%' THEN 'drill' ELSE 'pipeline' END AS run_kind,
    CASE
        WHEN count(*) FILTER (WHERE r.status = 'error') > 0   THEN 'error'
        WHEN count(*) FILTER (WHERE r.status = 'anomaly') > 0 THEN 'anomaly'
        ELSE 'clean'
    END                                                        AS overall_status
FROM obs.dataset_runs r
GROUP BY r.run_id;


-- 3. Node Graph: nodes (one per dataset) -------------------------------------
-- Field names follow the Grafana Node Graph contract: id, title, subtitle,
-- mainstat, secondarystat, arc__* (fractions that add up to 1), detail__*.
CREATE OR REPLACE VIEW obs.v_lineage_nodes AS
WITH open_inc AS (
    SELECT root_dataset_id AS dataset_id, count(*) AS open_incidents
    FROM obs.incidents
    WHERE status IN ('open', 'acknowledged', 'investigating')
    GROUP BY root_dataset_id
),
impacted AS (
    SELECT ii.dataset_id, count(DISTINCT ii.incident_id) AS impacting_incidents
    FROM obs.incident_impact ii
    JOIN obs.incidents i ON i.incident_id = ii.incident_id
    WHERE i.status IN ('open', 'acknowledged', 'investigating')
    GROUP BY ii.dataset_id
)
SELECT
    s.dataset_id::text                                   AS id,
    s.name                                               AS title,
    upper(s.layer) || ' · ' || s.source_table            AS subtitle,
    s.status                                             AS mainstat,
    s.anomaly_count || ' anomalies · '
        || COALESCE(o.open_incidents, 0) || ' open incidents' AS secondarystat,
    CASE WHEN s.status = 'clean'     THEN 1.0 ELSE 0.0 END AS arc__clean,
    CASE WHEN s.status = 'anomaly'   THEN 1.0 ELSE 0.0 END AS arc__anomaly,
    CASE WHEN s.status = 'error'     THEN 1.0 ELSE 0.0 END AS arc__error,
    CASE WHEN s.status = 'never_run' THEN 1.0 ELSE 0.0 END AS arc__never_run,
    s.layer                                              AS detail__layer,
    s.source_table                                       AS detail__table,
    COALESCE(s.topic_filter, '-')                        AS detail__topic,
    COALESCE(s.last_run_id, '-')                         AS detail__last_run,
    COALESCE(to_char(s.last_checked_at, 'YYYY-MM-DD HH24:MI'), '-') AS detail__last_checked,
    COALESCE(o.open_incidents, 0)                        AS detail__open_incidents_rooted_here,
    COALESCE(im.impacting_incidents, 0)                  AS detail__open_incidents_impacting
FROM obs.v_dataset_latest_status s
LEFT JOIN open_inc o  ON o.dataset_id = s.dataset_id
LEFT JOIN impacted im ON im.dataset_id = s.dataset_id;


-- 4. Node Graph: edges --------------------------------------------------------
CREATE OR REPLACE VIEW obs.v_lineage_edges AS
SELECT
    e.edge_id::text                  AS id,
    e.source_dataset_id::text        AS source,
    e.target_dataset_id::text        AS target,
    src.layer || ' → ' || tgt.layer  AS mainstat,
    src.name                         AS detail__source,
    tgt.name                         AS detail__target
FROM obs.lineage_edges e
JOIN obs.datasets src ON src.dataset_id = e.source_dataset_id
JOIN obs.datasets tgt ON tgt.dataset_id = e.target_dataset_id;


-- 5. Incidents with readable names and drill attribution ---------------------
CREATE OR REPLACE VIEW obs.v_incident_overview AS
WITH runs AS (
    SELECT incident_id,
           min(source_run_id) AS first_run_id,
           count(*)           AS evidence_count
    FROM obs.incident_anomalies
    GROUP BY incident_id
)
SELECT
    i.incident_id,
    i.title,
    i.severity,
    CASE i.severity WHEN 'critical' THEN 4 WHEN 'high' THEN 3
                    WHEN 'medium' THEN 2 ELSE 1 END          AS severity_rank,
    i.status,
    d.name                                                   AS root_dataset,
    d.layer                                                  AS root_layer,
    i.evidence_score,
    i.occurrence_count,
    i.first_seen_at,
    i.last_seen_at,
    i.resolved_at,
    EXTRACT(EPOCH FROM (COALESCE(i.resolved_at, now()) - i.first_seen_at)) / 60.0
                                                             AS open_minutes,
    runs.first_run_id,
    COALESCE(runs.evidence_count, 0)                         AS evidence_count,
    f.fault_key,
    f.scenario                                               AS drill_scenario,
    CASE WHEN runs.first_run_id LIKE 'fault-%' THEN 'drill' ELSE 'pipeline' END AS origin,
    (SELECT count(*) FROM obs.incident_impact ii WHERE ii.incident_id = i.incident_id)
                                                             AS impacted_datasets
FROM obs.incidents i
LEFT JOIN obs.datasets d ON d.dataset_id = i.root_dataset_id
LEFT JOIN runs ON runs.incident_id = i.incident_id
LEFT JOIN obs.fault_injections f
       ON runs.first_run_id IN (f.fault_key, f.fault_key || '-etl', f.fault_key || '-recovery');


-- 6. Grafana annotations: one region per injected fault ----------------------
CREATE OR REPLACE VIEW obs.v_fault_annotations AS
SELECT
    f.injected_at                                    AS time,
    COALESCE(f.reset_at, now())                      AS time_end,
    'Fault ' || f.fault_type || ' on ' || f.dataset_name
        || ' (' || f.affected_rows || ' rows) · ' || f.status
        || COALESCE(' · ' || (f.evaluation->>'verdict'), '')  AS text,
    'fault,' || f.fault_type || ',' || f.dataset_name AS tags,
    f.fault_key
FROM obs.fault_injections f;


-- 7. Business trust signal: open incidents whose impact reaches Gold ---------
CREATE OR REPLACE VIEW obs.v_gold_trust AS
SELECT
    d.name AS gold_dataset,
    count(DISTINCT i.incident_id) FILTER (
        WHERE i.status IN ('open', 'acknowledged', 'investigating')) AS open_incidents,
    max(i.last_seen_at) FILTER (
        WHERE i.status IN ('open', 'acknowledged', 'investigating')) AS last_seen_at
FROM obs.datasets d
LEFT JOIN obs.incident_impact ii ON ii.dataset_id = d.dataset_id
LEFT JOIN obs.incidents i
       ON i.incident_id = ii.incident_id OR i.root_dataset_id = d.dataset_id
WHERE d.layer = 'gold'
GROUP BY d.name;


-- Views do not inherit table grants; make them readable for Grafana if the
-- read-only role exists (010_grafana_reader.sql).
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grafana_reader') THEN
        GRANT USAGE ON SCHEMA obs TO grafana_reader;
        GRANT SELECT ON obs.v_dataset_latest_status, obs.v_run_summary,
                        obs.v_lineage_nodes, obs.v_lineage_edges,
                        obs.v_incident_overview, obs.v_fault_annotations,
                        obs.v_gold_trust TO grafana_reader;
    END IF;
END $$;
