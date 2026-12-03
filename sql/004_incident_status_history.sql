-- ============================================================
-- Migration 004: Incident Status History
-- PostgreSQL 16+
--
-- Purpose:
-- 1. Preserve every incident creation and status transition.
-- 2. Capture actor and reason from application session settings.
-- 3. Keep the status history append-only.
--
-- Transaction management is handled by the migration runner.
-- Do not add BEGIN or COMMIT here.
-- ============================================================


-- 1. Status history table

CREATE TABLE obs.incident_status_history (
    status_history_id BIGINT GENERATED ALWAYS AS IDENTITY,

    incident_id BIGINT NOT NULL,

    previous_status TEXT,

    new_status TEXT NOT NULL,

    changed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),

    changed_by TEXT NOT NULL,

    change_reason TEXT,

    details JSONB NOT NULL DEFAULT '{}'::jsonb,

    CONSTRAINT pk_incident_status_history
        PRIMARY KEY (status_history_id),

    CONSTRAINT fk_incident_status_history_incident
        FOREIGN KEY (incident_id)
        REFERENCES obs.incidents(incident_id)
        ON DELETE RESTRICT,

    CONSTRAINT ck_status_history_previous_status
        CHECK (
            previous_status IS NULL
            OR previous_status IN (
                'open',
                'acknowledged',
                'investigating',
                'resolved',
                'suppressed'
            )
        ),

    CONSTRAINT ck_status_history_new_status
        CHECK (
            new_status IN (
                'open',
                'acknowledged',
                'investigating',
                'resolved',
                'suppressed'
            )
        ),

    CONSTRAINT ck_status_history_transition
        CHECK (
            previous_status IS NULL
            OR previous_status <> new_status
        ),

    CONSTRAINT ck_status_history_actor
        CHECK (length(btrim(changed_by)) > 0),

    CONSTRAINT ck_status_history_reason
        CHECK (
            change_reason IS NULL
            OR length(btrim(change_reason)) > 0
        ),

    CONSTRAINT ck_status_history_details
        CHECK (jsonb_typeof(details) = 'object')
);


-- 2. Query indexes

CREATE INDEX idx_status_history_incident_time
    ON obs.incident_status_history (
        incident_id,
        changed_at DESC,
        status_history_id DESC
    );

CREATE INDEX idx_status_history_new_status_time
    ON obs.incident_status_history (
        new_status,
        changed_at DESC
    );


-- 3. Backfill existing incidents.
-- This preserves an initial status snapshot if incidents
-- already exist when this migration is applied.

INSERT INTO obs.incident_status_history (
    incident_id,
    previous_status,
    new_status,
    changed_at,
    changed_by,
    change_reason,
    details
)
SELECT
    i.incident_id,
    NULL,
    i.status,
    i.created_at,
    'migration:004',
    'Initial status snapshot during migration 004',
    jsonb_build_object(
        'source', 'migration_004_backfill'
    )
FROM obs.incidents AS i;


-- 4. Automatically record incident creation and status changes.

CREATE FUNCTION obs.capture_incident_status_history()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $function$
DECLARE
    v_actor TEXT;
    v_reason TEXT;
    v_previous_status TEXT;
BEGIN
    v_actor := COALESCE(
        NULLIF(btrim(current_setting('app.actor', true)), ''),
        session_user::TEXT
    );

    v_reason := NULLIF(
        btrim(current_setting('app.change_reason', true)),
        ''
    );

    IF TG_OP = 'INSERT' THEN
        v_previous_status := NULL;
    ELSE
        IF NEW.status IS NOT DISTINCT FROM OLD.status THEN
            RETURN NEW;
        END IF;

        v_previous_status := OLD.status;
    END IF;

    INSERT INTO obs.incident_status_history (
        incident_id,
        previous_status,
        new_status,
        changed_at,
        changed_by,
        change_reason,
        details
    )
    VALUES (
        NEW.incident_id,
        v_previous_status,
        NEW.status,
        clock_timestamp(),
        v_actor,
        v_reason,
        jsonb_build_object(
            'source', 'database_trigger',
            'operation', TG_OP,
            'database_user', session_user
        )
    );

    RETURN NEW;
END;
$function$;


CREATE TRIGGER trg_incidents_status_history
AFTER INSERT OR UPDATE OF status
ON obs.incidents
FOR EACH ROW
EXECUTE FUNCTION obs.capture_incident_status_history();


-- 5. Protect the audit history from UPDATE and DELETE.

CREATE FUNCTION obs.reject_incident_status_history_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $function$
BEGIN
    RAISE EXCEPTION
        'obs.incident_status_history is append-only: % is not allowed',
        TG_OP;

    RETURN NULL;
END;
$function$;


CREATE TRIGGER trg_status_history_no_row_mutation
BEFORE UPDATE OR DELETE
ON obs.incident_status_history
FOR EACH ROW
EXECUTE FUNCTION obs.reject_incident_status_history_mutation();


CREATE TRIGGER trg_status_history_no_truncate
BEFORE TRUNCATE
ON obs.incident_status_history
FOR EACH STATEMENT
EXECUTE FUNCTION obs.reject_incident_status_history_mutation();


-- End of Migration 004
