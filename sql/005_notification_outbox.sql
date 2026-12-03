-- ============================================================
-- Migration 005: Notification Outbox
-- PostgreSQL 16+
--
-- Purpose:
-- 1. Store notification events before external delivery.
-- 2. Support retry, backoff scheduling and worker locking.
-- 3. Prevent duplicate notification creation.
-- 4. Support Telegram delivery without storing bot credentials.
--
-- The application is responsible for delivery and retries.
-- This migration does not send Telegram messages.
--
-- Transaction management is handled by the migration runner.
-- Do not add BEGIN or COMMIT here.
-- ============================================================


CREATE TABLE obs.notification_outbox (
    notification_id BIGINT GENERATED ALWAYS AS IDENTITY,

    incident_id BIGINT NOT NULL,

    channel TEXT NOT NULL DEFAULT 'telegram',

    event_type TEXT NOT NULL,

    recipient_key TEXT NOT NULL,

    idempotency_key TEXT NOT NULL,

    payload JSONB NOT NULL DEFAULT '{}'::jsonb,

    status TEXT NOT NULL DEFAULT 'pending',

    attempt_count INTEGER NOT NULL DEFAULT 0,

    max_attempts INTEGER NOT NULL DEFAULT 5,

    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    locked_at TIMESTAMPTZ,

    locked_by TEXT,

    sent_at TIMESTAMPTZ,

    last_error TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT pk_notification_outbox
        PRIMARY KEY (notification_id),

    CONSTRAINT fk_notification_outbox_incident
        FOREIGN KEY (incident_id)
        REFERENCES obs.incidents(incident_id)
        ON DELETE RESTRICT,

    CONSTRAINT uq_notification_outbox_idempotency
        UNIQUE (channel, idempotency_key),

    CONSTRAINT ck_notification_outbox_channel
        CHECK (channel = 'telegram'),

    CONSTRAINT ck_notification_outbox_event_type
        CHECK (length(btrim(event_type)) > 0),

    CONSTRAINT ck_notification_outbox_recipient
        CHECK (length(btrim(recipient_key)) > 0),

    CONSTRAINT ck_notification_outbox_idempotency
        CHECK (idempotency_key ~ '^[0-9a-f]{64}$'),

    CONSTRAINT ck_notification_outbox_payload
        CHECK (jsonb_typeof(payload) = 'object'),

    CONSTRAINT ck_notification_outbox_status
        CHECK (
            status IN (
                'pending',
                'processing',
                'sent',
                'dead',
                'cancelled'
            )
        ),

    CONSTRAINT ck_notification_outbox_attempt_count
        CHECK (attempt_count >= 0),

    CONSTRAINT ck_notification_outbox_max_attempts
        CHECK (max_attempts > 0),

    CONSTRAINT ck_notification_outbox_attempt_limit
        CHECK (attempt_count <= max_attempts),

    CONSTRAINT ck_notification_outbox_lock_state
        CHECK (
            (
                status = 'processing'
                AND locked_at IS NOT NULL
                AND locked_by IS NOT NULL
                AND length(btrim(locked_by)) > 0
            )
            OR
            (
                status <> 'processing'
                AND locked_at IS NULL
                AND locked_by IS NULL
            )
        ),

    CONSTRAINT ck_notification_outbox_sent_time
        CHECK (
            (status = 'sent' AND sent_at IS NOT NULL)
            OR
            (status <> 'sent' AND sent_at IS NULL)
        )
);


-- 1. Efficient retrieval of notifications ready for delivery.

CREATE INDEX idx_notification_outbox_pending
    ON obs.notification_outbox (
        available_at,
        created_at,
        notification_id
    )
    WHERE status = 'pending';


-- 2. Locate processing messages for stale-lock recovery.

CREATE INDEX idx_notification_outbox_processing
    ON obs.notification_outbox (
        locked_at
    )
    WHERE status = 'processing';


-- 3. Retrieve notification history for an incident.

CREATE INDEX idx_notification_outbox_incident
    ON obs.notification_outbox (
        incident_id,
        created_at DESC
    );


-- 4. Document intended operational use.

COMMENT ON TABLE obs.notification_outbox IS
    'Transactional notification queue with idempotency, retry scheduling and worker locking.';

COMMENT ON COLUMN obs.notification_outbox.recipient_key IS
    'Logical recipient reference or destination identifier; never store bot tokens here.';

COMMENT ON COLUMN obs.notification_outbox.idempotency_key IS
    'SHA-256 key used to prevent duplicate notification creation.';

COMMENT ON COLUMN obs.notification_outbox.payload IS
    'Immutable-at-creation notification content snapshot; delivery metadata may be stored separately.';

COMMENT ON COLUMN obs.notification_outbox.available_at IS
    'Earliest time at which a pending notification can be claimed for delivery.';

COMMENT ON COLUMN obs.notification_outbox.locked_by IS
    'Identifier of the worker currently processing this notification.';


-- End of Migration 005
