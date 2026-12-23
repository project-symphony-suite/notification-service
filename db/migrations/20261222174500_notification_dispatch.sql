-- migrate:up
-- The notification row doubles as an inbox key and a durable dispatch job.
CREATE TABLE notifications (
    event_id uuid CONSTRAINT notifications_pk PRIMARY KEY,
    event_type text NOT NULL CONSTRAINT notification_event_type CHECK (event_type IN
        ('booking.created', 'booking.cancelled', 'payment.authorized', 'payment.failed')),
    customer_user_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    status text NOT NULL DEFAULT 'pending' CONSTRAINT notification_status
        CHECK (status IN ('pending', 'queued', 'sent', 'dead')),
    attempts integer NOT NULL DEFAULT 0 CONSTRAINT notification_attempts_count CHECK (attempts BETWEEN 0 AND 3),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    receipt text,
    CONSTRAINT notification_sent_receipt CHECK ((status = 'sent') = (receipt IS NOT NULL))
);
CREATE INDEX notifications_due ON notifications(next_attempt_at) WHERE status = 'pending';

CREATE TABLE notification_attempts (
    event_id uuid NOT NULL CONSTRAINT attempt_notification REFERENCES notifications(event_id),
    attempt integer NOT NULL CONSTRAINT attempt_number CHECK (attempt BETWEEN 1 AND 3),
    attempted_at timestamptz NOT NULL DEFAULT now(),
    outcome text NOT NULL CONSTRAINT attempt_outcome CHECK (outcome IN ('sent','retry','dead')),
    CONSTRAINT notification_attempt_pk PRIMARY KEY (event_id, attempt)
);

-- migrate:down
DROP TABLE notification_attempts;
DROP TABLE notifications;
