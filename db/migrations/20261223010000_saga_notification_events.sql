-- migrate:up
-- Expand the allowlist before deploying workers that accept saga outcomes.
ALTER TABLE notifications DROP CONSTRAINT notification_event_type,
    ADD CONSTRAINT notification_event_type CHECK (event_type IN (
        'booking.created', 'booking.cancelled', 'booking.confirmed', 'booking.expired',
        'payment.authorized', 'payment.failed', 'payment.voided'
    ));

-- migrate:down
-- Refuse rollback if it would invalidate stored saga records.
ALTER TABLE notifications DROP CONSTRAINT notification_event_type,
    ADD CONSTRAINT notification_event_type CHECK (event_type IN (
        'booking.created', 'booking.cancelled', 'payment.authorized', 'payment.failed'
    ));
