-- V1 may already be installed. Never silently strand unpublished events.
LOCK TABLE outbox_event IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM outbox_event WHERE status <> 'PUBLISHED') THEN
        RAISE EXCEPTION 'Resolve pending or failed events with the previous enrollment-service before migrating';
    END IF;
    IF EXISTS (SELECT FROM outbox_event) THEN
        ALTER TABLE outbox_event RENAME TO legacy_published_events;
    ELSE
        DROP TABLE outbox_event;
    END IF;
END $$;
