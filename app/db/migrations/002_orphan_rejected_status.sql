-- 002_orphan_rejected_status.sql
-- Add 'REJECTED' to orphan_events.status so parked orphans that fail domain
-- validation upon parent arrival (e.g., duplicate void or over-return)
-- transition cleanly to REJECTED rather than EXPIRED_FOR_REVIEW.

DO $$
DECLARE
    constraint_name TEXT;
BEGIN
    SELECT c.conname INTO constraint_name
    FROM pg_constraint c
    JOIN pg_class t ON c.conrelid = t.oid
    WHERE t.relname = 'orphan_events'
      AND c.contype = 'c'
      AND pg_get_constraintdef(c.oid) LIKE '%PENDING_PARENT%';

    IF constraint_name IS NOT NULL THEN
        EXECUTE format('ALTER TABLE orphan_events DROP CONSTRAINT %I', constraint_name);
    END IF;
END $$;

ALTER TABLE orphan_events
    ADD CONSTRAINT orphan_events_status_check
    CHECK (status IN ('PENDING_PARENT', 'RESOLVED', 'EXPIRED_FOR_REVIEW', 'REJECTED'));
