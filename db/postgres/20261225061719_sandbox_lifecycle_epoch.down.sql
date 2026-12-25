SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Back to the baseline trigger body, then drop the column. A release that
-- reads the epoch must be gone first.
CREATE OR REPLACE FUNCTION public.sandboxes_touch_lifecycle_changed_at() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.lifecycle IS DISTINCT FROM OLD.lifecycle THEN
        NEW.lifecycle_changed_at := NOW();
    END IF;
    RETURN NEW;
END;
$$;

ALTER TABLE sandboxes
    DROP COLUMN lifecycle_epoch;
