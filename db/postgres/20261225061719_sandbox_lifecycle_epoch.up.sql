SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- The sandbox's lifecycle epoch: the version of the sandbox aggregate
-- (docs/transmuter/c2-replace). pplx-space-sandbox-store's lifecycle steps
-- read it and compare it in the same guarded UPDATE that writes the step, so
-- it is the fence: a step that names an older epoch matches nothing.
--
-- A new row and every existing row start at 1, the create's epoch, so a
-- sandbox's first execution keeps generation 1. ADD COLUMN with a constant
-- default rewrites nothing. No index reads the column, so a write that
-- changes it can still be a HOT update.
ALTER TABLE sandboxes
    ADD COLUMN lifecycle_epoch BIGINT NOT NULL DEFAULT 1;

-- Bump the epoch in the same UPDATE whenever the lifecycle or the restore
-- operation (its lease token) changes. This decides nothing and refuses
-- nothing: it only records that the aggregate moved, for every writer,
-- including a release that doesn't know the column. Only the trigger moves
-- the epoch: a value a writer sets itself is replaced.
CREATE OR REPLACE FUNCTION public.sandboxes_touch_lifecycle_changed_at() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.lifecycle IS DISTINCT FROM OLD.lifecycle THEN
        NEW.lifecycle_changed_at := NOW();
    END IF;
    IF NEW.lifecycle IS DISTINCT FROM OLD.lifecycle
       OR NEW.restore_lease_token IS DISTINCT FROM OLD.restore_lease_token THEN
        NEW.lifecycle_epoch := OLD.lifecycle_epoch + 1;
    ELSE
        NEW.lifecycle_epoch := OLD.lifecycle_epoch;
    END IF;
    RETURN NEW;
END;
$$;
