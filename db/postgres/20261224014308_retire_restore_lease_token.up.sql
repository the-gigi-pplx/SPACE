SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- The lifecycle aggregate (the sandbox row's epoch and open operation)
-- replaced the restore lease and the restore dispatch fence: a restore owns
-- its row by the epoch its operation opened at, a memory drop seals a
-- suspended row with an operation of its own, and a takeover bumps the
-- epoch. Nothing reads or writes these columns any more, so they go.
--
-- A contract step: it ships once no binary that still reads them runs. The
-- trigger function keeps the one job left to it, clearing the fork restore's
-- preservation flag when the row leaves restoring.
CREATE OR REPLACE FUNCTION public.sandboxes_clear_restore_lease() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF LOWER(TRIM(NEW.lifecycle)) <> 'restoring' THEN
        NEW.preserve_local_artifact_on_restore_failure := FALSE;
    END IF;
    RETURN NEW;
END;
$$;

ALTER TABLE sandboxes
    -- squawk-ignore ban-drop-constraint
    DROP CONSTRAINT sandboxes_restore_lease_pair,
    -- squawk-ignore ban-drop-column
    DROP COLUMN restore_lease_expires_at,
    -- squawk-ignore ban-drop-column
    DROP COLUMN restore_lease_token;

ALTER TABLE sandbox_k8s_executions
    -- squawk-ignore ban-drop-constraint
    DROP CONSTRAINT sandbox_k8s_executions_restore_dispatch_fence_check,
    -- squawk-ignore ban-drop-column
    DROP COLUMN restore_dispatch_fence_token,
    -- squawk-ignore ban-drop-column
    DROP COLUMN restore_dispatch_fence_expires_at;
