SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- See the README's migration story: a release without the aggregate columns
-- serializes lifecycle with the legacy guards this one deleted, so a rollback
-- is a redeploy of that release after this down migration.
CREATE OR REPLACE FUNCTION public.set_sandbox_updated_at() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.updated_at IS DISTINCT FROM OLD.updated_at THEN
        RETURN NEW;
    END IF;

    IF (to_jsonb(NEW) - ARRAY['updated_at', 'last_used_at', 'last_access_at', 'last_command_at', 'next_auto_event_at'])
       IS DISTINCT FROM (to_jsonb(OLD) - ARRAY['updated_at', 'last_used_at', 'last_access_at', 'last_command_at', 'next_auto_event_at']) THEN
        NEW.updated_at := NOW();
    ELSE
        NEW.updated_at := OLD.updated_at;
    END IF;

    RETURN NEW;
END;
$$;
DROP FUNCTION IF EXISTS public.sandbox_lifecycle_generation_floor(UUID);
DROP FUNCTION IF EXISTS public.sandbox_lifecycle_fence_assert(UUID, BIGINT);
ALTER TABLE sandboxes
    -- squawk-ignore ban-drop-constraint
    DROP CONSTRAINT IF EXISTS sandboxes_last_outcome_check,
    -- squawk-ignore ban-drop-constraint
    DROP CONSTRAINT IF EXISTS sandboxes_open_op_check,
    -- squawk-ignore ban-drop-constraint
    DROP CONSTRAINT IF EXISTS sandboxes_lifecycle_epoch_check,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS hold_reason,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS last_outcome_at,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS last_outcome,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS op_join,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS op_key_epoch,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS op_key,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS op_deadline,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS op_opened_at,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS op_origin,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS op_owner,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS op_kind,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS lifecycle_epoch;
