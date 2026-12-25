SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Nullable columns with no default change the catalog only; the CHECKs are
-- NOT VALID so adding them doesn't scan the tables. Every row comes back with
-- no restore lease and no dispatch fence, which both satisfy.
ALTER TABLE sandbox_k8s_executions
    ADD COLUMN restore_dispatch_fence_token UUID,
    ADD COLUMN restore_dispatch_fence_expires_at TIMESTAMPTZ,
    ADD CONSTRAINT sandbox_k8s_executions_restore_dispatch_fence_check
        CHECK (
            (restore_dispatch_fence_token IS NULL)
                = (restore_dispatch_fence_expires_at IS NULL)
        ) NOT VALID;

ALTER TABLE sandboxes
    ADD COLUMN restore_lease_expires_at TIMESTAMPTZ,
    ADD COLUMN restore_lease_token UUID,
    ADD CONSTRAINT sandboxes_restore_lease_pair
        CHECK ((restore_lease_expires_at IS NULL) = (restore_lease_token IS NULL)) NOT VALID;

CREATE OR REPLACE FUNCTION public.sandboxes_clear_restore_lease() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF LOWER(TRIM(NEW.lifecycle)) <> 'restoring' THEN
        IF NOT (
            LOWER(TRIM(NEW.lifecycle)) = 'suspended'
            AND LOWER(TRIM(OLD.lifecycle)) = 'suspended'
        ) THEN
            NEW.restore_lease_expires_at := NULL;
            NEW.restore_lease_token := NULL;
        END IF;
        NEW.preserve_local_artifact_on_restore_failure := FALSE;
    END IF;
    RETURN NEW;
END;
$$;
