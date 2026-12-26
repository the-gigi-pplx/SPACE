SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Back to the five guarded triggers of 20261226000255 and 20261226000301.
DROP TRIGGER sandboxes_before_update ON public.sandboxes;

CREATE TRIGGER sandboxes_clear_command_ready_pending BEFORE UPDATE ON public.sandboxes
    FOR EACH ROW
    WHEN (NEW.command_ready_pending
          AND NEW.lifecycle IS DISTINCT FROM OLD.lifecycle
          AND LOWER(TRIM(NEW.lifecycle)) <> 'started')
    EXECUTE FUNCTION public.sandboxes_clear_command_ready_pending();

CREATE TRIGGER sandboxes_clear_evacuation_restore_target BEFORE UPDATE ON public.sandboxes
    FOR EACH ROW
    WHEN ((NEW.lifecycle IS DISTINCT FROM OLD.lifecycle
           AND NEW.lifecycle NOT IN ('suspending', 'suspended', 'restoring'))
          OR (NEW.evacuation_restore_target IS NULL
              AND (NEW.restore_attempt_count IS DISTINCT FROM 0
                   OR NEW.next_restore_attempt_at IS NOT NULL)))
    EXECUTE FUNCTION public.sandboxes_clear_evacuation_restore_target();

CREATE TRIGGER sandboxes_clear_restore_lease BEFORE UPDATE ON public.sandboxes
    FOR EACH ROW
    WHEN (NEW.preserve_local_artifact_on_restore_failure
          AND LOWER(TRIM(NEW.lifecycle)) <> 'restoring')
    EXECUTE FUNCTION public.sandboxes_clear_restore_lease();

CREATE TRIGGER sandboxes_lifecycle_changed_at BEFORE UPDATE ON public.sandboxes
    FOR EACH ROW
    WHEN (NEW.lifecycle IS DISTINCT FROM OLD.lifecycle)
    EXECUTE FUNCTION public.sandboxes_touch_lifecycle_changed_at();

CREATE TRIGGER sandboxes_set_updated_at BEFORE UPDATE ON public.sandboxes
    FOR EACH ROW
    WHEN (NEW.updated_at IS NOT DISTINCT FROM OLD.updated_at)
    EXECUTE FUNCTION public.sandboxes_touch_updated_at_if_changed();

DROP FUNCTION public.sandboxes_before_update();
