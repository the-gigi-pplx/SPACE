SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

DROP TRIGGER sandboxes_clear_command_ready_pending ON public.sandboxes;
CREATE TRIGGER sandboxes_clear_command_ready_pending BEFORE UPDATE ON public.sandboxes FOR EACH ROW EXECUTE FUNCTION public.sandboxes_clear_command_ready_pending();

DROP TRIGGER sandboxes_clear_evacuation_restore_target ON public.sandboxes;
CREATE TRIGGER sandboxes_clear_evacuation_restore_target BEFORE UPDATE ON public.sandboxes FOR EACH ROW EXECUTE FUNCTION public.sandboxes_clear_evacuation_restore_target();

DROP TRIGGER sandboxes_clear_restore_lease ON public.sandboxes;
CREATE TRIGGER sandboxes_clear_restore_lease BEFORE UPDATE ON public.sandboxes FOR EACH ROW EXECUTE FUNCTION public.sandboxes_clear_restore_lease();

DROP TRIGGER sandboxes_lifecycle_changed_at ON public.sandboxes;
CREATE TRIGGER sandboxes_lifecycle_changed_at BEFORE UPDATE ON public.sandboxes FOR EACH ROW EXECUTE FUNCTION public.sandboxes_touch_lifecycle_changed_at();

DROP TRIGGER sandboxes_set_updated_at ON public.sandboxes;
CREATE TRIGGER sandboxes_set_updated_at BEFORE UPDATE ON public.sandboxes FOR EACH ROW EXECUTE FUNCTION public.set_sandbox_updated_at();

DROP FUNCTION public.sandboxes_touch_updated_at();
