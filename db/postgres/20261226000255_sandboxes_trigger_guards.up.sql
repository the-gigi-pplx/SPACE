SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- The five BEFORE UPDATE triggers on sandboxes ran a PL/pgSQL function on
-- every update, and set_sandbox_updated_at built two jsonb copies of the whole
-- row, which the aggregate's op_* and execution_* columns (20261224014306,
-- 20261224014309) made much wider, to tell whether a column other than the
-- bookkeeping ones changed. Each trigger now has a WHEN clause with the exact
-- condition under which its function changes NEW, so an update that doesn't
-- meet it (an op open or close, an execution write) calls no function at all.
-- WHEN in a BEFORE trigger is evaluated just before the function would run,
-- on NEW as the earlier triggers left it, so the guards keep each function's
-- behavior. The names and so the firing order (alphabetical) don't change.
--
-- updated_at: advanced to NOW() when the update leaves updated_at as it was
-- and changes any column other than updated_at, the activity stamps
-- (last_used_at, last_access_at, last_command_at, next_auto_event_at) and
-- the aggregate's columns (lifecycle_epoch, op_*, last_outcome*,
-- hold_reason, execution_*, stopped_residue_k8s_node_names,
-- superseded_below_generation, replaced_generations): the columns
-- set_sandbox_updated_at left out of its jsonb comparison, now a row
-- comparison of the rest. A column added later must be added to this list
-- (pplx-space-sandbox-store's trigger test checks the catalog against it).
-- set_sandbox_updated_at stays for the down migration.
CREATE FUNCTION public.sandboxes_touch_updated_at() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    NEW.updated_at := NOW();
    RETURN NEW;
END;
$$;

DROP TRIGGER sandboxes_clear_command_ready_pending ON public.sandboxes;
CREATE TRIGGER sandboxes_clear_command_ready_pending BEFORE UPDATE ON public.sandboxes
    FOR EACH ROW
    WHEN (NEW.command_ready_pending
          AND NEW.lifecycle IS DISTINCT FROM OLD.lifecycle
          AND LOWER(TRIM(NEW.lifecycle)) <> 'started')
    EXECUTE FUNCTION public.sandboxes_clear_command_ready_pending();

DROP TRIGGER sandboxes_clear_evacuation_restore_target ON public.sandboxes;
CREATE TRIGGER sandboxes_clear_evacuation_restore_target BEFORE UPDATE ON public.sandboxes
    FOR EACH ROW
    WHEN ((NEW.lifecycle IS DISTINCT FROM OLD.lifecycle
           AND NEW.lifecycle NOT IN ('suspending', 'suspended', 'restoring'))
          OR (NEW.evacuation_restore_target IS NULL
              AND (NEW.restore_attempt_count IS DISTINCT FROM 0
                   OR NEW.next_restore_attempt_at IS NOT NULL)))
    EXECUTE FUNCTION public.sandboxes_clear_evacuation_restore_target();

DROP TRIGGER sandboxes_clear_restore_lease ON public.sandboxes;
CREATE TRIGGER sandboxes_clear_restore_lease BEFORE UPDATE ON public.sandboxes
    FOR EACH ROW
    WHEN (NEW.preserve_local_artifact_on_restore_failure
          AND LOWER(TRIM(NEW.lifecycle)) <> 'restoring')
    EXECUTE FUNCTION public.sandboxes_clear_restore_lease();

DROP TRIGGER sandboxes_lifecycle_changed_at ON public.sandboxes;
CREATE TRIGGER sandboxes_lifecycle_changed_at BEFORE UPDATE ON public.sandboxes
    FOR EACH ROW
    WHEN (NEW.lifecycle IS DISTINCT FROM OLD.lifecycle)
    EXECUTE FUNCTION public.sandboxes_touch_lifecycle_changed_at();

DROP TRIGGER sandboxes_set_updated_at ON public.sandboxes;
CREATE TRIGGER sandboxes_set_updated_at BEFORE UPDATE ON public.sandboxes
    FOR EACH ROW
    WHEN (NEW.updated_at IS NOT DISTINCT FROM OLD.updated_at
          AND ROW(
        NEW.id, NEW.name, NEW.user_id, NEW.org_id, NEW.created_at, NEW.managed_by,
        NEW.lifecycle, NEW.placement, NEW.active_node_id, NEW.target_node_id,
        NEW.placement_changed_at, NEW.template_id, NEW.content_hash, NEW.env, NEW.metadata,
        NEW.auto_lifecycle_json, NEW.auto_lifecycle_state_json, NEW.vcpu, NEW.memory_mib,
        NEW.disk_mib, NEW.network_policy_override_json, NEW.network_policy_generation,
        NEW.snapshots_enabled_desired, NEW.lifecycle_changed_at,
        NEW.evacuation_restore_target, NEW.current_local_artifact_id,
        NEW.current_local_artifact_kind, NEW.current_local_artifact_origin,
        NEW.command_ready_pending, NEW.restore_attempt_count, NEW.next_restore_attempt_at,
        NEW.volume_encryption, NEW.preserve_local_artifact_on_restore_failure,
        NEW.disk_io_max_operations_per_sec, NEW.disk_io_max_bandwidth_mib_per_sec,
        NEW.egress_profiles, NEW.activating_client_id, NEW.last_external_stopped_at,
        NEW.last_external_activated_at, NEW.tenant_id, NEW.guest_config_override,
        NEW.guest_config_generation, NEW.guest_config_applied_generation,
        NEW.guest_config_apply_state, NEW.guest_config_apply_error,
        NEW.guest_config_service_generation, NEW.guest_capabilities,
        NEW.next_policy_escalation_expires_at
          ) IS DISTINCT FROM ROW(
        OLD.id, OLD.name, OLD.user_id, OLD.org_id, OLD.created_at, OLD.managed_by,
        OLD.lifecycle, OLD.placement, OLD.active_node_id, OLD.target_node_id,
        OLD.placement_changed_at, OLD.template_id, OLD.content_hash, OLD.env, OLD.metadata,
        OLD.auto_lifecycle_json, OLD.auto_lifecycle_state_json, OLD.vcpu, OLD.memory_mib,
        OLD.disk_mib, OLD.network_policy_override_json, OLD.network_policy_generation,
        OLD.snapshots_enabled_desired, OLD.lifecycle_changed_at,
        OLD.evacuation_restore_target, OLD.current_local_artifact_id,
        OLD.current_local_artifact_kind, OLD.current_local_artifact_origin,
        OLD.command_ready_pending, OLD.restore_attempt_count, OLD.next_restore_attempt_at,
        OLD.volume_encryption, OLD.preserve_local_artifact_on_restore_failure,
        OLD.disk_io_max_operations_per_sec, OLD.disk_io_max_bandwidth_mib_per_sec,
        OLD.egress_profiles, OLD.activating_client_id, OLD.last_external_stopped_at,
        OLD.last_external_activated_at, OLD.tenant_id, OLD.guest_config_override,
        OLD.guest_config_generation, OLD.guest_config_applied_generation,
        OLD.guest_config_apply_state, OLD.guest_config_apply_error,
        OLD.guest_config_service_generation, OLD.guest_capabilities,
        OLD.next_policy_escalation_expires_at
          ))
    EXECUTE FUNCTION public.sandboxes_touch_updated_at();
