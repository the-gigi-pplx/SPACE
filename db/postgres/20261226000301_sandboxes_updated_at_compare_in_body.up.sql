SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- sandboxes_set_updated_at's WHEN (20261226000255) compared 48 columns of
-- NEW and OLD. Postgres compiles a trigger's WHEN once per statement
-- execution, so every single-row UPDATE of sandboxes paid that compile even
-- when the trigger didn't fire. The comparison moves into the function body,
-- whose plan PL/pgSQL caches for the session; the WHEN keeps only the
-- updated_at check. The behavior doesn't change: updated_at advances to
-- NOW() when the update leaves updated_at as it was and changes any column
-- other than updated_at, the activity stamps (last_used_at, last_access_at,
-- last_command_at, next_auto_event_at) and the aggregate's bookkeeping
-- (lifecycle_epoch, op_*, last_outcome*, hold_reason). A column added later
-- must be added to this comparison (pplx-space-sandbox-store's trigger test
-- checks the catalog against it).
CREATE FUNCTION public.sandboxes_touch_updated_at_if_changed() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF ROW(
            NEW.id, NEW.name, NEW.user_id, NEW.org_id, NEW.created_at, NEW.managed_by,
            NEW.lifecycle, NEW.placement, NEW.active_node_id, NEW.target_node_id,
            NEW.placement_changed_at, NEW.template_id, NEW.content_hash, NEW.env,
            NEW.metadata, NEW.auto_lifecycle_json, NEW.auto_lifecycle_state_json,
            NEW.vcpu, NEW.memory_mib, NEW.disk_mib, NEW.network_policy_override_json,
            NEW.network_policy_generation, NEW.snapshots_enabled_desired,
            NEW.lifecycle_changed_at, NEW.evacuation_restore_target,
            NEW.current_local_artifact_id, NEW.current_local_artifact_kind,
            NEW.current_local_artifact_origin, NEW.command_ready_pending,
            NEW.restore_attempt_count, NEW.next_restore_attempt_at,
            NEW.volume_encryption, NEW.preserve_local_artifact_on_restore_failure,
            NEW.disk_io_max_operations_per_sec, NEW.disk_io_max_bandwidth_mib_per_sec,
            NEW.egress_profiles, NEW.activating_client_id,
            NEW.last_external_stopped_at, NEW.last_external_activated_at,
            NEW.tenant_id, NEW.guest_config_override, NEW.guest_config_generation,
            NEW.guest_config_applied_generation, NEW.guest_config_apply_state,
            NEW.guest_config_apply_error, NEW.guest_config_service_generation,
            NEW.guest_capabilities, NEW.next_policy_escalation_expires_at
       ) IS DISTINCT FROM ROW(
            OLD.id, OLD.name, OLD.user_id, OLD.org_id, OLD.created_at, OLD.managed_by,
            OLD.lifecycle, OLD.placement, OLD.active_node_id, OLD.target_node_id,
            OLD.placement_changed_at, OLD.template_id, OLD.content_hash, OLD.env,
            OLD.metadata, OLD.auto_lifecycle_json, OLD.auto_lifecycle_state_json,
            OLD.vcpu, OLD.memory_mib, OLD.disk_mib, OLD.network_policy_override_json,
            OLD.network_policy_generation, OLD.snapshots_enabled_desired,
            OLD.lifecycle_changed_at, OLD.evacuation_restore_target,
            OLD.current_local_artifact_id, OLD.current_local_artifact_kind,
            OLD.current_local_artifact_origin, OLD.command_ready_pending,
            OLD.restore_attempt_count, OLD.next_restore_attempt_at,
            OLD.volume_encryption, OLD.preserve_local_artifact_on_restore_failure,
            OLD.disk_io_max_operations_per_sec, OLD.disk_io_max_bandwidth_mib_per_sec,
            OLD.egress_profiles, OLD.activating_client_id,
            OLD.last_external_stopped_at, OLD.last_external_activated_at,
            OLD.tenant_id, OLD.guest_config_override, OLD.guest_config_generation,
            OLD.guest_config_applied_generation, OLD.guest_config_apply_state,
            OLD.guest_config_apply_error, OLD.guest_config_service_generation,
            OLD.guest_capabilities, OLD.next_policy_escalation_expires_at
       ) THEN
        NEW.updated_at := NOW();
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER sandboxes_set_updated_at ON public.sandboxes;
CREATE TRIGGER sandboxes_set_updated_at BEFORE UPDATE ON public.sandboxes
    FOR EACH ROW
    WHEN (NEW.updated_at IS NOT DISTINCT FROM OLD.updated_at)
    EXECUTE FUNCTION public.sandboxes_touch_updated_at_if_changed();
