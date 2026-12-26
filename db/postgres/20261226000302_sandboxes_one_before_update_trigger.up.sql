SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- sandboxes had five BEFORE UPDATE triggers, each behind a WHEN
-- (20261226000255, 20261226000301). Postgres compiles every row trigger's
-- WHEN once per statement execution, so each single-row UPDATE of sandboxes
-- paid five WHEN compiles and five trigger checks even when none fired. One
-- unguarded trigger replaces them: its function runs the five bodies in the
-- order Postgres fired the triggers (by name), each under its old WHEN, and
-- PL/pgSQL caches its plans for the session. The behavior doesn't change.
-- The old functions stay for the down migration.
-- Each block is labeled with the trigger it replaces, which comments
-- elsewhere still cite. A column added to sandboxes must be added to the
-- updated_at comparison (pplx-space-sandbox-store's trigger test checks the
-- catalog against it).
CREATE FUNCTION public.sandboxes_before_update() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    -- sandboxes_clear_command_ready_pending: only started carries a
    -- meaningful pending-readiness flag, so a move to another lifecycle
    -- clears it.
    IF NEW.command_ready_pending
       AND NEW.lifecycle IS DISTINCT FROM OLD.lifecycle
       AND LOWER(TRIM(NEW.lifecycle)) <> 'started'
    THEN
        NEW.command_ready_pending := FALSE;
    END IF;

    -- sandboxes_clear_evacuation_restore_target: a move out of suspend and
    -- restore clears the evacuation target, and no target clears the restore
    -- attempt counters.
    IF NEW.lifecycle IS DISTINCT FROM OLD.lifecycle
       AND NEW.lifecycle NOT IN ('suspending', 'suspended', 'restoring') THEN
        NEW.evacuation_restore_target := NULL;
    END IF;
    IF NEW.evacuation_restore_target IS NULL
       AND (NEW.restore_attempt_count IS DISTINCT FROM 0
            OR NEW.next_restore_attempt_at IS NOT NULL) THEN
        NEW.restore_attempt_count := 0;
        NEW.next_restore_attempt_at := NULL;
    END IF;

    -- sandboxes_clear_restore_lease: the restore-failure preservation flag
    -- holds only while restoring.
    IF NEW.preserve_local_artifact_on_restore_failure
       AND LOWER(TRIM(NEW.lifecycle)) <> 'restoring' THEN
        NEW.preserve_local_artifact_on_restore_failure := FALSE;
    END IF;

    -- sandboxes_lifecycle_changed_at: stamp a lifecycle change.
    IF NEW.lifecycle IS DISTINCT FROM OLD.lifecycle THEN
        NEW.lifecycle_changed_at := NOW();
    END IF;

    -- sandboxes_set_updated_at: updated_at advances to NOW() when the update
    -- leaves it as it was and changes any column other than updated_at, the
    -- activity stamps (last_used_at, last_access_at, last_command_at,
    -- next_auto_event_at) and the aggregate's bookkeeping (lifecycle_epoch,
    -- op_*, last_outcome*, hold_reason).
    IF NEW.updated_at IS NOT DISTINCT FROM OLD.updated_at THEN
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
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER sandboxes_clear_command_ready_pending ON public.sandboxes;
DROP TRIGGER sandboxes_clear_evacuation_restore_target ON public.sandboxes;
DROP TRIGGER sandboxes_clear_restore_lease ON public.sandboxes;
DROP TRIGGER sandboxes_lifecycle_changed_at ON public.sandboxes;
DROP TRIGGER sandboxes_set_updated_at ON public.sandboxes;
CREATE TRIGGER sandboxes_before_update BEFORE UPDATE ON public.sandboxes
    FOR EACH ROW
    EXECUTE FUNCTION public.sandboxes_before_update();
