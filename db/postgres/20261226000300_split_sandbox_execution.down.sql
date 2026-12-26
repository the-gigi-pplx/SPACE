SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '30s';

-- Moves the execution columns back onto sandboxes and drops the child.
-- squawk-ignore adding-field-with-default, constraint-missing-not-valid
ALTER TABLE sandboxes
    ADD COLUMN execution_generation BIGINT,
    ADD COLUMN execution_active BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN execution_pod_name TEXT,
    ADD COLUMN execution_pod_namespace TEXT,
    ADD COLUMN execution_pod_uid TEXT,
    ADD COLUMN execution_pod_ip INET,
    ADD COLUMN execution_k8s_node_name TEXT,
    ADD COLUMN execution_state TEXT,
    ADD COLUMN execution_created_at TIMESTAMPTZ,
    ADD COLUMN execution_updated_at TIMESTAMPTZ,
    ADD COLUMN execution_terminated_at TIMESTAMPTZ,
    ADD COLUMN execution_activation_attempt_id UUID,
    ADD COLUMN execution_activation_attempt_expires_at TIMESTAMPTZ,
    ADD COLUMN execution_activation_attempt_target_state TEXT,
    ADD COLUMN execution_route_activation_id UUID,
    ADD COLUMN execution_pod_materialized_at TIMESTAMPTZ,
    ADD COLUMN execution_runtime_upgrade_operation_id UUID,
    ADD COLUMN execution_runtime_upgrade_target_environment_ref TEXT,
    ADD COLUMN execution_runtime_upgrade_authorization_id TEXT,
    ADD COLUMN stopped_residue_k8s_node_names TEXT[] NOT NULL DEFAULT '{}',
    ADD COLUMN superseded_below_generation BIGINT,
    ADD COLUMN replaced_generations BIGINT[] NOT NULL DEFAULT '{}',
    -- An execution exists with its identity, or not at all.
    ADD CONSTRAINT sandboxes_execution_identity_check CHECK (
        (execution_generation IS NULL) = (execution_pod_name IS NULL)
        AND (execution_generation IS NULL) = (execution_pod_namespace IS NULL)
        AND (execution_generation IS NULL) = (execution_state IS NULL)
        AND (execution_generation IS NULL) = (execution_created_at IS NULL)
        AND (execution_generation IS NULL) = (execution_updated_at IS NULL)
        AND (execution_generation IS NOT NULL OR NOT execution_active)
    ) NOT VALID,
    ADD CONSTRAINT sandboxes_execution_runtime_upgrade_target_check CHECK (
        execution_runtime_upgrade_target_environment_ref ~ '^(sha256|blake3):[0-9a-f]{64}$'
    ) NOT VALID,
    ADD CONSTRAINT sandboxes_execution_runtime_upgrade_authorization_id_check CHECK (
        octet_length(execution_runtime_upgrade_authorization_id) BETWEEN 1 AND 256
        AND execution_runtime_upgrade_authorization_id ~ '^[!-~]([ -~]*[!-~])?$'
    ) NOT VALID,
    ADD CONSTRAINT sandboxes_execution_runtime_upgrade_decision_check CHECK (
        (execution_runtime_upgrade_operation_id IS NULL)
            = (execution_runtime_upgrade_target_environment_ref IS NULL)
        AND (execution_runtime_upgrade_operation_id IS NULL)
            = (execution_runtime_upgrade_authorization_id IS NULL)
    ) NOT VALID;

-- squawk-ignore require-concurrent-index-creation
LOCK TABLE sandboxes IN SHARE ROW EXCLUSIVE MODE;

UPDATE sandboxes s
   SET execution_generation = x.execution_generation,
       execution_active = x.execution_active,
       execution_pod_name = x.execution_pod_name,
       execution_pod_namespace = x.execution_pod_namespace,
       execution_pod_uid = x.execution_pod_uid,
       execution_pod_ip = x.execution_pod_ip,
       execution_k8s_node_name = x.execution_k8s_node_name,
       execution_state = x.execution_state,
       execution_created_at = x.execution_created_at,
       execution_updated_at = x.execution_updated_at,
       execution_terminated_at = x.execution_terminated_at,
       execution_activation_attempt_id = x.execution_activation_attempt_id,
       execution_activation_attempt_expires_at = x.execution_activation_attempt_expires_at,
       execution_activation_attempt_target_state = x.execution_activation_attempt_target_state,
       execution_route_activation_id = x.execution_route_activation_id,
       execution_pod_materialized_at = x.execution_pod_materialized_at,
       execution_runtime_upgrade_operation_id = x.execution_runtime_upgrade_operation_id,
       execution_runtime_upgrade_target_environment_ref = x.execution_runtime_upgrade_target_environment_ref,
       execution_runtime_upgrade_authorization_id = x.execution_runtime_upgrade_authorization_id,
       stopped_residue_k8s_node_names = x.stopped_residue_k8s_node_names,
       superseded_below_generation = x.superseded_below_generation,
       replaced_generations = x.replaced_generations
  FROM public.sandbox_execution x
 WHERE x.execution_sandbox_id = s.id;

ALTER TABLE sandboxes VALIDATE CONSTRAINT sandboxes_execution_identity_check;
ALTER TABLE sandboxes VALIDATE CONSTRAINT sandboxes_execution_runtime_upgrade_target_check;
ALTER TABLE sandboxes VALIDATE CONSTRAINT sandboxes_execution_runtime_upgrade_authorization_id_check;
ALTER TABLE sandboxes VALIDATE CONSTRAINT sandboxes_execution_runtime_upgrade_decision_check;

-- squawk-ignore require-concurrent-index-creation
CREATE INDEX idx_sandboxes_execution_node_active
    ON public.sandboxes USING btree (execution_k8s_node_name, execution_active, id);

CREATE OR REPLACE FUNCTION public.sandbox_lifecycle_generation_floor(p_sandbox_id UUID)
    RETURNS BIGINT
    LANGUAGE plpgsql
    VOLATILE
    AS $$
DECLARE
    own BIGINT;
BEGIN
    SELECT GREATEST(s.lifecycle_epoch, COALESCE(s.execution_generation, 0))
      INTO own
      FROM sandboxes s
     WHERE s.id = p_sandbox_id
       FOR NO KEY UPDATE;
    RETURN GREATEST(
        COALESCE(own, 0) + 1,
        (SELECT COALESCE(GREATEST(p.last_route_generation, p.last_execution_generation), 0) + 1
           FROM sandbox_direct_route_provenance p
          WHERE p.sandbox_id = p_sandbox_id)
    );
END
$$;

DROP TRIGGER sandboxes_insert_execution ON public.sandboxes;
DROP FUNCTION public.sandbox_execution_insert_for_sandbox();
-- squawk-ignore ban-drop-table
DROP TABLE public.sandbox_execution;
