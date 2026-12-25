SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '30s';

-- Recreates sandbox_k8s_executions with each sandbox's current execution as
-- its only row (history went with the up migration; the residue nodes don't
-- come back as rows). The migration guard forbids partial indexes in a down
-- migration too, so the table comes back without the partial ones it had
-- (one active execution per sandbox, and active routing by pod IP); the
-- unique generation and pod name indexes and the node index come back.
CREATE TABLE public.sandbox_k8s_executions (
    id uuid DEFAULT public.space_uuid_v7() NOT NULL,
    sandbox_id uuid NOT NULL,
    generation bigint NOT NULL,
    pod_name text NOT NULL,
    pod_namespace text NOT NULL,
    pod_uid text,
    pod_ip inet,
    k8s_node_name text,
    state text DEFAULT 'creating'::text NOT NULL,
    active boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    terminated_at timestamp with time zone,
    activation_attempt_id uuid,
    activation_attempt_expires_at timestamp with time zone,
    activation_attempt_target_state text,
    route_activation_id uuid,
    pod_materialized_at timestamp with time zone,
    runtime_upgrade_operation_id uuid,
    runtime_upgrade_target_environment_ref text,
    runtime_upgrade_authorization_id text,
    CONSTRAINT sandbox_k8s_executions_pkey PRIMARY KEY (id),
    CONSTRAINT sandbox_k8s_executions_sandbox_id_fkey FOREIGN KEY (sandbox_id) REFERENCES public.sandboxes(id) ON DELETE CASCADE,
    CONSTRAINT sandbox_k8s_executions_runtime_upgrade_target_check CHECK (
        runtime_upgrade_target_environment_ref ~ '^(sha256|blake3):[0-9a-f]{64}$'
    ),
    CONSTRAINT sandbox_k8s_executions_runtime_upgrade_authorization_id_check CHECK (
        octet_length(runtime_upgrade_authorization_id) BETWEEN 1 AND 256
        AND runtime_upgrade_authorization_id ~ '^[!-~]([ -~]*[!-~])?$'
    ),
    CONSTRAINT sandbox_k8s_executions_runtime_upgrade_decision_check CHECK (
        (runtime_upgrade_operation_id IS NULL) = (runtime_upgrade_target_environment_ref IS NULL)
        AND (runtime_upgrade_operation_id IS NULL) = (runtime_upgrade_authorization_id IS NULL)
    )
);

INSERT INTO sandbox_k8s_executions (
    sandbox_id, generation, pod_name, pod_namespace, pod_uid, pod_ip, k8s_node_name, state,
    active, created_at, updated_at, terminated_at, activation_attempt_id,
    activation_attempt_expires_at, activation_attempt_target_state, route_activation_id,
    pod_materialized_at, runtime_upgrade_operation_id, runtime_upgrade_target_environment_ref,
    runtime_upgrade_authorization_id)
SELECT id, execution_generation, execution_pod_name, execution_pod_namespace, execution_pod_uid,
       execution_pod_ip, execution_k8s_node_name, execution_state, execution_active,
       execution_created_at, execution_updated_at, execution_terminated_at,
       execution_activation_attempt_id, execution_activation_attempt_expires_at,
       execution_activation_attempt_target_state, execution_route_activation_id,
       execution_pod_materialized_at, execution_runtime_upgrade_operation_id,
       execution_runtime_upgrade_target_environment_ref, execution_runtime_upgrade_authorization_id
  FROM sandboxes
 WHERE execution_generation IS NOT NULL;

-- squawk-ignore require-concurrent-index-creation
CREATE UNIQUE INDEX idx_k8s_executions_pod_name ON public.sandbox_k8s_executions USING btree (pod_name);
-- squawk-ignore require-concurrent-index-creation
CREATE INDEX idx_k8s_executions_sandbox_created ON public.sandbox_k8s_executions USING btree (sandbox_id, created_at DESC);
-- squawk-ignore require-concurrent-index-creation
CREATE UNIQUE INDEX idx_k8s_executions_sandbox_generation ON public.sandbox_k8s_executions USING btree (sandbox_id, generation);
-- squawk-ignore require-concurrent-index-creation
CREATE INDEX idx_k8s_executions_node_active_sandbox ON public.sandbox_k8s_executions USING btree (k8s_node_name, active, sandbox_id);

GRANT SELECT (sandbox_id, generation, k8s_node_name, active) ON TABLE public.sandbox_k8s_executions TO space_credmgr;

CREATE OR REPLACE FUNCTION public.sandbox_lifecycle_generation_floor(p_sandbox_id UUID)
    RETURNS BIGINT
    LANGUAGE plpgsql
    VOLATILE
    AS $$
BEGIN
    PERFORM 1
       FROM sandboxes
      WHERE id = p_sandbox_id
        FOR NO KEY UPDATE;
    RETURN GREATEST(
        (SELECT COALESCE(MAX(e.generation), 0) + 1
           FROM sandbox_k8s_executions e
          WHERE e.sandbox_id = p_sandbox_id),
        (SELECT COALESCE(MAX(GREATEST(p.last_route_generation, p.last_execution_generation)), 0) + 1
           FROM sandbox_direct_route_provenance p
          WHERE p.sandbox_id = p_sandbox_id)
    );
END
$$;

CREATE OR REPLACE FUNCTION public.set_sandbox_updated_at() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.updated_at IS DISTINCT FROM OLD.updated_at THEN
        RETURN NEW;
    END IF;

    IF (to_jsonb(NEW) - ARRAY['updated_at', 'last_used_at', 'last_access_at', 'last_command_at', 'next_auto_event_at',
                              'lifecycle_epoch', 'op_kind', 'op_owner', 'op_origin', 'op_opened_at', 'op_deadline',
                              'op_key', 'op_key_epoch', 'op_join', 'last_outcome', 'last_outcome_at', 'hold_reason'])
       IS DISTINCT FROM (to_jsonb(OLD) - ARRAY['updated_at', 'last_used_at', 'last_access_at', 'last_command_at', 'next_auto_event_at',
                              'lifecycle_epoch', 'op_kind', 'op_owner', 'op_origin', 'op_opened_at', 'op_deadline',
                              'op_key', 'op_key_epoch', 'op_join', 'last_outcome', 'last_outcome_at', 'hold_reason']) THEN
        NEW.updated_at := NOW();
    ELSE
        NEW.updated_at := OLD.updated_at;
    END IF;

    RETURN NEW;
END;
$$;

ALTER TABLE sandboxes
    -- squawk-ignore ban-drop-constraint
    DROP CONSTRAINT IF EXISTS sandboxes_execution_identity_check,
    -- squawk-ignore ban-drop-constraint
    DROP CONSTRAINT IF EXISTS sandboxes_execution_runtime_upgrade_target_check,
    -- squawk-ignore ban-drop-constraint
    DROP CONSTRAINT IF EXISTS sandboxes_execution_runtime_upgrade_authorization_id_check,
    -- squawk-ignore ban-drop-constraint
    DROP CONSTRAINT IF EXISTS sandboxes_execution_runtime_upgrade_decision_check,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_generation,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_active,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_pod_name,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_pod_namespace,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_pod_uid,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_pod_ip,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_k8s_node_name,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_state,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_created_at,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_updated_at,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_terminated_at,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_activation_attempt_id,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_activation_attempt_expires_at,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_activation_attempt_target_state,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_route_activation_id,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_pod_materialized_at,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_runtime_upgrade_operation_id,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_runtime_upgrade_target_environment_ref,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS execution_runtime_upgrade_authorization_id,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS stopped_residue_k8s_node_names,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS superseded_below_generation,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS replaced_generations;
