SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '30s';

-- Moves a Direct sandbox's route identity back off its sandbox_execution row
-- and brings back the provenance and the floor function. The provenance
-- restarts at the higher of the row's epoch and its execution generation,
-- which is past every generation the sandbox reserved.
LOCK TABLE public.sandboxes IN SHARE ROW EXCLUSIVE MODE;
LOCK TABLE public.sandbox_execution IN SHARE ROW EXCLUSIVE MODE;

CREATE TABLE public.sandbox_direct_route_identities (
    sandbox_id uuid NOT NULL,
    route_generation bigint NOT NULL,
    current_node_id uuid NOT NULL,
    substrate_kind text NOT NULL,
    execution_generation bigint NOT NULL,
    activation_attempt_id uuid NOT NULL,
    pod_uid text,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT sandbox_direct_route_identities_execution_generation_check CHECK ((execution_generation > 0)),
    CONSTRAINT sandbox_direct_route_identities_pod_uid_check CHECK ((pod_uid IS NULL)),
    CONSTRAINT sandbox_direct_route_identities_route_generation_check CHECK ((route_generation > 0)),
    CONSTRAINT sandbox_direct_route_identities_substrate_kind_check CHECK ((substrate_kind = 'space'::text)),
    CONSTRAINT sandbox_direct_route_identities_pkey PRIMARY KEY (sandbox_id),
    CONSTRAINT sandbox_direct_route_identities_sandbox_id_fkey FOREIGN KEY (sandbox_id) REFERENCES public.sandboxes(id) ON DELETE CASCADE
);

CREATE TABLE public.sandbox_direct_route_provenance (
    sandbox_id uuid NOT NULL,
    last_route_generation bigint NOT NULL,
    last_execution_generation bigint NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT sandbox_direct_route_provenance_last_execution_generation_check CHECK ((last_execution_generation > 0)),
    CONSTRAINT sandbox_direct_route_provenance_last_route_generation_check CHECK ((last_route_generation > 0)),
    CONSTRAINT sandbox_direct_route_provenance_pkey PRIMARY KEY (sandbox_id),
    CONSTRAINT sandbox_direct_route_provenance_sandbox_id_fkey FOREIGN KEY (sandbox_id) REFERENCES public.sandboxes(id) ON DELETE CASCADE
);

GRANT SELECT (sandbox_id, current_node_id, execution_generation)
    ON TABLE public.sandbox_direct_route_identities TO space_credmgr;

INSERT INTO public.sandbox_direct_route_identities (
    sandbox_id, route_generation, current_node_id, substrate_kind,
    execution_generation, activation_attempt_id, pod_uid, updated_at
)
SELECT x.execution_sandbox_id, x.execution_generation, x.execution_node_id, 'space',
       x.execution_generation, x.execution_route_activation_id, NULL, x.execution_updated_at
  FROM public.sandbox_execution x
 WHERE x.execution_active
   AND x.execution_node_id IS NOT NULL
   AND x.execution_route_activation_id IS NOT NULL
   AND x.execution_pod_name IS NULL;

INSERT INTO public.sandbox_direct_route_provenance (
    sandbox_id, last_route_generation, last_execution_generation, updated_at
)
SELECT s.id, g.generation, g.generation, NOW()
  FROM public.sandboxes s
  JOIN public.sandbox_execution x ON x.execution_sandbox_id = s.id
 CROSS JOIN LATERAL (
       SELECT GREATEST(s.lifecycle_epoch, COALESCE(x.execution_generation, 0), 1) AS generation
       ) g
 WHERE s.managed_by = 'space';

-- A Direct execution has no pod, which the old CHECK refuses.
UPDATE public.sandbox_execution
   SET execution_generation = NULL,
       execution_active = FALSE,
       execution_state = NULL,
       execution_created_at = NULL,
       execution_updated_at = NULL,
       execution_route_activation_id = NULL
 WHERE execution_pod_name IS NULL
   AND execution_generation IS NOT NULL;

-- Every row with a generation is a Kubernetes execution again.
CREATE OR REPLACE VIEW sandbox_k8s_executions AS
SELECT execution_sandbox_id AS id,
       execution_sandbox_id AS sandbox_id,
       execution_generation AS generation,
       execution_pod_name AS pod_name,
       execution_pod_namespace AS pod_namespace,
       execution_pod_uid AS pod_uid,
       execution_pod_ip AS pod_ip,
       execution_k8s_node_name AS k8s_node_name,
       execution_state AS state,
       execution_active AS active,
       execution_created_at AS created_at,
       execution_updated_at AS updated_at,
       execution_terminated_at AS terminated_at,
       execution_activation_attempt_id AS activation_attempt_id,
       execution_activation_attempt_expires_at AS activation_attempt_expires_at,
       execution_activation_attempt_target_state AS activation_attempt_target_state,
       execution_route_activation_id AS route_activation_id,
       execution_pod_materialized_at AS pod_materialized_at,
       execution_runtime_upgrade_operation_id AS runtime_upgrade_operation_id,
       execution_runtime_upgrade_target_environment_ref AS runtime_upgrade_target_environment_ref,
       execution_runtime_upgrade_authorization_id AS runtime_upgrade_authorization_id
  FROM sandbox_execution
 WHERE execution_generation IS NOT NULL
    WITH CASCADED CHECK OPTION;

ALTER TABLE public.sandbox_execution
    -- squawk-ignore ban-drop-constraint
    DROP CONSTRAINT sandbox_execution_identity_check;
ALTER TABLE public.sandbox_execution
    -- squawk-ignore constraint-missing-not-valid
    ADD CONSTRAINT sandbox_execution_identity_check CHECK (
        (execution_generation IS NULL) = (execution_pod_name IS NULL)
        AND (execution_generation IS NULL) = (execution_pod_namespace IS NULL)
        AND (execution_generation IS NULL) = (execution_state IS NULL)
        AND (execution_generation IS NULL) = (execution_created_at IS NULL)
        AND (execution_generation IS NULL) = (execution_updated_at IS NULL)
        AND (execution_generation IS NOT NULL OR NOT execution_active)
    );

ALTER TABLE public.sandbox_execution
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_node_id;

CREATE FUNCTION public.sandbox_lifecycle_generation_floor(p_sandbox_id UUID)
    RETURNS BIGINT
    LANGUAGE plpgsql
    VOLATILE
    AS $$
DECLARE
    own BIGINT;
BEGIN
    SELECT GREATEST(s.lifecycle_epoch, COALESCE(x.execution_generation, 0))
      INTO own
      FROM sandboxes s
      JOIN sandbox_execution x ON x.execution_sandbox_id = s.id
     WHERE s.id = p_sandbox_id
       FOR NO KEY UPDATE OF s FOR SHARE OF x;
    RETURN GREATEST(
        COALESCE(own, 0) + 1,
        (SELECT COALESCE(GREATEST(p.last_route_generation, p.last_execution_generation), 0) + 1
           FROM sandbox_direct_route_provenance p
          WHERE p.sandbox_id = p_sandbox_id)
    );
END
$$;

COMMENT ON FUNCTION public.sandbox_lifecycle_generation_floor(UUID) IS
    'The lowest epoch a new or bumped lifecycle epoch may take: past the row''s epoch and execution generation and Direct''s route provenance; locks the sandbox row first';
