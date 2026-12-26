SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '30s';

-- The hot/cold split of the sandbox aggregate (docs/transmuter/c2-on-c1,
-- slice P4). The current execution's columns move off sandboxes onto a
-- narrow child, sandbox_execution, keyed by the sandbox id
-- (execution_sandbox_id, a name no other table uses, so an unqualified
-- column of a join stays unambiguous), one row per sandbox. They keep their
-- names, so a read joins the child and reads them as before. The parent keeps identity, the lifecycle, lifecycle_epoch, the
-- op slot and placement; the epoch lives only there.
--
-- Why: an execution write rewrote the whole sandboxes row (about 500 bytes,
-- 16 indexes, 5 guarded triggers), about 0.3 to 0.4 ms each against about
-- 0.1 ms on a 226-byte row with two indexes.
--
-- Lock order: a statement that writes the child, or writes the parent from
-- the child's values, locks the parent row FOR NO KEY UPDATE first and the
-- child second, in one statement. The parent lock serializes a sandbox's
-- writes the way the single row's lock did, and the fence (the epoch) is
-- checked on the locked parent version, so a child write can't land after a
-- newer operation opened.
--
-- The child row always exists: the copy below makes one per sandbox, and an
-- AFTER INSERT trigger on sandboxes makes one for each new sandbox. It goes
-- with its sandbox (ON DELETE CASCADE).
CREATE TABLE public.sandbox_execution (
    execution_sandbox_id UUID NOT NULL,
    execution_generation BIGINT,
    execution_active BOOLEAN NOT NULL DEFAULT FALSE,
    execution_pod_name TEXT,
    execution_pod_namespace TEXT,
    execution_pod_uid TEXT,
    execution_pod_ip INET,
    execution_k8s_node_name TEXT,
    execution_state TEXT,
    execution_created_at TIMESTAMPTZ,
    execution_updated_at TIMESTAMPTZ,
    execution_terminated_at TIMESTAMPTZ,
    execution_activation_attempt_id UUID,
    execution_activation_attempt_expires_at TIMESTAMPTZ,
    execution_activation_attempt_target_state TEXT,
    execution_route_activation_id UUID,
    execution_pod_materialized_at TIMESTAMPTZ,
    execution_runtime_upgrade_operation_id UUID,
    execution_runtime_upgrade_target_environment_ref TEXT,
    execution_runtime_upgrade_authorization_id TEXT,
    stopped_residue_k8s_node_names TEXT[] NOT NULL DEFAULT '{}',
    superseded_below_generation BIGINT,
    replaced_generations BIGINT[] NOT NULL DEFAULT '{}',
    CONSTRAINT sandbox_execution_pkey PRIMARY KEY (execution_sandbox_id),
    CONSTRAINT sandbox_execution_sandbox_id_fkey FOREIGN KEY (execution_sandbox_id)
        REFERENCES public.sandboxes(id) ON DELETE CASCADE,
    -- An execution exists with its identity, or not at all.
    CONSTRAINT sandbox_execution_identity_check CHECK (
        (execution_generation IS NULL) = (execution_pod_name IS NULL)
        AND (execution_generation IS NULL) = (execution_pod_namespace IS NULL)
        AND (execution_generation IS NULL) = (execution_state IS NULL)
        AND (execution_generation IS NULL) = (execution_created_at IS NULL)
        AND (execution_generation IS NULL) = (execution_updated_at IS NULL)
        AND (execution_generation IS NOT NULL OR NOT execution_active)
    ),
    CONSTRAINT sandbox_execution_runtime_upgrade_target_check CHECK (
        execution_runtime_upgrade_target_environment_ref ~ '^(sha256|blake3):[0-9a-f]{64}$'
    ),
    CONSTRAINT sandbox_execution_runtime_upgrade_authorization_id_check CHECK (
        octet_length(execution_runtime_upgrade_authorization_id) BETWEEN 1 AND 256
        AND execution_runtime_upgrade_authorization_id ~ '^[!-~]([ -~]*[!-~])?$'
    ),
    CONSTRAINT sandbox_execution_runtime_upgrade_decision_check CHECK (
        (execution_runtime_upgrade_operation_id IS NULL)
            = (execution_runtime_upgrade_target_environment_ref IS NULL)
        AND (execution_runtime_upgrade_operation_id IS NULL)
            = (execution_runtime_upgrade_authorization_id IS NULL)
    )
);

-- The copy, under a lock that keeps writers out until the columns are gone.
-- squawk-ignore require-concurrent-index-creation, constraint-missing-not-valid
LOCK TABLE sandboxes IN SHARE ROW EXCLUSIVE MODE;

INSERT INTO public.sandbox_execution (execution_sandbox_id, execution_generation, execution_active, execution_pod_name, execution_pod_namespace,
       execution_pod_uid, execution_pod_ip, execution_k8s_node_name, execution_state,
       execution_created_at, execution_updated_at, execution_terminated_at,
       execution_activation_attempt_id, execution_activation_attempt_expires_at,
       execution_activation_attempt_target_state, execution_route_activation_id,
       execution_pod_materialized_at, execution_runtime_upgrade_operation_id,
       execution_runtime_upgrade_target_environment_ref, execution_runtime_upgrade_authorization_id,
       stopped_residue_k8s_node_names, superseded_below_generation, replaced_generations)
SELECT id, execution_generation, execution_active, execution_pod_name, execution_pod_namespace,
       execution_pod_uid, execution_pod_ip, execution_k8s_node_name, execution_state,
       execution_created_at, execution_updated_at, execution_terminated_at,
       execution_activation_attempt_id, execution_activation_attempt_expires_at,
       execution_activation_attempt_target_state, execution_route_activation_id,
       execution_pod_materialized_at, execution_runtime_upgrade_operation_id,
       execution_runtime_upgrade_target_environment_ref, execution_runtime_upgrade_authorization_id,
       stopped_residue_k8s_node_names, superseded_below_generation, replaced_generations
  FROM sandboxes;

-- A node's active executions, by sandbox id (was
-- idx_sandboxes_execution_node_active): the node reference guard's NOT
-- EXISTS and sample, drain's scans and the node-scoped sweeps. Built on the
-- new table inside this transaction, so not CONCURRENTLY.
-- squawk-ignore require-concurrent-index-creation
CREATE INDEX idx_sandbox_execution_node_active
    ON public.sandbox_execution USING btree (execution_k8s_node_name, execution_active, execution_sandbox_id);

CREATE FUNCTION public.sandbox_execution_insert_for_sandbox() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    -- A statement that inserts the sandbox and its execution together
    -- already wrote the child.
    INSERT INTO public.sandbox_execution (execution_sandbox_id) VALUES (NEW.id)
        ON CONFLICT (execution_sandbox_id) DO NOTHING;
    RETURN NULL;
END;
$$;

CREATE TRIGGER sandboxes_insert_execution AFTER INSERT ON public.sandboxes
    FOR EACH ROW EXECUTE FUNCTION public.sandbox_execution_insert_for_sandbox();

-- space_credmgr reads all of sandboxes, and its reads join the child as
-- one row with it.
GRANT SELECT ON TABLE public.sandbox_execution TO space_credmgr;

-- The floor reads the execution generation from the child, locking the
-- parent before the child like the store's epoch_floor! expression, so a
-- caller that waited on the parent reads the child's committed generation.
CREATE OR REPLACE FUNCTION public.sandbox_lifecycle_generation_floor(p_sandbox_id UUID)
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

ALTER TABLE sandboxes
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_generation,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_active,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_pod_name,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_pod_namespace,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_pod_uid,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_pod_ip,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_k8s_node_name,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_state,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_created_at,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_updated_at,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_terminated_at,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_activation_attempt_id,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_activation_attempt_expires_at,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_activation_attempt_target_state,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_route_activation_id,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_pod_materialized_at,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_runtime_upgrade_operation_id,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_runtime_upgrade_target_environment_ref,
    -- squawk-ignore ban-drop-column
    DROP COLUMN execution_runtime_upgrade_authorization_id,
    -- squawk-ignore ban-drop-column
    DROP COLUMN stopped_residue_k8s_node_names,
    -- squawk-ignore ban-drop-column
    DROP COLUMN superseded_below_generation,
    -- squawk-ignore ban-drop-column
    DROP COLUMN replaced_generations;
