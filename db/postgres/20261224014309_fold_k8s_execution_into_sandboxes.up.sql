SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '30s';

-- The sandbox row is the aggregate (docs/transmuter/c2-on-c1): the current
-- Kubernetes execution lives on it as the execution_* columns, and
-- sandbox_k8s_executions goes. A sandbox has at most one current execution,
-- the one its pod runs (or last ran) as; a claim of a new generation
-- overwrites the columns. The columns keep the table's names with an
-- execution_ prefix, and the execution's identity is (sandbox id,
-- execution_generation): there's no execution id any more.
--
-- One clock: the generation a claim mints and the epoch an operation opens at
-- both read this row, so the generation floor no longer takes a MAX over
-- executions (see sandbox_lifecycle_generation_floor below).
--
-- Execution history goes with the table. Two readers used it:
-- * The stopped re-placement excludes every node an earlier execution of the
--   sandbox ran on, because sandbox-manager refuses to materialize over a
--   local row pinned to another artifact. That protection stays, as
--   stopped_residue_k8s_node_names: a claim that replaces an execution with a
--   recorded node moves the node to the end, and nothing else shrinks it.
--   Newest last, so the last element is the node the newest replaced
--   execution ran on, which the restore node preference falls back to while
--   the current execution has none.
-- * Pod cleanup of retired generations finds the pods by label (sandbox id
--   and execution generation) instead of by the retired rows' pod names.
-- * The supersession fence (the backup capture admission and the orphaned
--   restore pod GC) asks whether a generation is superseded: a newer
--   execution is active or materialized a pod, or its own execution was
--   retired as replaced. A claim folds what that needs from the execution it
--   replaces into two columns: superseded_below_generation, the newest
--   replaced execution that materialized a pod (every generation below it is
--   superseded), and replaced_generations, the replaced executions retired as
--   'replaced' at or above it. Older entries add nothing, so it stays short.
--
-- Indexes: the node index moves over (20261224014311). The table's pod-IP
-- index doesn't: no statement in the tree looks an execution up by its pod
-- IP, and leaving execution_pod_ip unindexed keeps the address writes HOT.
--
-- Nullable columns without a default and a boolean with a constant default
-- change only the catalog. The CHECKs go in NOT VALID and are validated after
-- the copy, under the same lock.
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

-- The execution columns are the execution's bookkeeping, not a change to the
-- sandbox, as they were on their own table: they don't advance updated_at.
-- Replaced before the copy so the copy doesn't advance it either.
CREATE OR REPLACE FUNCTION public.set_sandbox_updated_at() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    unchanged CONSTANT TEXT[] := ARRAY[
        'updated_at', 'last_used_at', 'last_access_at', 'last_command_at', 'next_auto_event_at',
        'lifecycle_epoch', 'op_kind', 'op_owner', 'op_origin', 'op_opened_at', 'op_deadline',
        'op_key', 'op_key_epoch', 'op_join', 'last_outcome', 'last_outcome_at', 'hold_reason',
        'execution_generation', 'execution_active', 'execution_pod_name', 'execution_pod_namespace',
        'execution_pod_uid', 'execution_pod_ip', 'execution_k8s_node_name', 'execution_state',
        'execution_created_at', 'execution_updated_at', 'execution_terminated_at',
        'execution_activation_attempt_id', 'execution_activation_attempt_expires_at',
        'execution_activation_attempt_target_state', 'execution_route_activation_id',
        'execution_pod_materialized_at', 'execution_runtime_upgrade_operation_id',
        'execution_runtime_upgrade_target_environment_ref', 'execution_runtime_upgrade_authorization_id',
        'stopped_residue_k8s_node_names', 'superseded_below_generation', 'replaced_generations'];
BEGIN
    IF NEW.updated_at IS DISTINCT FROM OLD.updated_at THEN
        RETURN NEW;
    END IF;

    IF (to_jsonb(NEW) - unchanged) IS DISTINCT FROM (to_jsonb(OLD) - unchanged) THEN
        NEW.updated_at := NOW();
    ELSE
        NEW.updated_at := OLD.updated_at;
    END IF;

    RETURN NEW;
END;
$$;

-- The copy. Per sandbox, the current execution is the active one, else the
-- newest generation. The residue is every distinct non-blank node of the
-- other executions, ordered by the newest generation that ran on it, which
-- with the current one (when inactive) is what the stopped re-placement
-- excluded before. The epoch moves up to the newest
-- generation so one clock holds from here on.
-- squawk-ignore require-concurrent-index-creation, constraint-missing-not-valid
LOCK TABLE sandbox_k8s_executions IN EXCLUSIVE MODE;

WITH current_execution AS (
    SELECT DISTINCT ON (e.sandbox_id) e.*
      FROM sandbox_k8s_executions e
     ORDER BY e.sandbox_id, e.active DESC, e.generation DESC
), residue_node AS (
    SELECT e.sandbox_id, BTRIM(e.k8s_node_name) AS node, MAX(e.generation) AS generation
      FROM sandbox_k8s_executions e
      JOIN current_execution c ON c.sandbox_id = e.sandbox_id
     WHERE e.id <> c.id
       AND NULLIF(BTRIM(e.k8s_node_name), '') IS NOT NULL
     GROUP BY e.sandbox_id, BTRIM(e.k8s_node_name)
), residue AS (
    SELECT n.sandbox_id, ARRAY_AGG(n.node ORDER BY n.generation, n.node) AS nodes
      FROM residue_node n
     GROUP BY n.sandbox_id
), superseded AS (
    SELECT e.sandbox_id,
           MAX(e.generation) FILTER (
               WHERE e.pod_materialized_at IS NOT NULL OR NULLIF(BTRIM(e.pod_uid), '') IS NOT NULL
           ) AS below
      FROM sandbox_k8s_executions e
      JOIN current_execution c ON c.sandbox_id = e.sandbox_id
     WHERE e.id <> c.id
     GROUP BY e.sandbox_id
), replaced AS (
    SELECT e.sandbox_id, ARRAY_AGG(e.generation ORDER BY e.generation) AS generations
      FROM sandbox_k8s_executions e
      JOIN current_execution c ON c.sandbox_id = e.sandbox_id
      JOIN superseded sp ON sp.sandbox_id = e.sandbox_id
     WHERE e.id <> c.id
       AND e.state = 'replaced'
       AND e.generation >= COALESCE(sp.below, 0)
     GROUP BY e.sandbox_id
), max_generation AS (
    SELECT e.sandbox_id, MAX(e.generation) AS generation
      FROM sandbox_k8s_executions e
     GROUP BY e.sandbox_id
)
UPDATE sandboxes s
   SET execution_generation = c.generation,
       execution_active = c.active,
       execution_pod_name = c.pod_name,
       execution_pod_namespace = c.pod_namespace,
       execution_pod_uid = c.pod_uid,
       execution_pod_ip = c.pod_ip,
       execution_k8s_node_name = c.k8s_node_name,
       execution_state = c.state,
       execution_created_at = c.created_at,
       execution_updated_at = c.updated_at,
       execution_terminated_at = c.terminated_at,
       execution_activation_attempt_id = c.activation_attempt_id,
       execution_activation_attempt_expires_at = c.activation_attempt_expires_at,
       execution_activation_attempt_target_state = c.activation_attempt_target_state,
       execution_route_activation_id = c.route_activation_id,
       execution_pod_materialized_at = c.pod_materialized_at,
       execution_runtime_upgrade_operation_id = c.runtime_upgrade_operation_id,
       execution_runtime_upgrade_target_environment_ref = c.runtime_upgrade_target_environment_ref,
       execution_runtime_upgrade_authorization_id = c.runtime_upgrade_authorization_id,
       stopped_residue_k8s_node_names = COALESCE(r.nodes, '{}'),
       superseded_below_generation = sp.below,
       replaced_generations = COALESCE(rp.generations, '{}'),
       lifecycle_epoch = GREATEST(s.lifecycle_epoch, m.generation)
  FROM current_execution c
  JOIN max_generation m ON m.sandbox_id = c.sandbox_id
  LEFT JOIN residue r ON r.sandbox_id = c.sandbox_id
  LEFT JOIN superseded sp ON sp.sandbox_id = c.sandbox_id
  LEFT JOIN replaced rp ON rp.sandbox_id = c.sandbox_id
 WHERE s.id = c.sandbox_id;

ALTER TABLE sandboxes VALIDATE CONSTRAINT sandboxes_execution_identity_check;
ALTER TABLE sandboxes VALIDATE CONSTRAINT sandboxes_execution_runtime_upgrade_target_check;
ALTER TABLE sandboxes VALIDATE CONSTRAINT sandboxes_execution_runtime_upgrade_authorization_id_check;
ALTER TABLE sandboxes VALIDATE CONSTRAINT sandboxes_execution_runtime_upgrade_decision_check;

-- The floor reads the row's own epoch and generation (one row, already
-- locked by the caller's open or by this read) and Direct's route provenance
-- (one row by primary key), not a MAX over executions. This release computes
-- the same floor inline in each statement that bumps the epoch and doesn't
-- call the function; it stays for a binary from before this release still
-- running during the rollout, and a later migration drops it.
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

COMMENT ON FUNCTION public.sandbox_lifecycle_generation_floor(UUID) IS
    'The lowest epoch a new or bumped lifecycle epoch may take: past the row''s epoch and execution generation and Direct''s route provenance; locks the sandbox row first';

-- squawk-ignore ban-drop-table
DROP TABLE sandbox_k8s_executions;
