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

-- The compat view moves to the child, single-table and so still
-- automatically updatable.
-- squawk-ignore ban-drop-view
DROP VIEW sandbox_k8s_executions;
-- squawk-ignore ban-drop-function
DROP FUNCTION public.sandbox_k8s_executions_compat_insert();
-- squawk-ignore ban-drop-function
DROP FUNCTION public.sandbox_k8s_executions_compat_delete();

CREATE VIEW sandbox_k8s_executions AS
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

ALTER VIEW sandbox_k8s_executions ALTER COLUMN state SET DEFAULT 'creating';
ALTER VIEW sandbox_k8s_executions ALTER COLUMN active SET DEFAULT TRUE;
ALTER VIEW sandbox_k8s_executions ALTER COLUMN created_at SET DEFAULT NOW();
ALTER VIEW sandbox_k8s_executions ALTER COLUMN updated_at SET DEFAULT NOW();

CREATE FUNCTION public.sandbox_k8s_executions_compat_insert() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    cur_generation BIGINT;
    cur_active BOOLEAN;
    cur_node TEXT;
    cur_replaced BOOLEAN;
    cur_materialized BOOLEAN;
    below BIGINT;
    new_node TEXT := NULLIF(BTRIM(NEW.k8s_node_name), '');
BEGIN
    -- Parent first, then child (see the lock order in the c2-on-c1 README).
    PERFORM 1 FROM sandboxes WHERE id = NEW.sandbox_id FOR NO KEY UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'sandbox % does not exist', NEW.sandbox_id USING ERRCODE = 'foreign_key_violation';
    END IF;
    -- A sandbox inserted earlier in the same statement has no child yet: its
    -- AFTER INSERT trigger fires at the statement's end.
    INSERT INTO sandbox_execution (execution_sandbox_id) VALUES (NEW.sandbox_id)
        ON CONFLICT (execution_sandbox_id) DO NOTHING;
    SELECT execution_generation, execution_active, NULLIF(BTRIM(execution_k8s_node_name), ''),
           execution_state = 'replaced',
           execution_pod_materialized_at IS NOT NULL OR NULLIF(BTRIM(execution_pod_uid), '') IS NOT NULL,
           superseded_below_generation
      INTO cur_generation, cur_active, cur_node, cur_replaced, cur_materialized, below
      FROM sandbox_execution
     WHERE execution_sandbox_id = NEW.sandbox_id
       FOR NO KEY UPDATE;
    NEW.id := NEW.sandbox_id;
    IF cur_generation IS NOT NULL THEN
        IF NEW.generation = cur_generation THEN
            RAISE EXCEPTION 'sandbox % already has execution generation %', NEW.sandbox_id, NEW.generation
                USING ERRCODE = 'unique_violation';
        END IF;
        IF NEW.active AND cur_active THEN
            RAISE EXCEPTION 'sandbox % already has an active execution', NEW.sandbox_id
                USING ERRCODE = 'unique_violation';
        END IF;
        IF NEW.generation < cur_generation THEN
            -- An older execution than the current one: only its node, older
            -- than every node already there, and what the supersession fence
            -- needs of it are kept.
            IF new_node IS NOT NULL THEN
                UPDATE sandbox_execution
                   SET stopped_residue_k8s_node_names = new_node || stopped_residue_k8s_node_names
                 WHERE execution_sandbox_id = NEW.sandbox_id
                   AND NOT (new_node = ANY (stopped_residue_k8s_node_names));
            END IF;
            IF NEW.pod_materialized_at IS NOT NULL OR NULLIF(BTRIM(NEW.pod_uid), '') IS NOT NULL THEN
                below := GREATEST(below, NEW.generation);
            END IF;
            UPDATE sandbox_execution
               SET superseded_below_generation = below,
                   replaced_generations = ARRAY(
                       SELECT DISTINCT g
                         FROM UNNEST(replaced_generations
                                     || CASE WHEN NEW.state = 'replaced' THEN ARRAY[NEW.generation]
                                             ELSE '{}'::BIGINT[] END) AS g
                        WHERE g >= COALESCE(below, 0)
                        ORDER BY g)
             WHERE execution_sandbox_id = NEW.sandbox_id;
            RETURN NEW;
        END IF;
    END IF;
    IF cur_generation IS NOT NULL AND cur_materialized THEN
        below := GREATEST(below, cur_generation);
    END IF;
    UPDATE sandbox_execution
       SET execution_generation = NEW.generation,
           execution_active = NEW.active,
           execution_pod_name = NEW.pod_name,
           execution_pod_namespace = NEW.pod_namespace,
           execution_pod_uid = NEW.pod_uid,
           execution_pod_ip = NEW.pod_ip,
           execution_k8s_node_name = NEW.k8s_node_name,
           execution_state = NEW.state,
           execution_created_at = NEW.created_at,
           execution_updated_at = NEW.updated_at,
           execution_terminated_at = NEW.terminated_at,
           execution_activation_attempt_id = NEW.activation_attempt_id,
           execution_activation_attempt_expires_at = NEW.activation_attempt_expires_at,
           execution_activation_attempt_target_state = NEW.activation_attempt_target_state,
           execution_route_activation_id = NEW.route_activation_id,
           execution_pod_materialized_at = NEW.pod_materialized_at,
           execution_runtime_upgrade_operation_id = NEW.runtime_upgrade_operation_id,
           execution_runtime_upgrade_target_environment_ref = NEW.runtime_upgrade_target_environment_ref,
           execution_runtime_upgrade_authorization_id = NEW.runtime_upgrade_authorization_id,
           stopped_residue_k8s_node_names = CASE
               WHEN cur_node IS NULL THEN stopped_residue_k8s_node_names
               ELSE array_remove(stopped_residue_k8s_node_names, cur_node) || cur_node
           END,
           superseded_below_generation = below,
           replaced_generations = ARRAY(
               SELECT g
                 FROM UNNEST(replaced_generations
                             || CASE WHEN cur_replaced THEN ARRAY[cur_generation]
                                     ELSE '{}'::BIGINT[] END) AS g
                WHERE g >= COALESCE(below, 0)
                ORDER BY g)
     WHERE execution_sandbox_id = NEW.sandbox_id;
    RETURN NEW;
END;
$$;

CREATE TRIGGER sandbox_k8s_executions_compat_insert
    INSTEAD OF INSERT ON sandbox_k8s_executions
    FOR EACH ROW EXECUTE FUNCTION public.sandbox_k8s_executions_compat_insert();

CREATE FUNCTION public.sandbox_k8s_executions_compat_delete() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    UPDATE sandbox_execution
       SET execution_generation = NULL,
           execution_active = FALSE,
           execution_pod_name = NULL,
           execution_pod_namespace = NULL,
           execution_pod_uid = NULL,
           execution_pod_ip = NULL,
           execution_k8s_node_name = NULL,
           execution_state = NULL,
           execution_created_at = NULL,
           execution_updated_at = NULL,
           execution_terminated_at = NULL,
           execution_activation_attempt_id = NULL,
           execution_activation_attempt_expires_at = NULL,
           execution_activation_attempt_target_state = NULL,
           execution_route_activation_id = NULL,
           execution_pod_materialized_at = NULL,
           execution_runtime_upgrade_operation_id = NULL,
           execution_runtime_upgrade_target_environment_ref = NULL,
           execution_runtime_upgrade_authorization_id = NULL
     WHERE execution_sandbox_id = OLD.sandbox_id
       AND execution_generation = OLD.generation;
    RETURN OLD;
END;
$$;

CREATE TRIGGER sandbox_k8s_executions_compat_delete
    INSTEAD OF DELETE ON sandbox_k8s_executions
    FOR EACH ROW EXECUTE FUNCTION public.sandbox_k8s_executions_compat_delete();

GRANT SELECT (sandbox_id, generation, k8s_node_name, active) ON TABLE sandbox_k8s_executions TO space_credmgr;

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
