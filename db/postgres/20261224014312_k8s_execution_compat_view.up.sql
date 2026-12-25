SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- STAGING (slice B1 of docs/transmuter/c2-on-c1): the current execution's
-- columns on sandboxes under the old table's name and column names, so
-- statements not yet moved to the columns keep working. It's automatically
-- updatable for UPDATE and SELECT ... FOR UPDATE. An insert makes its
-- execution the sandbox's current one, the way a claim does; a delete clears
-- it. Neither may run through the automatic rules, which would insert or
-- delete a sandbox.
CREATE VIEW sandbox_k8s_executions AS
SELECT id,
       id AS sandbox_id,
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
  FROM sandboxes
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
    SELECT execution_generation, execution_active, NULLIF(BTRIM(execution_k8s_node_name), ''),
           execution_state = 'replaced',
           execution_pod_materialized_at IS NOT NULL OR NULLIF(BTRIM(execution_pod_uid), '') IS NOT NULL,
           superseded_below_generation
      INTO cur_generation, cur_active, cur_node, cur_replaced, cur_materialized, below
      FROM sandboxes
     WHERE id = NEW.sandbox_id
       FOR NO KEY UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'sandbox % does not exist', NEW.sandbox_id USING ERRCODE = 'foreign_key_violation';
    END IF;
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
                UPDATE sandboxes
                   SET stopped_residue_k8s_node_names = new_node || stopped_residue_k8s_node_names
                 WHERE id = NEW.sandbox_id
                   AND NOT (new_node = ANY (stopped_residue_k8s_node_names));
            END IF;
            IF NEW.pod_materialized_at IS NOT NULL OR NULLIF(BTRIM(NEW.pod_uid), '') IS NOT NULL THEN
                below := GREATEST(below, NEW.generation);
            END IF;
            UPDATE sandboxes
               SET superseded_below_generation = below,
                   replaced_generations = ARRAY(
                       SELECT DISTINCT g
                         FROM UNNEST(replaced_generations
                                     || CASE WHEN NEW.state = 'replaced' THEN ARRAY[NEW.generation]
                                             ELSE '{}'::BIGINT[] END) AS g
                        WHERE g >= COALESCE(below, 0)
                        ORDER BY g)
             WHERE id = NEW.sandbox_id;
            RETURN NEW;
        END IF;
    END IF;
    IF cur_generation IS NOT NULL AND cur_materialized THEN
        below := GREATEST(below, cur_generation);
    END IF;
    UPDATE sandboxes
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
     WHERE id = NEW.sandbox_id;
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
    UPDATE sandboxes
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
     WHERE id = OLD.sandbox_id
       AND execution_generation = OLD.generation;
    RETURN OLD;
END;
$$;

CREATE TRIGGER sandbox_k8s_executions_compat_delete
    INSTEAD OF DELETE ON sandbox_k8s_executions
    FOR EACH ROW EXECUTE FUNCTION public.sandbox_k8s_executions_compat_delete();

GRANT SELECT (sandbox_id, generation, k8s_node_name, active) ON TABLE sandbox_k8s_executions TO space_credmgr;
