SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '30s';

-- Slice E of docs/transmuter/c2-on-c1 (G6 unified placement): a Direct
-- sandbox's route identity moves onto its sandbox_execution row, the row a
-- Kubernetes sandbox's execution already lives on. There's one execution
-- shape for both substrates and one generation clock, the lifecycle epoch:
-- - the route and execution generations become execution_generation;
-- - the node becomes execution_node_id;
-- - the published attempt becomes execution_route_activation_id;
-- - "the route exists" becomes execution_active with state 'running'.
-- Direct's route provenance, the second clock that outlived the identity,
-- goes: the epoch is monotone and outlives the execution, and the
-- generation now stays on the retired execution row.
--
-- Not staged for mixed versions: a binary from before this release writes
-- the dropped tables and fails once they're gone, as with the P4 split.

-- The node a Direct execution runs on. Kubernetes leaves it NULL and keeps
-- execution_k8s_node_name, whose node row can arrive after the pod's, so
-- readers that want one node id take
-- COALESCE(execution_node_id, sandboxes.active_node_id). No foreign key,
-- like the identity's current_node_id.
ALTER TABLE public.sandbox_execution
    ADD COLUMN execution_node_id UUID;

-- A Direct execution has a generation and a state but no pod, so the pod
-- columns stop being tied to the generation both ways. A pod still implies
-- a generation, and the pod name and namespace come together; Kubernetes's
-- claim sets them with the generation. The child has no substrate column to
-- make the pod rule Kubernetes-only here.
LOCK TABLE public.sandboxes IN SHARE ROW EXCLUSIVE MODE;
LOCK TABLE public.sandbox_execution IN SHARE ROW EXCLUSIVE MODE;

ALTER TABLE public.sandbox_execution
    -- squawk-ignore ban-drop-constraint
    DROP CONSTRAINT sandbox_execution_identity_check;
-- Checked against the rows under the lock above; the table is narrow, and
-- the new rule is weaker than the one it replaces.
ALTER TABLE public.sandbox_execution
    -- squawk-ignore constraint-missing-not-valid
    ADD CONSTRAINT sandbox_execution_identity_check CHECK (
        (execution_pod_name IS NULL) = (execution_pod_namespace IS NULL)
        AND (execution_pod_name IS NULL OR execution_generation IS NOT NULL)
        AND (execution_generation IS NULL) = (execution_state IS NULL)
        AND (execution_generation IS NULL) = (execution_created_at IS NULL)
        AND (execution_generation IS NULL) = (execution_updated_at IS NULL)
        AND (execution_generation IS NOT NULL OR NOT execution_active)
    );

-- The identity onto the execution row. A Direct sandbox's execution row
-- holds nothing Kubernetes wrote, so every identity lands.
UPDATE public.sandbox_execution x
   SET execution_generation = GREATEST(i.route_generation, i.execution_generation),
       execution_active = TRUE,
       execution_state = 'running',
       execution_node_id = i.current_node_id,
       execution_route_activation_id = i.activation_attempt_id,
       execution_created_at = i.updated_at,
       execution_updated_at = i.updated_at
  FROM public.sandbox_direct_route_identities i
 WHERE x.execution_sandbox_id = i.sandbox_id;

-- The epoch past every generation either table reserved, so an activation
-- at the next epoch is strictly newer than any route a node retains.
UPDATE public.sandboxes s
   SET lifecycle_epoch = f.floor
  FROM (
        SELECT sandbox_id, MAX(generation) AS floor
          FROM (
                SELECT sandbox_id, GREATEST(route_generation, execution_generation) AS generation
                  FROM public.sandbox_direct_route_identities
                UNION ALL
                SELECT sandbox_id, GREATEST(last_route_generation, last_execution_generation)
                  FROM public.sandbox_direct_route_provenance
               ) g
         GROUP BY sandbox_id
       ) f
 WHERE s.id = f.sandbox_id
   AND s.lifecycle_epoch < f.floor;

-- No caller reads the floor function since the fold; its only input left
-- was the provenance.
-- squawk-ignore ban-drop-function
DROP FUNCTION public.sandbox_lifecycle_generation_floor(UUID);

-- squawk-ignore ban-drop-table
DROP TABLE public.sandbox_direct_route_identities;
-- squawk-ignore ban-drop-table
DROP TABLE public.sandbox_direct_route_provenance;
