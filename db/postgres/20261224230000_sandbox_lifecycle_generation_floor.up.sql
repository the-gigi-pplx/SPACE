SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- The golden-lifecycle prototype's one clock (docs/transmuter/c1-golden-lifecycle):
-- an execution's generation is the lease epoch that created it, so a new or
-- bumped epoch jumps past every generation the sandbox already has. This is
-- the floor such an epoch takes: one past the highest Kubernetes execution
-- generation and the highest direct route or execution generation.
--
-- It locks the lease row FOR UPDATE before it reads either table. A mint in
-- flight under the current epoch holds that row FOR SHARE (it asserted the
-- fence), so the lock waits for the mint to commit, and the reads that follow
-- run on a fresh snapshot that includes it. Inlining the reads in the
-- caller's UPDATE would read them before the caller waited on the row, and
-- could hand the new epoch the generation the superseded mint just took.
-- Additive: a release that doesn't call it is unaffected.
CREATE FUNCTION public.sandbox_lifecycle_generation_floor(p_sandbox_id UUID)
    RETURNS BIGINT
    LANGUAGE plpgsql
    VOLATILE
    AS $$
BEGIN
    PERFORM 1
       FROM sandbox_lifecycle_leases
      WHERE sandbox_id = p_sandbox_id
        FOR UPDATE;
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

COMMENT ON FUNCTION public.sandbox_lifecycle_generation_floor(UUID) IS
    'The lowest epoch a new or bumped lease epoch may take: one past every execution generation of p_sandbox_id; locks its lease row first';
