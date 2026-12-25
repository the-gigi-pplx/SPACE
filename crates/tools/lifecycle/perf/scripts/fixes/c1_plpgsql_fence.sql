-- Perf-harness fix prototype (+plf), not on the C1 branch. The branch's
-- sandbox_lifecycle_fence_holds is a LANGUAGE sql function that the planner
-- can't inline (it locks FOR SHARE), so every lifecycle write that calls it
-- plans its body again, even with a NULL epoch (the prototype off or in
-- shadow). The same check in PL/pgSQL keeps its plan for the session and
-- returns before any query when the epoch is NULL.
CREATE OR REPLACE FUNCTION public.sandbox_lifecycle_fence_holds(p_sandbox_id UUID, p_epoch BIGINT)
    RETURNS BOOLEAN
    LANGUAGE plpgsql
    VOLATILE
    AS $$
BEGIN
    IF p_epoch IS NULL THEN
        RETURN TRUE;
    END IF;
    PERFORM 1
       FROM sandbox_lifecycle_leases
      WHERE sandbox_id = p_sandbox_id
        AND epoch = p_epoch
        FOR SHARE;
    RETURN FOUND;
END
$$;
