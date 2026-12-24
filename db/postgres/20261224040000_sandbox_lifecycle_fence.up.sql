SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- The golden-lifecycle prototype's in-operation fence
-- (docs/transmuter/c1-golden-lifecycle). Additive, like the lease table.
--
-- A lifecycle write made inside an operation passes the epoch its lease
-- opened at, and the write matches its row only while that epoch is still
-- the lease's. A takeover or a newer operation bumps the epoch, so a late
-- write from the superseded actor matches nothing, which its caller already
-- reads as "another writer won". A NULL epoch is a write made outside any
-- fenced operation (the prototype off or in shadow, a sweeper, an older
-- release's caller), and the fence always holds for it.
--
-- The lease row is read FOR SHARE, so a takeover waits for a write that
-- passed the fence to commit, and a takeover that committed first makes the
-- fence fail. A stale epoch matches no lease row, so it locks nothing.
CREATE FUNCTION public.sandbox_lifecycle_fence_holds(p_sandbox_id UUID, p_epoch BIGINT)
    RETURNS BOOLEAN
    LANGUAGE sql
    VOLATILE
    AS $$
    SELECT p_epoch IS NULL
        OR EXISTS (
            SELECT 1
              FROM sandbox_lifecycle_leases
             WHERE sandbox_id = p_sandbox_id
               AND epoch = p_epoch
               FOR SHARE
        )
$$;

COMMENT ON FUNCTION public.sandbox_lifecycle_fence_holds(UUID, BIGINT) IS
    'Whether a lifecycle write fenced at p_epoch may still apply to p_sandbox_id: always for NULL, else only while the lease is at p_epoch';

-- The same fence for a write that has no row count to report a refusal
-- through (one whose caller already locked and re-checked the row): it
-- raises SQLSTATE LF001 instead, which aborts the caller's transaction. Run
-- it in that transaction before the write; the FOR SHARE lock it takes lasts
-- until the transaction ends.
CREATE FUNCTION public.sandbox_lifecycle_fence_assert(p_sandbox_id UUID, p_epoch BIGINT)
    RETURNS VOID
    LANGUAGE plpgsql
    VOLATILE
    AS $$
BEGIN
    IF NOT public.sandbox_lifecycle_fence_holds(p_sandbox_id, p_epoch) THEN
        RAISE EXCEPTION 'sandbox %: lifecycle lease moved past epoch %', p_sandbox_id, p_epoch
            USING ERRCODE = 'LF001';
    END IF;
END
$$;

COMMENT ON FUNCTION public.sandbox_lifecycle_fence_assert(UUID, BIGINT) IS
    'Raises SQLSTATE LF001 unless sandbox_lifecycle_fence_holds(p_sandbox_id, p_epoch)';

-- The public operation that opened the latest lease epoch. A retry of the
-- same operation after its attempt failed reopens at the same epoch instead
-- of bumping it, so engine retries don't churn the epoch; any other opener,
-- and every takeover, still bumps it.
-- The key is bound to the epoch it opened: a release without this column
-- bumps the epoch and leaves op_key behind, and the mismatch keeps a later
-- retry of the old key from reusing an epoch it didn't open.
ALTER TABLE sandbox_lifecycle_leases ADD COLUMN op_key TEXT;
ALTER TABLE sandbox_lifecycle_leases ADD COLUMN op_key_epoch BIGINT;

COMMENT ON COLUMN sandbox_lifecycle_leases.op_key IS
    'The operation that opened the current epoch (a public operation ID), kept after it closes; NULL for an opener with no key';

COMMENT ON COLUMN sandbox_lifecycle_leases.op_key_epoch IS
    'The epoch op_key opened; a retry reuses the epoch only while it is still this one';
