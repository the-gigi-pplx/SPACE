SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- The sandbox row is the lifecycle aggregate (docs/transmuter/c2-on-c1):
-- its fencing epoch and the one open lifecycle operation it guards live on
-- `sandboxes` itself. pplx-space-sandbox-store owns these columns. They're
-- the only serialization of the user lifecycle operations (start, stop,
-- pause, resume, suspend, restore and wake, delete): each of their writes
-- carries the epoch of the operation that made it (the owner's writes,
-- including detached work that finishes after the operation closed), and any
-- other write lands only while no operation is open and no hold is set.
--
-- A write to the sandbox row checks those conditions on the row it updates,
-- so the check and the write are one row version: Postgres rechecks them on
-- the newest version when a concurrent opener or takeover updated it first,
-- and the stale write then matches nothing. A write to another table checks
-- them by locking this row FOR NO KEY UPDATE in its own statement, so an
-- opener or a takeover waits for a write that passed, and a later one
-- misses. FOR NO KEY UPDATE, not FOR SHARE: the same transaction often goes
-- on to update the row, and two transactions that both hold it FOR SHARE
-- deadlock when they upgrade. It doesn't block the FOR KEY SHARE locks child
-- tables' foreign keys take. The background writers (drain, sweepers, node
-- reports, repairs) are writes outside an operation too; each one that lands
-- bumps `lifecycle_epoch`, so a late write of an operation that closed
-- before it is stale.
--
-- Opening an operation is one conditional UPDATE of the row that bumps
-- `lifecycle_epoch` and fills the op_* columns; its final write clears them
-- under the same epoch, in the same statement as its lifecycle write. A
-- takeover of an expired operation bumps the epoch again, so the actor it
-- superseded holds a stale epoch and every write it makes matches no row.
--
-- Every sandbox has the columns from its insert, so an open is always an
-- UPDATE and needs no trigger or backfill. None of the columns is indexed,
-- so a verb that changes only them and other unindexed columns can be HOT.
-- The reconciler's scan for expired operations filters the table instead.
--
-- Adding a NOT NULL column with a constant default and nullable columns
-- changes only the catalog. The CHECKs are NOT VALID so adding them doesn't
-- scan the table: every existing row has epoch 0 and no operation, which
-- satisfies all of them, and every later write is checked.
ALTER TABLE sandboxes
    ADD COLUMN lifecycle_epoch BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN op_kind TEXT,
    ADD COLUMN op_owner TEXT,
    ADD COLUMN op_origin TEXT,
    ADD COLUMN op_opened_at TIMESTAMPTZ,
    ADD COLUMN op_deadline TIMESTAMPTZ,
    ADD COLUMN op_key TEXT,
    ADD COLUMN op_key_epoch BIGINT,
    ADD COLUMN op_join TEXT,
    ADD COLUMN last_outcome TEXT,
    ADD COLUMN last_outcome_at TIMESTAMPTZ,
    ADD COLUMN hold_reason TEXT,
    ADD CONSTRAINT sandboxes_lifecycle_epoch_check CHECK (lifecycle_epoch >= 0) NOT VALID,
    ADD CONSTRAINT sandboxes_open_op_check CHECK (
        (op_kind IS NULL AND op_owner IS NULL AND op_origin IS NULL
            AND op_opened_at IS NULL AND op_deadline IS NULL)
        OR (op_kind IS NOT NULL AND op_owner IS NOT NULL AND op_origin IS NOT NULL
            AND op_opened_at IS NOT NULL AND op_deadline IS NOT NULL)
    ) NOT VALID,
    ADD CONSTRAINT sandboxes_last_outcome_check CHECK (
        (last_outcome IS NULL) = (last_outcome_at IS NULL)
    ) NOT VALID;

COMMENT ON COLUMN sandboxes.lifecycle_epoch IS
    'Lifecycle fencing epoch: bumped by every opened operation, every takeover and every background write that lands; a write carrying an older epoch is stale. 0: nothing has bumped it yet';
COMMENT ON COLUMN sandboxes.op_kind IS
    'The open lifecycle operation (start, suspend, restore, resume, pause, stop, delete, or a kind a newer release opened); NULL when none is open';
COMMENT ON COLUMN sandboxes.op_origin IS
    'The stored lifecycle the open operation started from, the state a rollback returns to';
COMMENT ON COLUMN sandboxes.op_deadline IS
    'After this the reconciler may take the operation over and converge, roll back or quarantine it';
COMMENT ON COLUMN sandboxes.op_key IS
    'The operation that opened lifecycle_epoch (a public operation ID), kept after it closes; NULL for an opener with no key';
COMMENT ON COLUMN sandboxes.op_key_epoch IS
    'The epoch op_key opened; a retry reuses the epoch only while it is still this one';
COMMENT ON COLUMN sandboxes.op_join IS
    'Which wakes may join the open operation instead of being refused (the opening action); NULL: none. Set by every open and cleared by a takeover, so it only means anything while an operation is open';
COMMENT ON COLUMN sandboxes.hold_reason IS
    'Set by a quarantine: no operation opens and no idle write lands until an operator clears it';

-- The fence for a write that has no row count to report a refusal through
-- (a transaction that already read and checked its rows): it raises SQLSTATE
-- LF001 unless the write may land, which aborts the caller's transaction, and
-- returns TRUE otherwise, so the write can call it in its own WHERE instead
-- of in a statement of its own. VOLATILE, so its read sees the newest
-- committed row even when the caller's statement snapshot is older.
-- p_epoch is the caller's open operation, or NULL for a write made outside
-- one, which may land only while no operation is open and no hold is set.
-- Statements with a row count inline the same condition instead.
CREATE FUNCTION public.sandbox_lifecycle_fence_assert(p_sandbox_id UUID, p_epoch BIGINT)
    RETURNS BOOLEAN
    LANGUAGE plpgsql
    VOLATILE
    AS $$
BEGIN
    PERFORM 1
       FROM sandboxes
      WHERE id = p_sandbox_id
        AND CASE WHEN p_epoch IS NULL THEN op_kind IS NULL AND hold_reason IS NULL
                 ELSE lifecycle_epoch = p_epoch END
        FOR NO KEY UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'sandbox %: lifecycle fence refuses a write at epoch %', p_sandbox_id, p_epoch
            USING ERRCODE = 'LF001';
    END IF;
    RETURN TRUE;
END
$$;

COMMENT ON FUNCTION public.sandbox_lifecycle_fence_assert(UUID, BIGINT) IS
    'Raises SQLSTATE LF001 unless a lifecycle write at p_epoch (NULL: outside any operation) may land on p_sandbox_id';

-- One clock: an execution's generation is the lifecycle epoch that created
-- it, so a new or bumped epoch jumps past every generation the sandbox
-- already has. This is the floor such an epoch takes: one past the highest
-- Kubernetes execution generation and the highest direct route or execution
-- generation. It locks the sandbox row FOR NO KEY UPDATE before it reads
-- them, so a mint in flight under the current epoch (which holds the row
-- locked too) commits first and the reads see it.
CREATE FUNCTION public.sandbox_lifecycle_generation_floor(p_sandbox_id UUID)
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

COMMENT ON FUNCTION public.sandbox_lifecycle_generation_floor(UUID) IS
    'The lowest epoch a new or bumped lifecycle epoch may take: one past every execution generation of p_sandbox_id; locks its sandbox row first';

-- The aggregate's columns are lifecycle bookkeeping, not a change to the
-- sandbox: opening, renewing or closing an operation must not advance
-- `updated_at`, which readers order and page by, and which is a key of
-- idx_sandboxes_suspended_updated_at, so advancing it would also make every
-- one of those updates a non-HOT one. A write that changes any other column
-- advances it as before.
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
