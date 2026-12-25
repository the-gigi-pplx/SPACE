SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- One lifecycle lease per sandbox (docs/transmuter/c1-golden-lifecycle).
-- pplx-space-sandbox-store owns it. It's the only serialization of the user
-- lifecycle operations (start, stop, suspend, restore and wake, delete): each
-- of their writes either carries the epoch of the operation that made it
-- (the owner's writes, including detached work that finishes after the
-- operation closed) or, made outside an operation (a pause's or a resume's
-- stamp), lands only while no operation is open and no hold is set. Both
-- conditions lock this row in the write's own statement, so an acquire or a
-- takeover, which updates the row, waits for a write that passed and makes
-- a later one miss. The background writers (drain, sweepers, node reports)
-- keep their own guards for now; the README lists them.
--
-- Opening an operation is one conditional UPDATE that bumps `epoch` and
-- fills the op_* columns; its final write clears them under the same epoch,
-- in the same statement. A takeover of an expired operation bumps the epoch
-- again, so the actor it superseded holds a stale epoch and every write it
-- makes matches no row.
--
-- Every sandbox has exactly one row: the trigger below inserts it with the
-- sandbox, and the next migration backfills the existing ones. So an
-- acquire is always an UPDATE, and a refusal takes no lock. The only index
-- is the primary key, which no verb changes, so every update can be HOT; the
-- reconciler's scan for expired operations reads the table instead.
CREATE TABLE sandbox_lifecycle_leases (
    sandbox_id UUID NOT NULL,
    epoch BIGINT NOT NULL DEFAULT 0,
    op_kind TEXT,
    op_owner TEXT,
    op_origin TEXT,
    op_opened_at TIMESTAMPTZ,
    op_deadline TIMESTAMPTZ,
    op_key TEXT,
    op_key_epoch BIGINT,
    op_join TEXT,
    last_outcome TEXT,
    last_outcome_at TIMESTAMPTZ,
    hold_reason TEXT,
    CONSTRAINT sandbox_lifecycle_leases_pkey PRIMARY KEY (sandbox_id),
    CONSTRAINT sandbox_lifecycle_leases_epoch_check CHECK (epoch >= 0),
    CONSTRAINT sandbox_lifecycle_leases_open_op_check CHECK (
        (op_kind IS NULL AND op_owner IS NULL AND op_origin IS NULL
            AND op_opened_at IS NULL AND op_deadline IS NULL)
        OR (op_kind IS NOT NULL AND op_owner IS NOT NULL AND op_origin IS NOT NULL
            AND op_opened_at IS NOT NULL AND op_deadline IS NOT NULL)
    ),
    CONSTRAINT sandbox_lifecycle_leases_outcome_check CHECK (
        (last_outcome IS NULL) = (last_outcome_at IS NULL)
    ),
    CONSTRAINT sandbox_lifecycle_leases_sandbox_id_fkey
        FOREIGN KEY (sandbox_id) REFERENCES sandboxes (id) ON DELETE CASCADE
) WITH (fillfactor = 70);
-- space-allow-rollback-unsafe: sandbox_lifecycle_leases.sandbox_id: schema: a release without the table deletes sandboxes, and the cascade removes their leases with them

COMMENT ON TABLE sandbox_lifecycle_leases IS
    'Per-sandbox lifecycle lease: a fencing epoch and the one open lifecycle operation it guards; the only lifecycle serialization';
COMMENT ON COLUMN sandbox_lifecycle_leases.epoch IS
    'Bumped by every opened operation and every takeover; a write carrying an older epoch is stale. 0: no operation has opened yet';
COMMENT ON COLUMN sandbox_lifecycle_leases.op_kind IS
    'The open operation (start, suspend, restore, resume, pause, stop, delete); NULL when none is open';
COMMENT ON COLUMN sandbox_lifecycle_leases.op_origin IS
    'The stored lifecycle the open operation started from, the state a rollback returns to';
COMMENT ON COLUMN sandbox_lifecycle_leases.op_deadline IS
    'After this the reconciler may take the operation over and converge, roll back or quarantine it';
COMMENT ON COLUMN sandbox_lifecycle_leases.op_key IS
    'The operation that opened the current epoch (a public operation ID), kept after it closes; NULL for an opener with no key';
COMMENT ON COLUMN sandbox_lifecycle_leases.op_key_epoch IS
    'The epoch op_key opened; a retry reuses the epoch only while it is still this one';
COMMENT ON COLUMN sandbox_lifecycle_leases.op_join IS
    'Which wakes may join the open operation instead of being refused (the opening action); NULL: none. Set by every open and cleared by a takeover, so it only means anything while an operation is open';
COMMENT ON COLUMN sandbox_lifecycle_leases.hold_reason IS
    'Set by a quarantine: no operation opens and no idle write lands until an operator clears it';

-- Every sandbox gets its lease with its row, whichever release inserts it.
CREATE FUNCTION public.sandbox_lifecycle_lease_insert()
    RETURNS TRIGGER
    LANGUAGE plpgsql
    AS $$
BEGIN
    INSERT INTO sandbox_lifecycle_leases (sandbox_id) VALUES (NEW.id)
        ON CONFLICT (sandbox_id) DO NOTHING;
    RETURN NULL;
END
$$;

CREATE TRIGGER sandboxes_lifecycle_lease_insert
    AFTER INSERT ON sandboxes
    FOR EACH ROW
    EXECUTE FUNCTION public.sandbox_lifecycle_lease_insert();

-- The backfill the next migration runs (CALL, outside a transaction, so the
-- trigger's lock on sandboxes is only held for this file's DDL): a lease for
-- every sandbox that predates the insert trigger above. It never
-- holds a lock on sandboxes for the whole table: each batch reads up to 1000
-- sandboxes in id order, inserts their missing leases and commits. The
-- foreign key only takes key-share row locks on the batch's sandboxes,
-- which ordinary sandbox updates don't wait on. Rerunnable: an existing
-- lease is kept. It ends by checking that every sandbox has its lease, so a
-- release that depends on them never runs against a partial backfill.
CREATE PROCEDURE public.sandbox_lifecycle_lease_backfill()
    LANGUAGE plpgsql
    AS $$
DECLARE
    cursor_id UUID;
    batch_end UUID;
    missing BIGINT;
    session_lock_timeout TEXT := current_setting('lock_timeout');
BEGIN
    -- Each batch's lock wait is short; the session's own bound comes back
    -- at the end.
    PERFORM set_config('lock_timeout', '1s', false);
    LOOP
        SELECT batch.id INTO batch_end
          FROM (SELECT id FROM sandboxes
                 WHERE cursor_id IS NULL OR id > cursor_id
                 ORDER BY id
                 LIMIT 1000) AS batch
         ORDER BY batch.id DESC
         LIMIT 1;
        EXIT WHEN batch_end IS NULL;
        INSERT INTO sandbox_lifecycle_leases (sandbox_id)
        SELECT id FROM sandboxes
         WHERE (cursor_id IS NULL OR id > cursor_id) AND id <= batch_end
            ON CONFLICT (sandbox_id) DO NOTHING;
        cursor_id := batch_end;
        COMMIT;
    END LOOP;
    SELECT count(*) INTO missing
      FROM sandboxes s
     WHERE NOT EXISTS (SELECT 1 FROM sandbox_lifecycle_leases l WHERE l.sandbox_id = s.id);
    PERFORM set_config('lock_timeout', session_lock_timeout, false);
    IF missing > 0 THEN
        RAISE EXCEPTION '% sandboxes have no lifecycle lease after the backfill', missing;
    END IF;
END
$$;

COMMENT ON PROCEDURE public.sandbox_lifecycle_lease_backfill() IS
    'Inserts the missing lifecycle lease of every sandbox in committed batches of 1000; fails unless every sandbox ends with one';

-- The fence for a write that has no row count to report a refusal through
-- (a transaction that already read and checked its rows): it raises SQLSTATE
-- LF001 unless the write may land, which aborts the caller's transaction, and
-- returns TRUE otherwise, so the write can call it in its own WHERE instead
-- of in a statement of its own.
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
       FROM sandbox_lifecycle_leases
      WHERE sandbox_id = p_sandbox_id
        AND CASE WHEN p_epoch IS NULL THEN op_kind IS NULL AND hold_reason IS NULL
                 ELSE epoch = p_epoch END
        FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'sandbox %: lifecycle lease refuses a write at epoch %', p_sandbox_id, p_epoch
            USING ERRCODE = 'LF001';
    END IF;
    RETURN TRUE;
END
$$;

COMMENT ON FUNCTION public.sandbox_lifecycle_fence_assert(UUID, BIGINT) IS
    'Raises SQLSTATE LF001 unless a lifecycle write at p_epoch (NULL: outside any operation) may land on p_sandbox_id';

-- One clock: an execution's generation is the lease epoch that created it,
-- so a new or bumped epoch jumps past every generation the sandbox already
-- has. This is the floor such an epoch takes: one past the highest
-- Kubernetes execution generation and the highest direct route or execution
-- generation. It locks the lease row FOR UPDATE before it reads them, so a
-- mint in flight under the current epoch (which holds the row FOR SHARE)
-- commits first and the reads see it.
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
