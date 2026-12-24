SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- One lifecycle lease per sandbox, for the golden-lifecycle prototype
-- (docs/transmuter/c1-golden-lifecycle). pplx-space-sandbox-store owns it.
-- Additive: only the API reads or writes it, and only while
-- SPACE_GOLDEN_LIFECYCLE is shadow or enforce; with the default, off, no
-- release touches it.
--
-- The lease is the operation, not a separate lock. Opening a lifecycle
-- operation is one conditional upsert that bumps `epoch` and fills the op_*
-- columns; closing it clears them under the same epoch. A takeover of an
-- expired operation bumps the epoch again, so the actor it superseded holds
-- a stale epoch, and every write it makes under that epoch matches no row.
--
-- The row is created by the first operation and removed with its sandbox by
-- the cascade.
CREATE TABLE sandbox_lifecycle_leases (
    sandbox_id UUID NOT NULL,
    epoch BIGINT NOT NULL,
    op_kind TEXT,
    op_owner TEXT,
    op_origin TEXT,
    op_opened_at TIMESTAMPTZ,
    op_deadline TIMESTAMPTZ,
    last_outcome TEXT,
    last_outcome_at TIMESTAMPTZ,
    hold_reason TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT sandbox_lifecycle_leases_pkey PRIMARY KEY (sandbox_id),
    CONSTRAINT sandbox_lifecycle_leases_epoch_check CHECK (epoch > 0),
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
);
-- space-allow-rollback-unsafe: sandbox_lifecycle_leases.sandbox_id: schema: a release without the table deletes sandboxes, and the cascade removes their leases with them

-- The reconciler's scan for operations past their deadline. Not partial: the
-- migration guard forbids partial indexes; rows with no open operation sort
-- last as NULLs.
CREATE INDEX sandbox_lifecycle_leases_op_deadline_idx
    ON sandbox_lifecycle_leases USING btree (op_deadline);

COMMENT ON TABLE sandbox_lifecycle_leases IS
    'Per-sandbox lifecycle lease: a fencing epoch and the one open lifecycle operation it guards';
COMMENT ON COLUMN sandbox_lifecycle_leases.epoch IS
    'Bumped by every opened operation and every takeover; a write carrying an older epoch is stale';
COMMENT ON COLUMN sandbox_lifecycle_leases.op_kind IS
    'The open operation (start, suspend, restore, resume, pause, stop, delete); NULL when none is open';
COMMENT ON COLUMN sandbox_lifecycle_leases.op_origin IS
    'The stored lifecycle the open operation started from, the state a rollback returns to';
COMMENT ON COLUMN sandbox_lifecycle_leases.op_deadline IS
    'After this the reconciler may take the operation over and converge, roll back or quarantine it';
COMMENT ON COLUMN sandbox_lifecycle_leases.hold_reason IS
    'Set by a quarantine: no operation opens until an operator clears it';
