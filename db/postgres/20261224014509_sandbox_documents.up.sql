SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- The sandbox aggregate prototype (docs/transmuter/c2-sandbox-aggregate): one
-- versioned document per sandbox. pplx-space-sandbox-aggregate-store owns the
-- table and writes a row only by compare-and-set on `version`, which is also
-- the fencing epoch of the operation the document has open.
--
-- Additive and shadow-only: the cluster controller's shadow follower writes
-- it when SPACE_SANDBOX_AGGREGATE_SHADOW_ENABLED is on, and nothing reads it
-- to decide behavior.
--
-- No foreign key to sandboxes: a document write would then take a KEY SHARE
-- lock on the sandboxes row, which the legacy writers lock FOR UPDATE, and the
-- follower would queue behind them. A document whose sandbox row is gone is
-- the follower's to prune.
--
-- The database doesn't check the document's shape: the store's Rust type and
-- the document's own `schema` field do, so a schema change needs no migration.
CREATE TABLE sandbox_documents (
    sandbox_id UUID PRIMARY KEY,
    version BIGINT NOT NULL CHECK (version >= 1),
    doc JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
