-- no-transaction
-- squawk-disable-assume-in-transaction
-- Leaves idx_sandboxes_target_node dropped. It was partial, and the repository's migration
-- guard rejects a partial index in a rollback too (see db/README.md); the
-- ordered index the up migration names serves every read it did, so the
-- previous release's plans stay node-bounded without it.
SELECT 1;
