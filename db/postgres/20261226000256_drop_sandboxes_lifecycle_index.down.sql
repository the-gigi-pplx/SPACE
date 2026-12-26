-- no-transaction
-- squawk-disable-assume-in-transaction
-- Rebuilds idx_sandboxes_lifecycle as the baseline created it.
--
-- CONCURRENTLY because sandboxes takes writes on every lifecycle change: a
-- plain build holds SHARE on the table and would stall them for its duration.
-- That makes this a single-statement `-- no-transaction` migration. A failed
-- build can leave an INVALID index behind while this migration stays recorded
-- as applied. There's no IF NOT EXISTS so that a rerun fails on that index
-- instead of skipping it; to recover, run this migration's up statement by
-- hand and rerun the down. The statement runs under the session's lock and
-- statement timeouts (see db/README.md).
-- squawk-ignore require-lock-timeout, require-statement-timeout, prefer-robust-stmts
CREATE INDEX CONCURRENTLY idx_sandboxes_lifecycle
    ON public.sandboxes USING btree (lifecycle);
