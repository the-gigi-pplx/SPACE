SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Suspended means durable (docs/transmuter/c2-on-c1, G12): a suspend stays
-- open through its upload and register, and a wake may supersede it once
-- its local capture has landed on the node. op_captured_epoch records that
-- step: the epoch of the suspend whose capture landed, written under that
-- suspend's epoch. It's current only while op_kind is suspend and it equals
-- lifecycle_epoch, so every open, takeover or bump makes an old value stale
-- and nothing has to clear it.
--
-- Bookkeeping like the other lease columns: it isn't in updated_at's
-- comparison (sandboxes_before_update), and no index covers it, so the write
-- that sets it stays HOT-eligible.
ALTER TABLE public.sandboxes ADD COLUMN op_captured_epoch bigint;

COMMENT ON COLUMN sandboxes.op_captured_epoch IS
    'The epoch of the open suspend whose local capture landed on its node; current only while op_kind is suspend and it equals lifecycle_epoch. A wake may supersede that suspend';
