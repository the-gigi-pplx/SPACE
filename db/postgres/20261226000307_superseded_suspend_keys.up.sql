SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- A wake that supersedes a captured suspend (docs/transmuter/c2-on-c1, G12)
-- replaces the suspend's op_key with its own, so a redelivery of the
-- suspend's durable operation would otherwise find the lease free once the
-- wake closes, and suspend the woken sandbox again. op_superseded_keys
-- keeps the keys of the suspends wakes superseded, newest last, and an open
-- with one of them is refused for good. It keeps the last 16, so a
-- redelivery is refused unless 16 later suspends of the same sandbox were
-- superseded before it ran. A reconciler takeover of a captured suspend
-- keeps op_key for this.
--
-- Bookkeeping like the other lease columns: it isn't in updated_at's
-- comparison (sandboxes_before_update), and no index covers it, so the
-- supersede that sets it stays HOT-eligible.
ALTER TABLE public.sandboxes ADD COLUMN op_superseded_keys text[];

COMMENT ON COLUMN sandboxes.op_superseded_keys IS
    'The keys of the last 16 suspends a wake superseded after their capture, newest last; an open with one of them is refused, so a superseded suspend never runs again';
