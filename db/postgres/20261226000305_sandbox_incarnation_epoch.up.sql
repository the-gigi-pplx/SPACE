SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Create is a golden-lifecycle operation (docs/transmuter/c2-on-c1, "Create
-- as an operation"): a create's insert opens it, op_kind 'create' at origin
-- 'creating', in the same statement. A failed create deletes the row and
-- tears down the pod (Absent), so the next create of the same sandbox ID
-- inserts a new row whose epoch would start over, and a stale writer of
-- the previous row could still hold an epoch the new one reaches.
--
-- Each insert starts its row's epoch at the next incarnation of this
-- sequence, shifted left by 20 bits, so every incarnation starts above any
-- epoch an earlier one could reach (2^20 bumps each). A writer fenced at an
-- earlier row's epoch matches nothing on the new one. MAXVALUE is 2^43 - 1,
-- the last incarnation whose shifted epoch fits a bigint. The restore-shaped
-- create (a fork restored as a new sandbox) takes its epoch the same way.
CREATE SEQUENCE public.sandbox_incarnation_seq AS bigint START WITH 1 MINVALUE 1 MAXVALUE 8796093022207 NO CYCLE;

COMMENT ON SEQUENCE public.sandbox_incarnation_seq IS
    'A sandbox row''s incarnation: its insert starts lifecycle_epoch at nextval << 20, above every epoch of an earlier row with the same ID';
COMMENT ON COLUMN sandboxes.op_kind IS
    'The open lifecycle operation (create, start, suspend, restore, resume, pause, stop, delete, or a kind a newer release opened); NULL when none is open. A create opens only through the row''s insert';
COMMENT ON COLUMN sandboxes.op_origin IS
    'The stored lifecycle the open operation started from, the state a rollback returns to. A create stores creating: its rollback deletes the row and tears down the pod instead';
