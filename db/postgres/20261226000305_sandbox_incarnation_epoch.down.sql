SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

COMMENT ON COLUMN sandboxes.op_origin IS
    'The stored lifecycle the open operation started from, the state a rollback returns to';
COMMENT ON COLUMN sandboxes.op_kind IS
    'The open lifecycle operation (start, suspend, restore, resume, pause, stop, delete, or a kind a newer release opened); NULL when none is open';
DROP SEQUENCE public.sandbox_incarnation_seq;
