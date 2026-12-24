SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Shadow-only: nothing decides behavior from the table, so dropping it loses
-- only the follower's mirror, which it rebuilds from sandboxes when the table
-- is back.
DROP TABLE sandbox_documents;
