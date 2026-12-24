SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- The leases are advisory to a release without the prototype: dropping them
-- loses only open-operation records and holds, which no other table reads.
DROP TABLE IF EXISTS sandbox_lifecycle_leases;
