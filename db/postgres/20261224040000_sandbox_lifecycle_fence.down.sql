SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- A release without the fence passes no epoch and calls no function.
ALTER TABLE sandbox_lifecycle_leases DROP COLUMN IF EXISTS op_key_epoch;
ALTER TABLE sandbox_lifecycle_leases DROP COLUMN IF EXISTS op_key;
DROP FUNCTION IF EXISTS public.sandbox_lifecycle_fence_assert(UUID, BIGINT);
DROP FUNCTION IF EXISTS public.sandbox_lifecycle_fence_holds(UUID, BIGINT);
