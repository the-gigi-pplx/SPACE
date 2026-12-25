SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- See the README's migration story: a release without the lease serializes
-- lifecycle with the legacy guards this one deleted, so a rollback is a
-- redeploy of that release after this down migration.
DROP FUNCTION IF EXISTS public.sandbox_lifecycle_generation_floor(UUID);
DROP FUNCTION IF EXISTS public.sandbox_lifecycle_fence_assert(UUID, BIGINT);
DROP PROCEDURE IF EXISTS public.sandbox_lifecycle_lease_backfill();
DROP TRIGGER IF EXISTS sandboxes_lifecycle_lease_insert ON sandboxes;
DROP FUNCTION IF EXISTS public.sandbox_lifecycle_lease_insert();
DROP TABLE IF EXISTS sandbox_lifecycle_leases;
