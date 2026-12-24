SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- A release without the one clock never calls it.
DROP FUNCTION IF EXISTS public.sandbox_lifecycle_generation_floor(UUID);
