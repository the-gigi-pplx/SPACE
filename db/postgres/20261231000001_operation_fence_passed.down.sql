SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

ALTER TABLE public.public_operations DROP COLUMN fence_passed_generation;
