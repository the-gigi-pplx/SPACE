SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- The claim generation under which a user's wake passed the suspend fence
-- (docs/transmuter/g7-shared-core): it settled any pending suspend and goes
-- on to the runtime. A waiter whose budget ends answers a wake executing
-- past the fence as the recoverable sandbox timeout, and one still held by
-- a suspend as in progress, from this record rather than from what the
-- sandbox row looks like then. A claim moves claim_generation, so a record
-- from an earlier attempt never matches.
ALTER TABLE public.public_operations ADD COLUMN fence_passed_generation bigint;

COMMENT ON COLUMN public_operations.fence_passed_generation IS
    'The claim generation under which a user wake passed the suspend fence; it matches claim_generation only for the attempt that passed it';
