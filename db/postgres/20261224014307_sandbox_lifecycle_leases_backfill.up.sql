-- no-transaction
-- squawk-disable-assume-in-transaction
-- The previous migration's batched lease backfill, run outside a
-- transaction so each batch commits on its own; see the procedure.
CALL public.sandbox_lifecycle_lease_backfill();
