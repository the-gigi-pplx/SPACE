SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- The lowest release level whose executor runs an operation as the release
-- that recorded it meant (docs/transmuter/g7-shared-core, "Release pair").
-- NULL is any level. A dispatcher below it leaves the operation unclaimed,
-- and a cluster controller below it holds at startup while one is queued or
-- running, so a rolled-back controller never runs work only a newer one
-- runs correctly, whether or not a newer process is still connected. A
-- metadata-only add: no rewrite, and no index covers it.
ALTER TABLE public.public_operations ADD COLUMN requires_level integer;

COMMENT ON COLUMN public_operations.requires_level IS
    'The lowest release level whose executor may run this operation; NULL is any. A dispatcher below it leaves the operation unclaimed, and a controller below it holds at startup while one is queued or running';
