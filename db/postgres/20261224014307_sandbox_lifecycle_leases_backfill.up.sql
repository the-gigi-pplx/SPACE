-- no-transaction
-- squawk-disable-assume-in-transaction
-- A lifecycle lease for every sandbox that predates the previous migration's
-- insert trigger (docs/transmuter/c1-golden-lifecycle). Outside a
-- transaction, so it never holds a lock on sandboxes for the whole table:
-- each batch reads up to 1000 sandboxes in id order, inserts their missing
-- leases and commits. The new table's foreign key only takes key-share row
-- locks on the batch's sandboxes, which ordinary sandbox updates don't wait
-- on. Rerunnable: an existing lease is kept. It ends by checking that every
-- sandbox has its lease, so a release that depends on them never runs
-- against a partial backfill.
DO $$
DECLARE
    cursor_id UUID;
    batch_end UUID;
    missing BIGINT;
    session_lock_timeout TEXT := current_setting('lock_timeout');
BEGIN
    -- Each batch's lock wait is short; the session's own bound comes back
    -- at the end.
    PERFORM set_config('lock_timeout', '1s', false);
    LOOP
        SELECT max(id) INTO batch_end
          FROM (SELECT id FROM sandboxes
                 WHERE cursor_id IS NULL OR id > cursor_id
                 ORDER BY id
                 LIMIT 1000) AS batch;
        EXIT WHEN batch_end IS NULL;
        INSERT INTO sandbox_lifecycle_leases (sandbox_id)
        SELECT id FROM sandboxes
         WHERE (cursor_id IS NULL OR id > cursor_id) AND id <= batch_end
            ON CONFLICT (sandbox_id) DO NOTHING;
        cursor_id := batch_end;
        COMMIT;
    END LOOP;
    SELECT count(*) INTO missing
      FROM sandboxes s
     WHERE NOT EXISTS (SELECT 1 FROM sandbox_lifecycle_leases l WHERE l.sandbox_id = s.id);
    PERFORM set_config('lock_timeout', session_lock_timeout, false);
    IF missing > 0 THEN
        RAISE EXCEPTION '% sandboxes have no lifecycle lease after the backfill', missing;
    END IF;
END
$$;
