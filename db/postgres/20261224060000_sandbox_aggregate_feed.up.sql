SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- The sandbox aggregate prototype's enforce slice and change feed
-- (docs/transmuter/c2-sandbox-aggregate).
--
-- The fence. A process with SPACE_SANDBOX_AGGREGATE_ENFORCE on decides a
-- suspend or a user restore from the sandbox's document and marks its
-- transaction with the `space.sandbox_aggregate_writer` setting before it
-- projects the row. Any other change of a sandbox's lifecycle or restore
-- lease token is a legacy writer's, which the document didn't decide: the
-- trigger bumps the document's version, so an enforced step that read the
-- document before it loses its compare-and-set, and drops the open
-- operation's owner from a schema-1 document, so a lease the legacy writer
-- replaced can't settle.
-- The bump runs in the legacy writer's transaction, under its row lock: a
-- document write (the shadow follower's compare-and-set included) waits for
-- that transaction to end.
--
-- The feed. While a consumer has heartbeated within five minutes, every
-- lifecycle change appends one row, so the shadow follower sees transitions
-- that finish between two of its scans. With no live consumer it appends
-- nothing, and nothing grows.
CREATE TABLE sandbox_lifecycle_changes (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sandbox_id UUID NOT NULL,
    from_lifecycle TEXT NOT NULL,
    to_lifecycle TEXT NOT NULL,
    node_id UUID,
    enforced BOOLEAN NOT NULL,
    changed_at TIMESTAMPTZ NOT NULL
);

-- One row: the feed's consumer's last heartbeat.
CREATE TABLE sandbox_lifecycle_feed_consumer (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    heartbeat_at TIMESTAMPTZ NOT NULL
);

CREATE FUNCTION public.sandboxes_aggregate_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    is_enforced BOOLEAN := current_setting('space.sandbox_aggregate_writer', TRUE)
        IS NOT DISTINCT FROM 'enforce';
BEGIN
    IF NOT is_enforced THEN
        -- Only a document this release reads loses its owner: schema 1
        -- written as the integer the reader accepts (JSONB equality would
        -- also match `1.0`, which the reader holds as unknown), with an
        -- object operation. Anything else (a newer release's document, a
        -- malformed one) keeps its fields, and still loses its version;
        -- `#-` on a non-object operation could fail the legacy write.
        UPDATE sandbox_documents
           SET version = version + 1,
               doc = CASE WHEN jsonb_typeof(doc->'schema') = 'number'
                               AND doc->>'schema' = '1'
                               AND jsonb_typeof(doc->'operation') = 'object'
                          THEN doc #- '{operation,owner}'
                          ELSE doc END,
               updated_at = now()
         WHERE sandbox_id = NEW.id;
    END IF;
    IF NEW.lifecycle IS DISTINCT FROM OLD.lifecycle
       AND EXISTS (
           SELECT 1
             FROM sandbox_lifecycle_feed_consumer
            WHERE heartbeat_at > now() - INTERVAL '5 minutes'
       ) THEN
        INSERT INTO sandbox_lifecycle_changes
            (sandbox_id, from_lifecycle, to_lifecycle, node_id, enforced, changed_at)
        VALUES
            (NEW.id, OLD.lifecycle, NEW.lifecycle, NEW.active_node_id, is_enforced,
             NEW.lifecycle_changed_at);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER sandboxes_aggregate_change
    AFTER UPDATE ON public.sandboxes
    FOR EACH ROW
    WHEN (
        NEW.lifecycle IS DISTINCT FROM OLD.lifecycle
        OR NEW.restore_lease_token IS DISTINCT FROM OLD.restore_lease_token
    )
    EXECUTE FUNCTION public.sandboxes_aggregate_change();
