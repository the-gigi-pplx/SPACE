SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Turn enforce off everywhere first: without the trigger, a legacy write no
-- longer fences the document, and an enforced step could settle an operation
-- a legacy writer replaced. The feed is a cache of transitions; dropping it
-- loses only rows the follower hadn't drained.
DROP TRIGGER sandboxes_aggregate_change ON public.sandboxes;
DROP FUNCTION public.sandboxes_aggregate_change();
DROP TABLE sandbox_lifecycle_feed_consumer;
DROP TABLE sandbox_lifecycle_changes;
