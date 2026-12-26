SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Bounded retries (docs/transmuter/c2-on-c1, "Attempt-scoped handles and
-- bounded operations"): every open lifecycle operation has a deadline, and a
-- client that retries a failing start or restore can't keep it failing past
-- one. failing_run is the current run of failed or rolled-back starts and
-- restores on the sandbox, from the first one's close to the latest's. The
-- close of such an operation extends the run, or starts one at its own close;
-- the open of a start or restore drops the run when the last close is older
-- than the operation's deadline, so a run never spans an idle gap.
--
-- The run counts only while its upper bound is last_outcome_at: any other
-- close, and any close by a writer of an older release that doesn't keep the
-- column, moves last_outcome_at past it and ends the run without touching
-- it. failing_run_vetted says the open operation's open was one that drops
-- an ended run: a close extends the run only then, and clears it, so an
-- operation an older release opened (which drops nothing) starts a new run
-- at its close instead of extending one across an idle gap. With the retry bound switched on, the gate holds a sandbox whose run is
-- still going and began more than one operation deadline ago before the next
-- start or restore opens.
--
-- Bookkeeping like the other lease columns: neither is in updated_at's
-- comparison (sandboxes_before_update), and no index covers them, so the
-- writes that keep them stay HOT-eligible.
ALTER TABLE public.sandboxes ADD COLUMN failing_run tstzrange;
ALTER TABLE public.sandboxes ADD COLUMN failing_run_vetted boolean;
