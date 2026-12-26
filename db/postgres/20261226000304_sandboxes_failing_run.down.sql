SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

ALTER TABLE public.sandboxes DROP COLUMN failing_run_vetted;
ALTER TABLE public.sandboxes DROP COLUMN failing_run;
