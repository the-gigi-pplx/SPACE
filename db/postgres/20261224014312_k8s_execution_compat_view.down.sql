SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

DROP VIEW IF EXISTS sandbox_k8s_executions;
DROP FUNCTION IF EXISTS public.sandbox_k8s_executions_compat_insert();
DROP FUNCTION IF EXISTS public.sandbox_k8s_executions_compat_delete();
