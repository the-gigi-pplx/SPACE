-- no-transaction
-- squawk-disable-assume-in-transaction
-- Routing by pod IP (was idx_k8s_executions_active_pod_ip on the executions
-- table): the active execution whose pod has this IP. Not partial (the
-- migration guard forbids partial indexes, see db/README.md), so it holds an
-- entry for every sandbox, NULL for the ones with no pod IP; the lookups
-- spell `execution_active AND execution_terminated_at IS NULL` as a filter on
-- the one or two entries an IP matches. execution_pod_ip becomes an indexed
-- column of sandboxes, so an update that sets or clears it isn't HOT; updates
-- that change neither it nor another indexed column stay HOT.
--
-- CONCURRENTLY because sandboxes takes writes on every lifecycle change, so
-- this is a single-statement migration under the session's timeouts; see
-- 20261202150839_sandbox_k8s_executions_node_active_index for recovering from
-- a failed build.
-- squawk-ignore require-lock-timeout, require-statement-timeout, prefer-robust-stmts
CREATE INDEX CONCURRENTLY idx_sandboxes_execution_pod_ip
    ON public.sandboxes USING btree (execution_pod_ip);
