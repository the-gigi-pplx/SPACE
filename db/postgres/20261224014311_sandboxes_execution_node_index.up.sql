-- no-transaction
-- squawk-disable-assume-in-transaction
-- A node's active executions, by sandbox id (was
-- idx_k8s_executions_node_active_sandbox): the node reference guard's NOT
-- EXISTS and sample, drain's scans and the node-scoped sweeps. Same key as
-- before, so either read is one range in sandbox id order and can be
-- index-only. Not partial (see db/README.md): sandboxes without an execution
-- have a NULL node and sort together. execution_k8s_node_name and
-- execution_active become indexed columns of sandboxes, so an update that
-- changes either isn't HOT.
--
-- CONCURRENTLY because sandboxes takes writes on every lifecycle change, so
-- this is a single-statement migration under the session's timeouts; see
-- 20261202150839_sandbox_k8s_executions_node_active_index for recovering from
-- a failed build.
-- squawk-ignore require-lock-timeout, require-statement-timeout, prefer-robust-stmts
CREATE INDEX CONCURRENTLY idx_sandboxes_execution_node_active
    ON public.sandboxes USING btree (execution_k8s_node_name, execution_active, id);
