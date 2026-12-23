-- Dify 1.18.x PostgreSQL 存储治理（层级 2A）：
-- 剥离 workflow_runs.graph 每行重复落盘的 2.4~5.7 MB 静态 DSL JSON，
-- 在分配 TOAST 页和写 pg_wal 之前将 NEW.graph 裁为 23 字节空图占位。
-- 完整保留 workflow_run_id、inputs、outputs、workflow_node_executions、status 与耗时。
-- 可幂等重复执行，不修改 workflows 表中任何已发布工作流定义。

CREATE OR REPLACE FUNCTION strip_workflow_run_graph() RETURNS trigger AS $$
BEGIN
  NEW.graph := '{"nodes":[],"edges":[]}';
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_strip_workflow_run_graph ON workflow_runs;

CREATE TRIGGER trg_strip_workflow_run_graph
BEFORE INSERT OR UPDATE ON workflow_runs
FOR EACH ROW EXECUTE FUNCTION strip_workflow_run_graph();
