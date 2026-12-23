-- ============================================================================
-- Dify 1.18.x + MySQL 8 / 5.7 Binlog 暴涨与写入放大治理脚本（客户 UAT/生产参考）
-- ============================================================================
-- 背景：
--   Dify 1.18 对每次 /v1/workflows/run 写入 2.4~5.7 MB 未压缩 LONGTEXT graph，
--   且默认执行 workflow_runs 的 INSERT(running)+UPDATE(succeeded) 与每个节点的
--   INSERT+2xUPDATE；在 MySQL 默认 binlog_row_image=FULL 下：
--     - 单次 INSERT 写 1 遍 graph（~5 MB）
--     - 单次 UPDATE 写 Before+After 2 遍 graph（~10 MB）
--     - 清理或删旧 App 的 DELETE 再写 1 遍 Before Image（~5 MB）
--   导致单条消息产生 15~20 MB mysql-bin，跑批 50 分钟即可刷出 25+ GB Binlog。
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 一、MySQL 在线动态止血参数（无需重启，立减 80%~95% Binlog；同时建议写入 my.cnf 持久化）
-- ----------------------------------------------------------------------------

-- 1. 仅记录主键与实际变更列，消除 UPDATE 2x5MB 整行镜像及 DELETE 1x5MB 前镜像（最核心！）
--    注：主从复制 100% 兼容；仅需确认无外部 CDC（如 Canal/Debezium）依赖 dify 库全列前镜像。
SET GLOBAL binlog_row_image = 'MINIMAL';

-- 2. 开启 MySQL 8.0.20+ 原生 ZSTD Binlog 事务压缩（将首次 INSERT 载荷再压缩 4~5 倍）
SET GLOBAL binlog_transaction_compression = ON;

-- 3. 缩短 UAT/测试环境 Binlog 过期自动清理时间（示例：24 小时 = 86400 秒；生产按备份策略调整）
SET GLOBAL binlog_expire_logs_seconds = 86400;

-- 核验生效状态：
SHOW VARIABLES WHERE Variable_name IN (
  'binlog_format',
  'binlog_row_image',
  'binlog_transaction_compression',
  'binlog_expire_logs_seconds',
  'max_binlog_size'
);

-- （可选）立即清理历史已占满磁盘的旧 binlog（请先在从库核对已同步位点，再由 DBA 按安全时间点执行）：
-- SHOW BINARY LOGS;
-- PURGE BINARY LOGS BEFORE NOW() - INTERVAL 1 HOUR;


-- ----------------------------------------------------------------------------
-- 二、（可选兜底方案 2A）MySQL 侧 BEFORE INSERT / BEFORE UPDATE 双触发器
-- ----------------------------------------------------------------------------
-- 若客户暂不便在 Dify 容器挂载 huaxia_slim_workflow_execution_repository.py，
-- 可直接在 dify 库部署以下双触发器（注意：必须同时建 INSERT 与 UPDATE 触发器，
-- 否则工作流结束时 SQLAlchemy session.merge() 会用内存中的完整 graph 覆盖回来）。
-- 本触发器仅作用于运行日志表 workflow_runs，不触碰工作流定义表 workflows。

USE dify;

DROP TRIGGER IF EXISTS trg_strip_workflow_run_graph_ins;
DROP TRIGGER IF EXISTS trg_strip_workflow_run_graph_upd;

CREATE TRIGGER trg_strip_workflow_run_graph_ins
BEFORE INSERT ON workflow_runs
FOR EACH ROW
SET NEW.graph = '{"nodes":[],"edges":[]}';

CREATE TRIGGER trg_strip_workflow_run_graph_upd
BEFORE UPDATE ON workflow_runs
FOR EACH ROW
SET NEW.graph = '{"nodes":[],"edges":[]}';

-- 核验触发器：
SHOW TRIGGERS LIKE 'workflow_runs';
