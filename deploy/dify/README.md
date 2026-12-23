# Dify 1.18.x 数据库写入放大与 MySQL Binlog 暴涨治理指南

## 一、问题根因（PostgreSQL 与客户 MySQL 实证）

Dify 1.18 在每次调用 `POST /v1/workflows/run` 时存在三重写入放大：

1. **巨型静态 `graph` 每行重复落盘**：`SQLAlchemyWorkflowExecutionRepository._to_db_model` 每次都会把整份工作流 DSL 的 `graph` JSON（标准未折叠版 `4.35~5.69 MB`，图收敛版 `2.38 MB`）写入 `workflow_runs.graph`。PostgreSQL 经 `pglz` TOAST 压缩后单行仍占 `~1.0~2.3 MB`；**MySQL InnoDB `LONGTEXT` 默认无压缩，原样落盘 `4.35~5.69 MB`**。
2. **高频 `INSERT` + 双重 `UPDATE` 事务风暴（MySQL `binlog_row_image=FULL` 下放大 3~4 倍）**：
   - `workflow_runs`：启动时 `INSERT(status='running', graph=5MB)`，结束时 `UPDATE(status='succeeded', outputs=...)`。在 MySQL 默认 `binlog_row_image=FULL` 下，`UPDATE` 会把修改前整行（Before Image `5 MB`）+ 修改后整行（After Image `5 MB`）再次写入 `mysql-bin`，**单条消息仅 `workflow_runs` 就会产生 `15~17 MB` 未压缩 Binlog**。
   - `workflow_node_executions`：`workflow_persistence.py` 对**每个节点**提交 **3 次写事务**（`RUNNING` `INSERT` + `status` `UPDATE` + `save_execution_data` `UPDATE`），1 个 5~14 节点请求触发 `15~42` 次节点表写入，且 `start`/`join`/`outlet`/`code` 节点重复拷贝 6 遍 `state_json`/`result_json`。
3. **循环批量 `DELETE` 二次打爆 Binlog**：
   - 若测试中反复“删除旧 App 再新建导入”（触发 `remove_app_and_related_data_task` 分批循环 `DELETE` `workflow_node_executions`、`workflow_app_logs`、`workflow_runs`），或开启了定时清理任务但 MySQL 仍为 `binlog_row_image=FULL`，每删 1 行 `workflow_runs` 还会把 `5 MB` 的 Before Image 再写一遍 `mysql-bin`。

---

## 二、四层综合治理方案（Dify 侧 + 数据库侧）

### 层级 1：统一发布 `--compact` 图收敛版 DSL（单次原图减半 45%~58%）

`scripts/build_shim_workflows.py` CLI 已默认开启 `--compact`（合并同代码 `pre/preimg` 与多路 `*merge` 节点，将 `graph` 压至 `~2.38 MB`）：

```bash
# 生成行内模型图收敛版 DSL
python -m scripts.build_shim_workflows --profile bank --overwrite --output-dir examples/dify/compact-bank

# 生成本机 shim 图收敛版 DSL
python -m scripts.build_shim_workflows --profile shim --overwrite --output-dir examples/dify/compact-shim
```

> **运维铁律**：升级工作流时必须在**同一个现有 App 内覆盖导入 DSL 并重新发布（Publish）**，严禁“删除旧 App 再新建”，避免触发后台循环批量 `DELETE` 三张表打爆 Binlog。

### 层级 2：启用 Dify 1.18 官方可插拔双瘦身仓储（Dify 侧核心治本，**0 次 `UPDATE`**、写入直降 **97%~99%+**）

无需改动 Dify 镜像源码，仅需挂载单个只读文件 [huaxia_slim_workflow_execution_repository.py](file:///mnt/c/Users/anlin/Desktop/盈米/蜂鸟项目/华夏理财/deploy/dify/huaxia_slim_workflow_execution_repository.py)（确保 `chmod 644`）并按 [dify.slim.env.example](file:///mnt/c/Users/anlin/Desktop/盈米/蜂鸟项目/华夏理财/deploy/dify/dify.slim.env.example) 配置 `.env`：

1. `compose.yaml` 为 `api`、`worker`（及 `beat`）增加只读挂载：
   ```yaml
   volumes:
     - ./huaxia_slim_workflow_execution_repository.py:/app/api/core/repositories/huaxia_slim_workflow_execution_repository.py:ro
   ```
2. `dify.env` 配置双仓储与档位：
   ```dotenv
   CORE_WORKFLOW_EXECUTION_REPOSITORY=core.repositories.huaxia_slim_workflow_execution_repository.SlimSQLAlchemyWorkflowExecutionRepository
   CORE_WORKFLOW_NODE_EXECUTION_REPOSITORY=core.repositories.huaxia_slim_workflow_execution_repository.SlimSQLAlchemyWorkflowNodeExecutionRepository
   HUAXIA_STRIP_WORKFLOW_RUN_GRAPH=true
   HUAXIA_PRESERVE_DEBUG_GRAPH=true
   HUAXIA_DEFER_RUNNING_WORKFLOW_INSERT=true
   HUAXIA_SLIM_NODE_EXECUTION_MODE=slim
   HUAXIA_STRIP_CODE_STATE_ECHO=true
   ```

**`HUAXIA_SLIM_NODE_EXECUTION_MODE` 四档对比（全部档位均为单次 `INSERT`、`0` 次 `UPDATE`）**：

| 档位 | `workflow_node_executions` 写入行数 | 载荷策略 | 适用场景 |
| --- | --- | --- | --- |
| `slim`（**默认推荐**） | 全路径节点各 1 行（`0 UPDATE`） | 剥离透传节点副本与成功 `code` 节点大状态回显；**100% 保留全部节点耗时轨迹、`llm` 节点与失败节点完整现场** | 本地验收、UAT 联调、生产默认 |
| `llm_and_errors` | 快路径 **0 行**，LLM 路径仅写 LLM 节点 | 跳过成功规则/路由节点，保留全部 `llm`/`agent`/`tool` 与失败节点 | 高并发生产/UAT 极致降写 |
| `errors_only` | 成功运行 **0 行**，仅异常落库 | 仅失败/异常/重试时写入节点现场 | 压测或超大规模吞吐场景 |
| `coalesce_only` | 全路径节点各 1 行（`0 UPDATE`） | 保留所有节点完整原文载荷，仅消除 2 次 `UPDATE` | 需全节点原始字段审计 |

### 层级 3：数据库侧止血与兜底（MySQL 客户环境 & PostgreSQL 本地环境）

#### 客户 MySQL 环境（必配，在线动态生效无需重启）
直接交由 DBA 执行 [dify_118_mysql_optimization.sql](file:///mnt/c/Users/anlin/Desktop/盈米/蜂鸟项目/华夏理财/deploy/dify/dify_118_mysql_optimization.sql)：
- `SET GLOBAL binlog_row_image = 'MINIMAL';`（彻底消灭 `UPDATE` 前后整行镜像与 `DELETE` 前镜像，立减 80%+ Binlog）
- `SET GLOBAL binlog_transaction_compression = ON;`（MySQL 8.0.20+ ZSTD 事务压缩，再降 4~5 倍）
- `SET GLOBAL binlog_expire_logs_seconds = 86400;`（自动过期回收 `mysql-bin`）
- 若暂不便挂载容器 `.py` 文件，脚本下半部分提供 MySQL `BEFORE INSERT` + `BEFORE UPDATE` 双触发器作为 DB 侧兜底防线。

#### PostgreSQL 环境
- 触发器安装与测试日志秒级截断脚本见 [dify_118_storage_optimization.sql](file:///mnt/c/Users/anlin/Desktop/盈米/蜂鸟项目/华夏理财/deploy/dify/dify_118_storage_optimization.sql) 与 [dify_storage_maintenance.py](file:///mnt/c/Users/anlin/Desktop/盈米/蜂鸟项目/华夏理财/scripts/dify_storage_maintenance.py)：
  ```bash
  python scripts/dify_storage_maintenance.py --install-trigger --status
  python scripts/dify_storage_maintenance.py --truncate-runs --status
  ```

### 层级 4：官方生命周期滚动清理（控住稳态容量）

1. 在 `dify.env` 启用精确级联清理（**切勿开启仅限 SaaS 免费租户的 `ENABLE_WORKFLOW_RUN_CLEANUP_TASK`**，**切勿将 `WORKFLOW_NODE_EXECUTION_STORAGE` 切为 `hybrid` 或调小 `WORKFLOW_VARIABLE_TRUNCATION_MAX_SIZE`**）：
   ```dotenv
   WORKFLOW_LOG_CLEANUP_ENABLED=true
   WORKFLOW_LOG_RETENTION_DAYS=3
   WORKFLOW_LOG_CLEANUP_BATCH_SIZE=500
   ENABLE_WORKFLOW_RUN_CLEANUP_TASK=false
   WORKFLOW_NODE_EXECUTION_STORAGE=rdbms
   ```
2. 在 `compose.yaml` 中运行 `beat` 调度容器（且 `worker` 订阅默认 `retention` 队列）：
   ```yaml
   beat:
     <<: *dify
     environment:
       MODE: beat
       MIGRATION_ENABLED: 'false'
     depends_on:
       api: { condition: service_healthy }
   ```
3. **注意**：在 MySQL 上启用定时清理前，务必先完成 `binlog_row_image = 'MINIMAL'`，避免凌晨 02:00 批量 `DELETE` 时再刷出大体积前镜像 Binlog。

## 三、WSL2 / Windows `.vhdx` 物理空间回收

清理数据库或 Docker 卷后，若 Windows 宿主机 `.vhdx` 文件停留在历史高水位线：
- 若已启用稀疏 VHD，在 WSL 内执行 `sync && sudo fstrim -v /`；
- 否则在 Windows 管理员 PowerShell 执行：
  ```powershell
  wsl --shutdown
  Optimize-VHD -Path "D:\WSL\ext4.vhdx" -Mode Full
  ```
  （Windows 家庭版可用 `diskpart`：`select vdisk file="..."` → `attach vdisk readonly` → `compact vdisk` → `detach vdisk`。）
