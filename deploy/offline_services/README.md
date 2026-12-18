# 华夏理财现券与资金解析离线包（20261218）

适用于 Linux x86_64。同机运行两个程序：接收服务监听 `18181`，测试台监听 `18182`，接收服务另在回环地址 `127.0.0.1:18185` 开放内部测试通道（不对外暴露）。版本、依赖轮包和 Dify 工作流摘要见 `VERSION.json`。

## 本次升级变更要点（相对 20261216-r2）

1. **ES 类型裁剪与容错提速**：行情询价仅查债券，成交/产品户编号自动优先查资管产品，减少无效索引查询，并补充熔断与限流保护。不要求重建 ES 索引或修改映射。
2. **解析逻辑统一收敛到 Dify 工作流**：现券与资金解析规则、ES 路由计划、模型提示词与结构化输出全部收敛进随包两份 Dify 1.18 DSL（`dify/huaxia-spot-bond-context.yml` 与 `dify/huaxia-context.yml`），请务必在 Dify 1.18 重新导入并发布。
3. **跑批测试强制接入真实 Dify**：现券与资金跑批全面禁用本地 `dsl` 兜底模式（`MSG_TESTER_BATCH_MODE=dify`），与模拟测试、联网测试、线上 18181 保持完全一致的解析链路与运行号（`run_id`）证据。旧配置若仍为 `MSG_TESTER_BATCH_MODE=dsl`，升级后必须改为 `dify` 并配置专用 Dify 地址与密钥文件。

## 首次安装

用后续负责运维的同一普通用户，在有执行权限的本地磁盘解压到新目录（避免覆盖运行中的旧版）：

```sh
sha256sum -c huaxia-services-linux-x86_64.tar.gz.sha256
tar -xzf huaxia-services-linux-x86_64.tar.gz
cd huaxia-services
./verify.sh
./check-config.sh
./selftest.sh
./init.sh
```

配置好 `msg_receiver.env`、`msg_tester_web.env`（及 Dify 密钥文件）后：

```sh
./check-config.sh
./dify-check.sh      # 校验 Dify 连通性（接入行内 Dify 后执行）
./es-check.sh        # 只读校验 ES 索引（接入远程 ES 后执行）
./start.sh
./status.sh
```

首次运行 `./init.sh` 或 `./start.sh` 会自动从模板生成 `msg_receiver.env`、`msg_tester_web.env` 及本机内部通道密钥（两端 `MSG_TESTER_INTERNAL_PORT` 与 `MSG_TESTER_INTERNAL_KEY` 必须一致）。包内自带便携 Python 3.12 及全部 Linux x86_64 依赖，无需系统 Python、pip、Docker、Node.js 或公网。

打开 `http://127.0.0.1:18182/` 进入测试台（含本地测试、联网测试、模糊匹配与跑批测试 `/batch`、`/batch#money`）。跑批模板、字段与计分规则见 `README-money-batch.md`。

## 启停与巡检命令

| 命令 | 用途 |
| --- | --- |
| `./start.sh` | 校验文件和配置，识别同机旧版，按 18181 → 18182 顺序启动；已健康运行的服务不会重复创建。 |
| `./stop.sh` | 先停测试台 18182，再停接收端 18181；可在新目录直接执行以安全关停同机旧版。 |
| `./restart.sh` | 修改配置后重新加载双服务。 |
| `./status.sh` | 查看端口、PID 与状态（双端就绪退出 0；未运行或旧版退出 3；冲突异常退出 1）。 |
| `./check-config.sh` | 离线校验配置、依赖、工作流与端口，不发起外部网络请求。 |
| `./selftest.sh` | 纯离线自检：校验便携 Python、依赖库、前端资源、本地记忆 ES 索引及两份 Dify DSL。 |
| `./dify-check.sh` | 只读探测已配置的现券/资金 Dify `/v1/parameters` 连通性。 |
| `./es-check.sh` | 只读检查接收端与测试台 ES 索引计数（不建索引、不刷新、不写数据）。 |
| `./verify.sh` | 按 `SHA256SUMS` 校验随包文件完整性。 |
| `./logs.sh` | 查看启停记录和日志路径。 |

等效入口均为 `./service-ctl.sh <action>`。日志位于 `logs/`，PID 位于 `run/`，运行数据位于 `outputs/msg_receiver_runtime/` 与 `outputs/msg_tester_runtime/`。

## 从旧版升级（如 20261216-r2）

1. **停前备份**：导出测试台内存中尚未下载的跑批结果；备份旧目录的 `msg_receiver.env`、`msg_tester_web.env`、密钥文件（`*.key`）、`outputs/`、`run/tester-internal.key`（如有）。如需文件级备份 SQLite，先停写并关闭服务，同时保留 WAL 配套文件。
2. **导入新版 Dify 1.18 工作流**：在 Dify 1.18 控制台分别导入随包 `dify/huaxia-spot-bond-context.yml`（现券）与 `dify/huaxia-context.yml`（资金），核对各 LLM 节点模型（预置 `qwen3.8-27B`，按行内实际名称调整）并**点击发布**，记录应用 Base URL（含 `/v1`）与 API Key。
3. **解压新版并校验**：解压到独立新目录（如 `/opt/huaxia-services-20261218`），切勿直接覆盖旧目录。在新目录依次执行 `./verify.sh`、`./selftest.sh`。
4. **停旧服务**：在旧目录（或新目录）执行 `./stop.sh`，随后执行 `./status.sh` 确认 18181/18182/18185 均已停止（退出码 3）。
5. **迁移并更新配置**：
   - 将旧版 `msg_receiver.env`、`msg_tester_web.env`、密钥文件复制到新目录，并按需迁移 `outputs/msg_receiver_runtime`、`outputs/msg_tester_runtime`（注意核对 `tester.env` 与密钥相对路径）。
   - **必改项（`msg_tester_web.env`）**：删除或替换原有的 `MSG_TESTER_BATCH_MODE=dsl`，统一改为：
     - `MSG_TESTER_BATCH_MODE=dify`
     - `MSG_TESTER_BATCH_DIFY_URL=http://<Dify地址>/v1`
     - `MSG_TESTER_BATCH_KEY_FILE=<现券跑批密钥文件路径>`
     - `MSG_TESTER_MONEY_BATCH_MODE=dify`
     - `MSG_TESTER_MONEY_BATCH_DIFY_URL=http://<Dify地址>/v1`
     - `MSG_TESTER_MONEY_BATCH_KEY_FILE=<资金跑批密钥文件路径>`
   - **必核项（`msg_receiver.env`）**：确认 `DIFY_SPOT_BOND_BASE_URL` / `DIFY_SPOT_BOND_KEY_FILE`、`DIFY_MONEY_BASE_URL` / `DIFY_MONEY_KEY_FILE` 已指向刚刚发布的新版 Dify 1.18 工作流。
6. **配置校验与启动**：在新目录执行 `./check-config.sh` → `./dify-check.sh` → `./es-check.sh` → `./start.sh` → `./status.sh`。
7. **页面回归验收**：打开 `http://<主机>:18182/`，分别在「现券解析」「资金解析」「跑批测试」抽样验证一条消息，确认页面显示真实 Dify 运行号（`run_id`）且无 503 报错。

## 回退步骤

1. 在新版目录执行 `./stop.sh`，运行 `./status.sh` 确认端口完全释放。
2. 若在 Dify 上覆盖了旧工作流，在 Dify 控制台切回旧版发布版本或重新导入旧版 DSL 并发布。
3. 切回保留的旧安装目录执行 `./start.sh` 与 `./status.sh`。新旧实例严禁同时写同一数据库。

## ES 检查与数据安全说明

- `./es-check.sh` 仅对配置索引执行只读 `_count`，不创建/删除索引；始终保持 `ES_PRESERVE_EXISTING=true` 且勿开启 `ES_ALLOW_DELETE`。
- 排查 ES 慢查或告警：`grep ES_FUZZY logs/*.log | tail -5`。
- 离线包不含客户真实语料、债券行情与主数据；`datasets/es_templates/` 仅含合成脱敏格式样本，供 `./selftest.sh` 与主数据格式对照使用。
