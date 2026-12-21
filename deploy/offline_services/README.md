# 华夏理财现券与资金解析离线包（20261218 R3 候选）

适用于 Linux x86_64。同机运行两个程序：接收服务监听 `18181`，测试台监听 `18182`，接收服务另在回环地址 `127.0.0.1:18185` 开放内部测试通道（不对外暴露）。版本、依赖轮包和 Dify 工作流摘要见 `VERSION.json`。

## 从 R2 升级前先核对

1. 18181、18182 和两份 Dify 1.18 工作流需要配套切换。长会话状态和结果可能带有 `_hx_archive_v1`。旧处理器只读取外层摘要会漏掉早期档位。先备份现行应用并将新工作流导入隔离应用，验收后再一起切换。
2. 资金和现券的代码节点使用 Python 标准库。现场先核对沙箱版本，分别执行两份工作流的文本、图片、长会话和重复消息。资金跟踪页需展开“验证会话与来源”和“校验事件并更新要素版本”，确认有实际输出且没有位置参数警告。若节点仍失败，保留节点编号、发布版本、运行号及脱敏错误类型。
3. 本包更新长会话引用、资金报价编号、押券匹配提示、重试与连接释放、共享跑批预算和文件校验。此包包含双服务及运行依赖。独立数据同步器、命令行跑批工具、Dify 和沙箱镜像单独管理。
4. 不需要重建 ES，也不需要迁移数据库。确认现用索引、配置及数据目录。升级前结束在途跑批，先导出未下载的结果。回退时两份应用和服务一起恢复，使用升级前的状态备份，避免用旧程序读取新版长会话。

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
| `./dify-check.sh` | 只读探测已配置的现券/资金 Dify `/v1/info`（`GET /info`）连通性与应用名称。 |
| `./es-check.sh` | 只读检查接收端与测试台 ES 索引计数（不建索引、不刷新、不写数据）。 |
| `./verify.sh` | 按 `SHA256SUMS` 校验随包文件完整性。 |
| `./logs.sh` | 查看启停记录和日志路径。 |

等效入口均为 `./service-ctl.sh <action>`。日志位于 `logs/`，PID 位于 `run/`，运行数据位于 `outputs/msg_receiver_runtime/` 与 `outputs/msg_tester_runtime/`。

## 从旧版升级

1. **停前备份**：导出测试台内存中尚未下载的跑批结果；备份旧目录的 `msg_receiver.env`、`msg_tester_web.env`、密钥文件（`*.key`）、`outputs/`、`run/tester-internal.key`（如有）。如需文件级备份 SQLite，先停写并关闭服务，同时保留 WAL 配套文件。
2. **导入新版 Dify 1.18 工作流**：在 Dify 1.18 控制台分别导入随包 `dify/huaxia-spot-bond-context.yml`（现券）与 `dify/huaxia-context.yml`（资金），核对各 LLM 节点模型（预置 `Qwen3.8-27B`，按行内实际名称调整）并**点击发布**，记录应用 Base URL（含 `/v1`）与 API Key。
3. **解压新版并校验**。解压到独立新目录（如 `$HOME/hx90/20261218-r3`），保留旧目录。在新目录依次执行 `./verify.sh`、`./selftest.sh`。
4. **停旧服务**：在旧目录（或新目录）执行 `./stop.sh`，随后执行 `./status.sh` 确认 18181/18182/18185 均已停止（退出码 3）。
5. **迁移并更新配置**：
   - 将旧版 `msg_receiver.env`、`msg_tester_web.env`、密钥文件复制到新目录，并按需迁移 `outputs/msg_receiver_runtime`、`outputs/msg_tester_runtime`（注意核对 `tester.env` 与密钥相对路径）。
   - **配置核对（`msg_tester_web.env`）**：删除或替换遗留的 `MSG_TESTER_BATCH_MODE=dsl` / `MSG_TESTER_MONEY_BATCH_MODE=dsl`，保持 `MSG_TESTER_BATCH_MODE=dify`（`MSG_TESTER_MONEY_BATCH_MODE` 留空继承 `dify` 或显式设为 `dify`）。同机部署且已配对 `MSG_TESTER_INTERNAL_PORT` 与 `MSG_TESTER_INTERNAL_KEY` 时，测试台的模拟、联网与跑批测试（`/batch`、`/batch#money`）统一经私有回放通道复用接收端 `tester.env` / `msg_receiver.env` 的 `DIFY_SPOT_BOND_*` 与 `DIFY_MONEY_*` 配置，**无需**在 `msg_tester_web.env` 重复填写第二套 `MSG_TESTER_*BATCH_DIFY_URL` / `KEY_FILE`（仅当作为独立离线开发工具或不走私有回放通道兼容旧表时才按需配置）。
   - **必核项（`msg_receiver.env` / `tester.env`）**：确认 `DIFY_SPOT_BOND_BASE_URL` / `DIFY_SPOT_BOND_API_KEY`、`DIFY_MONEY_BASE_URL` / `DIFY_MONEY_API_KEY` 已指向刚刚发布的新版 Dify 1.18 工作流。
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
