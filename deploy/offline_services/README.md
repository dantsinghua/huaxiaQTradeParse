# 华夏理财现券与资金解析离线包（20261223 R4）

适用于 Linux x86_64（CentOS/RHEL 7，GLIBC ≥ 2.17）。同机运行两个程序：接收服务监听 `18181`（并在回环地址 `127.0.0.1:18185` 开放内部测试通道，不对外暴露），测试台监听 `18182`。包内自带便携 Python 3.12.12（含 `libgcc_s.so.1`）、全部锁定依赖轮包（`vendor/`）以及零外网 CDN 的完整前后端资源。版本、依赖和工作流摘要见 `VERSION.json`。

## 本版升级要点（免改 Dify · 免重配 crontab）

1. **零 Dify 新配置 / 零 Dify 修改依赖**：本包升级仅替换 `18181`、`18182`、`18185` 服务程序与前端资源，**不依赖行内 Dify 改动任何配置、容器或数据库**。即使行内 Dify 仍运行旧版（如 2026-12-16 R2）已发布工作流，`18181/18185` 会自动裁剪超长 `preceding_private_messages` 保持 `message_json < 100,000` 字符并在宿主侧兼容旧工作流输出；若运行中遇到 Dify 不通或执行异常，`18182` 跑批会自动切换本地纯规则「降级跑批」并给出状态提示。
2. **完全兼容既有 `/data/huaxia_runtime/current` + `ctl.sh` + `crontab` 守护**：不改动包内任何文件（`SHA256SUMS` 保持完整），进程命令行、PID/回执路径（`run/`）及 `./status.sh` 退出码（`0`/`3`/`1`）与上一版完全一致。已配置 `crontab` 自愈的环境，升级时只需切换 `/data/huaxia_runtime/current` 软链并执行 `/data/huaxia_runtime/ctl.sh restart`，**无需重新配置 `crontab` 或修改 `ctl.sh`**。
3. **本版核心新增与修复**：新增跑批任务列表页、三合一新增跑批弹窗、模糊匹配跑批（1 列/2 列模板、`top_k` 1–10、实体类型多选与双下载）、Dify 异常自动切换本地纯规则「降级跑批」（严格区分程序异常「已出错」与标注对比「不一致」）、ES 内置机构简称固化映射（仅 `institution`）与全类型通用字数差排序、本方交易员 UIN 配置与双模板（旧 5 列 + 终端 7/8/9 列）支持、消息时间正序，以及现券/资金全量 P0/P1 规则收敛和 Linux 3.10 停服 `PermissionError` 竞态修复。
4. **旧版数据完整留存**：不需要重建 ES，也不需要迁移数据库。保留旧版本目录与既有持久化目录（`outputs/`、`logs/`、`run/` 或外置 `/data/huaxia_runtime/` 软链），升级前先导出内存中尚未下载的跑批结果。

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

## 从旧版升级（已配 `ctl.sh` + `crontab` 场景免重配定时任务）

1. **停前备份**：导出测试台内存中尚未下载的跑批结果；保留旧版本目录不覆盖，备份旧目录的 `msg_receiver.env`、`msg_tester_web.env`、密钥文件（`*.key`）及数据库/运行数据目录。
2. **解压新版并离线自检**（旧服务保持运行，零中断）：解压到全新目录（如 `$HOME/hx90/r20261223`），依次执行 `./verify.sh`、`./selftest.sh`。
3. **迁移配置与外置数据软链**：
   - 将旧版 `msg_receiver.env`、`msg_tester_web.env`、密钥文件复制到新目录；若现场使用 `/data/huaxia_runtime/` 存放持久化数据，按既有方式建立 `logs`、`outputs`、`run` 软链（确保目标目录已存在，旧版数据 100% 留存）。
   - **配置核对（`msg_tester_web.env`）**：若由 R2 旧模板升级，删除或替换遗留的 `MSG_TESTER_BATCH_MODE=dsl` / `MSG_TESTER_MONEY_BATCH_MODE=dsl`（可执行 `sed -i 's/^MSG_TESTER_BATCH_MODE=dsl$/MSG_TESTER_BATCH_MODE=dify/; s/^MSG_TESTER_MONEY_BATCH_MODE=dsl$/MSG_TESTER_MONEY_BATCH_MODE=/' msg_tester_web.env`），保持 `MSG_TESTER_BATCH_MODE=dify`。同机部署且已配对 `MSG_TESTER_INTERNAL_PORT` 与 `MSG_TESTER_INTERNAL_KEY` 时，测试台的模拟、联网与跑批测试（`/batch`）统一经私有回放通道 `18185` 复用接收端 `tester.env` / `msg_receiver.env` 的 `DIFY_SPOT_BOND_*` 与 `DIFY_MONEY_*` 配置，**无需**修改 Dify 或重复填写第二套跑批密钥。
   - **必核项（`msg_receiver.env` / `tester.env`）**：保持既有 `DIFY_SPOT_BOND_BASE_URL` / `DIFY_SPOT_BOND_API_KEY`、`DIFY_MONEY_BASE_URL` / `DIFY_MONEY_API_KEY` 指向行内现有 Dify 1.18 应用（若未来由 Dify 团队按需更新工作流，再导入随包 `dify/` 中默认模型名 `Qwen3.8-27B` 的 YAML 并发布即可；本次升级非必选）。
4. **切流前预检**：在新目录执行 `./verify.sh && ./check-config.sh && ./dify-check.sh && ./es-check.sh`。
5. **2 行原子切流（已部署 `/data/huaxia_runtime/ctl.sh` 与 `crontab` 时）**：
   ```sh
   ln -sfn "$HOME/hx90/r20261223/huaxia-services" /data/huaxia_runtime/current
   /data/huaxia_runtime/ctl.sh restart && /data/huaxia_runtime/ctl.sh status
   ```
   确认输出 `watchdog=active`、`ready=yes` 且 `crontab -l` 未变更。未使用 `ctl.sh` 时，在旧目录执行 `./stop.sh` 后在新目录执行 `./start.sh && ./status.sh`。
6. **页面回归验收**：打开 `http://<主机>:18182/` 与 `http://<主机>:18182/batch`，验证「模糊匹配」（如机构查 `工银南京`）、「跑批测试」默认列表与新增弹窗、「现券解析」「资金解析」。

## 回退步骤

- **已部署 `ctl.sh` 时（2 行秒级回退）**：
  ```sh
  ln -sfn "$HOME/hx90/<旧版本目录>/huaxia-services" /data/huaxia_runtime/current
  /data/huaxia_runtime/ctl.sh restart && /data/huaxia_runtime/ctl.sh status
  ```
- **未使用 `ctl.sh` 时**：在新目录执行 `./stop.sh` 确认端口释放，再切回保留的旧目录执行 `./start.sh && ./status.sh`。新旧实例严禁同时写同一数据库。

## ES 检查与数据安全说明

- `./es-check.sh` 仅对配置索引执行只读 `_count`，不创建/删除索引；始终保持 `ES_PRESERVE_EXISTING=true` 且勿开启 `ES_ALLOW_DELETE`。
- 排查 ES 慢查或告警：`grep ES_FUZZY logs/*.log | tail -5`。
- 离线包不含客户真实语料、债券行情与主数据；`datasets/es_templates/` 仅含合成脱敏格式样本，供 `./selftest.sh` 与主数据格式对照使用。
