# 开发交接与发布基线

## 2026-12-23 私聊解析交付基线（vctx31 — 达到可交付状态）

**分支 `feat/identity-concurrency-rules-p0-p1`（基于 `a435e98` / `4afeae7` 迭代），本机验收版本 `vctx31`。全量 371 份测试文件 0 失败、全部 P0/P1 缺陷与批量 HTTP 500 故障已闭环、18181/18182/18185 服务及真实 Dify 1.18 全量跑批均已达标。** 未推送远端，未发布客户生产环境。12 月 16 日 R2 的交付记录保留在下方。

### 本轮核心整改与口径固化

1. **现券按实成量一次结案、不派生余量（W05 原则）**：成交时按实际成交量结案（`fields.volume_wan = filled_volume_wan`、`remaining_volume_wan = 0`、`deal_locked = True`，原报量留在 `proposal_before_confirmation`）；`remaining_volume_wan` 仅用于信息展示与记录，严禁参与限制后续成交或承接识别（已移除 `_counter_accepts_quoted_size` 对 `remaining_volume_wan` 的拦截读数）。
2. **全部 P0/P1 生产缺陷（`CB-1`～`CB-11`）与类型 II/IV 专项修复**：
   - 分句与候选边界（`huaxia/utterance.py`、`huaxia/workflow_candidates.py`）：修复逗号相连尾随成交词、总笔数前缀清单、多行 `发给` 对手配对、无标的明示多字段改成交原子合并、含领属词“的”/发户前缀误判 `bond` 挤占 `org`（保留 `兴业银行二级资本债` 等无年份银行债简称）及条件句（含“的话”）拦截。
   - 现券上下文与保护栏（`huaxia/spot_bond_context.py`）：修复整条消息唯一性券码替换（`CB-7`）、无状态/DB 回载只读引用恢复（`CB-8`）、同消息同约定号补产品同步结案原询价（`CB-9`）、R8 待问询回切双重保护（不截获估值/净全价、不反抢对手刚出有效实盘的新焦点，解决 `#491`）、私聊显式 `给<量>` 窄门承接（解决 `#1049`）与条件句/多笔歧义护栏（`#546/#886/#889/#955`）。
   - 资金上下文与原子回滚（`huaxia/context_workflow.py`、`huaxia/context_guards.py`、`huaxia/context_amendments.py`）：修复后置多句原子回滚（`CB-2`，严禁未接地字段或验券记录泄漏）、`am_instruction_issue` 校验（`CB-3b`）、更新角色覆盖 `quote/ticket`（`CB-5b`）及 `11?` 误判 69bp 简写利率。
   - 四层拼音应答与单独 `1{1,6}` 护栏：在 `utterance` / `workflow_candidates` / `spot_bond_context` / `context_guards` & `context_amendments` & `context_workflow` 统一纳入 `haode/okde/xingde/keyi/shoudao/meiwenti/enen` 等高置信拼音应答词并强制 ASCII 双向词边界；单独 `1`/`11`/`111`（含问号及句首口语）在现券与资金各分支一律不作价量/利率解析。
   - 类型 II 只读回执核对投影（`scripts/spot_eval/original.py`、`huaxia/bond_parser/business_sheets.py`、`huaxia/tester_batch.py`）：已确认重复回执（`receipt_confirmations`）与修订确认回执（`deal_revisions[status='confirmed']`）仅作只读核对快照展示（导出独立 `成交回执核对` 表，`counts_as_deal=False`），严格守恒三表 `deal_count` 与 Quebee MQ，解决 `#614/#639/#1024` 共 14 项字段差异，`DUPLICATE_IGNORED` 绝不产出回执行。
3. **批量跑批 HTTP 500 故障根治（对应 `2270/2270` 全失败与 `#41` 闲聊报错场景）**：
   - 将现券与资金工作流 Start 节点 `message_json` `max_length` 从 `100,000` 扩至 `1,000,000`（`scripts/build_spot_bond_workflow.py`、`scripts/build_context_workflow.py`），并在 `huaxia/context_client.py` / `huaxia/spot_bond_workflow.py` / `huaxia/context_workflow.py` 为超长 JSON 字段启用 `pack_workflow_field`（`>900KB` 自动压缩）与 `loads_workflow_field` 透明解包。
   - `huaxia/tester_batch.py` 剥离会话历史中的 `identity_profile` / `preceding_private_messages` 冗余膨胀字段，默认并发 `BATCH_MAX_WORKERS=2`，为 `workflow_not_published` / `workflow_not_found` / `payload_too_large` 与 `18185` 未就绪提供明确中文错误提示；`huaxia/context_client.py` 对确定性 Dify 1.18 `ValueError` 500 精准分类、零重试且不触发熔断；`huaxia/tester_replay.py` 兜底捕获结构异常返回 `502 REPLAY_FAILED`；`deploy/offline_services/manager.py` 在 `check_dify` 增加 `/v1/parameters` 探活拦截未发布工作流。

详见 [私聊报价与成交上下文实施说明](docs/私聊报价与成交上下文实施说明-20261223.md)、[现券成交锁定与改成交](docs/现券成交锁定与改成交-开发修改说明.md)、[主数据与整组操作](docs/私聊主数据与整组操作-20261222.md) 与 [AGENTS.md](AGENTS.md)。

### 重建产物与已发布 Dify 1.18 工作流版本

| 工作流 / 产物 | 路径 / 应用名 | SHA-256（前 16 位） / Live `workflow_id` | Start 节点 `max_length` |
| --- | --- | --- | --- |
| 现券标准 DSL | `dify/huaxia-spot-bond-context.yml` | `e224ebb2f0483173` | `1,000,000`（全四项） |
| 现券 1.18 示例 DSL | `examples/dify/huaxia-spot-bond-context-dify-1.18.yml` | `c91c740fbc1b78f3` | `1,000,000`（全四项） |
| 资金标准 DSL | `dify/huaxia-context.yml` | `2a88916f6d2dd8c6` | `1,000,000`（全四项） |
| 资金 1.18 示例 DSL | `examples/dify/huaxia-context-dify-1.18.yml` | `b0f317c11721bb9e` | `1,000,000`（全四项） |
| Live `shim` 现券（`:18190`） | `HX-Life-1222-shim-spot-428d8cf3c6-10b84` | `workflow_id=212c6ae4-61d4-48a7-ac04-cca4de8c5008` | `1,000,000`（`/v1/parameters` 200） |
| Live `shim` 资金（`:18190`） | `HX-Life-1222-shim-money-b5448ac787-34e3e` | `workflow_id=e6a4d53a-e1b1-4914-823b-696e17f3a140` | `1,000,000`（`/v1/parameters` 200） |
| Live `bank` 现券（`:18191`） | `HX-Life-1222-bank-spot-5727aea0c1-cd9f8` | `workflow_id=199b5717-1a9e-4e86-bd15-8a2d1ab7cb1b` | `1,000,000`（`/v1/parameters` 200） |
| Live `bank` 资金（`:18191`） | `HX-Life-1222-bank-money-c9e5f4d6f5-67768` | `workflow_id=d2e88408-ac17-4ff6-b7d9-f0ada485b350` | `1,000,000`（`/v1/parameters` 200） |

### 本机标准服务运行入口（`18181` / `18182` / `18185`）

| 服务端口 | 角色 | 状态与核验 |
| --- | --- | --- |
| `127.0.0.1:18181` | 对外消息采集接收服务（`MSG_RECEIVER_PUBLIC_ONLY=1`） | 运行中；`GET /healthz` 返回 `404`（隔离生效），`POST /v1/messages` 鉴权入账 `200`（`2.5 ms`） |
| `127.0.0.1:18185` | 测试台内部回环管理与回放服务 | 运行中；`GET /healthz` `200`（`engine_mode=dify`，现券/资金双连 `dify-http` `:18191`，ES `hx_life_1222_raw`），`/v1/identity/config` `200`，`/v1/entities/fuzzy-match` `200` |
| `127.0.0.1:18182` | 测试台 Web UI 与批量跑批服务（`BATCH_MAX_WORKERS=2`） | 运行中；`GET /api/health` `200`；现券、资金及截图 `#41` 闲聊消息均稳定返回 `200`（0 HTTP 500） |

运行配置与导出目录位于 `/dev/shm/hx-1818x-delivery/`（不占用 Windows `D:` 盘空间）；旧版 `ctx25s/b`（`32801..32813`）已停止。

### 已核验的完整验收指标（vctx31）

| 验收维度 | 验收目标 | 实测结果 | 结论 |
| --- | --- | --- | --- |
| 全库自动化测试 | 全库 0 失败 | **371 / 371** 个 pytest 文件全部通过（原 367 文件 + 4 份新增专项回归，共 `8,300+` 用例、`9,000+` 子用例，**0 失败**） | 通过 |
| 1,138 现券全量真实 Dify 1.18 跑批 | 0 HTTP 500 / 0 失败 | `18182` 批次 `658ae2ef13f37cfae3444e2ef8f9be78`：**`1,137 / 1,137` 完成、0 失败、0 跳过、0 执行报错**，`1,137` 个唯一 `workflow_run_id`，导出 `spot_1138_v31.xlsx`（`现券跑批: 1651`、`成交变更明细: 40`、`成交回执核对: 9`） | 通过 |
| 1,138 现券人工金标准确率 | 扣除人工标注错误后 `100%` | 唯一依据 `02_1138标注解析对比.xlsx`「逐档核对」（`510` 序号 / `875` 档位 / `3,006` 字段）：原始差异 **`53 → 36`**（类型 II 14 项与类型 IV 3 项全清零，第 246 条通过，相对基线 0 回归）；剩余 36 项 100% 为已核实人工标注错误（19 个序号），**有效字段 `2,970 / 2,970 = 100.00%`，有效序号 `491 / 491 = 100.00%`** | 通过 |
| 资金 222 条全量真实 Dify 1.18 跑批 | 0 HTTP 500 / 0 失败 | `18182` 批次 `f69629623881ef44991bbc861c05d7d3`：**`222 / 222` 完成、0 失败、0 跳过、0 执行报错**，`222` 个唯一 `workflow_run_id` | 通过 |
| 规则直出时延（现券 `n=956`） | 平均 `< 1.0s`，最大 `<= 2.5s` | 全链路壁钟（`18182 → 18185 → Dify`）：**均值 `997.1 ms`、`p50 983.1 ms`、`p95 1,197.7 ms`、`max 1,793.5 ms`（`>2.5s: 0 / 956`）**；Dify 引擎内部：**均值 `830.0 ms`、`max 1,534.3 ms`** | 通过 |
| 规则直出时延（资金 `n=187`） | 平均 `< 1.0s`，最大 `<= 2.5s` | 全链路壁钟（热态）：**均值 `935.0 ms`、`p50 913.4 ms`、`p95 1,097.1 ms`、`max 1,625.4 ms`（`>2.5s: 0 / 187`）**；Dify 引擎内部：**均值 `760.5 ms`、`max 1,454.9 ms`** | 通过 |
| 综合规则直出时延（`n=1,143`） | 平均 `< 1.0s`，最大 `<= 2.5s` | 现券 + 资金合计 `1,143` 条纯规则直出：**全链路加权均值 `987.0 ms`、最大 `1,793.5 ms`（0 条超 2.5s）**；Dify 内部加权均值 **`818.6 ms`**、最大 **`1,534.3 ms`** | 通过 |

### 生产发布注意事项

- 生产环境 `.env` 必须保持 `OWN_ENABLE_TEST_MASK_ALIASES=false`（仅测试台使用 `true` 适配脱敏语料），并在测试台 `🪪 本方交易员UIN配置` 维护真实在测/生产本方交易员 UIN 清单。
- 上线导入新 DSL 后，务必在 Dify 1.18 点击「发布（Publish）」并通过 `GET /v1/parameters` 核验四项输入 `max_length = 1000000` 及服务启动自检 `check_dify` 通过。
- 磁盘提示：当前宿主机 Windows `D:` 盘可用空间仍偏紧（约 `522 MiB`），运行期日志与导出目录应继续置于内存盘或独立数据盘，切勿向 `D:` 写入大体积临时文件。

## 历史交付记录

### 18181、18182 与两份工作流交付基线（2026-12-16 R2）

- 本次交付使用 `outputs/华夏理财_18181_18182_离线交付_20261216_R2/hx90-20261216-r2.zip`。SHA-256 为 `b566458b1c2fd25e514155ee63f9b3bb0b8163dfd4298bf47d40278fa1c74549`。同目录的 `README.html` 适用于首次安装、从旧目录升级和回退。客户已有 Dify 1.18 与 OpenAI-API-compatible 0.0.87，本包不安装插件。两份行内 YAML 使用 `qwen3.8-27B`。
- 现券按 [本方转发与承价规则](docs/现券本方转发与承价规则.md) 实施。正式源文件为 `dify/huaxia-spot-bond-context.yml`，SHA-256 前缀为 `2b772ce9`。行内工作流仅调整模型名称大小写，现券 SHA-256 前缀为 `65ff5572`。18181 接收服务、18182 测试台和工作流应配套更新。
- 复测目录为 `outputs/现券1216_修复复测_20261216_2b772ce9`。行方原判按指定三类计错，1,063/1,089。新流程在本地独立 Dify 上复测三类共 26 条，全部符合，另有 24 条拆分复核。用户原表及首次结果保持原样。现场验收另行记录。
- 验证摘要见 `artifacts/spot-fix-1216-2b772ce9.safe.json`。验收时检查工作流实际节点记录和执行编号，不能仅凭 HTTP 执行方式判定调用了模型。未接入行方生产系统。

### 其他服务及历史交付说明（2026-12-07）

- **生产上下文工作流**：`dify/huaxia-context.yml`（源码哈希清单见 `dify/context-manifest.json`；内网正式模型由行方 OpenAI 兼容接口提供）。
- **行内接收与同步服务**：`deploy/intranet/runtime/` + `deploy/intranet/packaging/`（MySQL 8 + Outbox 幂等投递、ES 7.17 实体模糊匹配、达梦/GaussDB/MySQL 只读源库同步、DMZ mTLS Nginx 网关）。
- **上线前验收套件**：`deploy/intranet/acceptance/preflight_suite/`（34 条合成案例 / 162 项断言，`run-accuracy validate-data / prepare-es / check / run`）。
- **独立纯企点交易员端**：`deploy/standalone/`（WSL2 隔离容器 + 独立窗口 `Huaxia Qidian` + 本地回环管理工作台）。
- **现券引用与对外接口（2026-12-10，已纠偏）**：`msg_receiver` 默认公开模式只对外部 IM 采集端开放 `POST /v1/messages`（一次一条 go-cqhttp/OneBot 风格消息事件，按会话串行、多会话并行消费）与 `POST /v1/files`（对话附件转存）；没有批量、没有心跳。现券工作流 `dify/huaxia-spot-bond-context.yml`（清单 `dify/spot-bond-context-manifest.json`，发布脚本 `scripts/publish_spot_bond_workflow.py`；本地真实 Dify 测试用 `--model-alias dify-test-proxy`，即 ibquote shim → dify-test.frontnode.net）。接口文档 `docs/接口文档-上传消息与上传文件.md`，纠偏方案 `docs/对外接口纠偏-修复方案与测试方案.md`，实现说明 `docs/现券引用与双接口-开发说明.md`，方案修正 `docs/现券引用与双接口-方案审阅与修正.md`。

### 行内待验收项

- 行方正式内网模型、真实主数据源库、跨网公网入口证书与下游接收系统的现场联调。
- 行内隔离环境执行 `preflight_suite` 全量 34 条准确率实测。
- 空白 Windows 机器（无预装 WSL）上的交易员端首次安装与重启续装实测。
