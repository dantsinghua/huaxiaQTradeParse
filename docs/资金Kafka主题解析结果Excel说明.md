# 资金 Kafka 主题解析结果 Excel 说明

本文件说明 `资金语料_Kafka主题解析结果.xlsx` 的生成方式、工作表和列。字段口径以 [资金业务Kafka接口说明.md](资金业务Kafka接口说明.md) 第 2.2 节为准。

## 1. 生成方式

| 场景 | 做法 |
| --- | --- |
| 跑批时自动生成 | `scripts/run_money_batch.py` 跑完后写到输出目录，文件名 `资金语料_Kafka主题解析结果.xlsx`（设置 `HUAXIA_ENGLISH_OUTPUT=1` 时为 `money_market_kafka_topics.xlsx`）。对账结果写入 `summary.json` 的 `kafka_topic_summary`、`outputs.kafka_topic_report_xlsx`、`verification.kafka_topic_report_xlsx` |
| 从已有跑批目录离线重导 | `python scripts/export_money_kafka_excel.py --runs-dir <跑批目录> [--output-dir <目录>] [--tag <后缀>] [--mq-source auto\|stored\|rebuild] [--fuzzy local\|none] [--report-json <文件>]` |

样例（2026-12-11）：

```bash
python scripts/export_money_kafka_excel.py --runs-dir outputs/money_difytest_direct_20261211/full \
  --output-dir outputs/资金语料跑批结果_20261211 --tag difytest_full \
  --report-json outputs/资金语料跑批结果_20261211/kafka_export_report_difytest_full.json
python scripts/export_money_kafka_excel.py --runs-dir outputs/corpus_regression_20261211_fix/money_repo_parser \
  --output-dir outputs/资金语料跑批结果_20261211 --tag repo_parser \
  --report-json outputs/资金语料跑批结果_20261211/kafka_export_report_repo_parser.json
```

### 1.1 报文从哪里来

导出器不另造字段。每行就是一条由 `huaxia/repo_parser/mq_format.py` 生成的报文。

| 报文 | 来源 |
| --- | --- |
| 四个业务 Topic（quote / deal / collateral.match / collateral.verify） | 优先取 `runs.jsonl` 每轮 `result.repo_mq_messages`。repo_parser 模式由解析流水线写入。从本版起，Dify 和本地 DSL 模式也在跑批时调用 `build_repo_mq_messages` 写入，编号账本 `_repo_mq_ledger` 留在跑批侧跨轮传递，不发给 Dify |
| `huaxia.repo.message` | 用 `build_repo_raw_message_mq_item` 按每轮输入消息构造。每条输入消息一条，和线上收下即写的逻辑一致 |

`--mq-source` 的判定：

| 取值 | 行为 |
| --- | --- |
| `auto`（默认） | 每个成功轮次都有 `repo_mq_messages`，而且全部是当前格式（`data.version` 为整数，编号为 `{前缀}-{yyyyMMdd}-{会话短哈希6位}-{序号4位}`，`eventId` 带会话短哈希）时直接使用；否则整批改为离线重建 |
| `stored` | 只用已有报文。没有报文时直接报错 |
| `rebuild` | 总是用当前 `mq_format` 重建 |

离线重建按案例与会话的原顺序重放每轮公开结果。先由 `parse_repo_request` 补齐对手方和本方交易员等缺省字段，再调用 `build_repo_mq_messages`。账本用 `state.inquiries` 与 `state.deals` 传递此前各轮的 `current_results` 和 `deal_results`。

2026 年 12 月 22 日起，跑批有验券或对券记录时保留本轮实际的 `es_entity_recognitions.bond_lookup`。重建优先使用当时的主数据证据。明确空命中和歧义也保留，不能用导出机本地样本或另一台 ES 改写历史结果。

- `--fuzzy none` 不发起新检索，保留已有绑定。
- `--fuzzy local` 仅在旧轮次完全没有主数据快照、显式设置 `BUSINESS_ES_MODE=configured`、指定本地同步目录且选择文件来源时允许补查。独立离线重建不连接远端 ES 或业务数据库。无符合条件的数据来源时，未命中主键留空。

重建保真度（2026-12-11 实测）：

- 本地 DSL 模式 3+3 组冒烟：拿跑批时用真实 state 写出的报文和离线重建的报文逐条比对。除 `eventTime` 外，57 轮全部一致，报文都是 32 条。
- 旧 repo_parser 跑批（`corpus_regression_20261211_fix`，报文是旧编号格式）：去掉 version 和会话短哈希后比对，240 轮里 231 轮一致，报文都是 175 条。不一致的 9 轮都在对券/验券的 `bonds`。原因是当时运行时的债券 `bond_lookup` 没有存进 runs.jsonl，离线拿不到。

## 2. 工作表

| 工作表 | 内容 | 行 |
| --- | --- | --- |
| 跑批统计汇总 | 数据来源；各 Topic 条数及 eventType 分布；新建、修改、撤销计数；业务实体数和最大 version；字段对账结论；报文校验结论；准确率摘要（逐消息检查点、终态匹配、字段级、验券专项） | 指标 |
| repo.quote 资金行情 | Topic `huaxia.repo.quote`，eventType 为 `quote.*` | 一条报文一行 |
| repo.deal 询价阶段 | Topic `huaxia.repo.deal`，eventType 为 `inquiry.*`。data 里没有 `dealId` | 一条报文一行 |
| repo.deal 成交阶段 | Topic `huaxia.repo.deal`，eventType 为 `deal.*`。data 带 `dealId`、`tradeDate`；version 接询价阶段继续累加 | 一条报文一行 |
| repo.collateral.match 对券 | Topic `huaxia.repo.collateral.match` | 一条报文一行 |
| repo.collateral.verify 验券 | Topic `huaxia.repo.collateral.verify` | 一条报文一行 |
| repo.message 原始消息 | Topic `huaxia.repo.message`（`message.created`） | 一条输入消息一行 |
| 对券验券 券明细 | 对券、验券报文的 `data.bonds` 逐券展开，用 `eventId` 关联上面的报文行 | 一只券一行 |
| 字段对账 | 每个 Topic 的外层、data、`data.bonds[]` 字段：文档定义的出现条数、缺失条数、文档外字段 | 字段 |
| 报文校验 | 报文级规则校验的问题清单。没有问题时只有一行“全部通过” | 问题 |

两张 deal 表的行数加起来等于 `huaxia.repo.deal` 的报文条数。

### 2.1 排序

- 业务 Topic 表：案例 → 会话 → 实体编号（quoteId / inquiryId / matchId / verifyId）→ `version` → 发送顺序。同一实体的多个版本排在一起，并按 version 从小到大。
- `repo.message` 表：案例 → 会话 → 轮次。
- 一条消息产生多条报文时，各占一行。“本轮报文序号”记录同一轮里的写出顺序：`huaxia.repo.message` 排第 1 条，业务报文按 mq_format 的写出顺序往后排。

## 3. 列

每张 Topic 表的列依次为：定位列、外层信封、data 字段、完整报文 JSON。表头第一行是中文名，第二行是字段名。

### 3.1 定位列（不属于报文）

| 列名 | 中文 | 说明 |
| --- | --- | --- |
| suite_cn | 测试集 | 回购多轮上下文 / 验券对券专项 |
| case_id | 案例ID | 数据集里的案例编号 |
| session | 会话 | 跑批会话键，如 `repo::{case}::{账号}-{conversation_id}` |
| turn_index | 轮次 | 会话内第几条消息 |
| speaker_role | 发言方 | 我方（sent）/ 对方（received） |
| raw_text | 原文 | 本轮输入消息原文 |
| mq_source | 报文来源 | 跑批实时报文 / 离线重建 / 输入消息构造 |
| seq_in_turn | 本轮报文序号 | 见 2.1 |

### 3.2 外层信封（文档 2.2）

| 列名 | 中文 |
| --- | --- |
| eventId | 事件编号 |
| eventType | 事件类型 |
| eventTime | 写入 Kafka 时间。离线重建时为重建时刻 |
| sendTime | 消息发送时间 |
| sessionId | 会话编号 |
| messageId | 消息编号（采集端原始 message_id） |
| replyToMessageId | 引用消息编号。没有引用时为空 |

### 3.3 data 字段

列名形如 `data.<字段>`，文档字段在前，顺序同文档。标“（文档外）”的是 mq_format 实际写出、文档 2.2 没有列的字段。

| 工作表 | 文档字段 | 文档外字段 |
| --- | --- | --- |
| repo.quote 资金行情 | quoteId, version, status, direction, tenor, amountWan, ratePct, institution, quotedAt | institutionId |
| repo.deal 询价阶段 | inquiryId, version, status, direction, tenor, amountWan, ratePct, ourProduct, counterpartyProduct, counterpartyInstitution, ourTrader, counterpartyTrader, sourceQuoteId | ourProductId, counterpartyProductId, counterpartyInstitutionId |
| repo.deal 成交阶段 | inquiryId, dealId, version, 以上同询价阶段, tradeDate | ourProductId, counterpartyProductId, counterpartyInstitutionId |
| repo.collateral.match 对券 | matchId, inquiryId, version, bonds（JSON；逐券：bondCode, bondName, faceAmountWan） | bonds[].bondId |
| repo.collateral.verify 验券 | verifyId, matchId, inquiryId, version, bonds（JSON；逐券：bondCode, bondName, eligible, discount） | bonds[].bondId |
| repo.message 原始消息 | post_type, message_type, self_id, message_id, message_seq, time, user_id, sender（展开为 data.sender.user_id / data.sender.nickname 等）, message（消息段 JSON）, group_id（仅群聊） | — |

说明：

- 文档外字段都是业务库主键（模糊匹配命中时有值，否则为空字符串）。要么在接口说明里补上，要么在 mq_format 里去掉，由业务方决定。导出器照实展示。
- `huaxia.repo.message` 的 data 结构接口说明里没有单列。这里按 mq_format 的实现，并对照 [接口文档-上传消息与上传文件.md](接口文档-上传消息与上传文件.md) 2.1 节的事件字段。

### 3.4 单元格取值

| 报文里的值 | 单元格 |
| --- | --- |
| `null` | 空白 |
| 空字符串 | 空白（要区分 null 和空字符串时，以“完整报文JSON”列为准） |
| `true` / `false` | 文本 `true` / `false` |
| 数组、对象（bonds、message） | 紧凑 JSON 文本 |
| 数字 | 数字原值 |

最后一列 `payload_json`（完整报文JSON）是这条报文的完整 JSON，不做任何改写。

## 4. 校验规则（报文校验表）

1. `eventId` 在同一 案例 + 会话 内唯一。业务 Topic 的格式为 `mq-{yyyyMMdd}-{会话短哈希6位}-{序号}-{摘要6位}`。
2. 编号格式：`INQ-` / `DL-` / `QT-` / `CM-` / `CV-` + `{yyyyMMdd}-{会话短哈希6位}-{序号4位}`。
3. 业务 Topic 的 `data.version` 是整数。同一实体按发送顺序从 1 起连续加 1。deal 的询价阶段和成交阶段合起来算。
4. `inquiry.*` 不带 `dealId`。`deal.*` 必须带 `dealId` 和 `tradeDate`。同一 inquiryId 只有一个 dealId，出现之后不再消失。
5. 状态码值：行情 `active`/`cancelled`；询价阶段 `open`/`cancelled`；成交阶段 `confirmed`/`cancelled`。
6. 金额、利率不知道时写 null，不写 0。
7. 外层 `messageId` 等于输入消息的 message_id（去掉 `{sessionId}:` 前缀）。

## 5. 已知限制

- 跑批的 sessionId 取 `conversation_id`（与 repo_parser 一致）。不同案例回放同一个 fixture 会话时，编号和 eventId 可能跨案例重复，因此唯一性按 案例 + 会话 校验。
- 旧目录若没有保留原轮次的逐券证据，无法从当前主数据还原历史时点。应优先核对原始报文，未命中时保留原文和空主键。旧批次曾出现的差异见 1.1。
- 旧跑批目录里的报文如果是旧格式，`auto` 会整批改为离线重建，不会新旧格式混用。

## 6. 验收点

1. 每张 Topic 表的行数等于该 Topic 的报文条数。两张 deal 表合计等于 `huaxia.repo.deal` 条数。`repo.message` 行数等于输入消息条数。
2. 每行的外层列和 `data.*` 列与该行 `payload_json` 逐项一致。`payload_json` 里每个 data 键都有对应列，表里没有报文里不存在的字段。
3. “字段对账”里文档字段缺失为 0。文档外字段只有 institutionId、ourProductId、counterpartyProductId、counterpartyInstitutionId、bonds[].bondId。
4. “报文校验”为全部通过。
5. 同一实体多版本按 version 升序排在一起。成交后的 deal 行 inquiryId 不变，dealId 不变。
6. 券明细行数等于对券、验券报文 `bonds` 元素数之和。
7. `run_money_batch.py` 跑完后 `summary.json` 有 `outputs.kafka_topic_report_xlsx`，`kafka_topic_summary.row_reconciliation` 全部 `match=true`，summary 里没有宿主机绝对路径。
8. 对同一跑批目录离线重导（`--mq-source rebuild`），业务报文（除 eventTime）与跑批实时写出的报文一致。
9. `auto` 判定：跑批结果里是旧格式报文（缺 version 或编号没有会话短哈希）时整批离线重建，是新格式报文时直接使用，以对账结果的 `mq_source` 字段（`rebuild` / `stored`）为准。
