# 现券业务可感知结果 Excel 说明（三表版）

适用文件：`现券语料_业务可感知解析结果.xlsx`（`scripts/run_spot_bond_batch.py` 跑批时生成），以及用 `scripts/export_spot_business_excel.py` 从已有跑批目录离线重导的同结构文件（如 `outputs/现券语料跑批结果_20261211/现券语料_业务可感知解析结果_三表样例.xlsx`）。

实现位置：

| 文件 | 作用 |
| --- | --- |
| `huaxia/bond_parser/business_sheets.py` | 三表行的整理逻辑（`SpotBusinessSheetBuilder`）、各表列定义、对手行情字段候选名 `COUNTER_MARKET_ENGINE_FIELDS` |
| `huaxia/bond_parser/business_view.py` | 旧表单行逻辑 `build_bond_business_rows`（未改），三表的询价/成交行以它为底 |
| `scripts/export_spot_business_excel.py` | 写 Excel、离线重导、批量语料 29 条解析 |
| `scripts/run_spot_bond_batch.py` | 跑批时逐条喂给 builder，结束后写三表版业务 Excel；`现券语料_逐消息解析结果.xlsx` 里的旧版“业务可感知解析结果”页保留不变 |

## 1. 整体结构

| Sheet | 一行是什么 | 行数口径 |
| --- | --- | --- |
| 跑批统计汇总 | 一个统计项 | 原跑批统计 + “三表计数” + “批量语料解析原文”统计 |
| 批量报价 | 一条消息里的一只券的报价（`quote_results` 逐条） | 全部报价，含已并入询价/成交的券；用“业务归类”区分 |
| 询价 | 一条消息触碰的一张询价单（新增/修改/撤销/锁定） | 与旧表“意图分类=询价”的行一一对应 |
| 成交 | 一条消息里的一张成交单（`deal_results` 逐条） | 旧表“成交”行 + 撤回消息里的撤回单 |
| 批量语料解析原文 | 批量语料原文一条里的一只券 | 每条原文至少一行；没解析出报价的原文出一行说明 |
| 消息覆盖核对 | 一条消息 | 全部消息；没有业务行的消息写原因 |

列名格式沿用旧表：第 4 行表头为“中文名 + 换行 + 英文键”，例如 `意图分类\nintent_category`、`成交ID\ndeal_id`。第 1–3 行是标题、说明和数据来源。

### 1.1 三表与旧表的对应关系（校验口径）

- 询价表行数 = 旧表“询价”行数（含“对方补方向转询价”行），我方/对手方报价列逐格相同。
- 成交表中“成交事件≠撤回”的行数 = 旧表“成交”行数。
- 批量报价表中“业务归类=行情”的行数 = 旧表“行情”行数。
- 每条消息都在“消息覆盖核对”里有一行；三表都没有行的消息，“覆盖说明”写明原因。
- 生成时逐消息核对上面三条，差异数写进“跑批统计汇总 / 三表计数 / 新旧表一致性核对差异数”，正常应为 0。

### 1.2 公共列（批量报价、询价、成交、消息覆盖核对都有）

| 列 | 含义 | 来源 | 注意 |
| --- | --- | --- | --- |
| 源工作表 `source_sheet` | 语料来自原 Excel 哪个工作表 | 消息 `source_sheet` | 自定义消息为 `custom` |
| 会话(a1-b1) `session_pair` | 我方交易员-对手 | 消息 `session_pair` | |
| 会话内轮次 `session_seq` | 会话内第几条消息 | 跑批计数 | 同一会话内严格递增 |
| 消息ID `message_id` | 消息唯一编号 | 消息 `message_id` | |
| 发言方 `speaker_role` | 我方 / 对方 | `message_direction`：sent=我方，其它=对方 | |
| 消息时间 `message_time` | 消息时间 | `datasets/spot_bond/messages.jsonl` 的 `message_time` | 离线重导时按 `message_id` 从消息文件补 |
| 消息原文 `raw_text` | 整条消息原文 | 消息 `raw_text` | 超过 30000 字符截断 |

## 2. 批量报价

| 列 | 含义 | 来源字段 | 取值规则 / 注意 |
| --- | --- | --- | --- |
| 数据来源 `source_kind` | 现券语料跑批 / 批量语料解析原文 | 固定 | |
| 意图分类 `intent_category` | 行情 / 询价 / 询价/成交 / 撤回 | 由“业务归类”推出 | 归类为行情的才是旧表的“行情”行 |
| 券序号 `item_no` | 本条消息里第几只券 | `quote_results` 顺序 | 从 1 开始 |
| 报价ID `quote_id` | 报价单编号 | `quote_results[].quote_id` | |
| 报价状态 `quote_status` | 有效 / 已撤销 | `quote_results[].status`：active / cancelled | |
| 方向标签(原文) `side_heading` | 原文里的方向词 | 消息开头方向词 + 本券原文开头方向词 | 例：`请示ofr`、`bid 双边 \| Ofr`、`今日二级OFR`、`暗盘`；没有方向词留空 |
| 报价方向 `quote_side` | 双边 / bid / ofr / 质押折扣报价 | `fields.quote_side`：bilateral / bid / ofr / pledge_quote | |
| 方向来源 `side_source` | 原文方向词 / 盘口结构 / 沿用上文方向 / 默认ofr(无方向词) | `fields.side_source`：explicit / structure / inherited / default | default 时“解析说明”加“方向推断(原文无方向词，按ofr)”；旧跑批结果无此字段时留空 |
| 期限 `tenor_raw` | 剩余期限原文 | `fields.tenor_raw` | 如 `1.59Y+2Y`、`348D` |
| 行权/到期 `exercise_flag` | 报价按行权还是到期 | `fields.exercise_flag` | 原文没写留空 |
| 涉及债券代码 `bond_code` | 带市场后缀的代码 | `fields.bond_code` + `market`，缺失时用会话/主数据/ES 补全 | 补全口径同旧表 `complete_bond_identity` |
| 涉及债券简称 `bond_name` | 债券简称 | `fields.bond_name`，缺失时补全 | |
| 评级 `rating_raw` | 评级原文 | `fields.rating_raw` | |
| 价格形式 `price_form` | 收益率 / 收益率(估值±bp) / 净价 / 全价 / 质押折扣 / 质押式回购 | `price_notation` 与有值的价格字段 | 有收益率按收益率；`VALUATION_BP` 标“估值±bp”；`DISCOUNT_QUOTE` 为质押折扣 |
| bid价 `bid_price` | 买入方向价格 | `fields.bid_yield_pct` | 单边 bid 报价且只有 `yield_pct` 时取 `yield_pct`；净价/全价报价按方向放进 bid/ofr 列。估值±bp 两位小数四舍五入，显式价保留原有小数位 |
| bid量(万) `bid_volume_wan` | 买入方向量（万元） | `fields.bid_volume_wan` | 单边 bid 且只有 `volume_wan` 时取 `volume_wan` |
| ofr价 `ofr_price` | 卖出方向价格 | `fields.ofr_yield_pct` | 同 bid 价规则 |
| ofr量(万) `ofr_volume_wan` | 卖出方向量（万元） | `fields.ofr_volume_wan` | 同 bid 量规则 |
| bid分笔量 / ofr分笔量 `bid_volume_parts` / `ofr_volume_parts` | 原文是“10000*+5000*”这类分笔量时列出 | `fields.*_volume_parts_wan` | 只有一笔时留空 |
| 净价 / 全价 `net_price` / `full_price` | 净价、全价 | `fields.net_price` / `full_price` | |
| 中债估值 / 中证估值 `valuation_cnbd` / `valuation_csi` | 估值 | `fields.valuation_cnbd` / `valuation_csi` | |
| 票面(%) `coupon_pct` | 票面利率 | `fields.coupon_pct` | |
| 清算速度(原文) `settlement_raw` | 原文清算表达 | `fields.settlement_raw` | 如 `明天+0` |
| 清算日 `settlement_date` | 换算后的清算日 | `settlement_raw` + 消息时间，经 `resolve_delivery_date` | 显示为“M月D日” |
| 经纪商/来源 `broker_raw` | 经纪商或机构原文 | `fields.broker_raw` | |
| 标签 `tags` | 私募、公募、请示、暗盘等标签 | `fields.tags` | 逗号分隔 |
| 折算率(折) / 可押/通过 / 永续 / 次级 / 账户 | 质押折扣类报价的要素 | `discount_pct` / `eligibility` / `perpetual_flag` / `subordinated_flag` / `account_raw` | 普通行情留空 |
| 业务归类 `business_route` | 这只券在旧表里的去向 | 与旧表第 3 步规则一致 | `行情`：旧表出“行情”行；`已并入询价/成交(见询价/成交表)`：同券在本条消息已出询价/成交行；`对方补方向转询价`：对方后补 bid/ofr 方向，旧表出“询价”行；`撤回消息(不出业务行)`：`[withdraw msg]` 消息 |
| 关联询价ID `related_inquiry_id` | 引用这张报价的询价单 | 询价 `related_quote_ids` 含本 `quote_id` | 可能多个，逗号分隔 |
| 逐券原文 `evidence_text` | 本券对应的原文片段 | `quote_results[].evidence_text` | |
| 解析说明 `parse_note` | 缺失提示 | 规则生成 | `未解析出价格`、`未解析出量`、`无债券代码(主数据未补全)`、`方向推断(原文无方向词，按ofr)` |
| 执行路径 `fast_path_label` | 纯规则直出 / 大模型辅助 | `parser_trace.fast_path`；Dify 跑批无 trace 时按执行模式（dify=大模型辅助） | 与旧表一致 |
| 风险标记 `risk_flags_text` | 复核/风险标记 | `review_flags` + `parser_trace.risk_flags` | 分号分隔 |

## 3. 询价

询价表每行与旧表一行对应。**我方/对手方报价列原样沿用旧表口径；对手行情列另取，任何时候都不写我方列（S9）。**

| 列 | 含义 | 来源字段 | 取值规则 / 注意 |
| --- | --- | --- | --- |
| 意图分类 `intent_category` | 询价 | 旧表 | |
| 子意图 `sub_intent` | 我方/对方 新增/修改/撤销询价 | 旧表 | 本轮创建且版本 1 为新增；撤销状态或 CANCEL/WITHDRAW 意图为撤销；其余为修改 |
| 询价ID `inquiry_id` | 询价单编号 | 询价 `inquiry_id` | “对方补方向转询价”行为空（来自报价补方向，引擎没有询价单） |
| 询价状态 `inquiry_status` | 中文状态(英文码) | 询价 `status` | inquiring 询价中 / negotiating 议价中 / matched 已达成(待成交) / filled 已成交 / partial_filled 部分成交 / cancelled 已撤销 |
| 询价版本 `inquiry_version` | 询价单版本号 | 询价 `version` | |
| 涉及债券简称 / 代码 | | 旧表（含补全） | |
| 我方交易方向 `our_direction` | bid / ofr | 旧表 ← 询价 `fields.our_direction` | |
| 我方报价 / 我方报价形式 / 我方报量(万) | 我方价、形式、量 | 旧表 ← `yield_pct`/`net_price`/`full_price`、`our_price_form`、`volume_wan` | 我方转发对手盘口并追问议价时，我方价留空；我方一条消息内“结构化报价+非标短语”时不填对手列（同旧表） |
| 对手方报价 / 形式 / 报量(万) | 对手价、形式、量 | 旧表 ← `counter_yield_pct` 等、`counter_volume_wan` | 按 K3 取盘口对侧，引擎口径 |
| 对手行情bid价 `counter_market_bid_price` | 对手最近一次行情的 bid 价 | 引擎字段优先，否则会话回填（见下） | 只展示 |
| 对手行情bid量(万) `counter_market_bid_volume_wan` | 同上 bid 量 | 同上 | |
| 对手行情ofr价 `counter_market_ofr_price` | 同上 ofr 价 | 同上 | |
| 对手行情ofr量(万) `counter_market_ofr_volume_wan` | 同上 ofr 量 | 同上 | 分笔已合计（如 2000+2500 记 4500） |
| 对手行情方向 `counter_market_quote_side` | 双边 / bid / ofr | 引擎 `counter_market_quote_side`；回填时取那条行情的 `quote_side` | |
| 对手行情报价ID `counter_market_quote_id` | 对应行情簿 `quote_id` | 引擎 `counter_market_quote_id`；回填时取那条行情的 `quote_id` | 可到批量报价表按报价ID查全量 |
| 对手行情来源消息ID `counter_market_source_message_id` | 这份行情出自哪条消息 | 同上 | |
| 对手行情消息时间 `counter_market_message_time` | 这份行情的消息时间 | 同上 | |
| 对手行情原文 `counter_market_raw` | 这份行情的原文片段 | 同上 | |
| 对手行情取值来源 `counter_market_origin` | 引擎字段 / 会话行情回填 / 空 | 规则生成 | 空表示会话里没有对手发过这只券的行情 |
| 对手方 `counterparty_name` | 对手机构 | 旧表 ← `counterparty_institution_raw` | |
| 行权/非行权 `exercise_type` | 行权 | 旧表 | 只看当前消息原文有无“行权”，不继承前文 |
| 清算日 `settlement_date` | 换算后的清算日 | 旧表 | 只取当前消息原文里的清算表达 |
| 已成交量(万) / 剩余量(万) | | 询价 `filled_volume_wan` / `remaining_volume_wan` | |
| 本方户名 `our_account_raw` | 本方账户 | 询价 `fields.our_account_raw` | S7 账户分配补充写在这里 |
| 账户分配明细 `account_allocations_text` | 分户分量 | 询价 `fields.account_allocations` | 格式 `户名:量万；户名:剩余` |
| 执行路径 / 风险标记 | | 旧表 | |

**对手行情取值规则：**

1. 引擎字段（W1 已落地，字段说明见 `docs/现券询价对手双边盘口说明.md`）：读询价 `fields` 中的 `counter_market_bid_yield_pct`、`counter_market_bid_volume_wan`、`counter_market_ofr_yield_pct`、`counter_market_ofr_volume_wan`、`counter_market_quote_side`、`counter_market_quote_id`、`counter_market_source_message_id`、`counter_market_message_time`、`counter_market_raw`。新引擎下所有询价都带这些键：**键存在即以引擎为准**，四个价量任一有值标“引擎字段”，全空则留空（不再回填）。字段名集中在 `business_sheets.COUNTER_MARKET_ENGINE_FIELDS`。
2. 会话行情回填（仅旧跑批结果、询价上没有这些键时）：在同一会话内、截至当前消息（含当前消息），找**对方发出**的同券（代码或规范化简称相同）最近一条未撤销报价，取其 bid/ofr 价量、方向和报价ID；单边报价只有 `yield_pct`/`volume_wan` 时按方向放进 bid 或 ofr。取值来源标“会话行情回填”。
3. 两者都没有时留空。
4. 这些列不参与任何我方/对手方报价列的计算；询价 `fields` 上的 `bid_yield_pct`/`ofr_yield_pct`（我方+对手对峙展示槽）不用于这些列。

## 4. 成交

| 列 | 含义 | 来源字段 | 取值规则 / 注意 |
| --- | --- | --- | --- |
| 意图分类 | 成交 | 固定 | |
| 子意图 `sub_intent` | 新增成交 / 修改成交 / 撤销成交 / 撤回已有成交 / 撤回成交单(未生成成交) | 旧表；撤回行、改成交补行由本表生成 | 旧表按引擎 `version` 判断；重复回报以“成交事件”为准 |
| 成交事件 `deal_event` | 首次成交 / 修改成交 / 重复确认 / 撤销成交 / 撤回 | 同会话按成交ID追踪 | 首次出现=首次成交；本轮有该成交的 `amendment_results`（target_type=deal）或要素有变化=修改成交；无变化=重复确认（如“done”回报）；status=withdrawn 或 `[withdraw msg]`=撤回 |
| 成交ID `deal_id` | 成交编号 | `deal_results[].deal_id`；撤回从未生成成交的成交单时为 `withdrawn_results[].withdrawn_id`（`wd-` 序列，不占 `bd-` 编号） | |
| 询价ID `inquiry_id` | 关联询价 | `deal_results[].inquiry_id` | |
| 报价ID `quote_id` | 关联报价 | `deal_results[].quote_id` | |
| 成交状态 `deal_status` | 中文(英文码) | `deal_results[].status` | confirmed 已确认 / matched 已匹配(待确认) / withdrawn 撤回 / cancelled 已撤销 |
| 计入成交笔数 `counted_in_deals` | 是 / 否 | 规则生成 | 同会话同一成交ID只在第一次出现且非撤回、非撤销、`counts_as_deal≠false` 时记“是”；撤回、撤销、重复确认、修改都记“否”（S8） |
| 撤回消息ID `withdrawn_message_id` | 撤回所在消息 | 引擎 `withdrawn_message_id`，没有时取本条消息 | 只在撤回行有值 |
| 成交版本 `deal_version` | 版本号 | 引擎 `deal.version` 优先（改成交时 +1）；没有时首次=1，之后每次要素有变化 +1 | |
| 修改字段 `modified_fields` | 改了哪些要素 | 本轮 `amendment_results` 中 `deal_id` 相同的 `operations`，写成“字段:旧值→新值”；没有时与上一版要素比对 | 比对字段：债券代码、简称、方向、收益率、净价、全价、成交量、对手方、卖方、买方、清算、行权、本方户名、账户分配；无变化写“无字段变化” |
| 确认阶段 `confirmation_stage` | 如 broker_ticket | `deal_results[].confirmation_stage` | |
| 涉及债券简称 / 代码 | | 旧表（撤回行现补全） | |
| 期限 `tenor_raw` | | `fields.tenor_raw` | |
| 我方交易方向 / 我方方向(中文) | bid / ofr；买入(收券)/卖出 | `fields.our_direction` / `our_direction_cn` | |
| 成交价(含形式) `deal_price_display` | 成交价展示 | 旧表 ← `price_display` / `format_deal_price_display` | |
| 成交价格形式 `deal_price_form` | 收益率 / 净价 / 全价 | `fields.price_form` | |
| 成交收益率(%) / 成交净价 / 成交全价 | | `fields.yield_pct` / `net_price` / `full_price` | |
| 成交量(万) `deal_volume_wan` | | `fields.volume_wan` | |
| 对手方 `counterparty_name` | | 旧表 ← `counterparty_name`，缺失时取卖方/买方 | |
| 卖方(原文) / 买方(原文) / 经纪商 | | `seller_raw` / `buyer_raw` / `broker_raw` | |
| 行权/非行权 `exercise_type` | | 旧表 | 只看当前消息原文；“done”这类回报不带行权字样时留空 |
| 清算(原文) `settlement_raw` | | `fields.settlement_raw` / `clearing_time` | |
| 清算日 `settlement_date` | 换算后的清算日 | 旧表 | 只取当前消息原文；“done”回报留空，原始清算见“清算(原文)”和“交割日期” |
| 交割日期 `delivery_date` | YYYY-MM-DD | `fields.delivery_date` | 引擎换算结果 |
| 清算形式 `settlement_form` | 纯日期 / T+0 / T+1 / 交易所 等 | `fields.settlement_form` | |
| 交易日 `trade_date` | 成交日 | `fields.trade_date`，没有时取消息时间的日期 | |
| 本方户名 `our_account_raw` | 本方账户（多个用“ / ”连接） | 成交字段 → 本轮关联询价字段 → 同会话成交最新状态（`deal_supplements`、`state.deals`）→ 关联询价最新户名 | S7：成交当时没有、后续分配句补写时回填 |
| 账户分配明细 `account_allocations_text` | 分户分量 | 同上，来自 `account_allocations=[{account, volume_wan, remainder}]` | 格式 `户名:量万；户名:量万(剩余)` |
| 户名来源 `account_source` | 成交字段(消息ID) / 询价字段(本轮) / 后续成交补充(消息ID) / 后续询价补充(消息ID) | 规则生成 | 消息ID 取成交 `account_allocation_message_id` |
| 成交原文 `evidence_text` | 本单原文 | `deal_results[].evidence_text` | |
| 执行路径 / 风险标记 | | 旧表 | |

**撤回行（S8）**：来自本轮 `deal_results` 中 `status=withdrawn` 的成交（撤回已有成交，`counts_as_deal=false`）和 `withdrawn_results` 中不在 `deal_results` 里的 `wd-` 撤回记录（撤回从未生成成交的成交单）；两者按成交ID去重，均计入成交笔数=否。

**改成交**：以引擎 `deal.version` 与 `amendment_results.operations`（target_type=deal）为准。若本轮有改成交记录但该成交没出现在 `deal_results`，按成交最新状态补一行（成交事件=修改成交）。

**账户分配补充（S7）**：被补写户名的成交不进 `deal_results`，只出现在 `deal_supplements`（`changes` 里 `event_type=deal_supplement`）。本表不为它新增成交行，而是回填该成交已有行的户名/分配并标来源消息；分配句本身在“消息覆盖核对”注明“成交账户分配补充：已回填成交表”。

## 5. 批量语料解析原文

- 输入：`datasets/spot_bond/批量语料解析原文.xlsx` 的 Sheet1，第 1 行表头“原始语料”，第 2–30 行共 29 条。
- 每条原文作为一条“对方发来”的独立消息（独立会话、空状态）解析，消息时间默认取当天 09:30（+08:00，可用 `--batch-message-time` 指定），清算日按此换算。
- 引擎：默认本地 DSL 内嵌节点（`dify/huaxia-spot-bond-context.yml`），跑批时跟随跑批模式（dify / local / bond_parser）；离线重导可用 `--batch-engine dsl|source|dify` 指定。
- 列：`原文行号 corpus_row` + 批量报价表的列（去掉源工作表、会话、轮次、发言方、消息时间）。
- 没解析出报价的原文出一行，`意图分类=未解析出报价`，`解析说明`写意图和解析状态（或异常）。
- 原始结果另存：跑批时为 `batch_corpus_runs.jsonl`，离线重导时为 `<输出文件名>_批量语料runs.jsonl`。

## 6. 消息覆盖核对

| 列 | 含义 |
| --- | --- |
| 消息意图 `message_intents` | 引擎意图，逗号分隔 |
| 解析状态 `processing_status` | ok / needs_clarification / 错误状态 |
| 旧表行数 `legacy_rows` | 这条消息在旧表的行数 |
| 批量报价行数 / 其中归类行情 / 询价行数 / 成交行数 | 这条消息在三表的行数 |
| 覆盖说明 `coverage_note` | 三表都没有行时的原因：`成交账户分配补充：已回填成交表…`、`无新增业务记录：闲聊/非交易要素、确认应答…`、`撤回消息：未关联成交…`、`解析未成功：…` |

## 7. 跑批统计汇总

保留原跑批统计（全局概览、并发审计、分工作表、意图分布等；离线重导时由 `summary.json` 生成精简版），并追加：

| 统计维度 | 指标 |
| --- | --- |
| 三表计数 | 批量报价(逐券行)，附业务归类分布和旧表行情行数 |
| 三表计数 | 询价(行)，附询价ID数、旧表询价行数、对手行情取值来源分布 |
| 三表计数 | 成交笔数（同会话去重成交ID，不含撤回），附成交表行数、旧表成交行数、成交事件分布 |
| 三表计数 | 撤回(不计入成交笔数) |
| 三表计数 | 成交账户分配补充(deal_supplements) |
| 三表计数 | 无业务行的消息，附原因分布 |
| 三表计数 | 新旧表一致性核对差异数（正常为 0） |
| 批量语料解析原文 | 原文条数 / 解析出报价条数 / 未解析出报价条数 / 逐券行数 / 引擎 |

## 8. 离线重导

```bash
python scripts/export_spot_business_excel.py \
  --runs-dir outputs/corpus_regression_20261211_fix/spot_dify \
  --output outputs/现券语料跑批结果_20261211/现券语料_业务可感知解析结果_三表样例.xlsx \
  [--messages datasets/spot_bond/messages.jsonl] \
  [--skip-batch-corpus | --batch-engine dsl|source|dify] [--batch-message-time 2026-12-11T09:30:00+08:00]
```

- `runs.jsonl` 不落盘会话 state。重导时用每轮结果的 `current_results`/`final_results` 作询价快照（之前出现、本轮结果里消失的询价按已撤销保留），用同会话已出现的 `quote_results` 作行情快照，近似还原 state。已核对：case1.0-0401 本地跑批的跑批内导出与离线重导三表逐格一致；1138 条 Dify 跑批结果离线重导与原旧表逐消息核对差异 0。
- 执行路径：`summary.json` 的 `execution_mode=dify` 时与原跑批一致标“大模型辅助”。
- 只改展示层，不重跑主语料引擎；批量语料 29 条会按所选引擎重新解析。
- 新引擎会压缩 state，离线重导拿不到已被压缩掉的询价快照，个别单元格（关联询价ID、简称补全、询价版本）可能与跑批内导出不同（全流程3.0case 实测 3 格）。正式版以跑批内导出为准。

## 9. 验收点（回归测试 W6 依据）

| 编号 | 验收点 | 通过标准 |
| --- | --- | --- |
| a | 询价我方列不受对手行情影响 | 询价行数 = 旧 `build_bond_business_rows` 询价行数；我方/对手方 7 列（我方方向、我方价、我方价形式、我方量、对手价、对手价形式、对手量）逐格等于旧行。构造“对手先报 1.99/1.97 双边，我方 bid 2.00”的会话：询价我方价仍是我方的值；对手行情 bid=1.99、ofr=1.97，对手行情方向=双边，对手行情来源消息ID=对手那条消息 |
| b | 引擎对手行情字段优先 | 询价 `fields` 带 `counter_market_*` 键时：价量有值取引擎值，对手行情取值来源=引擎字段，对手行情方向/报价ID取 `counter_market_quote_side`/`counter_market_quote_id`；键在但全空时留空，不做会话回填；我方列不变。只有不带这些键的旧结果才用会话回填，来源标“会话行情回填” |
| c | 撤回不计成交笔数（S8） | `[withdraw msg]` 撤回已有成交（`deal_results` 中 status=withdrawn）和 `withdrawn_results` 中的 `wd-` 撤回记录都出成交行：成交事件=撤回，计入成交笔数=否，撤回消息ID有值；按成交ID去重不重复出行；汇总“撤回(不计入成交笔数)”单列计数，成交笔数不含撤回 |
| d | 重复确认与改成交 | 同会话同一成交ID再次出现：无变化时成交事件=重复确认、计入=否、修改字段=“无字段变化”；本轮有 target_type=deal 的 `amendment_results` 时成交事件=修改成交，修改字段写“字段:旧值→新值”，成交版本取 `deal.version`（无引擎版本时 +1）；改成交的成交不在本轮 `deal_results` 时也补一行修改成交 |
| e | 成交后账户分配回填（S7） | 分配句之后，被补写成交（`deal_supplements`/`state.deals`）的成交行本方户名、账户分配明细被回填，户名来源写“后续成交补充(account_allocation_message_id)”；不新增成交行；`remainder=true` 显示“(剩余)”；汇总“成交账户分配补充”计数 = deal_supplements 条数 |
| f | 批量语料逐条覆盖 | 批量语料 29 条每条原文在“批量语料解析原文”至少一行；没解析出报价的原文出一行，意图分类=未解析出报价，解析说明非空；汇总“原文条数/解析出报价条数”与逐条一致 |
| g | 消息全覆盖与新旧一致 | “消息覆盖核对”行数 = 消息数；三表都没有行的消息覆盖说明非空；“新旧表一致性核对差异数” = 0（询价行 = 旧询价行，成交非撤回行 = 旧成交行，归类“行情”的报价 = 旧行情行） |
| h | 离线重导一致 | 本地模式小样本（如 case1.0-0401）跑批内导出与 `export_spot_business_excel.py` 离线重导的批量报价/询价/成交/消息覆盖核对四表逐格一致 |

补充：批量报价“方向来源”=默认ofr(无方向词) 时，解析说明须含“方向推断(原文无方向词，按ofr)”。
