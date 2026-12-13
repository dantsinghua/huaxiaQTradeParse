# 资金业务 Kafka 与数据同步改造说明及计划

本次在已有资金解析能力上增加适配开发，周期 1 到 2 周。工作分为适配开发和联调。数据同步包含在适配开发中。

## 1. 计划

| 阶段 | 时间 | 工作 |
| --- | --- | --- |
| 适配开发 | 第 1 周 | 解析结果写入 Kafka。询价与成交共用一个 Topic。资金行情、对券、验券分别写入对应 Topic。消息引用写入出站消息。名称按业务主键做模糊匹配。主数据按行方选定方式接入：直查业务库，或每个交易日定时同步。业务库适配 MySQL、Oracle |
| 联调 | 第 2 周 | 按行方提供的森浦 Quebee 资金 MQ 样例核对字段、码值和补数顺序。用行方给出的业务主键做模糊匹配对账。按 DMZ 投资综合的配置打通解析服务、业务库和 Kafka |

行方在第 1 周提供第 4 节材料，两周收口。材料晚到，联调顺延。

## 2. 配合开发的内容

### 2.1 Kafka 写出

解析完成后即写入行方 Kafka，不按会话或消息先后排队发送。页面若要按对话顺序展示，按消息上的 `sendTime` 排列即可。

| Topic | 写出内容 |
| --- | --- |
| `huaxia.repo.deal` | 资金询价与资金成交，共用这一条 |
| `huaxia.repo.quote` | 资金行情 |
| `huaxia.repo.collateral.match` | 对券 |
| `huaxia.repo.collateral.verify` | 验券 |

询价和成交不分成两个 Topic。一笔业务从第一句到成交确认都写在 `huaxia.repo.deal` 上，是同一条数据，字段随对话补齐。

- 未满足成交条件时，只有询价编号 `inquiryId`。改期限、金额、利率、方向、产品名，都用这个编号，版本加一。
- 满足成交条件时，才在同一条上创建成交编号 `dealId`。`inquiryId` 保持不变。
- `dealId` 出现后不再更换。之后改产品名，仍用这一对编号，版本继续加一。
- 方向取我方方向。

同一笔数据逐步补齐，示例如下。

1. 新开询价。只有 `inquiryId`，先有方向和期限，金额、利率可以为空。
2. 后续对话补上金额、利率。仍只有 `inquiryId`，版本变为 2。
3. 成交条件满足。同一条数据增加 `dealId`，并写入成交日和已确认的产品名，版本变为 3。

```json
{
  "inquiryId": "INQ-20261210-JXGV32-0001",
  "version": 2,
  "status": "open",
  "direction": "借",
  "tenor": "7D",
  "amountWan": 5000,
  "ratePct": 1.55,
  "ourProduct": "",
  "counterpartyProduct": ""
}
```

```json
{
  "inquiryId": "INQ-20261210-JXGV32-0001",
  "dealId": "DL-20261210-JXGV32-0001",
  "version": 3,
  "status": "confirmed",
  "direction": "借",
  "tenor": "7D",
  "amountWan": 5000,
  "ratePct": 1.55,
  "ourProduct": "华夏理财合盈46号",
  "counterpartyProduct": "",
  "tradeDate": "20261210"
}
```

资金行情单独使用 `huaxia.repo.quote`，编号为 `quoteId`。我方据此发起询价时，再向 `huaxia.repo.deal` 写一条新的询价，并带上 `sourceQuoteId`。

对券使用 `huaxia.repo.collateral.match`，验券使用 `huaxia.repo.collateral.verify`。对券核对质押券名单，验券给出是否可押和折扣。名单或结论补充时，各自编号不变，版本加一。

写出的 Kafka 消息带 `replyToMessageId` 和 `sendTime`。引用若是修改已有一笔，沿用原编号；若是新开一笔，分配新的询价编号。

下面第 2.2 节是本期拟定的消息格式。森浦 Quebee 资金 MQ 样例到达后，字段名和码值按样例对齐，Topic、编号和补数规则不变。

### 2.2 拟定的消息格式

每条 Kafka 消息使用同一外层。解析完成后立即发送，不按会话或消息先后排队。页面按 `sendTime` 排列。

```json
{
  "eventId": "mq-20261210-JXGV32-0008-3fa2c1",
  "eventType": "inquiry.updated",
  "eventTime": "2026-12-10T09:31:02+08:00",
  "sendTime": "2026-12-10T09:30:11+08:00",
  "sessionId": "华夏资金交易员-对手方资金台",
  "messageId": "m-20261210-0008",
  "replyToMessageId": "m-20261210-0001",
  "data": {}
}
```

| 字段 | 说明 |
| --- | --- |
| eventId | 本条 Kafka 消息的唯一编号，格式 `mq-{yyyyMMdd}-{会话短哈希6位}-{会话内序号4位}-{内容摘要6位}`，跨会话不重复。同一笔业务后续更新时换新的 `eventId`，业务编号不变。下游可按 `eventId` 去重 |
| eventType | 见各 Topic。用来区分新建、更新、撤销 |
| eventTime | 写入 Kafka 的时间 |
| sendTime | 对话里这条消息的发送时间。页面展示按它排列 |
| sessionId | 会话编号。页面用它把同一对话归在一起，不作为发送顺序 |
| messageId | 产生本条业务数据的对话消息编号，取采集端上报的原始 `message_id`（不带会话前缀），与 `huaxia.repo.message` 里的 `data.message_id` 相同，可直接关联 |
| replyToMessageId | 被引用的对话消息编号，同样是采集端原始 `message_id`。没有引用时为空字符串 |
| data | 业务字段 |

同一笔业务多次更新时，业务编号不变，`version` 从 1 起每次加 1。只有业务字段确有变化、真正写出一条消息时才加 1；内容没变时不写出，版本也不变。四个业务 Topic 的 `data` 都带 `version`，各自按自己的业务编号计数（对券 `matchId`、验券 `verifyId` 分开计）。更新消息里没有出现的字段，保持上一版的值。尚不知道的金额、利率写 `null`，不用 0。尚不知道的名称写空字符串。

#### 资金询价与成交

Topic：`huaxia.repo.deal`。询价和成交是同一条 `data`，字段随对话补齐。

成交条件满足前，`eventType` 为 `inquiry.created`、`inquiry.updated`、`inquiry.cancelled`，`data` 里只有 `inquiryId`。

修改口径（2026-12-11 确认）：明确、带数值、目标唯一的改量/改价/改期限（包括“我加300w”这类增量），以及目标唯一的明确账户更正（“账户更正为XX”），直接生效，作为同一 `inquiryId` 的 `inquiry.updated`（version+1）写出，不等复核。目标不唯一时不写出修改，相关询价保持待澄清。详见 `docs/引用报价与修改候选值-20261117.md` 开头。

```json
{
  "inquiryId": "INQ-20261210-JXGV32-0001",
  "version": 1,
  "status": "open",
  "direction": "借",
  "tenor": "7D",
  "amountWan": null,
  "ratePct": null,
  "ourProduct": "",
  "counterpartyProduct": "",
  "counterpartyInstitution": "对手方资金台",
  "ourTrader": "华夏资金交易员",
  "counterpartyTrader": "",
  "sourceQuoteId": ""
}
```

成交条件满足后，同一条增加 `dealId`。`eventType` 改为 `deal.created`。之后只改产品名时为 `deal.updated`，撤销为 `deal.cancelled`。`inquiryId` 和 `dealId` 都保持不变。

```json
{
  "inquiryId": "INQ-20261210-JXGV32-0001",
  "dealId": "DL-20261210-JXGV32-0001",
  "version": 3,
  "status": "confirmed",
  "direction": "借",
  "tenor": "7D",
  "amountWan": 5000,
  "ratePct": 1.55,
  "ourProduct": "华夏理财合盈46号",
  "counterpartyProduct": "",
  "counterpartyInstitution": "对手方资金台",
  "ourTrader": "华夏资金交易员",
  "counterpartyTrader": "",
  "sourceQuoteId": "",
  "tradeDate": "20261210"
}
```

| 字段 | 说明 |
| --- | --- |
| inquiryId | 前缀 `INQ-`。新开一笔时分配，之后始终不变 |
| dealId | 前缀 `DL-`。只在成交条件满足时出现。出现后不更换，撤销仍用原号 |
| version | 从 1 起，每次补数或修改加 1 |
| status | `open` 询价中，`cancelled` 已撤销，`confirmed` 已成交 |
| direction | `借` 或 `出`，取我方方向 |
| tenor | 期限，如 `7D`、`14D`、`1M`。尚未确定时为空字符串 |
| amountWan | 金额，单位万元。尚未确定时为 `null` |
| ratePct | 利率，百分数。尚未确定时为 `null` |
| ourProduct | 我方产品名。后补或修改时 `version` 加 1 |
| counterpartyProduct | 对方产品名 |
| counterpartyInstitution | 对方机构 |
| ourTrader | 我方交易员 |
| counterpartyTrader | 对方交易员 |
| sourceQuoteId | 若这笔询价来自一条资金行情，填写对应 `quoteId`；否则为空字符串 |
| tradeDate | 成交日，`yyyyMMdd`。出现 `dealId` 时填写 |
| ourProductId | 可选扩展字段（文档外，业务库主键）。我方产品名经主数据匹配命中时填写，否则为空字符串；下游可忽略 |
| counterpartyProductId | 可选扩展字段（文档外，业务库主键）。对方产品名匹配命中时填写，否则为空字符串 |
| counterpartyInstitutionId | 可选扩展字段（文档外，业务库主键）。对方机构匹配命中时填写，否则为空字符串 |

#### 资金行情

Topic：`huaxia.repo.quote`。行情单独成条，不直接写成我方询价。

`eventType`：`quote.created`、`quote.updated`、`quote.cancelled`。

```json
{
  "quoteId": "QT-20261210-JXGV32-0001",
  "version": 1,
  "status": "active",
  "direction": "出",
  "tenor": "7D",
  "amountWan": 5000,
  "ratePct": 1.52,
  "institution": "对手方资金台",
  "quotedAt": "2026-12-10T09:20:00+08:00"
}
```

| 字段 | 说明 |
| --- | --- |
| quoteId | 前缀 `QT-`。新建时分配。同一条行情改价、改量时不变 |
| version | 从 1 起，每次修改加 1 |
| status | `active` 有效，`cancelled` 已撤销 |
| direction | `借` 或 `出`，取我方看到的方向 |
| tenor | 期限 |
| amountWan | 金额，万元 |
| ratePct | 利率，百分数 |
| institution | 报出该行情的机构 |
| quotedAt | 行情时间 |
| institutionId | 可选扩展字段（文档外，业务库主键）。报价机构匹配命中时填写，否则为空字符串；下游可忽略 |

同一条消息里的多行行情（例如「出隔夜 2e AAA / 出隔夜 0.7e 押存单」，方向、期限相同但押品不同）各自分配 `quoteId`，后一行不覆盖前一行。

我方据此发起询价时，再向 `huaxia.repo.deal` 写一条新询价，分配新的 `inquiryId`，`sourceQuoteId` 指向这条 `quoteId`。

#### 对券

Topic：`huaxia.repo.collateral.match`。一次核对一张券单。

`eventType`：`collateral.match.created`、`collateral.match.updated`。

```json
{
  "matchId": "CM-20261210-JXGV32-0001",
  "inquiryId": "INQ-20261210-JXGV32-0001",
  "version": 1,
  "bonds": [
    {
      "bondCode": "232580016.IB",
      "bondName": "25农行二级资本债01A",
      "faceAmountWan": 5000
    }
  ]
}
```

| 字段 | 说明 |
| --- | --- |
| matchId | 前缀 `CM-`。新开一轮核对时分配。券单增删时不变 |
| inquiryId | 对应的询价编号。能对应上时填写，否则为空字符串 |
| version | 从 1 起，券单变化时加 1 |
| bonds | 本轮质押券。一只消息里的多只券放在同一个数组 |
| bondCode | 债券代码。能确定标准代码时填写，否则为空字符串。原文已给出完整券码时以券码精确匹配为准，不会被名称相近的其他券改写 |
| bondId | 可选扩展字段（文档外，业务库主键）。券码精确匹配命中主数据时填写，否则为空字符串；验券消息同样携带 |
| bondName | 债券名称 |
| faceAmountWan | 面额，万元。消息里没有时为 `null` |

#### 验券

Topic：`huaxia.repo.collateral.verify`。对一张券单给出是否可押和折扣。

`eventType`：`collateral.verify.created`、`collateral.verify.updated`。

```json
{
  "verifyId": "CV-20261210-JXGV32-0001",
  "matchId": "CM-20261210-JXGV32-0001",
  "inquiryId": "INQ-20261210-JXGV32-0001",
  "version": 1,
  "bonds": [
    {
      "bondCode": "232580016.IB",
      "bondName": "25农行二级资本债01A",
      "eligible": true,
      "discount": "95"
    }
  ]
}
```

| 字段 | 说明 |
| --- | --- |
| verifyId | 前缀 `CV-`。新开一轮验券时分配。补折扣或改可押结论时不变 |
| matchId | 对应的对券编号 |
| inquiryId | 对应的询价编号。能对应上时填写，否则为空字符串 |
| version | 从 1 起，结论变化时加 1 |
| bonds | 每只券一条结论 |
| eligible | 是否可押。消息里没有时为 `null`，不补写 |
| discount | 折扣原文。消息里没有时为空字符串 |

### 2.3 数据同步与模糊匹配

债券、产品、机构的名称归一使用模糊匹配，对齐行方业务库中的标准名称、代码和业务主键。

主数据接入两种方式，由行方确定一种：

- 直查：解析时按业务主键查询行方业务库。
- 每日定时同步：每个交易日从行方业务库抽取债券、机构、资管计划、产品，抽取完成后当日解析使用这份数据。

两种方式都适配 MySQL 和 Oracle。同步或直查使用的库表、业务主键、名称字段、代码字段，以及是否包含停用数据，按行方提供的清单配置。

### 2.4 投递、补投与去重

每条 Kafka 消息先落库（状态 `pending`）再发送。发送成功记为 `published`；Kafka 不可达时记为 `retry_pending`，按退避时间自动补投，补投的消息内容和 `sendTime` 与首次完全一致。

- 补投前先原子领取：把状态改为 `sending` 并写发送租约，只有领到的一方发送。多实例共用数据库、后台补投与手工补投同时进行，同一条消息也只发一次。
- 发送中（`pending`/`sending`）的消息在租约内不会被别人补投；进程崩溃或发送卡住超过租约后，才由补投接手。
- 极端情况（发送时间超过租约）仍可能重发。下游按 `eventId`（Kafka header `mq_message_id` 与之相同）去重即可兜底。

| 配置 | 默认 | 说明 |
| --- | --- | --- |
| `MQ_OUTBOX_RETRY_INTERVAL_S` | `5` | 后台自动补投周期（秒）。填 `0` 关闭，只能由内部路由 `POST /v1/mq/drain` 手工补投 |
| `MQ_OUTBOX_RETRY_BATCH` | `100` | 每轮最多补投条数，上限 500。积压时连续多轮，直到不满一批 |
| `MQ_OUTBOX_LEASE_S` | `60` | 发送租约（秒）。须明显大于单次 Kafka 发送超时 |
| `MQ_OUTBOX_MAX_ATTEMPTS` / `MQ_OUTBOX_RETRY_BASE_MS` | `8` / `1500` | 最多尝试次数 / 退避基数（毫秒，按 2 的幂增长，封顶 5 分钟）。超过次数记为 `dead_letter`，由运维手工补投 |
| `MQ_TOPIC_REPO_DEAL` | `huaxia.repo.deal` | 询价与成交 Topic。旧变量 `MQ_TOPIC_REPO` 仅在未配本变量时生效；两者配成 `huaxia.parse.*`（内部暂存名）时一律忽略 |

## 3. 编号

| 业务 | 编号 | 新建时机 | 之后 |
| --- | --- | --- | --- |
| 询价与成交 | inquiryId | 新开一笔 | 始终不变 |
| 询价与成交 | dealId | 满足成交条件 | 改产品名、撤销都沿用 |
| 行情 | quoteId | 新的一条行情 | 改价、改量沿用 |
| 对券 | matchId | 新的一轮核对 | 券单变化沿用 |
| 验券 | verifyId | 新的一轮验券 | 补折扣、改可押结论沿用 |

成交条件满足前，Kafka 消息里只有 `inquiryId`。满足后同一条增加 `dealId`。

编号格式统一为 `{前缀}-{yyyyMMdd}-{会话短哈希}-{序号}`，例如 `INQ-20261210-JXGV32-0001`。

- 前缀：`INQ` 询价、`DL` 成交、`QT` 行情、`CM` 对券、`CV` 验券。
- 日期：产生该编号的那条对话消息的日期（东八区）。
- 会话短哈希：6 位大写 Crockford Base32（`0-9A-Z`，不含 `I L O U`），由业务域、`sessionId`、会话重置标记和业务日账本的建立日期确定，同样的输入总得到同样的结果。不同会话的编号因此不会重复，下游可以直接按编号聚合，不必再拼 `sessionId`。
- 序号：同一业务日账本内按前缀分别从 `0001` 起递增。

编号只用于标识和关联，下游不要解析其中的字段。`eventId` 采用同样的会话短哈希，见 2.2。

## 4. 需行方配合

| 事项 | 行方提供 | 用于 |
| --- | --- | --- |
| 森浦 Quebee 资金 MQ 格式 | 资金询价、资金行情、资金成交、对券、验券的现网样例，含 Topic、字段、码值和一条完整 JSON | 适配写出格式，使下游按原消费逻辑接收 |
| 模糊匹配数据与业务主键 | 债券、机构、资管计划、产品的库表、业务主键、名称字段、代码字段，以及是否含停用数据 | 直查或每日同步时按主键对齐 |
| DMZ 投资综合配置 | 内外网打通方式、允许访问的地址和端口、账号权限、Kafka 与业务库各在哪一侧 | 打通解析服务、业务库和 Kafka |
