# 华夏资金消息接收服务 · Linux x86-64

本包内置 CPython 3.12、MySQL 驱动与认证依赖，可离线解压运行。目标为 GNU/Linux x86-64，面向 glibc 2.34 及以上；本包按已有 MySQL/InnoDB、已有 Dify 及行内指定下游设计。接收入口为 POST /v1/qidian/batches。获准的交易员侧采集程序向行方 HTTPS 网关主动推送，网关仅将该收件路径转入内网。

## 首次部署

1. 核对外部 .sha256，将归档解压在服务账号可读的位置，进入 Huaxia-Receiver-Linux-x86_64 目录执行以下命令。保留本目录层级。
2. 优先把 `dify/compact-bank/huaxia-context.yml`（现券对应 `dify/compact-bank/huaxia-spot-bond-context.yml`）直接导入行内 Dify 1.18 并发布。该行内发布版已按 `deploy/dify/bank_model.json` 预绑定模型名/供应商、`enable_thinking=false` 及原生 `structured_output` 校验与一次纠正链路，**无需在 Dify 界面手工下拉切换模型**（避免手切清空结构化输出模板）。若后续模型名变更，请先使用 `scripts/rebind_dify_model.py --config deploy/dify/bank_model.json` 一键重绑定再导入。记录已发布应用名称与该应用的 API Key 并同步至环境配置；工作流按应用 Key 路由。
3. 使用运维保管的真实值填入 receiver.env 或由服务管理器注入同名环境变量。进程环境优先。配置文件每行 KEY=value，支持成对引号，值内的反斜线和美元符按字面保留。
4. 在指定业务库中显式执行一次 init-schema，或由 DBA 在同一指定库依次运行 runtime/schema.mysql.sql 和 runtime/schema.extra.mysql.sql。建表账号需 CREATE 和外键 REFERENCES 权限；日常账号需业务表的 SELECT、INSERT、UPDATE 权限，以及可见的表元数据。服务启动只检查表结构。SQL 保留已有数据。
5. 启动接收端，检查接收心跳、解析、投递三个阶段。
   - **无 `root` / 无 `sudo` 普通账号环境（推荐）**：Linux 系统级服务（`/etc/systemd/system`）必须拥有 `root`/`sudo` 权限；无特权账号请直接使用包内自带的后台守护与启停脚本 `./start.sh`、`./stop.sh`、`./restart.sh`、`./status.sh`、`./logs.sh`（底层由 `service-ctl.sh` 托管自动崩溃拉起，并可通过 `./service-ctl.sh install-cron` 注册普通用户级 `crontab` 开机与每分钟自愈保活）。
   - 有系统管理员权限的环境也可将目录放在 `/opt`，按实际账号调整 `huaxia-receiver.service` 交由 `systemd` 托管。

```sh
sha256sum -c SHA256SUMS
umask 077
cp -n receiver.env.example receiver.env
# Fill receiver.env with approved intranet values.
./receiver check-config
./receiver init-schema
./receiver check-db
./receiver check-dify
# 无 root / 无 sudo 后台守护一键启动（自动崩溃重拉 + 轮转日志写入 ./logs/）
./start.sh
./status.sh
./logs.sh follow
```

## 接收服务配置

首次部署填好 `receiver.env.example` 中的 11 项。每台采集端使用自己的来源标识和密钥。

| 环境变量 | 填写内容 |
|---|---|
| MYSQL_HOST / MYSQL_DATABASE / MYSQL_USER / MYSQL_PASSWORD | 接收库主机、业务库、账号和密码，默认端口 3306 |
| QIDIAN_SOURCE_ID / QIDIAN_API_KEY | 单个来源的标识和 Bearer 密钥，与采集端对应 |
| DIFY_BASE_URL / DIFY_WORKFLOW_NAME / DIFY_API_KEY | 已发布应用的 API 根地址（含 /v1）、名称和应用密钥 |
| DOWNSTREAM_URL / DOWNSTREAM_API_KEY | 业务下游的完整 POST 地址和独立密钥 |

接收进程默认监听 `127.0.0.1:8080`。公网 HTTPS 网关只转发 `POST /v1/qidian/batches`，模糊匹配只对内网开放。网关与接收进程分机部署时，接收端绑定指定内网网卡，防火墙只允许网关及获准内网调用方访问。多来源、行内证书和自定义端口见《部署说明》第 3 节。公网接入配置见 `ingress/README.md`，上线材料见 `ingress/上线验收.md`。

启用行内 Elasticsearch 检索时，在 `receiver.env` 增加 `ES_BASE_URL` 和 `ES_INDEX`，执行 `./receiver check-es`。现场 ES 请求无需鉴权头。定时主数据作业另配 `entity-sync.env`；部署与水位文件位置见 `entity-sync-guide.md`。

资金工作流需要独立使用只读检索时，在同一配置文件设置 `BUSINESS_ES_MODE=remote`、`BUSINESS_ES_BASE_URL`、`BUSINESS_ES_INDEX`。按现场要求配置只读 `BUSINESS_ES_API_KEY` 和 `BUSINESS_ES_CA_FILE`。`check-es` 只验证原检索服务，业务查询还需用隔离消息核实候选与返回主键。单条查询按角色限定债券 `bond`、本方户 `plan` 和对手机构 `org`。对手户保留原文。工作流给出图文转录后才对其补查实体，不再重新判断成交。

`raw` 模式跳过检索和静态快照。选择 `remote` 但缺地址、缺索引、超时或查无结果时保留原词，不会转读静态快照。未选择业务来源且没有独立地址，或显式选择 `configured` 时才沿用该进程的 `MASTER_DATA_FILE`。配置变更在下次加载进程时生效，按现场变更程序执行。

## 联调与运行

在 MySQL 查看 hx_receiver_status 的来源、观测时间与 status_json；hx_received_batches 是已接收批次，hx_messages 是消息及解析状态，hx_runs 保存成功执行，hx_result_outbox 保存投递尝试、错误及回执。检查心跳时结合接收和采样时间，长期无心跳表示状态未知。采集端入站和 Dify、下游出站使用不同的密钥。

主数据从 MySQL、OceanBase MySQL 模式、达梦或 GaussDB 同步到 Elasticsearch 的作业、索引字段和来源表列，见同目录 `entity-sync-guide.md`。启用时先执行 `./entity-sync init-index`，再执行 `./entity-sync full`。

模糊匹配是单独接口 `POST /v1/entities/fuzzy-match`，与批次接收入口使用同一套 Bearer 密钥。请求体给出 `entity_types`（一至多个，英文代码或中文）和 `text`。响应 `matches` 是数组。每一项包含实体类型、类型中文名、原文片段、片段在原文中的首尾下标、实体 ID、标准全称，以及命中的是全称、简称还是代码。下标按 Unicode 码位，`start` 包含、`end` 不包含，`text[start:end]` 就是该片段。同一次请求里如果指定了机构和债券，同一片段两种都命中时，数组里各有一条，不合并。顺序先按片段起点，起点相同再按请求里的类型顺序。每个片段先做精确匹配：全称、简称/别名、代码三者并列，任意一个与原文完全一致就返回，不必三种同时命中。代码没有与原文完全相同的值时，才按连续包含继续查，效果等同 `LIKE '%代码%'`。原文中的 `1121` 可以命中 `111211`、`11211`、`11121`，不能命中 `1211`，因为 `1211` 里没有连续的 `1121`。已经有代码与 `1121` 完全一致时，不再返回这些只是包含它的代码。名称这一层没有命中时，才对已启用的全称和简称做错字模糊，用来接住 OCR 里的错字：五个字以内允许 1 个错字，更长允许 2 个，相邻两个字颠倒也算 1 处。四字及以上的片段还可以对上更长全称里的一段。编号、期次、份额类别不一致时不拿错字去凑。代码不做错字模糊。分数只用于排序。`match_stage` 为 `exact`、`contains` 或 `fuzzy`。自定义类型范围时，只接受范围内的类型。索引不可达时该请求返回 503，不影响已经接收的批次。`./receiver check-es` 请求源站根路径，并核对 `version.number` 属于 7.17，当前对照版本是 7.17.18。集群须保持默认的 `search.allow_expensive_queries=true`，代码包含和名称错字用到通配与编辑距离。

联调先送心跳，再在授权测试数据上检查一条 sent、一条 received，并对照 message_id 和下游 delivery_id。令下游暂缓回执后恢复，检查同一 delivery_id 最终有回执。原图以 Base64 随消息传入，网关的请求体限制与 MySQL 的 max_allowed_packet 须覆盖现场最大批次；上限应预留编码、SQL 转义与 JSON 开销，较大原图场景建议至少 128 MiB 的 max_allowed_packet。备份应包含 hx_ 全部表，恢复时保持接收、状态、解析和发件箱记录为同一时间点。

该包不附客户数据、密钥或模型权重。现场仍需核对实际 MySQL 版本、网络路由、证书、Dify 模型映射、下游回执及行内业务样例。
