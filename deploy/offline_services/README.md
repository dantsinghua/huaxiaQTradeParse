# 华夏理财现券与资金解析离线包

适用于 Linux x86_64。同机运行两个程序。接收服务监听 18181，测试台监听 18182。接收服务还在本机回环地址监听 18185，供测试台使用。内部端口不对外开放。版本、依赖轮包和工作流摘要见 `VERSION.json`。

## 首次使用

用后续负责运维的同一普通用户，在有执行权限的本地磁盘操作。解压到新目录，避免覆盖运行中的旧版。

```sh
sha256sum -c huaxia-services-linux-x86_64.tar.gz.sha256
tar -xzf huaxia-services-linux-x86_64.tar.gz
cd huaxia-services
./verify.sh
./check-config.sh
./status.sh
./start.sh
./status.sh
```

首次启动自动从模板创建 `msg_receiver.env`、`msg_tester_web.env` 并生成内部测试密钥。两端的 `MSG_TESTER_INTERNAL_PORT` 和 `MSG_TESTER_INTERNAL_KEY` 必须一致。若两份旧配置均缺少内部端口和密钥，管理器使用回环端口 18185 并将测试专用密钥保存在 run/tester-internal.key。原文件保留。想先调整配置可单独运行 `./init.sh`。配置文件按私有文件管理，禁止将真实密钥写入模板。启动使用包内 Python 3.12，独立于系统 Python，现场无需 pip、Docker、Node.js 或公网。

打开 http://127.0.0.1:18182/ 进入本地测试。顶栏可以切换到联网测试。通过「跑批测试」进入 http://127.0.0.1:18182/batch ，可上传单个 xlsx 或 Excel 97–2003 xls。现券和资金各有独立的模板和批次。模糊匹配跑批仍待完善。测试任务保存在进程内存中，请在关停前下载需要保留的结果。

直接打开 http://127.0.0.1:18182/batch#money 即可进入资金批量测试。原始文件用 5 列，资金带标注文件用 23 列，现券带标注文件用 18 列。支持逐条解析和事后补标，详细字段、计分规则及检查步骤见随包的 `README-money-batch.md`。

默认不接入真实 Kafka、银行业务库、外部模型或下游投递。两个业务服务默认只监听本机。由其他机器访问时，按现场网络和访问控制要求配置对外入口及允许访问的客户端，内部测试通道仍限同机。

## 启停维护

| 命令 | 用途 |
| --- | --- |
| `./start.sh` | 校验文件和配置，识别同机旧版，按后端、前端顺序启动。已启动的健康服务不会重复创建。 |
| `./stop.sh` | 先停测试台，再停接收器。可以在新目录执行以关闭已确认的旧版。 |
| `./restart.sh` | 修改配置后重新加载整套服务。 |
| `./status.sh` | 列出服务端口、进程编号、运行状态。两端均就绪时退出 0，未运行或发现旧版时退出 3，冲突或异常时退出 1。 |
| `./check-config.sh` | 检查两个配置文件、依赖、工作流加载和端口设置。未发起外部数据库、Dify 或模型联测。 |
| `./es-check.sh` | 只读检查接收端和独立测试通道的 ES。仅对单个已配置索引发起 GET 计数，不创建或刷新索引，不触发同步，不修改文件，不启停服务。 |
| `./verify.sh` | 按 SHA256SUMS 校验随包文件。 |
| `./logs.sh` | 查看启停记录和日志位置。业务日志可能含业务材料，请限制读取权限。 |

等效入口为 `./service-ctl.sh start` 等。默认日志在 `logs/`，进程记录在 `run/`，接收服务数据在 `outputs/msg_receiver_runtime/`，隔离测试数据在 `outputs/msg_tester_runtime/`。状态检查区分 `running`、`legacy`、`stopped` 和 `conflict`。18181 在公开模式只提供单条消息和文件上传。就绪检查同时核实监听进程、公开消息接口、私有端口及前后端联通，不以单次 HTTP 200 代替验收。

## 检查模糊匹配

运行 `./es-check.sh` 或 `./service-ctl.sh es-check`。无需事先启动服务。接收端读取 `msg_receiver.env`，启用独立测试端口时，测试台另读 `MSG_TESTER_DATA_DIR` 下的 `tester.env`。测试台没有配置 ES 时不会借用接收端地址。检查不打印地址、凭据、名称和消息正文。

- `documents` 是索引文档数，`gram_documents` 是实际含 `name.gram` 的文档数。非空索引的第二项为 0 时，编号简称检索会走旧索引兼容路径。两次计数之间可能发生业务写入。
- `timeout_s` 为文件配置的查询时限，`check_ms` 为本次计数耗时。单个环境的只读检查最多等待 15 秒。未启用远程 ES 时显示 `remote_es=not_configured`。未初始化退出 3，接口故障、部分分片失败或删除保护配置有风险时退出 1。权限问题和 404 均不会触发自动修复。
- 检索报错可用页面请求编号核对接收端日志。输入 `grep ES_FUZZY logs/*log | tail -3` 查看慢查询和失败摘要。`wall_ms` 为远程匹配阶段总耗时，`es_ms` 为已收到的 ES 响应自报耗时之和。无完整响应时后者可能为 0。`gram` 表示是否探测到分词数据，`narrowed=1` 表示已按完整候选缩小旧索引检索范围。

本次查询优化不要求建索引、修改映射、改集群配置或重导主数据。请保留现场的环境文件与数据。检查、启停和校验命令不会调用索引初始化脚本。服务运行后的定时同步与手动主数据导入仍按原配置执行，不属于只读检查。保留 `ES_PRESERVE_EXISTING=true`，不要启用 `ES_ALLOW_DELETE`。

## 旧版替换和回退

1. 先在旧机保存用户配置、密钥文件、测试历史、附件、主数据及业务库备份，导出内存跑批结果。需要一致的文件级数据库备份时先停写并正常关停，SQLite 的 WAL 等配套文件要同时保留。不要把运行数据打进分发包。
2. 在新解压目录执行 `./status.sh`。默认识别目标端口上本用户运行的旧版 `huaxia/msg_receiver_service.py` 和 `huaxia/msg_tester_web.py`，兼容旧分包启动和模块启动。旧版即使缺少 PID 文件仍可识别。若旧版使用自定义端口，请先将新配置端口与旧版对齐，或从旧目录自行停用。
3. 确认旧版可以关停后，执行 `./start.sh` 可自动接替。若要手工迁移，先执行 `./stop.sh`，核实旧进程退出后再复制配置和所需数据。不同目录的旧文件不会自动复制或删除。同步时核对相对路径、端口、真实下游和数据库设置，勿直接覆盖新程序文件或两份模板。
4. 管理器按实际监听套接字、当前用户、启动脚本和进程启动时间核验归属。发现其他程序占用或不是可确认的本项目进程时停止接替。已匹配的服务发送正常退出信号并等待，超时保留现场，不强制结束进程。状态异常时先检查端口和日志。启动中途失败会收回本次已新启动的进程。
5. 回退时先停新版，再从保留的旧安装目录按旧版配置启动。新旧应用不能同时写同一数据库。此包不做生产数据库结构迁移。自带 SQLite 可直接初始化，外部 MySQL 需事先准备兼容表结构并设置 `DB_AUTO_MIGRATE=false`。MySQL 参考表结构位于 `deploy/intranet/runtime/schema.unified.mysql.sql`。

## 离线规则及 Dify

- 包内 `dify/huaxia-spot-bond-context.yml` 对应现券多轮解析，`dify/huaxia-context.yml` 对应资金、验券及对券。两份均为完整主流程。双服务离线包默认以 `MSG_TESTER_BATCH_MODE=dsl` 运行现券和资金跑批。页面显示「本地规则」。无模型调用、无 Dify 运行号。
- 使用行内 Dify 时在 Dify 1.18 控制台导入这两份 DSL，把文本及视觉节点绑定至行内模型后分别发布。Dify 平台、模型服务和行内账号由部署环境提供。应用地址使用包含 `/v1` 的服务基址。离线规则不能替代图片识别和大模型补充。
- 18181 的两个工作流在 `msg_receiver.env` 配置 `DIFY_SPOT_BOND_*` 与 `DIFY_MONEY_*`。本地和联网测试使用独立的 `outputs/msg_tester_runtime/tester.env`，也可在测试台的工作流配置界面管理。生产配置不会自动继承到联测通道。
- 独立跑批切换到专用测试 Dify 时，在 `msg_tester_web.env` 设置 `MSG_TESTER_BATCH_MODE=dify`、`MSG_TESTER_BATCH_DIFY_URL`、`MSG_TESTER_BATCH_KEY_FILE`，可用 `MSG_TESTER_BATCH_WORKFLOW_ID` 固定发布版本。密钥文件由服务账号独立读取。旧版未设置模式时，已有专用 Dify 配置则沿用，未配置时使用本地规则。显式配置的 Dify 失败不会伪装成本地成功。
- 资金使用 `MSG_TESTER_MONEY_BATCH_MODE`，留空时仅继承现券运行方式。连接 Dify 需要独立的 `MSG_TESTER_MONEY_BATCH_DIFY_URL`、`MSG_TESTER_MONEY_BATCH_KEY_FILE`，可选 `MSG_TESTER_MONEY_BATCH_WORKFLOW_ID`。仅切换本地或联网测试的工作流不会改变跑批配置。
- 联网测试按 `msg_receiver.env.example` 中说明单独登记采集源、允许的账号和对应凭据。未配置时不消费真实消息。操作、只读客户端地址分别配置在 `MSG_TESTER_LIVE_CONTROL_IPS` 与 `MSG_TESTER_LIVE_VIEW_IPS`。

## 证券资料与风险

离线包不携带客户语料、现场债券行情或真实主数据。使用「模糊匹配」上传已获授权的主数据文件，或按现场要求配置测试主数据服务。没有相应证券资料时无法保证补齐简称及代码。主数据文件按 `hx_yingmi_bond_es_sync_YYYYMMDD.txt` 命名，每行依次为全称、简称、代码、市场。包内包含 SQLite、PyMySQL、Oracle Thin 及其 Python 依赖。真实数据库和 ES 服务另行提供，不附带旧版 Oracle Thick 客户端。

现券和资金验券、对券分别按券查证。缺代码或简称时用匹配结果补全，有明确冲突时保留原值并标高风险。未指定市场、同券跨市场时优先银行间。多个有效候选只采用一个，按 ES 原始分排序，离线时采用本地匹配分，同分保持返回顺序，结果提示高风险。经纪商来源使用六家固定名录，不填入交易对手。
