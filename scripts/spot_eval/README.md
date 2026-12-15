# 现券标注集与终端对话复跑

测试台可离线试跑单份 Excel。命令行脚本适用于 1214 带结果版工作簿及终端月表 ZIP，解析时只调用本地 Dify 的工作流接口，不启动接收、投递或真实交易服务。标注、清洗后的消息、会话快照、运行记录和结果表均含业务信息，应存放在仓库外的私有目录。

## 在 18182 试跑单份 Excel

在测试台选择「本地测试」→「跑批测试」→「现券批量测试」，或直接访问 `http://127.0.0.1:18182/batch`。页面提供原始 5 列和标注 18 列两份模板，支持单个 `.xlsx` 或 Excel 97–2003 `.xls`。原始 1214 多表工作簿和终端 ZIP 先按下文整理。新版 01 标注工作簿可直接导入。

1. 选择文件，预览消息次序，点「开始解析」。只有点击开始才会执行解析。右侧查看选中消息，使用「跟随解析」返回当前进度。前五列为空的连续标注明细属于上一条消息。普通文件按工作表、会话和序号重置划分案例。
2. 原始模式完成后可直接下载结果，也可点「导入标注核对」。发送方、接收方和正文相同的消息按各自出现次序逐次匹配，重复发言不会重复占用同一条结果。后补只进行核对，不会再次请求模型。左侧可分别查看已关联、不一致、未标注和未解析。
3. 直接导入标注或后补标注时，明细准确率为通过档数除以可核档数，消息准确率要求该条消息的所有可核档都通过。无可核字段、待复核、没有关联的记录均不进入分母。耗时按实际结束的消息统计，包含本条重试时间。
4. 批次仅存在于本机测试服务内存中。服务内刷新可恢复当前任务，服务重启或任务被淘汰后需重新上传。完成后请下载需要保留的结果。

在 `msg_tester_web.env` 中选择跑批方式，重启测试台后生效。以下是现券文本跑批的配置。资金使用独立的 Dify 地址和密钥，默认继承运行方式。

- 离线使用时设置 `MSG_TESTER_BATCH_MODE=dsl`。导入后，批次摘要显示「本地规则」。测试台逐条执行包内 `dify/huaxia-spot-bond-context.yml` 的代码节点，保留会话状态和最近 16 条消息。此模式无需 Dify 地址或密钥，不调用模型，不生成 Dify 运行号。结果仅反映本地规则的解析能力，仍可补标核对和下载。
- 未设置或设置为 `MSG_TESTER_BATCH_MODE=dify` 时，服务端从 `MSG_TESTER_BATCH_DIFY_URL`、`MSG_TESTER_BATCH_KEY_FILE` 读取专用测试应用的地址和密钥文件路径。设置 `MSG_TESTER_BATCH_WORKFLOW_ID` 后，返回版本不符会停止批次。地址或密钥文件未配置时仍可下载模板和预览，开始解析时会提示配置。浏览器不接触密钥，调用失败不会自动切换到本地规则。

详细规格和核验步骤见 [需求说明](../../docs/现券跑批测试页-需求说明.md) 和 [测试案例](../../docs/现券跑批测试页-测试案例.md)。

## 运行顺序

在项目根目录使用已有的 Python 测试环境。先核对本地应用的已发布工作流版本、代码节点和模型映射。工作流编号用已发布 workflow 的 ID，应用密钥只从文件读取。以下命令使用 Bash，调用前设置 `BOOK`、`TERMINAL_ZIP`、`WORKFLOW_ID` 和 `APP_KEY_FILE`。

```bash
set -eu
umask 077
RUN=$(mktemp -d)
printf '%s\n' "$RUN"
python -m scripts.spot_eval.dataset standard "$BOOK" "$RUN/std"
python -m scripts.spot_eval.dataset parts "$BOOK" "$RUN/partdata"
python -m scripts.spot_eval.live "$RUN/std/messages.jsonl" "$RUN/standard" --workflow "$WORKFLOW_ID" --key-file "$APP_KEY_FILE"
if test -s "$RUN/partdata/messages.jsonl"; then
    python -m scripts.spot_eval.live "$RUN/partdata/messages.jsonl" "$RUN/parts" --workflow "$WORKFLOW_ID" --key-file "$APP_KEY_FILE"
fi
python -m scripts.spot_eval.workbook standard "$RUN" "$RUN/books"
python -m scripts.spot_eval.dataset terminal "$TERMINAL_ZIP" "$RUN/termdata"
python -m scripts.spot_eval.live "$RUN/termdata/messages.jsonl" "$RUN/term" --workflow "$WORKFLOW_ID" --key-file "$APP_KEY_FILE"
python -m scripts.spot_eval.workbook terminal "$RUN" "$RUN/books"
```

默认入口为 `http://127.0.0.1:18094/v1`。同一会话逐条送入上次返回的状态和最近 16 条消息。不同会话可以并发。出现额度耗尽时执行器停止新增请求，先确认正在运行的进程已结束。若要改走 shim，将同一套代码的已发布应用映射到 shim，校验后对未完成阶段复用原输入及运行目录，指定新的 `--workflow` 和 `--model shim`。shim 固定单线程。模型参数只控制并发和运行记录，不会自动改变 Dify 的模型映射。

重新执行同一条 `live` 命令会核对输入摘要、会话次序和已完成前缀，按断点续跑。失败尝试保存在 `trace` 表。工作流版本或会话身份不符时先核实本地应用。原件或规则改变后用新目录重新跑，避免混用不同输入。重新导出时应指定未包含同名结果文件的目录。

## 字段与核对

- 三个对话页按源表次序读取，意图列分别为 I、I、H。发送时 A 列填本方交易员，B 列填对方。接收时 A 列填对方，B 列填本方交易员。原文优先，过滤改写、测试说明和备注。结果续行归入同一条消息。消息时间向前取最近非空值，执行顺序按案例及标注序号。
- 第四、五页按批量组号关联，同券的 bid 和 ofr 逐档并排。无交易双方信息的独立批量行情统一记为市场行情源，接收方留空。不会用工作流所需的默认交易员名充当接收方。第六页按唯一原文、锚点之间的等次数重复原文或字段可证的分行原文关联成交。未能关联时终止导出，避免错挂。
- `data.jsonl` 保存来源及标注，`messages.jsonl` 单独保存待跑消息。实测根据工作流返回和项目业务三表生成，沿用项目本地主数据样本补全证券身份。成交量填入本方数量，量的单位为万元。收益率用百分点，净价和全价用元。风险及价型写在批注中。
- 对终端 ZIP 内各月表，按原表的收发方向、本方姓名和对方姓名或群名确定发送方和接收方，按双方、对方机构及会话类型隔离上下文。群内收到的消息缺少个人发言人时保留「未知发送方」，不把群名当作发言人。按时间排序，同秒保留文件、工作表及原行顺序。跨月沿用同一会话序号。不能从导出表还原原始引用编号时不构造引用关系。
- `gold.xlsx` 为标注，`actual.xlsx` 为整句实测，`compare.xlsx` 按同一消息一对一对齐两表，`terminal.xlsx` 为各月终端实测。未产生业务记录的消息保留原文。单表及双栏表每侧均按「发送方、接收方、序号、消息时间、消息内容」加 13 个业务字段排列。多条结果合并前五列，双栏表左右同时合并。序号批注可追溯来源及运行号。实测表 C 列批注的前三行包含匿名会话、发送角色和消息校验，便于导回同一工作表内的会话。终端新旧结果比对兼容旧 17 列版，新版必须核对接收方。
- 导出前若已冻结行方复核范围，在运行目录提供 `review.json`。这是由「消息编号/从 1 起算的档位」映射到非空复核理由的 JSON 对象。导出拒绝重复键、未知档位和空理由。提供该文件时标注表 S 列显示复核理由，核对表增加状态、差异、核对取值及排除原因。S 列的批注包含匿名会话、消息角色和含接收方的消息校验值。只有单元格中的复核文字才表示排除。
- 意图只帮助选择候选。只核对标注有值的字段，证券代码与简称任一命中即可。相同消息内先匹配计分档，每条实测至多使用一次。核实本会话真实询价编号后，按本方方向取本笔对手的对侧议价，价格和数量整组使用。同侧旧量不能补到新价。
- 单券行情和末行口语条件可在核对时分别取值。仅当末行能独立证实本方询价的券、方向和价格，且本笔没有对手条件时，才在相应行情档核对本方同侧价。页面按本地规则辅助核对，命令行可用独立拆段运行结果。两者都保留整句实测及正式会话，不把辅助档写回正式解析器。

## 本地合成回归

```bash
python -m unittest discover -s tests -k test_spot_excel_eval
python -m unittest discover -s tests -p 'test_tester_batch*.py'
python -m unittest discover -s tests -p 'test_spot_scoring_1215.py'
python -m unittest discover -s tests -p 'test_spot_terminal_delta.py'
```
