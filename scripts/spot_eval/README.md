# 现券标注集与终端对话复跑

适用于 1214 带结果版工作簿及终端月表 ZIP。脚本只调用本地 Dify 的工作流接口，不启动接收、投递或真实交易服务。标注、清洗后的消息、会话快照、运行记录和结果表均含业务信息，应存放在仓库外的私有目录。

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

- 三个对话页按源表次序读取，意图列分别为 I、I、H。发送取本方交易员，接收取对方。原文优先，过滤改写、测试说明和备注。结果续行归入同一条消息。消息时间向前取最近非空值，执行顺序按案例及标注序号。
- 第四、五页按批量组号关联，同券的 bid 和 ofr 逐档并排。无交易双方信息的单独批量消息统一记为市场行情源。第六页按唯一原文、锚点之间的等次数重复原文或字段可证的分行原文关联成交。未能关联时终止导出，避免错挂。
- `data.jsonl` 保存来源及标注，`messages.jsonl` 单独保存待跑消息。实测根据工作流返回和项目业务三表生成，沿用项目本地主数据样本补全证券身份。成交量填入本方数量，量的单位为万元。收益率用百分点，净价和全价用元。风险及价型写在批注中。
- 对终端 ZIP 内各月表，按双方、对方机构及会话类型隔离上下文。按时间排序，同秒保留文件、工作表及原行顺序。跨月沿用同一会话序号。不能从导出表还原原始引用编号时不构造引用关系。
- `gold.xlsx` 为标注，`actual.xlsx` 为整句实测，`compare.xlsx` 按同一消息一对一对齐两表，`terminal.xlsx` 为各月终端实测。未产生业务记录的消息保留原文。多条结果合并前四列，双栏表左右同时合并。序号批注可追溯来源及运行号。
- 意图只帮助排序。只对有标注的字段着色，证券代码与简称任一命中即可。行情后的口语短句可在核对时按本方方向换算为对方盘口。允许保留未变另一侧，禁止把同侧旧量补到新价。独立拆段的结果只用于核对和批注，两个正式解析器与整句实测均不引入这一规则。

## 本地合成回归

```bash
python -m unittest discover -s tests -k test_spot_excel_eval
```
