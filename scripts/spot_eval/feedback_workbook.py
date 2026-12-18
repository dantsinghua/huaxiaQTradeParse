"""从指定预期、行方回传的对比表和已执行的工作流结果生成逐消息复核交付件。"""

from __future__ import annotations

import argparse
import json
from contextlib import closing
import sqlite3
from collections import Counter
from hashlib import sha256
from pathlib import Path

from openpyxl import Workbook, load_workbook
from openpyxl.utils import get_column_letter as col

from .bank_alignment import align
from .bank_review import (
    EXPLICIT_PRICE,
    FEEDBACK_COLUMN,
    FEEDBACK_SHEET,
    FEEDBACK_TYPES,
    OWN_MARKET,
    PREVIOUS_PRICE,
    adjudicate,
    category,
)
from .continuation import standard_references
from .dataset import evaluation_parts, standard
from .deals import read_deals
from .fields import BATCH_FIELDS, BATCH_KEYS, filled, make_context_note
from .original import FIELDS, business_rows, pair_details
from .original_workbook import (
    BLUE,
    COLUMNS,
    ERROR,
    KEYS,
    MESSAGE,
    MUTED,
    NAVY,
    PALE,
    SOURCE_WIDTHS,
    TEAL,
    WIDTHS,
    _cell,
    _comment,
    _finish,
    _row,
    _stack,
    _table,
)
from .project import project

YES, NO = "计错", "正确"
NAMES = ("债券简称", "债券代码")
ID_KEYS = ("name", "code")
SOURCE = ("来源页", "来源行", "反馈表行号")
RED = "AC4931"


def _empty():
    book = Workbook()
    book.remove(book.active)
    return book


def _identity(rows):
    return [_stack(rows, key) for key in ID_KEYS]


def _verified_run(items, database, workflow_id, proof):
    """先逐条核对请求摘要和服务端运行编号，再读取实测。"""
    with closing(sqlite3.connect(f"file:{database}?mode=ro", uri=True)) as db:
        data = db.execute("SELECT run, workflow, model FROM ok").fetchall()
        ids = {r[0] for r in data}
        digest = db.execute("SELECT value FROM manifest WHERE key='messages'").fetchone()[0]
        if (
            len(ids) != len(items)
            or len(data) != proof["runs"]
            or None in ids
            or digest != proof["input_sha256"]
            or sha256("\n".join(sorted(ids)).encode()).hexdigest() != proof["run_sha256"]
            or any(v != workflow_id or model != "tokenplan" for _, v, model in data)
        ):
            raise ValueError("WORKFLOW_EVIDENCE_MISMATCH")
    events = project(items, database, include_context=True)
    if any(ev["status"] in ("failed", "security_blocked") for ev in events.values()):
        raise ValueError("INCOMPLETE_EXECUTION")
    return events


def _trace(book, items, events, parts, part_events):
    trace = _table(
        book,
        "运行记录",
        (
            "计分范围",
            "来源页",
            "来源行",
            "输入序位",
            "来源消息编号",
            "执行状态",
            "秒",
            "Token",
            "工作流运行编号",
            "工作流版本",
            "会话标识",
        ),
        (19, 10, 10, 12, 19, 16, 12, 12, 43, 43, 27),
        freeze=4,
        tab=BLUE,
    )
    trace_row = 2
    for label, rows, executions in (("整条消息", items, events), ("拆分复核·不另计分", parts, part_events)):
        for i, item in enumerate(rows, 1):
            ev = executions[item["mid"]]
            values = [
                label,
                item["tab"] + 1,
                item["row"],
                i,
                item["mid"],
                ev["status"],
                round(ev["seconds"], 4),
                ev["tokens"],
                ev["run"],
                ev["workflow"],
                item["session"],
            ]
            _row(trace, trace_row, values, height=29)
            trace_row += 1
    _finish(trace)


def _get_marks(item, expected):
    """仅对表中实际给出的意图计字段差异，不把读取器为配对兜底的意图当成行方标注。"""
    result = []
    for g in item["gold"]:
        row = dict(g)
        if g.get("deal_row"):
            if filled(g.get("own_qty")):
                row["deal_qty"] = row.pop("own_qty")
        elif item["tab"] < 3:
            column = 9 if item["tab"] < 2 else 8
            if not any(
                expected.worksheets[item["tab"]].cell(n, column).value in ("询价", "行情", "成交")
                for n in g.get("source", [])
            ):
                row["intent"] = ""
        result.append(row)
    return result


def _prep_input(ws, item, feedback):
    """标准18列、原复核栏与独立行方反馈栏。收发角色和会话仅由输入元数据生成。"""
    offset = ws.max_row + 1
    for j, g in enumerate(item["gold"] or [{}]):
        source = [item[k] for k in ("sender", "receiver", "seq", "time", "text")] if not j else [None] * 5
        values = source + [g.get(k) for k in BATCH_KEYS[5:]] + [None, feedback if not j else None]
        _row(ws, offset + j, values, height=55 if j == 0 else 31)
    _comment(
        ws.cell(offset, 19),
        make_context_note(
            item["session"],
            item["payload"]["message_direction"],
            item["sender"],
            item["seq"],
            item["text"],
            receiver=item["receiver"] or "",
        ),
    )


def _new_tables(book1, book2, reviews):
    heads = MESSAGE + NAMES + COLUMNS
    widths = SOURCE_WIDTHS + (28, 22) + WIDTHS
    raw = _table(
        book1,
        "1216逐行解析",
        heads + SOURCE + ("实测档数", "执行方式"),
        widths + (11, 11, 12, 12, 18),
        freeze=5,
    )
    details = _table(
        book1,
        "1216逐档解析",
        SOURCE + ("档位",) + NAMES + COLUMNS + ("行情编号", "询价编号", "成交编号"),
        (10, 11, 12, 9, 31, 21) + WIDTHS + (26, 26, 26),
        freeze=4,
    )
    headers = (
        heads
        + ("字段差异（不计分）", "行方反馈", "计错分类", "行方结论", "本次复跑观察")
        + ("预期债券简称", "预期债券代码")
        + COLUMNS
        + SOURCE
    )
    check = _table(
        book2,
        "1216逐行对比",
        headers,
        widths + (33, 45, 15, 14, 33, 28, 22) + WIDTHS + (10, 11, 12),
        [
            (1, 5, "原消息", NAVY),
            (6, 24, "本次 Dify 实测", TEAL),
            (25, 29, "字段差异与行方判定", "744822"),
            (30, 48, "1216 预期结果", BLUE),
            (49, 51, "行号追溯", NAVY),
        ],
        freeze=5,
    )
    _comment(
        check["Y2"], "原有逐档业务字段核对，仅比较明确标注的非空值。实测和标注各自按原档位排列，配对见逐档表。"
    )
    _comment(check["AB2"], "命中行方三类反馈一律计错。复跑已符合也不改变原判。其余一律计正确。")
    pairs = _table(
        book2,
        "1216逐档对照",
        SOURCE
        + (
            "标注档位",
            "实测档位",
            "标注债券简称",
            "标注债券代码",
            "实测债券简称",
            "实测债券代码",
            "业务差异",
            "行方分类",
            "标注来源",
        )
        + tuple("实测·" + key for key in COLUMNS)
        + tuple("标注·" + key for key in COLUMNS),
        (10, 11, 12, 12, 12, 26, 19, 26, 19, 30, 23, 19) + WIDTHS * 2,
        freeze=5,
    )
    inp = _table(
        book2,
        FEEDBACK_SHEET,
        (*BATCH_FIELDS, "行方标注复核", FEEDBACK_COLUMN),
        SOURCE_WIDTHS + (17, 19, 26, 12, 16, 15, 14, 14, 14, 14, 14, 19, 23, 21, 48),
        freeze=5,
    )
    _comment(
        inp.cell(1, 20),
        "此页供测试台现券批量测试首次导入或后补标注。反馈只参与结果核对，空白表示不按三类扣分。",
    )
    details_row = 2
    pairs_row = 2
    for i, review in enumerate(reviews, 1):
        item = review["item"]
        actual, marks = review["actual"], review["marks"]
        src = [item[k] for k in ("sender", "receiver", "seq", "time", "text")]
        locator = [item["tab"] + 1, item["row"], review["feedback_row"]]
        displays = [_stack(actual, k) for k in (*ID_KEYS, *KEYS)]
        height = max(52, 16 * max(len(actual), len(marks)) + 11, (len(item["text"]) // 42 + 1) * 16)
        _row(raw, i + 1, src + displays + locator + [len(actual), "Dify 实测"], height=height)
        for slot, a in enumerate(actual, 1):
            _row(
                details,
                details_row,
                locator
                + [slot]
                + [a.get(k) for k in (*ID_KEYS, *KEYS)]
                + [
                    a.get("quote_id") or a.get("market_quote_id"),
                    a.get("inq_id") or a.get("linked_inquiry"),
                    a.get("deal_id"),
                ],
                height=40,
            )
            details_row += 1
        diff_keys = set()
        for detail in pair_details(marks, actual):
            a, g = detail["actual"], detail["gold"]
            diff_keys.update(detail["bad"])
            source = (
                "第6页 " + str(g["deal_row"])
                if g.get("deal_row")
                else (
                    "第"
                    + str(5 if item["tab"] == 3 else item["tab"] + 1)
                    + "页 "
                    + ",".join(map(str, g["source"]))
                    if g.get("source")
                    else ""
                )
            )
            _row(
                pairs,
                pairs_row,
                locator
                + [
                    detail["slot"],
                    detail["actual_slot"],
                    g.get("name"),
                    g.get("code"),
                    a.get("name"),
                    a.get("code"),
                    "、".join(FIELDS[k] for k in detail["bad"]),
                    review["topic"],
                    source,
                ]
                + [z.get(k) for z in (a, g) for k in KEYS],
                height=38,
            )
            pairs_row += 1
        summary = [
            "、".join(v for k, v in FIELDS.items() if k in diff_keys),
            review["feedback"],
            review["topic"],
            review["grade"],
            review["observation"],
        ]
        _row(
            check,
            i + 2,
            src + displays + summary + [_stack(marks, k) for k in (*ID_KEYS, *KEYS)] + locator,
            height=height,
            alert=(28,) if review["grade"] == YES else (),
            notes=(27, 29) if review["topic"] else (),
        )
        _prep_input(inp, item, review["feedback"])
    for ws in (raw, details, pairs, inp):
        _finish(ws)
    _finish(check, 2)
    _comment(raw["F1"], "实测简称与债券代码逐档同号。空值表示实测未识别该字段，标注不回填到实测。")
    return raw, check


def _comparison_summary(book, counts, hashes, proof):
    ws = _table(
        book,
        "行方核对汇总",
        ("计分范围", "数据行", "正确行", "错误行", "准确率", "计分说明"),
        (25, 13, 13, 13, 16, 84),
        freeze=1,
    )
    end = counts["current"] + 2
    result_range = f"'1216逐行对比'!$AB$3:$AB${end}"
    reason_range = f"'1216逐行对比'!$AA$3:$AA${end}"
    _row(
        ws,
        2,
        [
            "行方原判 · 全部消息",
            None,
            None,
            None,
            None,
            "每条消息只计一次。三类指定反馈固定计错，复跑已符合也不改判。其他行全部计正确。",
        ],
        height=54,
    )
    for c, expr in enumerate(
        (
            f"=COUNTA({result_range})",
            f'=COUNTIF({result_range},"正确")',
            f'=COUNTIF({result_range},"计错")',
            "=IFERROR(C2/B2,0)",
        ),
        2,
    ):
        cell = _cell(ws, 2, c, expr, color=ERROR if c == 4 else PALE, formula=True, center=True)
        if c == 5:
            cell.number_format = "0.00%"
    observed_range = f"'1216逐行对比'!$AC$3:$AC${end}"
    _row(
        ws, 3,
        ["三类反馈 · 本次复测", None, None, None, None,
         "本行只看行方指定的三类消息。依次为复测条数、已符合、仍有差异、复测通过率。上行原判保持不变。"],
        height=54,
    )
    for c, expr in enumerate(
        ("=D2", f'=COUNTIFS({result_range},"计错",{observed_range},"本次已符合")', "=B3-C3", "=IFERROR(C3/B3,0)"), 2
    ):
        cell = _cell(ws, 3, c, expr, color=PALE, formula=True, center=True)
        if c == 5:
            cell.number_format = "0.00%"
    for k, text in enumerate(("按来源页核对", "数据行", "正确行", "错误行", "准确率", "本页用途"), 1):
        _cell(ws, 4, k, text, color=TEAL, heading=True)
    page_range = f"'1216逐行对比'!$AW$3:$AW${end}"
    for r, title in enumerate(("对话第一页", "对话第二页", "对话第三页", "批量行情原文"), 5):
        _row(
            ws,
            r,
            [
                title,
                None,
                None,
                None,
                None,
                "原消息按行计分" if r < 8 else "按批量组的原始消息计分，多个券档不重复计行。",
            ],
            height=32,
        )
        for c, expr in enumerate(
            (
                f"=COUNTIF({page_range},{r - 4})",
                f"=B{r}-D{r}",
                f'=COUNTIFS({page_range},{r - 4},{result_range},"计错")',
                f"=IFERROR(C{r}/B{r},0)",
            ),
            2,
        ):
            cell = _cell(ws, r, c, expr, formula=True, center=True)
            if c == 5:
                cell.number_format = "0.00%"
    for r, (reason, topic) in enumerate(FEEDBACK_TYPES.items(), 10):
        _cell(ws, r, 1, topic, color=MUTED)
        _cell(ws, r, 2, f"=COUNTIF({reason_range},A{r})", color=ERROR, formula=True, center=True)
        ws.merge_cells(start_row=r, start_column=3, end_row=r, end_column=6)
        _cell(ws, r, 3, reason)
        ws.row_dimensions[r].height = 40
    for r, (key, note) in enumerate(
        (
            (
                "唯一预期输入",
                "现券语料验证场景_1216预期结果(1).xlsx。对话按收发方向和原始顺序还原，批量行情合并同档买卖两侧。",
            ),
            (
                "分母",
                f"前三页共 {counts['conversation']} 条可执行消息，第四页 {counts['quotes']} 条批量行情。另有 {counts['skip']} 行无原始正文，见 03 的来源复核页。",
            ),
            (
                "行方反馈",
                f"按收发双方、时间、序号及原文唯一关联核对表 Y 列 {counts['comments']} 条非空反馈。只取反馈文字与定位信息，不沿用旧的判定、价格或券信息。",
            ),
            (
                "字段与分数",
                "字段差异供定位。未标注、其他反馈和其余有差异行均按指示计正确。分数是三类反馈的指定计分结果，不等同于全部业务字段逐项通过。",
            ),
            (
                "实测证据",
                f"工作流 {proof['workflow_id']}。整条运行 {proof['main']['runs']} 次，独立拆分复核 {proof['parts']['runs']} 次。运行号在 01 的运行记录页，拆分不另计分。",
            ),
            (
                "重新核对",
                "在已更新的 18182 现券批量测试中上传本工作簿，只读取“行方跑批输入”页。S 列批注用于还原会话，T 列反馈仅在解析后核对。",
            ),
            ("预期文件 SHA-256", hashes[0]),
            ("反馈文件 SHA-256", hashes[1]),
            ("复跑 DSL SHA-256", hashes[2]),
        ),
        14,
    ):
        ws.merge_cells(start_row=r, start_column=2, end_row=r, end_column=6)
        _cell(ws, r, 1, key, color=MUTED)
        _cell(ws, r, 2, note)
        ws.row_dimensions[r].height = 44
    return ws


def _issue_tables(book, reviews, missing, skipped, deals, refs):
    cases = _table(
        book,
        "行方计错逐条复核",
        SOURCE
        + (
            "计错类型",
            "行方反馈",
            "行方结论",
            "本次复跑",
            "债券简称",
            "债券代码",
            "预期债券简称",
            "预期债券代码",
            "复跑要素",
            "预期要素",
            "判断依据",
            "剩余问题",
        ),
        (10, 10, 14, 24, 48, 13, 17, 26, 19, 26, 19, 46, 46, 63, 36),
        freeze=4,
    )

    def facts(record):
        return "、".join(f"{v} {record[k]}" for k, v in FIELDS.items() if filled(record.get(k))) or "仅券信息"

    for z in reviews:
        if not z["topic"]:
            continue
        item = z["item"]
        source = [item["tab"] + 1, item["row"], z["feedback_row"]]
        mark = z["marks"][0]
        if z["topic"] == OWN_MARKET:
            reason = "本方转发只应识别券名和代码。检查本次是否保留正确标的，且不产生行情意图、行情编号及盘口价量。"
            if filled(mark.get("own_price")):
                reason = "原表另列了本方方向和价格。按最新裁决，本方转发仅核对券信息，不从标注或后续消息回填本方价量。"
        elif z["topic"] == PREVIOUS_PRICE:
            reason = "同一询价先有价格，经过不含新价格的消息后对方只补量。检查时应核对同一目标的市场卖价，不能仅凭本方价格相同判定已解析。"
        else:
            ref = refs.get(item["mid"]) or {}
            reason = "新段从首句开始，没有本段历史。仅从经核验的相邻同券成交单承接参考收益率。"
            if ref.get("last_yield_pct") is not None:
                reason += f"本次参考为 {ref['last_yield_pct']}，不承接上一笔成交量或成交编号。"
        values = source + [
            z["topic"],
            z["feedback"],
            z["grade"],
            "本次已符合" if z["result"]["recovered"] else "仍有差异",
        ]
        for recs in (z["actual"], z["marks"]):
            values.extend(_identity(recs))
        values.extend("\n".join(map(facts, recs)) for recs in (z["actual"], z["marks"]))
        _row(
            cases,
            cases.max_row + 1,
            values + [reason, "、".join(z["result"]["observed_bad"])],
            alert=(6, 15) if not z["result"]["recovered"] else (6,),
            height=86,
        )
    _finish(cases)
    ws = _table(
        book,
        "三类问题与修复方案",
        ("计错类型", "固定计错", "仍有差异", "本次已符合", "原问题原因", "修复规则", "回归检查"),
        (25, 14, 14, 14, 47, 60, 51),
        freeze=1,
    )
    for r, (label, why, fix, test) in enumerate(
        (
            (
                OWN_MARKET,
                "格式化报价先识别为行情，未在入簿前区分发言人。原核对又把多数条目当成整条错标或仅有券身份。",
                "在结构化行情和模型补抽两条路径统一按角色分流。本方转发只展示券名和代码，不建立行情、盘口价量和行情引用。独立买卖指令、成交或修改另走原意图。",
                "同一盘口分别由本方、对方发出。覆盖无价行情、多券、多档和带明确本方指令的消息。",
            ),
            (
                PREVIOUS_PRICE,
                "对方只补量时只更新了数量。本方在谈价仍在原询价上，未投影到本次对方报价侧。",
                "仅同日、同双方、同券的唯一在谈询价可以承价。限 5 分钟内直接补量，或插入一句明确可供量说明后 10 秒内补量。只补议价展示，不生成独立行情或成交。",
                "核对同一目标最近有效价和本次量。切券、切方向、多笔未决、撤单、跨日和明确改价时不得借用。",
            ),
            (
                EXPLICIT_PRICE,
                "历史输入按案例重开会话，首句没有参考价。仅通过简称检索取得候选券，未绑定前段的目标券。",
                "标准工作簿保留经核实的会话边界。对相邻、同日、同双方、时间递增的连续成交单按简称唯一定位，只传身份和参考收益率。普通会话不跨段。",
                "比较有无同券参考价，校验三位与四位尾数、临近另一只券、重复期次、无价和不同交易员。",
            ),
        ),
        2,
    ):
        _row(ws, r, [label, None, None, None, why, fix, test], height=125)
        end = cases.max_row
        area = f"'行方计错逐条复核'!$D$2:$D${end}"
        verdict = f"'行方计错逐条复核'!$G$2:$G${end}"
        for c, formula in enumerate(
            (f"=COUNTIF({area},A{r})", f'=COUNTIFS({area},A{r},{verdict},"仍有差异")', f"=B{r}-C{r}"), 2
        ):
            _cell(ws, r, c, formula, color=PALE if c != 3 else ERROR, formula=True, center=True)
    _cell(ws, 5, 1, "合计", color=NAVY, heading=True)
    for c in (2, 3, 4):
        _cell(ws, 5, c, f"=SUM({col(c)}2:{col(c)}4)", formula=True, color=PALE, center=True)
    for r, note in enumerate(
        (
            "一条原始消息按一个数据行计分，多档与拆分复核不重复计算。只有指定的三类反馈计错，其他一律计正确。",
            "本次已符合仅说明实测字段达到预期，不影响行方固定计错。总行数、正确数与准确率见 02 表“行方核对汇总”。",
            "行方反馈只在解析后关联。结果来自本地独立 Dify 实测，行内上线及下游系统接收情况需在现场另验。",
        ),
        7,
    ):
        ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=7)
        _cell(ws, r, 1, note, color=MUTED)
        ws.row_dimensions[r].height = 35
    audit = _table(
        book,
        "来源复核",
        ("事项", "来源页", "来源行", "说明", "债券简称", "债券代码", "处理"),
        (26, 12, 12, 12, 25, 21, 85),
        freeze=2,
    )
    audit_row = 2
    for t, r, _ in skipped:
        _row(
            audit,
            audit_row,
            [
                "原文空白或仅说明",
                t + 1,
                r,
                None,
                None,
                None,
                "无可执行的原始正文，保留来源行，不使用说明替代正文。",
            ],
            height=40,
        )
        audit_row += 1
    for d in missing:
        locations = "、".join(f"第{tab + 1}页第{r}行" for tab, r in d["candidates"])
        _row(
            audit,
            audit_row,
            [
                "成交标注未关联",
                6,
                d["src_row"],
                None,
                d["name"],
                d["code"],
                "候选 "
                + (locations or "无")
                + "。不能唯一确认券身份，保留原消息，不把成交标注回写到其他券。本轮不计错。",
            ],
            height=52,
        )
        audit_row += 1
    for d in deals:
        if d["sheet"] is not None and "BOND_TEXT_MISMATCH" in d["note"]:
            _row(
                audit,
                audit_row,
                [
                    "成交券字段需复核",
                    6,
                    d["src_row"],
                    None,
                    d["name"],
                    d["code"],
                    f"第{d['sheet'] + 1}页第{d['row']}行与成交标注的券字段有出入，保留双方原值，不另计错。",
                ],
                height=50,
            )
            audit_row += 1
    _finish(audit)
    return ws, cases, audit


def _front(book, *sheets):
    for sheet in reversed(sheets):
        book.move_sheet(sheet, offset=-book.index(sheet))
    for sheet in book:
        sheet.sheet_view.tabSelected = False
    book.active = 0
    book.worksheets[0].sheet_view.tabSelected = True
    book.calculation.fullCalcOnLoad = True
    book.calculation.calcMode = "auto"


def _feedback_rows(items, current, expected, feedback):
    reviews = []
    for item in items:
        r, note = feedback.get((item["tab"], item["row"]), (None, ""))
        tag = category(note)
        actual = current[item["mid"]]
        marks = _get_marks(item, expected)
        if tag and len(marks) != 1:
            raise ValueError("REVIEW_REQUIRES_UNAMBIGUOUS_TARGET")
        annotated = [dict(g) for g in marks] or [{}]
        annotated[0]["bank_feedback"] = note
        decision = adjudicate(annotated, actual, direction=item["payload"]["message_direction"])
        observation = ""
        if tag:
            observation = (
                "本次已符合" if decision["recovered"] else "仍有差异 · " + "、".join(decision["observed_bad"])
            )
        reviews.append(
            {
                "item": item,
                "feedback_row": r,
                "actual": actual,
                "marks": marks,
                "feedback": note,
                "topic": tag,
                "grade": YES if decision["status"] == "failed" else NO,
                "observation": observation,
                "result": decision,
            }
        )
    if sum(x["feedback_row"] is not None for x in reviews) != len(feedback):
        raise ValueError("FEEDBACK_NOT_IN_EXECUTED_ROWS")
    return reviews


def generate(expected_path, feedback_path, runs, workflow, destination):
    """输入只取当前标准工作簿。复跑结果封存之后，才按独立反馈列计算一次逐消息分数。"""
    missing = []
    items, skip = standard(expected_path, unlinked_deals=missing)
    parts = evaluation_parts(items)
    proof = json.loads((runs / "proof.json").read_bytes())
    if sha256(workflow.read_bytes()).hexdigest() != proof["source_sha256"]:
        raise ValueError("WORKFLOW_SHA_MISMATCH")
    events = _verified_run(items, runs / "main/runs.sqlite", proof["workflow_id"], proof["main"])
    part_events = _verified_run(parts, runs / "parts/runs.sqlite", proof["workflow_id"], proof["parts"])
    current = {k: business_rows(v) for k, v in events.items()}
    refs = standard_references([m["payload"] for m in items])
    expected = load_workbook(expected_path, data_only=True, keep_links=False)
    try:
        feedback = align(expected_path, feedback_path)
        reviews = _feedback_rows(items, current, expected, feedback)
        counts = {
            "skip": len(skip),
            "conversation": sum(m["tab"] < 3 for m in items),
            "quotes": sum(m["tab"] == 3 for m in items),
            "comments": len(feedback),
            "current": len(reviews),
            "missing_deals": len(missing),
        }
        results, comparison, audit = _empty(), _empty(), _empty()
        raw, check = _new_tables(results, comparison, reviews)
        _trace(results, items, events, parts, part_events)
        hashes = (
            sha256(expected_path.read_bytes()).hexdigest(),
            sha256(feedback_path.read_bytes()).hexdigest(),
            proof["source_sha256"],
        )
        summary = _comparison_summary(comparison, counts, hashes, proof)
        plan, cases, problems = _issue_tables(audit, reviews, missing, skip, read_deals(expected), refs)
    finally:
        expected.close()
    _front(results, raw, results["1216逐档解析"])
    _front(comparison, summary, check, comparison["1216逐档对照"], comparison[FEEDBACK_SHEET])
    _front(audit, plan, cases, problems)
    destination.mkdir(parents=True, exist_ok=False)
    for wb, name in [
        (results, "01_现券逐行解析.xlsx"),
        (comparison, "02_标注对比与行方核对.xlsx"),
        (audit, "03_行方计错复核与修复方案.xlsx"),
    ]:
        wb.save(destination / name)
        wb.close()
    return {
        **counts,
        "failed": sum(r["grade"] == YES for r in reviews),
        "observed_ok": sum(r["result"]["recovered"] for r in reviews),
        "cases": Counter(r["topic"] for r in reviews if r["topic"]),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("expected", "feedback", "runs", "workflow", "destination"):
        parser.add_argument("--" + name, required=True, type=Path)
    a = parser.parse_args()
    print(json.dumps(generate(a.expected, a.feedback, a.runs, a.workflow, a.destination), ensure_ascii=False))


if __name__ == "__main__":
    main()
