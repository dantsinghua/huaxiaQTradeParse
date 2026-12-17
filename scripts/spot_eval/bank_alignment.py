"""将行方回传的逐消息结论与新版标准表关联。只在实测生成后调用。"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime

from openpyxl import load_workbook

from .dataset import timestamp
from .fields import bare, filled


def _clock(value):
    text = timestamp(value)
    try:
        return datetime.fromisoformat(text).replace(tzinfo=None).isoformat(timespec="seconds")
    except ValueError:
        return text


def _authoritative_rows(workbook):
    """保留空原文位置用于对齐。续档、标题与成交结果页不重复占用消息位。"""
    for tab, sheet in enumerate(workbook.worksheets[:4]):
        batch = tab == 3
        width = 3 if batch else 8 if tab < 2 else 7
        start = 2 if tab >= 2 else 3
        for n, row in enumerate(sheet.iter_rows(min_row=start, max_col=width, values_only=True), start):
            if batch:
                if not filled(row[2]):
                    continue
                key = (bare(row[2]),)
            else:
                if bare(row[1]) not in ("发送", "接收"):
                    continue
                parties = (row[2], row[-3]) if bare(row[1]) == "发送" else (row[-3], row[2])
                key = (_clock(row[-2]), *map(bare, parties))
            yield sheet.title, (tab, n), key, row[0], bare(row[-1])


def align(expected_path, feedback_path):
    """只从回传表取消息定位信息与Y列反馈，既有判断、旧标注和旧解析不参与。"""
    source = load_workbook(expected_path, read_only=True, data_only=True, keep_links=False)
    by_key = defaultdict(list)
    try:
        for _, address, key, seq, text in _authoritative_rows(source):
            by_key[key].append((address, seq, text))
    finally:
        source.close()
    linked = {}
    feedback = load_workbook(feedback_path, read_only=True, data_only=True, keep_links=False)
    try:
        sheet = feedback.worksheets[0]
        it = sheet.iter_rows(min_row=2, max_col=26, values_only=True)
        header = next(it)
        if (header[23], header[25]) != ("不一致字段", "意图"):
            raise ValueError("FEEDBACK_COLUMN_MISMATCH")
        for r, record in enumerate(it, 3):
            note = record[24]
            if not filled(note):
                continue
            sender, receiver, sequence, instant, content = record[:5]
            key = (_clock(instant), bare(sender), bare(receiver))
            text = bare(content)
            options = by_key.get(key, [])
            if not filled(receiver):
                options = options + by_key.get((text,), [])
            # 清洗去除的说明会保留在源单元格。原文完全一致优先，同文不同人/时刻不复用。
            candidates = [
                (address, text == original)
                for address, number, original in options
                if text
                and text in original
                and (address[0] == 3 or not filled(number) or bare(sequence) == bare(number))
            ]
            exact = [address for address, matches in candidates if matches]
            matches = exact or [address for address, _ in candidates]
            if len(matches) != 1 or matches[0] in linked:
                raise ValueError(f"UNRESOLVED_BANK_FEEDBACK:Y{r}")
            linked[matches[0]] = (r, note)
    finally:
        feedback.close()
    return linked
