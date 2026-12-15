"""逐消息比较终端实测，允许旧版 17 列与新版 18 列对照。严格核对可见字段，不引入标注集的等价判定。"""

from __future__ import annotations

from collections import defaultdict, deque
from itertools import zip_longest
from pathlib import Path

import openpyxl

from .fields import BATCH_FIELDS, BATCH_KEYS, FIELDS, MESSAGE_KEYS, filled
from .project import assign, bond_match
from .workbook import block_title, meta

BUSINESS = BATCH_KEYS[len(MESSAGE_KEYS):]


def signature(row):
    return tuple(row.get(key) if filled(row.get(key)) else None for key in BUSINESS)


def read_export(path: Path, items):
    """按月表、会话、序号读回导出文件。先验证元数据，防止把错行当业务变化。"""
    grouped = defaultdict(list)
    for message in items:
        grouped[block_title(message)].append(message)
    workbook = openpyxl.load_workbook(path, read_only=True, keep_links=False)
    records = {}
    try:
        if set(workbook.sheetnames) != set(grouped):
            raise ValueError('terminal_tabs')
        for title, messages in grouped.items():
            messages.sort(key=lambda m: (m['session'], m['seq']))
            rows = workbook[title].iter_rows(values_only=True)
            headers = next(rows, None)
            if headers not in (FIELDS, BATCH_FIELDS):
                raise ValueError('terminal_headers')
            groups = _blocks(rows, len(headers) - len(BUSINESS))
            for source, group in zip_longest(messages, groups):
                if not source or not group or source['mid'] in records:
                    raise ValueError('terminal_message_alignment')
                expected = meta(source)
                if headers == FIELDS:
                    expected = expected[:1] + expected[2:]
                if group['meta'] != expected:
                    raise ValueError('terminal_message_alignment')
                records[source['mid']] = group
        return records
    finally:
        workbook.close()


def _blocks(rows, metadata):
    group = None
    for number, values in enumerate(rows, 2):
        if filled(values[metadata - 1]):
            if group is not None:
                yield group
            group = {'meta': values[:metadata], 'start': number, 'records': []}
        elif group is None or any(filled(v) for v in values[:metadata]):
            raise ValueError('terminal_orphan')
        if any(filled(v) for v in values[metadata:]):
            group['records'].append({**dict(zip(BUSINESS, values[metadata:], strict=True)), 'row': number})
    if group is not None:
        yield group


def align(old, new):
    """先逐次消耗完全相同的档位，余项在同消息内配对。不同券的多笔余项单列增减。"""
    positions = defaultdict(deque)
    for i, rec in enumerate(new):
        positions[signature(rec)].append(i)
    used = set()
    pairs, unmatched = [], []
    for rec in old:
        choices = positions[signature(rec)]
        if choices:
            i = choices.popleft()
            pairs.append((rec, new[i]))
            used.add(i)
        else:
            unmatched.append(rec)
    remaining = [rec for i, rec in enumerate(new) if i not in used]
    for left, right in assign(unmatched, remaining):
        if left and right and (len(old) > 1 or len(new) > 1) and not bond_match(left, right):
            pairs.extend([(left, None), (None, right)])
        else:
            pairs.append((left, right))
    return sorted(pairs, key=lambda pair: (pair[0] is None, (pair[0] or pair[1]).get('row', 0)))


def changes(old, new):
    diffs = []
    for left, right in align(old, new):
        before = signature(left or {})
        after = signature(right or {})
        keys = [k for k, a, b in zip(BUSINESS, before, after, strict=True) if a != b]
        if keys:
            diffs.append((left, right, keys))
    return {
        'old': len(old),
        'new': len(new),
        'diffs': diffs,
        'reordered': not diffs and [signature(q) for q in old] != [signature(q) for q in new],
    }


def summarize(messages):
    rows = list(messages)
    diffs = [pair for z in rows for pair in z['diffs']]
    return {
        'messages': len(rows),
        'changed': sum(bool(z['diffs']) for z in rows),
        'reordered': sum(z['reordered'] for z in rows),
        'old': sum(z['old'] for z in rows),
        'new': sum(z['new'] for z in rows),
        'added': sum(not a for a, _, _ in diffs),
        'removed': sum(not b for _, b, _ in diffs),
        'edited': sum(bool(a and b) for a, b, _ in diffs),
        'deal_messages': sum(
            any((a or {}).get('intent') == '成交' or (b or {}).get('intent') == '成交' for a, b, _ in z['diffs'])
            for z in rows
        ),
    }


def compare_exports(items, old_path, new_path):
    old, new = read_export(old_path, items), read_export(new_path, items)
    return {
        mid: {
            **changes(info['records'], new[mid]['records']),
            'old_row': info['start'],
            'new_row': new[mid]['start'],
        }
        for mid, info in old.items()
    }
