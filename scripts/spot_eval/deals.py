"""将独立成交页关联至消息行。关联只依据源表，不依赖解析结果。"""

import re
import xml.etree.ElementTree as ET
from collections import defaultdict

from openpyxl.utils.cell import range_boundaries


def _compact(value):
    return re.sub(r'\s+', '', str(value or ''))


def _lines(value):
    return tuple(filter(None, map(_compact, str(value or '').splitlines())))


def _groups(workbook, sheet):
    if hasattr(sheet, 'merged_cells'):
        ranges = [str(r) for r in sheet.merged_cells.ranges]
        last = max((cell.row for cell in sheet._cells.values() if cell.value is not None), default=1)
    else:
        xml = ET.fromstring(workbook._archive.read(sheet._worksheet_path))
        ranges = [el.attrib['ref'] for el in xml.findall('.//{*}mergeCell')]
        last = max(
            (
                int(el.attrib['r'])
                for el in xml.findall('.//{*}row')
                if el.find('.//{*}v') is not None or el.find('.//{*}is') is not None
            ),
            default=1,
        )
    owners = {}
    for area in ranges:
        left, start, right, end = range_boundaries(area)
        if left == right == 1:
            for row in range(start, end + 1):
                if row in owners:
                    raise ValueError('overlapping_deal_groups')
                owners[row] = start
    groups = defaultdict(list)
    # 原表末行附近只有样式，遍历到最后一个有值的单元格即可。
    for n, row in enumerate(sheet.iter_rows(max_row=last, min_col=1, max_col=13, values_only=True), 1):
        if n == 1:
            if (
                '消息原文' not in _compact(row[0])
                or '代码' not in _compact(row[3])
                or '对手' not in _compact(row[11])
            ):
                raise ValueError('deal_header_changed')
            continue
        if not any(_compact(value) for value in row):
            continue
        group = owners.get(n, n)
        if (n == group) != bool(_compact(row[0])) or (n != group and group not in groups):
            raise ValueError('orphan_deal_row')
        groups[group].append((n, row))
    return groups


def _side(value):
    v = _compact(value).casefold()
    if v in ('买', '买方', '买入', 'bid', 'buy', 'b'):
        return 'bid'
    if v in ('卖', '卖方', '卖出', 'ofr', 'sell', 's'):
        return 'ofr'
    return None


def _amount_in(qty, line):
    return bool(re.search(r'(?<![0-9.])' + re.escape(str(qty)) + r'(?![0-9.])', line))


def _fits(row, line):
    return all(_compact(row[j]) and _compact(row[j]) in _compact(line) for j in (3, 4, 5, 11)) and _amount_in(
        row[8], line
    )


def _fields(row, text):
    _, _, _, code, name, price, yield_type, direction, qty, date, speed, counter, seller = row
    side = _side(direction)
    date = f'{date:.2f}' if isinstance(date, (float, int)) else _compact(date)
    speed = _compact(speed)
    settlement = date + speed
    notes = []
    if side is None or (bool(counter and seller) and ((counter == seller) != (side == 'bid'))):
        notes.append('SIDE_UNVERIFIED')
        side = None
    raw = _compact(text)
    if not all(_compact(token) and _compact(token) in raw for token in (code, name)):
        notes.append('BOND_TEXT_MISMATCH')
    if settlement not in raw:
        parts = re.fullmatch(r'(\d{1,2})[.](\d{1,2})', date)
        if parts:
            month, day = map(int, parts.groups())
            pattern = rf'(?<!\d)0?{month}\s*[-/月.]\s*0?{day}日?\s*{re.escape(speed)}'
        if not parts or not re.search(pattern, text):
            notes.append('DATE_TEXT_CHECK')
    return {
        'text': text,
        'code': _compact(code),
        'name': name,
        'side': side,
        'qty': qty,
        'price': price,
        'settle': settlement,
        'counter': counter,
        'trade_date': date,
        'speed': speed,
        'note': '|'.join(notes) or 'OK',
        'yield_type': yield_type,
        'seller': seller,
    }


def _indexes(workbook):
    messages = defaultdict(list)
    lines = defaultdict(set)
    metadata = {}
    bodies = {}
    for sheet, ws in enumerate(workbook.worksheets[:3]):
        col = 8 if sheet < 2 else 7
        first = 3 if sheet < 2 else 2
        for n, record in enumerate(ws.iter_rows(min_row=first, max_col=col, values_only=True), first):
            key = (sheet, n)
            text = record[-1]
            if not _compact(text):
                continue
            messages[_compact(text)].append(key)
            for line in _lines(text):
                lines[line].add(key)
            metadata[key] = (record[0], record[1], record[-2])
            if record[1] in ('发送', '接收'):
                bodies[key] = str(text)
    return messages, lines, metadata, bodies


def _unlinked_reason(fields, bodies, candidates, group, in_window):
    """同价量、清算、双边机构只能提供复核位置，不能证明是同一张券。"""
    if candidates:
        return 'AMBIGUOUS_OR_OUT_OF_ORDER', candidates
    if not all(_compact(fields[k]) for k in ('counter', 'seller', 'settle', 'price', 'qty', 'code', 'name')):
        return 'NO_UNIQUE_SOURCE', []
    near = []
    for key, body in bodies.items():
        if not _amount_in(fields['price'], body) or not _amount_in(fields['qty'], body):
            continue
        compact = _compact(body)
        if all(_compact(fields[k]) in compact for k in ('counter', 'seller', 'settle')) and in_window(group, key):
            near.append(key)
    if len(near) == 1:
        body = _compact(bodies[near[0]])
        if all(_compact(fields[k]) not in body for k in ('name', 'code')):
            return 'BOND_IDENTITY_CONFLICT', near
    return 'NO_UNIQUE_SOURCE', near


def read_deals(workbook):
    """兼容普通和只读 data_only 工作簿。页号从零开始，行号按 Excel 原行。"""
    if len(workbook.worksheets) < 6 or '成交' not in workbook.worksheets[5].title:
        raise ValueError('deal_sheet_missing')
    groups = _groups(workbook, workbook.worksheets[5])
    messages, lines, metadata, bodies = _indexes(workbook)
    by_text = defaultdict(list)
    for g, details in groups.items():
        by_text[_compact(details[0][1][0])].append(g)
    anchors = {gs[0]: messages[t][0] for t, gs in by_text.items() if len(gs) == len(messages[t]) == 1}
    sorted_anchor_items = sorted(anchors.items())
    ordered = [p for _, p in sorted_anchor_items] == sorted(p for _, p in sorted_anchor_items)
    anchor_keys = [a for a, _ in sorted_anchor_items]
    anchor_vals = [p for _, p in sorted_anchor_items]

    import bisect

    def in_window(group, position):
        if not ordered:
            return False
        idx = bisect.bisect_left(anchor_keys, group)
        if idx > 0 and not (anchor_vals[idx - 1] < position):
            return False
        nxt = idx + 1 if (idx < len(anchor_keys) and anchor_keys[idx] == group) else idx
        if nxt < len(anchor_keys) and not (anchor_vals[nxt] > position):
            return False
        return True

    results = []
    for g, details in groups.items():
        text = details[0][1][0]
        t = _compact(text)
        pieces = [part for part in str(text).splitlines() if _compact(part)]
        exact = messages[t]
        peers = by_text[t]
        # 重复原文按顺序关联须同时满足结果一致、数量相等、来源可区分、前后唯一锚点有序。
        duplicates = (
            len(exact) == len(peers) > 1
            and len({tuple(tuple(r[1:]) for _, r in groups[a]) for a in peers}) == 1
            and all(all(x is not None for x in metadata[p]) for p in exact)
            and len({metadata[p] for p in exact}) == len(exact)
            and all(in_window(a, p) for a, p in zip(peers, exact))
        )
        # 拆分成组原文时，每行须有一条字段一致的独立成交结果。
        split = len(pieces) == len(details) > 1 and all(_fits(r, line) for (_, r), line in zip(details, pieces))
        for k, (n, r) in enumerate(details):
            candidates = exact
            selected = None
            method = 'UNRESOLVED'
            if g in anchors:
                selected, method = anchors[g], 'EXACT'
            elif duplicates:
                selected, method = exact[peers.index(g)], 'REPEAT_ORDER'
            elif not exact and (len(pieces) == 1 or split):
                piece = pieces[k] if split else pieces[0]
                candidates = sorted(lines[_compact(piece)])
                if len(candidates) == 1 and in_window(g, candidates[0]):
                    selected = candidates[0]
                    method = 'SPLIT_LINE' if split else 'EXACT_LINE'
            sheet, row = selected or (None, None)
            fields = _fields(r, text)
            if selected is None:
                fields['reason'], candidates = _unlinked_reason(fields, bodies, candidates, g, in_window)
            results.append(
                dict(
                    sheet=sheet,
                    row=row,
                    src_row=n,
                    group_row=g,
                    method=method,
                    candidates=[list(p) for p in candidates],
                    **fields,
                )
            )
    return results
