"""从已核验的 Dify 运行库和独立原始标注生成逐消息结果与核对表。"""
from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import closing
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys

from openpyxl import Workbook
from openpyxl.comments import Comment
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter as column

from . import report_failure
from .fields import filled
from .original import FIELDS, MESSAGE, business_rows, compare_messages
from .project import bond_match, project

NAVY, TEAL, BLUE = '183A51', '00665F', '355478'
PALE, ERROR, WARN, MUTED = 'E6F5F0', 'FFE2D9', 'FFF0C7', 'E7EDF2'
KEYS = tuple(FIELDS)
COLUMNS = tuple(FIELDS.values())
WIDTHS = (23, 14, 15, 14, 14, 15, 14, 15, 15, 14, 14, 15, 14, 25, 26, 26, 21)
SOURCE_WIDTHS = (18, 18, 9, 25, 56)
OK, DIFF, NONE, ONLY_ID, OMIT = '一致', '不一致', '未标注·计正确', '仅有券身份·计正确', '明确错标·不计分'
TYPE_NAMES = ('价格类型', 'bid类型', 'ofr类型')
ANNOTATIONS = {
    '本方价格': '本轮工作流返回的本方报价。收益率按百分点，净价和全价按元。待议价的价格不表示已成交。',
    '本方量': '单位为万元。询价申报量与分笔成交量分开保存。',
    '成交量': '单位为万元。原成交单借用本方量的标注按业务含义移至成交量。',
    '对手方户': '仅填明确识别的账户，不用对手方机构、聊天对象或中介名称补齐。',
    '消息发送时间': '原表有发送时间才填，未提供时留空。工作流内部补充的会话时间不作为原始时间。',
    '接收方': '按原表双方和消息方向还原，原件无法确定时留空。',
    '清算时间': '优先保留原始清算日期和速度。双段清算以原单据明确写出的末段为准。',
    '是否一致': '同一消息所有可核档都一致才通过。存疑继续比较。未标注按约定计正确，整条只含确认错标时不计分。',
    '不一致字段': '仅显示原始标注明确给出且未通过的字段。多档时按逐档核对页查看具体档位。',
    **{key: '收益率、净价、全价按各侧原始证据独立确定。无价格或依据不足时留空。' for key in TYPE_NAMES},
}


@lru_cache(maxsize=64)
def _cached_fill(color):
    return PatternFill('solid', fgColor=color)


@lru_cache(maxsize=64)
def _cached_font(heading, color):
    return Font(
        name='Arial',
        size=10 if not heading else 11,
        bold=heading or color in (ERROR, PALE),
        color='FFFFFF' if heading else '8E301D' if color == ERROR else '12554E' if color == PALE else '1B3444',
    )


@lru_cache(maxsize=16)
def _cached_align(center):
    return Alignment(horizontal='center' if center else 'left', vertical='center', wrap_text=True)


def _cell(ws, r, c, value, *, color=None, heading=False, formula=False, center=False):
    cell = ws.cell(r, c)
    if filled(value):
        if isinstance(value, str) and len(value) > 32767:
            raise ValueError('CELL_TEXT_TOO_LONG')
        cell.value = value
        if isinstance(value, str) and not formula:
            cell.data_type = 's'
        if isinstance(value, float) and not value.is_integer():
            cell.number_format = '0.0##########'
    color = color or ('F2F7F9' if r % 2 == 0 else 'FFFFFF')
    cell.fill = _cached_fill(color)
    cell.font = _cached_font(bool(heading), color)
    cell.alignment = _cached_align(bool(center or heading))
    return cell


def _comment(cell, text):
    if text:
        cell.comment = Comment(text, '华夏理财 · 复核')
        cell.comment.width = 330
        cell.comment.height = min(355, 75 + 20 * text.count('\n'))


def _table(book, title, labels, widths, groups=(), freeze=1, tab=TEAL):
    ws = book.create_sheet(title)
    ws.sheet_view.showGridLines = False
    ws.sheet_view.zoomScale = 85
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws.page_setup.orientation = 'landscape'
    ws.page_setup.fitToWidth = 1
    ws.page_setup.fitToHeight = 0
    ws.sheet_properties.tabColor = tab
    header = 2 if groups else 1
    ws.freeze_panes = column(freeze + 1) + str(header + 1)
    ws.print_title_rows = '1:' + str(header)
    if groups:
        ws.row_dimensions[1].height = 29
        for start, end, text, color in groups:
            ws.merge_cells(start_row=1, start_column=start, end_row=1, end_column=end)
            _cell(ws, 1, start, text, color=color, heading=True)
    ws.row_dimensions[header].height = 31
    for pos, (label, width) in enumerate(zip(labels, widths, strict=True), 1):
        ws.column_dimensions[column(pos)].width = width
        color = next((color for a, b, _, color in groups if a <= pos <= b), NAVY if pos <= freeze else tab)
        cell = _cell(ws, header, pos, label, color=color, heading=True)
        _comment(cell, ANNOTATIONS.get(label))
    return ws


def _finish(ws, header=1):
    ws.auto_filter.ref = f'A{header}:{column(ws.max_column)}{ws.max_row}'


def _values(row):
    return [row.get(key) for key in KEYS]


def _stack(records, key):
    vals = [r.get(key) for r in records]
    if not any(filled(v) for v in vals):
        return None
    if len(vals) == 1:
        return vals[0]
    return '\n'.join(f'{i}  {v}' if filled(v) else f'{i}  —' for i, v in enumerate(vals, 1))


def _identities(rows):
    return '\n'.join(f"{i}  {row.get('code') or ''}  {row.get('name') or ''}".rstrip()
                     for i, row in enumerate(rows, 1) if row.get('name') or row.get('code'))


def _bond_columns(ws, actual, *, header=1, expected=None):
    """在旧表末尾补列，保留既有字段坐标、公式、筛选和批注。多券与原始档位逐项对应。"""
    count = ws.max_row - header
    if len(actual) != count or (expected is not None and len(expected) != count):
        raise ValueError('BOND_ROW_COUNT')
    groups = [('实测券信息', '', actual, TEAL)]
    if expected is not None:
        groups.append(('标注券信息', '标注', expected, BLUE))
    for label, prefix, data, color in groups:
        first = ws.max_column + 1
        if header == 2:
            ws.merge_cells(start_row=1, start_column=first, end_row=1, end_column=first + 1)
            _cell(ws, 1, first, label, color=color, heading=True)
        for offset, (key, name, width) in enumerate((('name', '债券简称', 30), ('code', '债券代码', 22))):
            c = first + offset
            ws.column_dimensions[column(c)].width = width
            cell = _cell(ws, header, c, prefix + name, color=color, heading=True)
            _comment(cell, '多个档位按编号对应。空白和破折号表示本档未提供该字段，不用另一侧的值补齐。')
            for r, records in enumerate(data, header + 1):
                _cell(ws, r, c, _stack(records, key)).number_format = '@'
    _finish(ws, header)


def _row(ws, r, values, *, alert=(), status=None, notes=(), height=30):
    ws.row_dimensions[r].height = min(405, height)
    for j, value in enumerate(values, 1):
        color = ERROR if j in alert else WARN if j in notes else None
        if j == status:
            color = {OK: PALE, DIFF: ERROR, OMIT: WARN}.get(value, MUTED)
        _cell(ws, r, j, value, color=color, center=j == status)


def _label(row):
    if row['omitted']:
        return OMIT
    if row['bad']:
        return DIFF
    if row['checked']:
        return OK
    return ONLY_ID if any(x['gold'] for x in row['details']) else NONE


def _describe(a):
    parts = [a.get('_source') or '', a.get('risk') or '', a.get('description') or '', a.get('account_source') or '']
    if a.get('_prior_leg'):
        side, price, qty = a['_prior_leg']
        parts.append(f'原盘口 {side} 价格 {price if filled(price) else "未报"}，量 {qty if filled(qty) else "未报"}')
    return ' / '.join(str(p) for p in parts if p)


def _source(item, party):
    seq = item['seq']
    if str(seq).isdigit() and len(str(seq)) <= 15 and str(int(seq)) == str(seq):
        seq = int(seq)
    return [party['sender'], party.get('receiver'), seq, party.get('source_time'), item['payload']['raw_text']]


def _result_book(report, items, parties, events, path):
    wb = Workbook()
    wb.remove(wb.active)
    ws = _table(wb, '1138解析结果', MESSAGE + COLUMNS, SOURCE_WIDTHS + WIDTHS, freeze=5)
    details = _table(wb, '逐档明细', ('原消息行', '档位', '证券代码', '证券简称') + COLUMNS +
                     ('取值与风险说明', '行情编号', '询价编号', '成交编号'),
                     (12, 9, 19, 24) + WIDTHS + (50, 25, 25, 25), freeze=4)
    trace = _table(wb, '运行记录', ('原消息行', '序号', '原表', '单元格', '业务行数', '工作流状态',
                                    '工作流耗时（秒）', '模型用量（Token）', 'Dify 运行编号', '工作流版本', '会话编号'),
                   (12, 9, 24, 12, 12, 21, 16, 16, 43, 43, 30), freeze=2, tab=BLUE)
    details_row = 2
    for row, item, party in zip(report, items, parties, strict=True):
        r = row['index'] + 1
        event, recs = events[item['mid']], row['records']
        meta = _source(item, party)
        height = max(48, 16 * len(recs) + 10, (meta[4].count('\n') + len(meta[4]) // 40 + 1) * 15)
        _row(ws, r, meta + [_stack(recs, k) for k in KEYS], height=height)
        _comment(ws.cell(r, 6), _identities(recs))
        for slot, a in enumerate(recs, 1):
            _row(details, details_row, [r, slot, a.get('code'), a.get('name'), *_values(a),
                 _describe(a), a.get('quote_id') or a.get('market_quote_id'), a.get('inq_id') or a.get('linked_inquiry'), a.get('deal_id')], height=51)
            details_row += 1
        _row(trace, r, [r, meta[2], party.get('source_sheet'), party.get('source_cell'), len(recs), event['status'],
                        round(event['seconds'], 4), event['tokens'], event['run'], event['workflow'], item['session']])
    _comment(ws['F1'], '每行一条原消息。多档以相同编号逐行对应，破折号表示该档没有值。逐档明细页可查看全部档位、证券和业务编号。')
    _comment(ws['C1'], '采用原消息集的会话序号。原始序号缺失处使用该消息集已有的会话步号。')
    for sheet in wb:
        _finish(sheet)
    _bond_columns(ws, [r['records'] for r in report])
    try:
        wb.save(path)
    finally:
        wb.close()


def _audit_sheet(wb, review, moves, result):
    old = [[dict(g) for g in m['gold']] for m in result]
    for d in moves:
        old[d['index']-1][d['slot']-1][d['field']] = d['original']
    by_key = defaultdict(list)
    for d in review:
        if d['kind'] == 'correction':
            old[d['index']-1][d['slot']-1][d['field']] = d['original']
        if d['kind'] in ('correction', 'uncertain', 'field_move', 'not_annotated', 'alignment_only'):
            by_key[d['kind']].append(d)
    ws = _table(wb, '修订与存疑', ('原序位', '原标档位', '类别', '字段', '原值', '修订值', '判定依据', '原表位置'),
                (11, 12, 20, 24, 24, 24, 70, 31), freeze=2, tab='AD6E0E')
    categories = {'correction': '明确错标', 'field_move': '列位还原', 'uncertain': '存疑·仍核对',
                  'not_annotated': '原表未标', 'alignment_only': '仅作关联'}
    ws_row = 2
    for kind, label in categories.items():
        for d in by_key[kind]:
            field = FIELDS.get(d['field'], {'code': '证券代码', 'name': '证券简称'}.get(d['field'], d['field']))
            if kind == 'field_move':
                field = FIELDS[d["source_field"]] + " → " + FIELDS[d["target_field"]]
            coords = '、'.join(f"第{x['sheet']}表 {x['cell']}" for x in d.get('cells') or [])
            _row(ws, ws_row, [d['index'], d['slot'], label, field, d['original'], d['revised'],
                 d['reason'], coords or f"标准表 {d['canonical_sheet']} 第 {d['canonical_row']} 行"],
                 notes=[3] if kind == 'uncertain' else [], height=68 if len(d['reason']) > 62 else 40)
            ws_row += 1
    _finish(ws)
    return old


def _summary(wb, n, proof, totals, unlabelled, status_column='W'):
    ws = wb.create_sheet('统计与口径', 1)
    ws.sheet_view.showGridLines = False
    ws.sheet_properties.tabColor = TEAL
    for col, width in zip('ABC', (30, 21, 86)):
        ws.column_dimensions[col].width = width
    ws.merge_cells('A1:C1')
    _cell(ws, 1, 1, '现券原始消息  /  核对结果', color=NAVY, heading=True)
    ws.row_dimensions[1].height = 37
    target = f"'1138标注解析对比'!${status_column}$3:${status_column}${n + 2}"
    detail = "'逐档核对'"
    end = wb['逐档核对'].max_row
    formulae = [
        ('原消息一致率', '=IFERROR(B4/B5,0)', '全部纳入消息中无差异的比例。无标注按约定计正确，明确错标字段不判错，存疑字段照常核对。'),
        ('有可核字段的消息一致率', '=IFERROR(B7/(B7+B8),0)', '只看至少有一个可核业务字段的消息，未标注及仅有身份信息的消息不进入这个分母。'),
        ('计正确的原消息', '=B7+B9+B10', '一条消息只计算一次。多档消息有任一应核字段不符即判不一致。'),
        ('纳入的原消息', '=B6-B11', '只剔除原有业务字段全部被独立证实错标的消息。'),
        ('原始消息总数', f'=COUNTA({target})', '按原表序位排列，案例序号保留。五列消息元数据不参与业务字段比较。'),
        ('有可核字段且一致', f'=COUNTIF({target},"{OK}")', '逐档核对中所有已标字段都通过。'),
        ('不一致', f'=COUNTIF({target},"{DIFF}")', '可在主表的“是否一致”列筛选，也可查看“不一致明细”。'),
        ('原表没有标注', f'=COUNTIF({target},"{NONE}")', '本次统计约定计为正确，不能视为有标准答案验证。'),
        ('仅有券身份', f'=COUNTIF({target},"{ONLY_ID}")', '原标注只有券身份，可用于对齐，未给本次要求的业务字段。'),
        ('整条明确错标', f'=COUNTIF({target},"{OMIT}")', '不计分。部分字段错标时仍核对其他已标字段。'),
        ('可核字段数', f'=SUM({detail}!$H$2:$H${end})', '每一条实测最多匹配一次，同券多档独立配对。价格、数量及方向不跨档拼接。'),
        ('不一致字段数', f'=SUM({detail}!$I$2:$I${end})', '存疑仍参与统计。空值与数字零有区别。'),
        ('字段一致率', '=IFERROR((B12-B13)/B12,0)', '通过字段数除以可核字段数，单列供交叉核对。'),
        ('可核档数', f'=COUNTIF({detail}!$H$2:$H${end},">0")', '未给标注的额外实测档明示保留，无独立标准，不重复加分。'),
        ('不一致档数', f'=COUNTIF({detail}!$I$2:$I${end},">0")', '原表意图空白不由邻行或默认值代填。专用成交、批量行情表按对应业务类别整理。'),
        ('档位一致率', '=IFERROR((B15-B16)/B15,0)', '通过档数除以可核档数。'),
    ]
    for r, (key, formula, note) in enumerate(formulae, 2):
        _cell(ws, r, 1, key, color=PALE if r <= 3 else MUTED)
        cell = _cell(ws, r, 2, formula, color=PALE if r <= 3 else None, center=True, formula=True)
        if r in (2, 3, 14, 17):
            cell.number_format = '0.00%'
        _cell(ws, r, 3, note)
        ws.row_dimensions[r].height = 34
    for r, (key, value, note) in enumerate([
        ('独立标注', '先核原表，再看实测', '修订与存疑页保留原坐标、修订和说明。原表未标不补推，错位字段移至正确列后继续核对。'),
        ('业务字段', '17 项', '数量单位为万元，收益率按百分点，净价和全价按元。证券代码和简称用于对齐，业务字段一致不代表券身份已确认。'),
        ('本方报价与成交', '分开显示', '成交价量取成交编号。本方价量来自同轮已关联的询价。只显示本轮结果，标注不进入解析请求。'),
        ('市场与议价', '同券、同一目标', '已验证的对手议价按本方反向成组取值。只由对方续报且没有本方条件时展示为行情。原盘口与末句更新保留来源。'),
        ('消息时间与人员', '以原表为准', '缺失的接收方和原始时间留空。序号沿用原始消息集的会话序号。户名按关联编号取当轮或后续补充，详见明细。'),
        ('Dify 工作流', '原始消息复跑', proof['workflow_id']),
        ('代码清单', 'SHA-256', proof['source_sha256']),
        ('独立标注', 'SHA-256', proof['gold_sha256']),
    ], 18):
        _row(ws, r, [key, value, note], height=43)
    ws.freeze_panes = 'A2'
    if totals['messages'] != n or unlabelled > totals['unlabelled']:
        raise ValueError('COUNT_SCOPE_MISMATCH')


def _comparison_book(report, items, parties, gold, audit, moves, path, proof, totals):
    wb = Workbook()
    wb.remove(wb.active)
    main = _table(wb, '1138标注解析对比', MESSAGE + COLUMNS + ('是否一致', '不一致字段') + COLUMNS,
                  SOURCE_WIDTHS + WIDTHS + (23, 35) + WIDTHS,
                  [(1, 5, '原始消息', NAVY), (6, 22, '最新 Dify 解析结果', TEAL),
                   (23, 24, '核对结论', '654924'), (25, 41, '原 1138 标注结果（复核后）', BLUE)], freeze=5)
    first = ('原序位', '标注档位', '实测档位', '标注证券代码', '标注证券简称', '实测证券代码', '实测证券简称',
             '核对项数', '差异项数', '是否一致', '不一致字段', '标注状态', '核对字段', '取值依据')
    labels = first + tuple('实测·' + x for x in COLUMNS) + tuple('标注·' + x for x in COLUMNS)
    widths = (11, 11, 11, 17, 22, 17, 22, 12, 12, 18, 34, 18, 45, 47) + 2 * WIDTHS
    detail = _table(wb, '逐档核对', labels, widths, freeze=3)
    failed = _table(wb, '不一致明细', labels, widths, freeze=3, tab='B3482D')
    original = _table(wb, '修订前原标注', MESSAGE + COLUMNS, SOURCE_WIDTHS + WIDTHS, freeze=5, tab=BLUE)
    old = _audit_sheet(wb, audit, moves, gold)
    detail_row = 2
    failed_row = 2
    for row, item, party, label, originals in zip(report, items, parties, gold, old, strict=True):
        n = row['index']
        source = _source(item, party)
        recs = row['records']
        marks = label['gold']
        status = _label(row)
        bad = row['bad']
        highlight = {start + KEYS.index(k) for k in bad for start in (6, 25)}
        uncertain = {25 + KEYS.index(k) for g in marks for k in g['uncertain_fields'] if k in FIELDS}
        body = source + [_stack(recs, k) for k in KEYS] + [status, '、'.join(FIELDS[k] for k in bad)]
        body += [_stack(marks, k) for k in KEYS]
        height = max(50, 16 * max(len(recs), len(marks)) + 12, (source[4].count('\n') + len(source[4]) // 40 + 1) * 15)
        _row(main, n+2, body, height=height, alert=highlight, status=23, notes=uncertain)
        _row(original, n+1, source + [_stack(originals, k) for k in KEYS], height=height)
        _comment(main.cell(n+2, 6), _identities(recs))
        _comment(main.cell(n+2, 25), _identities(marks))
        _comment(original.cell(n+1, 6), _identities(originals))
        notes = []
        if uncertain or any(g.get('original_error_fields') or g.get('exclude_fields') for g in marks):
            notes.append('含修订或存疑项，请见“修订与存疑”页原序位 ' + str(n))
        for d in row['details']:
            g, a = d['gold'], d['actual']
            if d['fields'] and (g.get('code') or g.get('name')) and not bond_match(g, a):
                notes.append(f"标注第 {d['slot']} 档券身份未直接命中。需复核关联，身份不计入 17 项业务字段。")
            for k in d['bad']:
                before = g[k]
                value = a.get(k) if filled(a.get(k)) else '空'
                notes.append(f"标注第 {d['slot']} 档 · {FIELDS[k]}　{before} → {value}（实测）")
            desc = ('额外实测' if not g else '已修订' if g.get('review') == 'corrected' else
                    '存疑·仍核对' if g.get('uncertain_fields') else '原标注')
            verdict = DIFF if d['bad'] else OK if d['fields'] else '无可核字段'
            values = [n, d['slot'], d['actual_slot'], g.get('code'), g.get('name'), a.get('code'), a.get('name'),
                      len(d['fields']), len(d['bad']), verdict, '、'.join(FIELDS[k] for k in d['bad']),
                      desc, '、'.join(FIELDS[k] for k in d['fields']), _describe(a), *_values(a), *_values(g)]
            red = {len(first) + 1 + offset + KEYS.index(k) for offset in (0, len(KEYS)) for k in d['bad']}
            _row(detail, detail_row, values, alert=red, notes=[12] if g.get('uncertain_fields') else [],
                 status=10, height=58)
            detail_row += 1
            if d['bad']:
                _row(failed, failed_row, values, alert=red, notes=[12] if g.get('uncertain_fields') else [],
                     status=10, height=58)
                failed_row += 1
        _comment(main.cell(n+2, 23), '\n'.join(notes))
    _finish(main, 2)
    for sheet in (detail, failed, original):
        _finish(sheet)
    _bond_columns(main, [r['records'] for r in report], header=2, expected=[g['gold'] for g in gold])
    _summary(wb, len(items), proof, totals, sum(not m['gold'] for m in gold))
    try:
        wb.save(path)
    finally:
        wb.close()


def generate(source, parties_path, labels_dir, database, proof_path, destination):
    """仅接受逐条成功、单一已核实工作流版本。按原始集顺序出表，禁止复用别的批次。"""
    def read(path):
        return json.loads(path.read_bytes())

    proof = read(proof_path)
    messages = list(map(json.loads, source.read_bytes().splitlines()))
    parties = read(parties_path)
    if len(messages) != 1138 or len(parties) != len(messages) or proof['runs'] != len(messages):
        raise ValueError('ORIGINAL_COUNT_MISMATCH')
    sig = hashlib.sha256(source.read_bytes()).hexdigest()
    with closing(sqlite3.connect(f'file:{database}?mode=ro', uri=True)) as db:
        m_hash = db.execute("select value from manifest where key='messages'").fetchone()
        verified = db.execute('select count(*),count(distinct run),count(distinct sid),sum(tokens>0) '
                              'from ok where workflow=? and model=?', (proof['workflow_id'], 'tokenplan')).fetchone()
        if m_hash != (sig,) or verified != (len(messages), len(messages), proof['sessions'], proof['model_runs']):
            raise ValueError('UNVERIFIED_DIFY_RUNS')
    items = [dict(mid=m['message_id'], session=m['session_id'], payload=m, tab=0) for m in messages]
    events = project(items, database, include_context=True)
    if any(row['status'] == 'security_blocked' for row in events.values()):
        raise ValueError('BLOCKED_MESSAGE_REQUIRES_REVIEW')
    actual = {mid: business_rows(ev) for mid, ev in events.items()}
    gold_file = labels_dir / 'gold.json'
    gold = read(gold_file)
    gold_hash = hashlib.sha256(gold_file.read_bytes()).hexdigest()
    checks = read(labels_dir / 'verification.json')
    if checks['new_sha256'] != gold_hash or checks['verdict'] != 'PASS':
        raise ValueError('GOLD_NOT_VERIFIED')
    proof.update(gold_sha256=gold_hash, input_sha256=sig)
    for i, (item, party, label) in enumerate(zip(items, parties, gold, strict=True), 1):
        if (party['old_index'] != i or label['source_cell'] != party['source_cell']
                or label['source_sheet'] != party['source_sheet'] or not party['sender']):
            raise ValueError('PARTY_IDENTITY_MISMATCH')
        item['seq'] = label['seq']
    report, totals = compare_messages(items, actual, gold)
    if totals['fields'] != checks['comparable_values_after']:
        raise ValueError('INCOMPLETE_COMPARISON')
    destination.mkdir(parents=True, exist_ok=True, mode=0o700)
    result_path = destination / '01_1138解析结果.xlsx'
    comparison_path = destination / '02_1138标注解析对比.xlsx'
    if result_path.exists() or comparison_path.exists():
        raise FileExistsError('NEW_DESTINATION_REQUIRED')
    _result_book(report, items, parties, events, result_path)
    _comparison_book(report, items, parties, gold, read(labels_dir / 'audit.json'),
                     read(labels_dir / 'field_diff.json'), comparison_path, proof, totals)
    print(json.dumps(dict(totals), ensure_ascii=True))


if __name__ == '__main__':
    os.umask(0o077)
    sys.excepthook = report_failure
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ('source', 'parties_path', 'labels_dir', 'database', 'proof_path', 'destination'):
        parser.add_argument(arg, type=Path)
    generate(**vars(parser.parse_args()))
