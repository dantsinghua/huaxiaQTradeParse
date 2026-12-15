"""输出 18 列业务表或两个 18 列并排的逐消息核对表，字符串按文本写入。"""

from __future__ import annotations

import argparse
import math
import sys
import unicodedata as ud
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from zipfile import ZipFile

import openpyxl as xl
from openpyxl.comments import Comment
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter as col
from openpyxl.worksheet.page import PageMargins
from openpyxl.worksheet.properties import PageSetupProperties

from . import report_failure
from .fields import BATCH_FIELDS, BATCH_KEYS, MESSAGE_KEYS, filled, make_context_note, message_receiver
from .project import load, project
from .scoring import load_review, score_message, validate_review

TABS = ('case1.0-0401', 'case2.0-0410', '全流程3.0case', '批量行情')
N_META = len(MESSAGE_KEYS)
N_COLS = len(BATCH_FIELDS)
FIRST_CHECK = 2 * N_COLS + 1
WIDTHS = (18, 18, 9, 23, 78, 10, 18, 25, 12, 13, 13, 13, 13, 13, 13, 13, 18, 25)
DUAL = (15, 15, 8, 21, 51, 10, 17, 21, 11, 11, 11, 11, 11, 11, 11, 11, 16, 20)
REVIEW_COLUMNS = (('行方标注复核', 56),)
CHECK_COLUMNS = (('核对状态', 20), ('差异字段', 25), ('核对所取对手条件', 46), ('排除原因', 56))
STATUS = {
    'passed': '计分 · 一致',
    'failed': '计分 · 差异',
    'excluded': '不计分 · 标注复核',
    'empty': '不计分 · 无核验字段',
    'extra': '不计分 · 无标注',
}
CONDITION_NOTE = (
    '左右两侧均保留原值。仅同会话真实询价可用对手议价，按本方反向核对。'
    '价量必须同源，缺一项时“—”表示空缺，不用旧盘口补齐。两项都空时沿用原盘口。'
    '拆段补测另行标明，详见右侧序号批注。数量单位为万元。'
)
HEADERS = {
    'sender': '发送取本方交易员，接收取对方名称。独立批量原文按对方行情源录入。',
    'receiver': '发送时取对方名称，接收时取本方交易员。原始批量行情没有接收方，留空。',
    'seq': '保留案例原有序号，缺号时按组内原始顺序补齐。批量按组号。终端按同一对话的发送先后编号。',
    'time': '本地时间。缺失则沿用上一条非空时间，仍无依据的留空。执行顺序依据案例和序号。',
    'text': '正文为整条消息的实际输入。多行结果共用前五列。核对表的拆段补测只写批注。',
    'intent': '用于结果归类，不核对意图。未给标注、未生成行情、询价或成交明细的消息保留原文。',
    'code': '证券代码与市场合一。缺市场且无依据时保留原码。代码、简称任一对上即可。',
    'name': '代码或简称有一项相符即可。标准两项都空时不作核验。',
    'own_qty': '数量单位为万元。成交明细在此列列出成交量。',
    'own_price': '收益率按百分点展示，净价和全价按元。未明确价型且无收益率的价格留空。',
    'bid': '买盘价格。收益率按百分点展示，净价和全价按元。',
    'bid_qty': '买盘数量，单位万元。',
    'ofr': '卖盘价格。收益率按百分点展示，净价和全价按元。',
    'ofr_qty': '卖盘数量，单位万元。',
    'price': '成交价格。数值为原精度的收益率百分点或净价、全价。',
    'settle': '有月日和清算速度时并列保留，不按自然日推算工作日。',
    'counter': '按成交表或解析结果中实际识别的交易对手填写。',
}
NOTES = {
    'time_forward': '沿用上一条非空时间',
    'seq_filled': '原表未给序号，按组内顺序补齐',
    'sender_forward': '同组交易员信息补齐',
    'no_time': '原表未写时间且无前一条时间可沿用',
    'formula_error_literal': '源表该格为公式且没有可用缓存。按文本保留，未运行公式。',
    'formula_uncached_literal': '按原有文本保留，未运行公式。',
    'marker_in_code': '意图原写在代码列',
    'swapped': '原表证券代码、简称错列，已按列义归位',
    'direction_shift': '方向原写在价格列',
    'market_incomplete': '原表市场后缀不完整，未推测交易场所',
    'numeric_text': '原表数字格式特殊，原样保留',
    'BOND_TEXT_MISMATCH': '成交表的标的与原文不一致，保留行方标注',
    'on_group_header': '源表结果写在本案例标题行，按本案例首条消息的标的证据关联',
    'code_shift': '原表代码及简称左移，已按列义归位',
}


def describe(v):
    return '\n'.join(NOTES[k] for k in v if k in NOTES)


def stamp(text):
    if not text:
        return None
    return datetime.fromisoformat(text).replace(tzinfo=None)


def group_key(m):
    return m['group'] if m['tab'] != 4 else m['session']


def block_title(m):
    if m['tab'] == 4:
        return m['time'][:7]
    return TABS[m['tab']]


def meta(m):
    # 兼容调整列序前保存的 data.jsonl，始终根据原消息收发方向取值。
    receiver = m.get('receiver')
    if receiver is None and m.get('tab') != 3:
        receiver = message_receiver(m.get('payload') or {})
    return (m['sender'], receiver or None, m['seq'], stamp(m['time']), m['text'])


def context_note(message, receiver):
    return make_context_note(
        message['session'], message['payload']['message_direction'], message['sender'],
        message['seq'], message['text'], receiver=receiver or '',
    )


def comment(cell, value):
    if not value:
        return
    cell.comment = Comment(str(value)[:1800], '核对说明')
    cell.comment.width = 375
    cell.comment.height = max(66, min(420, 32 + 19 * (str(value).count('\n') + 2)))


def measure(v, w, font_size):
    if not filled(v):
        return 1
    length = 0
    for line in str(v).replace('\t', '    ').split('\n'):
        units = sum((2.06 if ud.east_asian_width(ch) in 'WFA' else 1.09) for ch in line)
        length += max(1, math.ceil(units * font_size / (max(4, w - 2) * 9.6)))
    return length


@lru_cache(None)
def cellstyle(bg, fg, size, bold, align, top, name, vert):
    return (
        Font(name=name, size=size, bold=bold, color=fg),
        PatternFill('solid', fgColor=bg),
        Alignment(horizontal=align, vertical=vert, wrap_text=True),
        Border(
            top=Side(style='medium' if top else 'thin', color='99ACBE' if top else 'D3DEE8'),
            bottom=Side(style='thin', color='D6E1EB'),
            right=Side(style='thin', color='DDE5ED'),
        ),
    )


def put(
    sheet,
    r,
    j,
    val,
    bg,
    fg='20354A',
    size=10.5,
    bold=False,
    align='left',
    top=False,
    name='Microsoft YaHei',
    vert='center',
):
    cell = sheet.cell(r, j)
    if isinstance(val, Decimal):
        val = float(val)
    if isinstance(val, str):
        if len(val) > 32767:
            raise ValueError('cell_too_long')
        cell.value = val
        cell.data_type = 's'
        cell.number_format = '@'
    else:
        cell.value = val
        if isinstance(val, datetime):
            cell.number_format = 'yyyy-mm-dd hh:mm:ss'
        elif isinstance(val, (float, int)) and not isinstance(val, bool):
            cell.number_format = '0' if val == int(val) else '0.0##########'
    cell.font, cell.fill, cell.alignment, cell.border = cellstyle(bg, fg, size, bold, align, top, name, vert)
    return cell


def grid(sheet, mode, extended=False):
    dual = mode == 'compare'
    widths = DUAL if dual else WIDTHS
    first = 2 if dual else 1
    sheet.sheet_properties.pageSetUpPr = PageSetupProperties(fitToPage=True, autoPageBreaks=False)
    sheet.page_setup.orientation = 'landscape'
    sheet.page_setup.paperSize = sheet.PAPERSIZE_A3
    sheet.page_setup.fitToWidth = 2 if dual else 1
    sheet.page_setup.fitToHeight = 0
    sheet.page_margins = PageMargins(left=0.23, right=0.23, top=0.43, bottom=0.45, header=0.17, footer=0.17)
    sheet.sheet_view.showGridLines = False
    sheet.sheet_view.zoomScale = 75 if dual else 80
    sheet.sheet_view.zoomScaleNormal = sheet.sheet_view.zoomScale
    sheet.freeze_panes = 'D' + str(first + 1)
    sheet.sheet_view.selection[-1].activeCell = 'D' + str(first + 1)
    sheet.sheet_view.selection[-1].sqref = 'D' + str(first + 1)
    sheet.oddFooter.left.text = '&A'
    sheet.oddFooter.right.text = '&P / &N'
    sheet.print_title_rows = '1:' + str(first)
    sheet.sheet_properties.tabColor = '236A8C' if mode == 'gold' else '147569'
    for offset in [0, N_COLS] if dual else [0]:
        actual = mode != 'gold' and (not dual or offset == N_COLS)
        color = '115F5B' if actual else '214667'
        if dual:
            sheet.merge_cells(start_row=1, start_column=offset + 1, end_row=1, end_column=offset + N_COLS)
            title = (
                '本次实测    /    浅橙色为未对上的标注项。拆段补测见右侧序号批注。'
                if actual
                else '原语料标注    /    只核对已填字段，意图除外。代码或简称任一相符即可。'
            )
            put(sheet, 1, offset + 1, title, color, 'FFFFFF', 12, True)
            sheet.row_dimensions[1].height = 30
        for i, (field, key) in enumerate(zip(BATCH_FIELDS, BATCH_KEYS, strict=True)):
            j = offset + i + 1
            sheet.column_dimensions[col(j)].width = widths[i]
            cc = put(
                sheet,
                first,
                j,
                field,
                color if i < N_META else ('17736B' if actual else '2E5B82'),
                'FFFFFF',
                10.5,
                True,
                'center',
            )
            comment(cc, HEADERS.get(key))
    if dual:
        # 默认展开。可用 Excel 的分级显示按钮折叠原文及右侧重复信息。
        for j in (N_META, *range(N_COLS + 1, N_COLS + N_META + 1)):
            sheet.column_dimensions[col(j)].outlineLevel = 1
    if extended:
        if dual:
            sheet.merge_cells(start_row=1, start_column=FIRST_CHECK, end_row=1,
                              end_column=FIRST_CHECK + len(CHECK_COLUMNS) - 1)
            put(sheet, 1, FIRST_CHECK, '核对依据    /    灰色标注等待复核，不计入分数。', '454D6E', 'FFFFFF', 12, True)
        for j, (label, width) in enumerate(CHECK_COLUMNS if dual else REVIEW_COLUMNS, FIRST_CHECK if dual else N_COLS + 1):
            sheet.column_dimensions[col(j)].width = width
            cell = put(sheet, first, j, label, '454D6E', 'FFFFFF', 10.5, True, 'center')
            if label == '核对所取对手条件':
                comment(cell, CONDITION_NOTE)
            elif label in ('行方标注复核', '排除原因'):
                comment(
                    cell,
                    '仅有复核文字的档位不计分，其他档照常核验。单元格批注只记录匿名会话、发送角色和消息校验，便于再次导入。',
                )
    sheet.row_dimensions[first].height = 32
    return first + 1


def note_source(m, event, parts=None):
    tab = m['tab']
    if tab == 4:
        label = (
            '终端月表 '
            + str(m['group'])
            + '，原表第 '
            + str(m['row'])
            + ' 行\n会话 '
            + m['session']
            + '，'
            + ('我方发送' if m['payload']['message_direction'] == 'sent' else '对方发送')
        )
    elif tab == 3:
        label = '批量语料，第 ' + str(m['row']) + ' 行'
    else:
        label = TABS[tab] + '，第 ' + str(m['group']) + ' 组，第 ' + str(m['row']) + ' 行'
    lines = [label, describe(m['notes'])]
    if event:
        model = 'Token Plan' if event['model'] == 'tokenplan' else 'shim'
        lines += [
            f'本地 Dify  /  {model} 工作流',
            f'工作流运行号 {event["run"]}',
            f'耗时 {event["seconds"]:.3f} 秒',
            '本轮调用模型' if event['tokens'] else '本轮无模型计费用量',
        ]
    if parts:
        lines.append('以下为分段补测，仅供核对。表内明细保留整句实测。')
        for label, part in zip(('原行情段', '附带短句'), parts, strict=True):
            lines.extend([label + '独立运行号 ' + part['run'], *(brief(rec) for rec in part['records'])])
            if not part['records']:
                lines.append('无业务明细')
    return '\n'.join(t for t in lines if t)


def brief(rec):
    return '　'.join(
        label + ' ' + str(rec[key]) for key, label in zip(BATCH_KEYS[N_META:], BATCH_FIELDS[N_META:]) if filled(rec.get(key))
    )


def note_record(row):
    if not row:
        return ''
    s = []
    if row.get('source'):
        s.append('标注所在行 ' + '、'.join(map(str, row['source'])))
    if row.get('deal_row'):
        s.append('关联成交解析结果第 ' + str(row['deal_row']) + ' 行')
    if row.get('original_position'):
        s.append('对应实测表本消息第 ' + str(row['original_position']) + ' 条明细')
    if row.get('tail'):
        s.append('本条包含行情后的附带短句')
    if row.get('note'):
        s.append(describe(row['note']))
    for k in ('event', 'state', 'form', 'risk', 'description'):
        if row.get(k):
            s.append(str(row[k]))
    return '\n'.join(v for v in s if v)


def cfill(key, actual, even, diff):
    if diff:
        return 'FFE0C0', '833706'
    if key == 'intent':
        return ('E2F4EF', '095E53') if actual else ('E3EFFB', '1A527E')
    if key in ('bid', 'bid_qty'):
        return ('EAF6F4' if even else 'F1FAF8'), '155C55'
    if key in ('ofr', 'ofr_qty'):
        return ('EEF3FD' if even else 'F4F7FF'), '2B5176'
    if key in ('price', 'settle', 'counter'):
        return ('F3F0FA' if even else 'FAF8FE'), '393E6B'
    return ('F3F7FB' if even else 'FFFFFF'), '23394F'


def row_cells(sheet, r, offset, row, actual, even, top, bad, excluded=False):
    row = row or {}
    for ix, key in enumerate(BATCH_KEYS[N_META:], N_META):
        val = row.get(key)
        bg, fg = ('E2E5EA', '515965') if excluded else cfill(key, actual, even, key in bad)
        cc = put(
            sheet,
            r,
            offset + ix + 1,
            val,
            bg,
            fg,
            10,
            key == 'intent',
            'center'
            if key in ('intent', 'side', 'settle')
            else 'left'
            if key in ('name', 'code', 'counter')
            else 'right',
            top,
        )
        if key == 'intent':
            comment(cc, note_record(row))
        if not actual and key in ('bid', 'ofr', 'bid_qty', 'ofr_qty') and row.get(key + '_raw'):
            raw = row[key + '_raw']
            if raw != str(val):
                comment(cc, '原标注 ' + raw)
        if actual and key in ('bid', 'ofr') and row.get('risk') and not filled(val):
            comment(cc, row['risk'])


def pairs_for(mode, m, d, parts, review=None):
    std = m.get('gold', [])
    if mode == 'gold':
        return [(v, None) for v in std] or [(None, None)]
    if mode == 'result':
        return [(None, v) for v in d['records']] or [(None, None)]
    return [(x['gold'], x['actual']) for x in score_message(m, d, parts, review)]


def check_values(detail):
    """只显示核对所用盘口，原始实测列始终按整句输出。"""
    used = detail['used']
    lines = []
    if detail['counted'] and not detail['conditions']:
        lines.append(detail['source'])
    for side, source in detail['conditions'].items():
        if source.endswith('询价对手议价'):
            source += ' · ' + str(used['inq_id'])
        label = '买' if side == 'bid' else '卖'
        qty = side + '_qty'
        p = used.get(side) if filled(used.get(side)) else '—'
        v = used.get(qty) if filled(used.get(qty)) else '—'
        lines.append(f'{source}\n{label}价 {p}    {label}量 {v}')
    labels = ['证券代码或简称' if k == 'code' else BATCH_FIELDS[BATCH_KEYS.index(k)] for k in detail['bad']]
    return STATUS[detail['status']], '、'.join(labels), '\n'.join(lines), detail['reason']


def emit(sheet, r, m, d, pairs, mode, even, top, parts=None, review=None, details=None):
    count = len(pairs)
    widths = DUAL if mode == 'compare' else WIDTHS
    offsets = [0, N_COLS] if mode == 'compare' else [0]
    name = 'Microsoft YaHei'
    hts = []
    annotations = []
    for i, (g, a) in enumerate(pairs):
        height = 27
        for rec in (g or {}, a or {}):
            for j, k in enumerate(BATCH_KEYS[N_META:], N_META):
                height = max(height, measure(rec.get(k), widths[j], 10) * 16 + 8)
        values = ()
        if review is not None:
            if mode == 'compare':
                values = check_values(details[i])
            elif mode == 'gold':
                values = (review.get(f'{m["mid"]}/{i + 1}', ''),)
            for v, (_, width) in zip(values, CHECK_COLUMNS if mode == 'compare' else REVIEW_COLUMNS):
                height = max(height, measure(v, width, 10) * 17 + 10)
        annotations.append(values)
        hts.append(min(405, height))
    font = 10.5

    def needed():
        return measure(m['text'], widths[N_META - 1], font) * (font * 1.55 + 1) + 15

    while needed() > count * 393 and font > 7:
        font -= 0.5
    if font < 9:
        name = 'SimSun'
    values_meta = meta(m)
    message_h = max(needed(), 39, *(measure(values_meta[j], widths[j], 10) * 17 + 10 for j in (0, 1)))
    extra = max(0, math.ceil((message_h - sum(hts)) / count))
    hts = [min(407, math.ceil(v + extra)) for v in hts]
    for j, h in enumerate(hts):
        sheet.row_dimensions[r + j].height = h
    for offset in offsets:
        is_result = mode == 'result' or offset == N_COLS
        for j, v in enumerate(values_meta, 1):
            pos = j + offset
            if count > 1:
                sheet.merge_cells(start_row=r, end_row=r + count - 1, start_column=pos, end_column=pos)
            bg = ('EEF4FA' if even else 'F9FBFE') if not is_result else ('EAF4F2' if even else 'F5FAF9')
            cc = put(
                sheet,
                r,
                pos,
                v,
                bg,
                '15394F',
                font if j == N_META else 10,
                j <= 2,
                'left' if j == N_META else 'center',
                top,
                name=name if j == N_META else 'Microsoft YaHei',
                vert='top' if sum(hts) > 260 and j == N_META else 'center',
            )
            if j == 3:
                note = note_source(m, d if is_result else None, parts if offset == N_COLS else None)
                if mode == 'result':
                    note = context_note(m, values_meta[1]) + '\n\n' + note
                comment(cc, note)
    for i, (g, a) in enumerate(pairs):
        values = annotations[i]
        excluded = bool(values and values[-1])
        bad = set()
        if mode == 'compare' and g:
            bad = set(details[i]['bad'])
            if 'code' in bad:
                if g.get('name'):
                    bad.add('name')
                if not g.get('code'):
                    bad.remove('code')
        if mode != 'result':
            row_cells(sheet, r + i, 0, g, False, even, top and i == 0, bad, excluded)
        if mode != 'gold':
            auxiliary = mode == 'compare' and a and a.get('split')
            row_cells(
                sheet, r + i, offsets[-1], None if auxiliary else a, True, even, top and i == 0, bad, excluded
            )
            if auxiliary:
                comment(
                    sheet.cell(r + i, N_COLS + N_META + 1),
                    '整句没有单列此项。本行核对参考'
                    + a['split']
                    + '补测。\n'
                    + brief(a)
                    + '\n独立运行号 '
                    + a['exec'],
                )
        for j, value in enumerate(values, FIRST_CHECK if mode == 'compare' else N_COLS + 1):
            bg, fg = ('E2E5EA', '515965') if excluded else cfill('', False, even, bool(bad and j in (FIRST_CHECK, FIRST_CHECK + 1)))
            cc = put(sheet, r + i, j, value, bg, fg, 10, j == FIRST_CHECK, 'left', top and i == 0)
            if mode == 'gold' and j == N_COLS + 1 and i == 0:
                comment(cc, context_note(m, values_meta[1]))
            if j == FIRST_CHECK + 2 and value:
                comment(cc, CONDITION_NOTE + '\n本行采用' + value)
    return r + count


def write(path, items, mode, actual=None, parts=None, review=None):
    if mode == 'result':
        review = None
    if review is not None:
        validate_review(review, items)
    wb = xl.Workbook()
    wb.remove(wb.active)
    wb.properties.creator = '项目组'
    wb.properties.title = path.stem
    bytab = defaultdict(list)
    for m in items:
        bytab[block_title(m)].append(m)
    counts = []
    for title, rows in bytab.items():
        if rows[0]['tab'] == 4:
            rows = sorted(rows, key=lambda x: (x['session'], x['seq']))
        ws = wb.create_sheet(title)
        r = grid(ws, mode, extended=review is not None)
        prev = None
        for j, m in enumerate(rows, 1):
            res = (actual or {}).get(m['mid'])
            extra = (parts or {}).get(m['mid'])
            details = score_message(m, res, extra, review) if mode == 'compare' else None
            pairs = [(x['gold'], x['actual']) for x in details] if details else pairs_for(mode, m, res, extra)
            group = group_key(m)
            r = emit(
                ws, r, m, res, pairs, mode, j % 2 == 0, prev != group and m['tab'] != 3, extra, review, details
            )
            prev = group
        counts.append((len(rows), r - 1 - (2 if mode == 'compare' else 1), len(ws.merged_cells.ranges)))
        ws.print_area = f'A1:{col(ws.max_column)}{r - 1}'
    if path.exists():
        raise FileExistsError('destination_exists')
    wb.save(path)
    wb.close()
    with ZipFile(path) as z:
        if z.testzip():
            raise ValueError('zip_check')
    print(
        mode,
        'tabs',
        len(counts),
        'messages',
        sum(x[0] for x in counts),
        'rows',
        sum(x[1] for x in counts),
        'merges',
        sum(x[2] for x in counts),
        flush=True,
    )


def export(kind, base, out):
    out.mkdir(mode=0o700, parents=True, exist_ok=True)
    terminal = kind == 'terminal'
    folder = 'termdata' if terminal else 'std'
    items = load(base / folder / 'data.jsonl')
    if not terminal:
        review = load_review(base / 'review.json', items)
        write(out / 'gold.xlsx', items, 'gold', review=review)
    res = project(items, base / ('term' if terminal else 'standard') / 'runs.sqlite')
    print('projected', len(res), flush=True)
    write(out / ('terminal.xlsx' if terminal else 'actual.xlsx'), items, 'result', res)
    if terminal:
        return
    parts = defaultdict(list)
    if (base / 'parts/runs.sqlite').is_file():
        fragments = load(base / 'partdata/data.jsonl')
        detail = project(fragments, base / 'parts/runs.sqlite')
        for x in fragments:
            parts[x['parent']].append(detail[x['mid']])
    write(out / 'compare.xlsx', items, 'compare', res, parts, review)


if __name__ == '__main__':
    sys.excepthook = report_failure
    p = argparse.ArgumentParser()
    p.add_argument('kind', choices=['standard', 'terminal'])
    p.add_argument('root', type=Path)
    p.add_argument('out', type=Path)
    a = p.parse_args()
    export(a.kind, a.root, a.out)
