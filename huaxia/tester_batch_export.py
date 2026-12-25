"""导出现券或资金的原始业务列、标注与实测并列表。文本按内联字符串保存。"""

from __future__ import annotations

import re
import xml.etree.ElementTree as ET
from copy import deepcopy
from io import BytesIO
from zipfile import ZIP_DEFLATED, ZipFile

from huaxia.money_fields import MONEY_DOMAIN, MONEY_HEADERS, MONEY_LABELS, MONEY_RATES
from huaxia.tester_batch_io import FUZZY_DOMAIN, template_bytes
from huaxia.terminal_messages import (
    DEAL_CHANGE_HEADERS, DEAL_CHANGE_SHEET, DEAL_RECEIPT_FIELDS, DEAL_RECEIPT_HEADERS, DEAL_RECEIPT_SHEET,
    SPOT_DEAL_FIELDS, TERMINAL_HEADERS, TERMINAL_KEYS,
)
from scripts.export_excel_results import NS, Workbook, colname
from scripts.spot_eval.bank_review import FEEDBACK_COLUMN
from scripts.spot_eval.fields import BATCH_FIELDS, MESSAGE_KEYS, make_context_note

_REL = 'http://schemas.openxmlformats.org/officeDocument/2006/relationships'
_COMMENT_TYPES = (
    '<Default Extension="vml" ContentType="application/vnd.openxmlformats-officedocument.vmlDrawing"/>'
    '<Override PartName="/xl/comments1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.comments+xml"/>'
)

_STATES = {
    'pending': '未开始',
    'running': '解析中',
    'done': '已完成',
    'failed': '失败',
    'skipped_after_error': '前序失败已跳过',
    'missing': '未解析',
}
_MAX_EXCEL_CELL_CHARS = 32_767
_FORMULA_PREFIX_CHARS = ('=', '@', '\t', '\r')
_PURE_NUMBER_RE = re.compile(r'^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$')
_BOOK_DASH_RE = re.compile(r'^--(?:\*)?/')


def _safe_excel_cell(value):
    if isinstance(value, str) and len(value) > _MAX_EXCEL_CELL_CHARS:
        return value[:_MAX_EXCEL_CELL_CHARS - 3] + '...'
    return value


def _needs_quote_prefix(value) -> bool:
    """识别可能被 Excel/WPS 解释为公式或 DDE 命令的文本前缀，排除纯数字与常见现券盘口 `--/`。"""
    if not isinstance(value, str) or not value:
        return False
    ch = value[0]
    if ch in _FORMULA_PREFIX_CHARS:
        return True
    if ch in ('+', '-'):
        stripped = value.strip()
        if _PURE_NUMBER_RE.fullmatch(stripped) or _BOOK_DASH_RE.match(stripped) or stripped in ('-', '--'):
            return False
        return True
    return False


def _with_quote_prefix_styles(xml: bytes | str) -> tuple[bytes, dict[int, int]]:
    """为所有基础单元格样式派生带 OOXML quotePrefix="1" 的防御样式，防公式注入且保持无损原文回读。"""
    ET.register_namespace('', NS)
    sheet = ET.fromstring(xml)
    xfs = sheet.find('{*}cellXfs')
    if xfs is None:
        return (xml.encode('utf-8') if isinstance(xml, str) else xml), {}
    base_count = len(xfs)
    qp_styles: dict[int, int] = {}
    for idx in range(base_count):
        cloned = deepcopy(xfs[idx])
        cloned.set('quotePrefix', '1')
        qp_styles[idx] = len(xfs)
        xfs.append(cloned)
    xfs.set('count', str(len(xfs)))
    return ET.tostring(sheet, encoding='utf-8', xml_declaration=True), qp_styles


def _cell_style(value, style: int, qp_styles: dict[int, int]) -> int:
    if _needs_quote_prefix(value):
        return qp_styles.get(style, style)
    return style
_RATES = {MONEY_LABELS[key] for key in MONEY_RATES}
_LABELS = {
    'pass': '一致',
    'fail': '不一致',
    'unlabeled': '未标注',
    'unparsed': '未解析',
    'excluded': '不计分',
    'passed': '一致',
    'failed': '不一致',
    'extra': '多出实测',
    'empty': '无核验字段',
}


def _money_styles(xml):
    """沿用现券交替底色和差异色。百分号只作后缀，百分数回读时不会放大百倍。"""
    sheet = ET.fromstring(xml)
    formats = sheet.find('{*}numFmts')
    xfs = sheet.find('{*}cellXfs')
    styles = {}
    next_id = max(int(node.get('numFmtId')) for node in formats) + 1
    for fractional, code in enumerate(('0"%"', '0.0#########"%"')):
        fmt_id = str(next_id + fractional)
        ET.SubElement(formats, f'{{{NS}}}numFmt', numFmtId=fmt_id, formatCode=code)
        for base in (5, 6, 17):
            style = deepcopy(xfs[base])
            style.set('numFmtId', fmt_id)
            styles[base, fractional] = len(xfs)
            xfs.append(style)
    for group in (formats, xfs):
        group.set('count', str(len(group)))
    return ET.tostring(sheet, encoding='utf-8', xml_declaration=True), styles


def _values(row, detail, gold, fields):
    if not gold:
        return [detail.get('actual', {}).get(h) for h in fields]
    check = detail.get('used', {})
    changed = detail.get('bad', [])
    verdict = (
        row['verdict'] if row['verdict'] in ('unlabeled', 'unparsed') else detail.get('status', row['verdict'])
    )
    if row['verdict'] == 'excluded' and not detail.get('gold') and not detail.get('reason'):
        verdict = 'empty'
    used = '  '.join(f'{h} {check[h]}' for h in fields if check.get(h) not in (None, ''))
    return [
        *(detail.get('gold', {}).get(h) for h in fields),
        detail.get('reason', ''),
        *(detail.get('actual', {}).get(h) for h in fields),
        _LABELS.get(verdict, '不计分'),
        '、'.join(changed),
        used,
        detail.get('source', ''),
    ]


def _ordered_rows(job):
    if hasattr(job, 'items'):
        # 页面按已关联、未标注、未解析分组，工作簿按源次序，避免回读时序号倒退误开会话。
        for item in job.items:
            yield item['mid'], job.rows[item['mid']]
        for key, row in job.rows.items():
            if row['state'] == 'missing':
                yield key, row
    else:
        yield from job.rows.items()


def _write_notes(book, column, notes):
    """标准 Excel 批注，用于回读会话、方向和校验。内容只含匿名编号、角色和摘要。"""
    book.writestr('xl/worksheets/_rels/sheet1.xml.rels',
                  '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
                  f'<Relationship Id="rId1" Type="{_REL}/comments" Target="../comments1.xml"/>'
                  f'<Relationship Id="rId2" Type="{_REL}/vmlDrawing" Target="../drawings/comments.vml"/>'
                  '</Relationships>')
    with book.open('xl/comments1.xml', 'w') as comments:
        comments.write((f'<comments xmlns="{NS}"><authors><author>跑批测试</author></authors><commentList>').encode())
        for row, note in notes:
            comments.write((f'<comment ref="{colname(column)}{row}" authorId="0">'
                            f'<text><t xml:space="preserve">{note}</t></text></comment>').encode())
        comments.write(b'</commentList></comments>')
    # Excel 2016 及以后仍通过 VML 指定传统单元格批注的锚点和大小。
    with book.open('xl/drawings/comments.vml', 'w') as shapes:
        shapes.write(b'<xml xmlns:v="urn:schemas-microsoft-com:vml" xmlns:o="urn:schemas-microsoft-com:office:office"'
                     b' xmlns:x="urn:schemas-microsoft-com:office:excel">'
                     b'<v:shapetype id="_x0000_t202" coordsize="21600,21600" o:spt="202" path="m,l,21600r21600,l21600,xe">'
                     b'<v:stroke joinstyle="miter"/><v:path gradientshapeok="t" o:connecttype="rect"/></v:shapetype>')
        for index, (row, _) in enumerate(notes, 1025):
            shapes.write((f'<v:shape id="_x0000_s{index}" type="#_x0000_t202" fillcolor="#ffffe1"'
                          ' style="position:absolute;width:254pt;height:78pt;visibility:hidden">'
                          '<v:textbox><div style="text-align:left"/></v:textbox>'
                          '<x:ClientData ObjectType="Note"><x:MoveWithCells/><x:SizeWithCells/>'
                          f'<x:Row>{row - 1}</x:Row><x:Column>{column - 1}</x:Column>'
                          '</x:ClientData></v:shape>').encode())
        shapes.write(b'</xml>')


def _deal_revision_rows(job):
    """仅导出本轮真正的修订，确认旧单不是第二次修改。"""
    fields = {'our_account_raw': '本方产品', 'counterparty_account_raw': '对方产品',
              'settlement_raw': '清算', 'clearing_time': '清算', 'exercise_flag': '行权类型',
              'volume_wan': '成交量（万）', 'counterparty_name': '对手机构',
              'buyer_raw': '买入方', 'seller_raw': '卖出方', 'net_price': '净价', 'full_price': '全价'}
    sources = {'raw': '原文', 'es': 'ES', 'review': '待核'}
    for key, row in _ordered_rows(job):
        seen = set()
        for change in job.deal_revisions.get(key, ()):
            if change.get('status') != 'modified':
                continue
            for op in change.get('operations') or ():
                field = op.get('field')
                ident = (change.get('deal_id'), change.get('version'), field, change.get('source_message_id'))
                if not field or ident in seen:
                    continue
                seen.add(ident)
                yield (
                    row['sheet'], row['row'], row['seq'], ident[0], change.get('base_version'),
                    ident[1], fields.get(field, field), op.get('old_value'), op.get('new_value'),
                    op.get('raw_token'), sources.get(op.get('match_source')), op.get('product_id'),
                    op.get('score'), ident[3], job.workflow_ids.get(key), job.run_ids.get(key),
                )


def _deal_receipt_rows(job):
    """逐笔展示工作流核对的原单快照，汇总回执可对应多笔已入账的成交。"""
    for key, row in _ordered_rows(job):
        for receipt in job.receipt_confirmations.get(key, ()):
            fields = receipt.get('fields') or {}
            yield (
                row['sheet'], row['row'], row['seq'], receipt.get('original_deal_id') or receipt['deal_id'],
                receipt.get('version'), receipt.get('leg_no'), receipt.get('inquiry_id'),
                receipt.get('trade_day'), receipt.get('trade_time'),
                *(fields.get(field) for field in DEAL_RECEIPT_FIELDS),
                '已核对原成交，不新增成交，未重复核量', receipt.get('original_source_message_id'),
                receipt.get('source_message_id'), job.workflow_ids.get(key), job.run_ids.get(key),
            )


def _write_deal_sheet(book, writer, sheet_id, headers, widths, rows, qp_styles=None):
    qp_map = qp_styles or {}
    with book.open(f'xl/worksheets/sheet{sheet_id}.xml', 'w') as sheet:
        def write(text):
            sheet.write(text.encode('utf-8'))

        def write_row(number, cells):
            write(f'<row r="{number}" ht="36" customHeight="1">')
            style = 4 if number == 1 else 5 + number % 2
            for col, value in enumerate(cells, 1):
                safe_val = _safe_excel_cell(value)
                eff_style = style if number == 1 else _cell_style(safe_val, style, qp_map)
                write(writer._cell(f'{colname(col)}{number}', safe_val, eff_style))
            write('</row>')

        write(f'<worksheet xmlns="{NS}"><sheetViews><sheetView workbookViewId="0">'
              '<pane xSplit="4" ySplit="1" topLeftCell="E2" activePane="bottomRight" state="frozen"/>'
              '</sheetView></sheetViews><cols>')
        for i, width in enumerate(widths, 1):
            write(f'<col min="{i}" max="{i}" width="{width}" customWidth="1"/>')
        write('</cols><sheetData>')
        write_row(1, headers)
        number = 1
        for number, cells in enumerate(rows, 2):
            write_row(number, cells)
        write(f'</sheetData><autoFilter ref="A1:{colname(len(headers))}{number}"/></worksheet>')


def export_fuzzy_batch(job, *, sink=None, export_mode=None):
    """导出模糊匹配跑批结果（原始 2 列或准确率 4 列）。全部文本经 inlineStr 写入，严禁公式或超链接。"""
    eff_mode = export_mode or getattr(job, 'mode', 'raw')
    if eff_mode not in ('raw', 'gold'):
        raise ValueError('导出格式仅支持 raw 或 gold')
    is_gold = eff_mode == 'gold'
    sheet_name = '模糊匹配准确率' if is_gold else '模糊匹配结果'
    headers = ['输入文本', '标注结果', '是否一致', '匹配结果'] if is_gold else ['输入文本', '匹配结果']
    widths = (52, 42, 16, 60) if is_gold else (58, 64)
    writer = Workbook(sheet_name)
    styles, qp_styles = _with_quote_prefix_styles(writer._styles())
    out_sink = sink if sink is not None else BytesIO()
    pkg_rel = 'http://schemas.openxmlformats.org/package/2006/relationships'
    xlsx_ct = 'application/vnd.openxmlformats-officedocument.spreadsheetml'
    with ZipFile(out_sink, 'w', compression=ZIP_DEFLATED) as book:
        book.writestr(
            '[Content_Types].xml',
            f'<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            '<Default Extension="xml" ContentType="application/xml"/>'
            f'<Override PartName="/xl/workbook.xml" ContentType="{xlsx_ct}.sheet.main+xml"/>'
            f'<Override PartName="/xl/worksheets/sheet1.xml" ContentType="{xlsx_ct}.worksheet+xml"/>'
            f'<Override PartName="/xl/styles.xml" ContentType="{xlsx_ct}.styles+xml"/>'
            '</Types>',
        )
        book.writestr(
            '_rels/.rels',
            f'<Relationships xmlns="{pkg_rel}">'
            f'<Relationship Id="rId1" Type="{_REL}/officeDocument" Target="xl/workbook.xml"/>'
            '</Relationships>',
        )
        book.writestr(
            'xl/workbook.xml',
            f'<workbook xmlns="{NS}" xmlns:r="{_REL}">'
            f'<sheets><sheet name="{sheet_name}" sheetId="1" r:id="rId1"/></sheets></workbook>',
        )
        book.writestr(
            'xl/_rels/workbook.xml.rels',
            f'<Relationships xmlns="{pkg_rel}">'
            f'<Relationship Id="rId1" Type="{_REL}/worksheet" Target="worksheets/sheet1.xml"/>'
            f'<Relationship Id="rId2" Type="{_REL}/styles" Target="styles.xml"/>'
            '</Relationships>',
        )
        book.writestr('xl/styles.xml', styles)
        with book.open('xl/worksheets/sheet1.xml', 'w') as sheet:
            def output(text):
                sheet.write(text.encode('utf-8'))

            output(
                f'<worksheet xmlns="{NS}"><sheetViews><sheetView workbookViewId="0">'
                '<pane ySplit="1" topLeftCell="A2" state="frozen"/>'
                '</sheetView></sheetViews><cols>'
            )
            for col_idx, width in enumerate(widths, 1):
                output(f'<col min="{col_idx}" max="{col_idx}" width="{width}" customWidth="1"/>')
            output('</cols><sheetData><row r="1" ht="34" customHeight="1">')
            for col_idx, header in enumerate(headers, 1):
                output(writer._cell(f'{colname(col_idx)}1', _safe_excel_cell(str(header)), 4))
            output('</row>')
            r = 2
            for index, (_key, row) in enumerate(_ordered_rows(job)):
                state = row.get('state')
                if not is_gold and state == 'missing':
                    continue
                text_val = '' if row.get('text') is None else str(row.get('text'))
                matched_val = '' if row.get('matched_text') is None else str(row.get('matched_text'))
                base_style = 5 + index % 2
                if is_gold:
                    gold_val = '' if row.get('gold_text') is None else str(row.get('gold_text'))
                    verdict = row.get('verdict')
                    if verdict == 'pass':
                        status_text, status_style = '一致', 15
                    elif verdict == 'unlabeled':
                        status_text, status_style = '未标注', base_style
                    elif state == 'missing':
                        status_text, status_style = '未解析', base_style
                    else:
                        status_text, status_style = '不一致', 17
                    cells = [
                        (text_val, base_style),
                        (gold_val, base_style),
                        (status_text, status_style),
                        (matched_val, base_style),
                    ]
                else:
                    cells = [
                        (text_val, base_style),
                        (matched_val, base_style),
                    ]
                height = min(405, max(28, 21 * (1 + text_val.count('\n') + len(text_val) // 40) + 12))
                output(f'<row r="{r}" ht="{height}" customHeight="1">')
                for col_idx, (val, style) in enumerate(cells, 1):
                    safe_val = _safe_excel_cell(str(val))
                    output(writer._cell(f'{colname(col_idx)}{r}', safe_val, _cell_style(safe_val, style, qp_styles)))
                output('</row>')
                r += 1
            output('</sheetData></worksheet>')
    return None if sink is not None else out_sink.getvalue()


def export_batch(job, *, sink=None, export_mode=None):
    """保留明细次序、重复次数和两侧未匹配行。按原始消息合并收发双方等元数据；传入 `sink` 时流式写入文件并返回 None。"""
    if getattr(job, 'domain', '') == FUZZY_DOMAIN:
        return export_fuzzy_batch(job, sink=sink, export_mode=export_mode)
    if export_mode is not None and export_mode not in ('raw', 'gold'):
        raise ValueError('导出格式仅支持 raw 或 gold')
    gold = (export_mode or job.mode) == 'gold'
    domain = getattr(job, 'domain', 'spot_bond')
    money = domain == MONEY_DOMAIN
    headers = list(MONEY_HEADERS if money else BATCH_FIELDS)
    fields = headers[len(MESSAGE_KEYS):]
    terminal = bool(next(iter(getattr(job, 'items', ())), {}).get('terminal'))
    raw_keys = TERMINAL_KEYS if terminal else MESSAGE_KEYS
    if terminal:
        headers = [*TERMINAL_HEADERS, *fields]
    if gold:
        headers += [
            '行方标注复核',
            *('实测' + h for h in fields),
            '核对状态',
            '差异字段',
            '核对取值',
            '核对来源',
        ]
    if terminal:
        if not money:
            headers.extend(SPOT_DEAL_FIELDS.values())
        headers.extend(('会话标识', '会话内序号', '工作流编号', '运行编号'))
    headers += ['解析状态', '耗时（毫秒）', '失败原因', '来源工作表', '来源行']
    extra_columns = []
    if money:
        headers.append('风险标记')
        for key, label in (
            ('group', '会话'), ('reply_seq', '引用序号'), ('reply_slot', '引用档位'),
            ('sender_role', '发送方角色'), ('receiver_role', '接收方角色'),
        ):
            if any(key in row for row in job.rows.values()):
                extra_columns.append(key)
                headers.append(label)
    for key, label in (('our_org', '本方机构'), ('sender_org', '发送方机构'), ('receiver_org', '接收方机构')):
        if any(row.get(key) for row in job.rows.values()):
            extra_columns.append(key)
            headers.append(label)
    bank = gold and not money and any(row.get('bank_review') for row in job.rows.values())
    feedback = bank and any(row.get('bank_input') for row in job.rows.values())
    mixed = feedback and any(not row.get('bank_input') for row in job.rows.values())
    if feedback:
        headers.append(FEEDBACK_COLUMN)
        if mixed:
            headers.append('行方核对范围')
    if bank:
        headers.extend(('行方判定', '行方分类', '复跑结论', '复跑差异字段', '行方核对依据'))
    writer = Workbook('资金测试' if money else '现券测试')
    widths = {
        '工作流编号': 42, '运行编号': 42, '本方机构': 26, '对方机构': 30, '对方姓名|昵称': 22,
        '本方产品': 35, '对方产品': 35, '买入方': 35, '卖出方': 35, '会话标识': 28,
        '发送方': 20,
        '接收方': 20,
        '序号': 10,
        '消息时间': 32,
        '消息内容': 75,
        '核对取值': 60,
        '失败原因': 40,
        '行方标注复核': 50,
        FEEDBACK_COLUMN: 48,
        '行方分类': 23,
        '复跑差异字段': 26,
        '行方核对依据': 46,
        '核对来源': 34,
        '差异字段': 25,
        '证券简称': 24,
        '实测证券简称': 24,
        '债券简称': 24,
        '实测债券简称': 24,
        '押券要求': 32,
        '实测押券要求': 32,
        '风险标记': 48,
        '账户分配明细': 58,
    }
    out_sink = sink if sink is not None else BytesIO()
    inputs = {} if terminal else {m['mid']: m for m in getattr(job, 'items', ()) if m.get('session') and m.get('direction')}
    note_column = len(BATCH_FIELDS) + 1 if gold and not money else 3
    notes = []
    base_styles, percent = _money_styles(writer._styles()) if money else (writer._styles(), {})
    styles, qp_styles = _with_quote_prefix_styles(base_styles)
    auxiliary = []
    if not money and getattr(job, 'deal_revisions', None):
        auxiliary.append((DEAL_CHANGE_SHEET, DEAL_CHANGE_HEADERS,
                          (22, 12, 14, 27, 12, 13, 22, 36, 36, 30, 15, 26, 14, 42, 44, 44), _deal_revision_rows(job)))
    if not money and getattr(job, 'receipt_confirmations', None):
        receipt_widths = {'成交编号': 27, '询价编号': 27, '成交时间': 32, '清算时间': 30,
                          '核对说明': 42, '原成交消息编号': 42, '回执消息编号': 42, '对手机构': 32}
        auxiliary.append((DEAL_RECEIPT_SHEET, DEAL_RECEIPT_HEADERS,
                          tuple(receipt_widths.get(h, widths.get(h, 19)) for h in DEAL_RECEIPT_HEADERS),
                          _deal_receipt_rows(job)))
    with ZipFile(out_sink, 'w', compression=ZIP_DEFLATED) as book, ZipFile(BytesIO(template_bytes('gold', domain=domain))) as shell:
        for path in shell.namelist():
            if path == 'xl/styles.xml':
                book.writestr(path, styles)
            elif path == '[Content_Types].xml':
                additions = _COMMENT_TYPES if inputs else ''
                for sheet_id, _ in enumerate(auxiliary, 2):
                    additions += (f'<Override PartName="/xl/worksheets/sheet{sheet_id}.xml" '
                                  'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>')
                book.writestr(path, shell.read(path).replace(b'</Types>', additions.encode() + b'</Types>'))
            elif auxiliary and path == 'xl/workbook.xml':
                addition = ''.join(f'<sheet name="{tab[0]}" sheetId="{i}" r:id="rId{i + 1}"/>'
                                   for i, tab in enumerate(auxiliary, 2))
                book.writestr(path, shell.read(path).replace(b'</sheets>', addition.encode() + b'</sheets>'))
            elif auxiliary and path == 'xl/_rels/workbook.xml.rels':
                addition = ''.join(f'<Relationship Id="rId{i + 1}" Type="{_REL}/worksheet" Target="worksheets/sheet{i}.xml"/>'
                                   for i, _ in enumerate(auxiliary, 2))
                book.writestr(path, shell.read(path).replace(b'</Relationships>', addition.encode() + b'</Relationships>'))
            elif path != 'xl/worksheets/sheet1.xml':
                book.writestr(path, shell.read(path))
        with book.open('xl/worksheets/sheet1.xml', 'w') as sheet:

            def output(text):
                sheet.write(text.encode('utf8'))

            output(
                f'<worksheet xmlns="{NS}"><sheetViews><sheetView workbookViewId="0">'
                '<pane xSplit="2" ySplit="1" topLeftCell="C2" activePane="bottomRight" state="frozen"/>'
                '</sheetView></sheetViews><cols>'
            )
            for c, h in enumerate(headers, 1):
                output(f'<col min="{c}" max="{c}" width="{widths.get(h, 19)}" customWidth="1"/>')
            output('</cols><sheetData><row r="1" ht="34" customHeight="1">')
            for c, h in enumerate(headers, 1):
                output(writer._cell(colname(c) + '1', h, 4))
            output('</row>')
            merges = []
            r = 2
            for index, (key, row) in enumerate(_ordered_rows(job)):
                if not gold and row.get('state') == 'missing':
                    continue
                records = job.details.get(key) or [{}]
                if key in inputs:
                    src = inputs[key]
                    notes.append((r, make_context_note(src['session'], src['direction'], row['sender'],
                                                       row['seq'], row['text'], receiver=row.get('receiver') or '')))
                if len(records) > 1:
                    merges.extend(f'<mergeCell ref="{c}{r}:{c}{r + len(records) - 1}"/>' for c in ('ABCDEFGH' if terminal else 'ABCDE'))
                for offset, detail in enumerate(records):
                    cells = [row.get(k) for k in raw_keys] if not offset else [None] * len(raw_keys)
                    cells.extend(_values(row, detail, gold, fields))
                    if terminal:
                        if not money:
                            cells.extend((detail.get('actual') or {}).get(h) for h in SPOT_DEAL_FIELDS.values())
                        cells.extend((row.get('session'), row.get('seq'), getattr(job, 'workflow_ids', {}).get(key, ''),
                                      getattr(job, 'run_ids', {}).get(key, '')))
                    cells.extend(
                        [
                            _STATES.get(row['state'], str(row.get('state') or '')),
                            None if row['seconds'] is None else round(1000 * row['seconds'], 3),
                            row['error'] if money or not row.get('warning') else
                            ' / '.join(filter(None, (row['error'], '匹配提示 · ' + row['warning']))),
                            row['sheet'],
                            row['row'],
                        ]
                    )
                    if money:
                        cells.append(' / '.join(filter(None, (
                            row.get('warning'), row.get('label_warning'), detail.get('actual', {}).get('_risk')
                        ))))
                    cells.extend(None if offset else row.get(key) for key in extra_columns)
                    if feedback:
                        cells.append(detail.get('bank_feedback'))
                        if mixed:
                            cells.append(None if offset else ('三类' if row.get('bank_input') else '普通'))
                    if bank:
                        review = row.get('bank_review')
                        # 按原消息核验，续档只保留原始反馈，不重复计入结论。
                        if review and not offset:
                            verdict = {'passed': '计正确', 'failed': '计错', 'unparsed': '未解析'}[review['status']]
                            cells.extend((verdict, review['category'], review['replay'],
                                          '、'.join(review['observed_bad']), review['basis']))
                        else:
                            cells.extend([None] * 5)
                    height = min(
                        405,
                        max(60, 21 * (1 + row['text'].count('\n') + len(row['text']) // 40) // len(records) + 22),
                    )
                    output(f'<row r="{r}" ht="{height}" customHeight="1">')
                    for j, (h, value) in enumerate(zip(headers, cells, strict=True), 1):
                        name = h.removeprefix('实测')
                        bad = detail.get('bad', [])
                        diff = (name in bad or (name in ('证券简称', '证券代码') and '证券代码或简称' in bad)
                                or (name in ('债券简称', '债券代码') and '债券代码或简称' in bad))
                        style = 17 if diff or value == '不一致' else 15 if value == '一致' else 5 + index % 2
                        if h == '行方判定' and value in ('计错', '计正确'):
                            style = 17 if value == '计错' else 15
                        if h == '复跑结论' and value in ('已符合', '仍有差异', '解析失败'):
                            style = 15 if value == '已符合' else 17
                        if money and name in _RATES:
                            if isinstance(value, str) and len(value) <= 15 and re.fullmatch(
                                r'[+-]?(?:\d+(?:\.\d*)?|\.\d+)', value.strip()
                            ):
                                value = float(value)
                            if type(value) in (int, float):
                                style = percent[style, value % 1 != 0]
                        safe_val = _safe_excel_cell(value)
                        output(writer._cell(f'{colname(j)}{r}', safe_val, _cell_style(safe_val, style, qp_styles)))
                    output('</row>')
                    r += 1
            output('</sheetData>')
            if merges:
                output(f'<mergeCells count="{len(merges)}">' + ''.join(merges) + '</mergeCells>')
            if notes:
                output(f'<legacyDrawing xmlns:r="{_REL}" r:id="rId2"/>')
            output('</worksheet>')
        if notes:
            _write_notes(book, note_column, notes)
        for sheet_id, (_, head, sizes, entries) in enumerate(auxiliary, 2):
            _write_deal_sheet(book, writer, sheet_id, head, sizes, entries, qp_styles=qp_styles)
    return None if sink is not None else out_sink.getvalue()
