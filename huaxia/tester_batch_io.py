"""现券与资金跑批的工作簿导入、空模板与消息关联，不调用解析器。"""

from __future__ import annotations

import posixpath
import re
import xml.etree.ElementTree as ET
from collections import defaultdict, deque
from datetime import datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from io import BytesIO
from itertools import chain
from zipfile import ZIP_DEFLATED, BadZipFile, ZipFile
from zlib import error as ZlibError

from huaxia.identity import (
    classify_institution_tier, is_own_bot_name, is_own_bot_uin, is_own_trader_name, is_own_trader_uin,
)
from huaxia.money_fields import MONEY_AMOUNTS, MONEY_DOMAIN, MONEY_HEADERS, MONEY_KEYS, MONEY_RATES
from huaxia.tester_xls import is_percent_format
from huaxia.terminal_messages import (
    DEAL_CHANGE_HEADERS, DEAL_CHANGE_SHEET, DEAL_RECEIPT_HEADERS, DEAL_RECEIPT_SHEET,
    TERMINAL_HEADERS, TERMINAL_KEYS, direction_for_role, is_terminal_header, legacy_playback_messages,
    order_terminal_items, attach_previous_private_messages, order_plain_five_items, parse_terminal_header,
    playback_message,
)
from scripts.export_excel_results import Workbook
from scripts.spot_eval.bank_review import FEEDBACK_COLUMN, FEEDBACK_SHEET
from scripts.spot_eval.continuation import reoffer_references
from scripts.spot_eval.fields import FIELDS as HEADERS
from scripts.spot_eval.fields import BATCH_FIELDS, BATCH_KEYS, KEYS, MESSAGE_KEYS, read_context_note

MAX_BYTES = 16 * 1024 * 1024
MAX_ROWS = 50_000
MAX_COLS = 128
_MAX_INFLATED = 192 * 1024 * 1024
_MAX_CHARS = 64 * 1024 * 1024
_MAX_RECORD_TEXT_CHARS = 128 * 1024
_MAX_RECORD_XML_BYTES = 1024 * 1024
_LOCAL = timezone(timedelta(hours=8))

_OPTIONAL = {'发送时间': 'time', '行方标注复核': 'reason', '会话': 'group', '本方身份': 'trader', '收发方向': 'direction',
             '发送方机构': 'sender_org', '接收方机构': 'receiver_org'}
_NAMES = {h.casefold(): k for h, k in zip(BATCH_FIELDS, BATCH_KEYS, strict=True)} | _OPTIONAL | {
    '证券名称': 'name', FEEDBACK_COLUMN: 'bank_feedback', '行方核对范围': 'bank_scope',
}
_GOLD = (*KEYS[4:], 'reason')
_MONEY_NAMES = {h.casefold(): k for h, k in zip(MONEY_HEADERS, MONEY_KEYS, strict=True)} | {
    '发送时间': 'time', '行方标注复核': 'reason', '会话': 'group', '折扣（百分比）': 'discount', '折扣(%)': 'discount',
    '引用序号': 'reply_seq', '引用档位': 'reply_slot',
    '发送方角色': 'sender_role', '接收方角色': 'receiver_role', '收发方向': 'direction',
    '发送方机构': 'sender_org', '接收方机构': 'receiver_org', '本方身份': 'trader',
    '身份来源': 'identity_source', '身份来源行': 'identity_row', '原件消息行': 'identity_row',
    '身份核验': 'identity_note',
}
_MONEY_ROLES = ('我方', '对方')
_MONEY_GOLD = (*MONEY_KEYS[len(MESSAGE_KEYS):], 'reason')
_ALL_GOLD_KEYS = frozenset((*_GOLD, *_MONEY_GOLD, 'bank_feedback', 'bank_scope'))
_ALL_GOLD_ALIASES = frozenset(
    h for h, key in chain(_NAMES.items(), _MONEY_NAMES.items()) if key in _ALL_GOLD_KEYS
)
_FUZZY_GOLD_HEADER_ALIASES = ('匹配结果', '标注结果', '预期结果', '期望结果', '标准结果', '标注')
_PERCENT_HEADERS = frozenset(h for h, key in _MONEY_NAMES.items() if key in MONEY_RATES)

_MAIN = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'
_DOC = 'http://schemas.openxmlformats.org/officeDocument/2006/relationships'
_PKG = 'http://schemas.openxmlformats.org/package/2006/relationships'
_XLSX = 'application/vnd.openxmlformats-officedocument.spreadsheetml'
_SIZE_ERROR = 'Excel 内容过大，请拆分后再导入'
_UNSAFE = '工作簿含宏或外部链接，请移除后再导入'

FUZZY_DOMAIN = 'es_fuzzy'
FUZZY_RAW_HEADERS = ('输入文本',)
FUZZY_GOLD_HEADERS = ('输入文本', '匹配结果')


class _Invalid(ValueError):
    """仅向前端传递固定提示与文件内的位置。"""


def _location(tab, row, message):
    return _Invalid(f'第 {tab + 1} 个工作表第 {row} 行：{message}')


def _money_hints(mode, time_header='消息时间'):
    # 填表提示与可选列表不占用示例行，不阻止粘贴已支持的别名。
    entries = [
        ('A', '发送方', '可填角色或原始姓名。使用姓名时请配置本方交易员并填写接收方，也可在表尾补收发方向。', '我方,对方'),
        ('B', '接收方', '与发送方角色相对。使用姓名时填原件中的接收人。', '对方,我方'),
        ('C', '序号', '留空自动递增。相同会话内序号重置时开启新案例。', ''),
        ('D', time_header, '可填日期和时分秒。留空时沿用同一会话上一条时间。', ''),
        ('E', '消息内容', '保留原文。同一消息有多档时，紧随其后的明细行留空 A 至 E 列。', ''),
    ]
    if mode == 'gold':
        entries += [
            ('F', '意图', '独立发布显示为行情，针对具体询价的回复显示为询价。只填意图不计分。', '行情,询价,成交,验券,对券'),
            ('G', '交易方向', '按我方视角填写。', '借,出'),
            ('H', '回购方向', '按我方视角填写。', '正回购,逆回购'),
            ('JLN', '利率', '例如 1.65 表示 1.65%。也可使用 Excel 百分比格式。', ''),
            ('KMO', '数量', '单位为万元。', ''),
            ('T', '债券代码', '保留前导零和交易场所，例如 2120072.IB。', ''),
            ('V', '是否可质押', '也可填合格、不合格等同义值。', '通过,不通过'),
            ('W', '折扣', '例如 95 表示 95%。也可使用 Excel 百分比格式。', ''),
        ]
    out = [f'<dataValidations count="{len(entries)}">']
    for columns, title, prompt, options in entries:
        cells = ' '.join(f'{c}2:{c}1048576' for c in columns)
        kind = 'list' if options else 'none'
        out.append(f'<dataValidation type="{kind}" allowBlank="1" showInputMessage="1" '
                   f'showErrorMessage="0" promptTitle="{title}" prompt="{prompt}" sqref="{cells}">')
        if options:
            out.append(f'<formula1>"{options}"</formula1>')
        out.append('</dataValidation>')
    return ''.join(out) + '</dataValidations>'


def _terminal_hints():
    return """<dataValidations count="2">
    <dataValidation type="list" allowBlank="0" showInputMessage="1" showErrorMessage="0"
      promptTitle="消息角色" prompt="发送表示姓名列的本方发出，接收表示对方发来。收发时请勿交换两列姓名。" sqref="A2:A1048576">
        <formula1>"发送,接收"</formula1>
    </dataValidation>
    <dataValidation type="none" allowBlank="0" showInputMessage="1" promptTitle="消息时间"
      prompt="填写完整日期和时分秒，跨会话从旧到新，同一时刻按原表和行号排序。" sqref="G2:G1048576"/>
    </dataValidations>"""


def fuzzy_template_bytes(mode: str = 'raw') -> bytes:
    if mode not in ('raw', 'gold'):
        raise ValueError('请选择原始或带标注模板')
    sheet_name = '模糊匹配跑批'
    headers = FUZZY_RAW_HEADERS if mode == 'raw' else FUZZY_GOLD_HEADERS
    widths = (68,) if mode == 'raw' else (58, 48)
    cells = ''.join(
        f'<c r="{chr(65 + i)}1" s="1" t="inlineStr"><is><t>{header}</t></is></c>'
        for i, header in enumerate(headers)
    )
    columns = ''.join(
        f'<col min="{i}" max="{i}" width="{width}" customWidth="1" style="1"/>'
        for i, width in enumerate(widths, 1)
    )
    content = BytesIO()
    with ZipFile(content, 'w', compression=ZIP_DEFLATED) as archive:
        archive.writestr(
            '[Content_Types].xml',
            f'''<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
            <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
            <Default Extension="xml" ContentType="application/xml"/>
            <Override PartName="/xl/workbook.xml" ContentType="{_XLSX}.sheet.main+xml"/>
            <Override PartName="/xl/worksheets/sheet1.xml" ContentType="{_XLSX}.worksheet+xml"/>
            <Override PartName="/xl/styles.xml" ContentType="{_XLSX}.styles+xml"/>
            </Types>''',
        )
        archive.writestr(
            '_rels/.rels',
            f'''<Relationships xmlns="{_PKG}">
            <Relationship Id="rId1" Type="{_DOC}/officeDocument" Target="xl/workbook.xml"/>
            </Relationships>''',
        )
        archive.writestr(
            'xl/workbook.xml',
            f'''<workbook xmlns="{_MAIN}" xmlns:r="{_DOC}">
            <sheets><sheet name="{sheet_name}" sheetId="1" r:id="rId1"/></sheets></workbook>''',
        )
        archive.writestr(
            'xl/_rels/workbook.xml.rels',
            f'''<Relationships xmlns="{_PKG}">
            <Relationship Id="rId1" Type="{_DOC}/worksheet" Target="worksheets/sheet1.xml"/>
            <Relationship Id="rId2" Type="{_DOC}/styles" Target="styles.xml"/>
            </Relationships>''',
        )
        archive.writestr(
            'xl/styles.xml',
            f'''<styleSheet xmlns="{_MAIN}">
            <fonts count="1"><font><sz val="11"/><name val="Calibri"/></font></fonts>
            <fills count="2"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill></fills>
            <borders count="1"><border/></borders>
            <cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>
            <cellXfs count="2"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>
            <xf numFmtId="49" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/></cellXfs>
            <cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles></styleSheet>''',
        )
        archive.writestr(
            'xl/worksheets/sheet1.xml',
            f'''<worksheet xmlns="{_MAIN}">
            <sheetViews><sheetView workbookViewId="0"><pane ySplit="1" topLeftCell="A2" state="frozen"/></sheetView></sheetViews>
            <cols>{columns}</cols><sheetData><row r="1">{cells}</row></sheetData></worksheet>''',
        )
    return content.getvalue()


def template_bytes(mode: str, *, domain: str = 'spot_bond', layout: str = 'legacy',
                   legacy_time_header: str = '消息时间') -> bytes:
    if mode not in ('raw', 'gold'):
        raise ValueError('请选择原始或带标注模板')
    if domain == FUZZY_DOMAIN:
        return fuzzy_template_bytes(mode)
    if domain == MONEY_DOMAIN:
        sheet_name, headers = '资金跑批', MONEY_HEADERS
        widths = (14, 14, 10, 26, 58, 13, 14, 14, 12, 14, 14, 14, 14, 14, 14, 24, 24, 16, 26, 21, 24, 16, 15)
        text_cols = (1, 2, 5, 9, 16, 17, 18, 19, 20, 21)
    elif domain == 'spot_bond':
        sheet_name, headers = '现券跑批', BATCH_FIELDS
        widths = (19, 19, 9, 24, 52, 15, 18, 22, 14, 14, 14, 14, 14, 14, 14, 14, 18, 22)
        text_cols = (1, 2, 5, 7, 17)
    else:
        raise ValueError('跑批类型无效')
    if mode == 'raw':
        headers = headers[:len(MESSAGE_KEYS)]
    if layout not in ('terminal', 'legacy'):
        raise ValueError('未知的模板版本')
    terminal = layout == 'terminal'
    if terminal:
        headers = (*TERMINAL_HEADERS, *headers[len(MESSAGE_KEYS):])
        widths = (14, 18, 19, 22, 21, 29, 27, 64, *widths[len(MESSAGE_KEYS):])
        text_cols = (1, 2, 3, 4, 5, 6, 8, *(col + 3 for col in text_cols if col > len(MESSAGE_KEYS)))
    elif mode == 'raw':
        if legacy_time_header not in ('发送时间', '消息时间'):
            raise ValueError('时间列须为发送时间或消息时间')
        headers = (*headers[:3], legacy_time_header, *headers[4:])
    money = domain == MONEY_DOMAIN
    heading = ' s="4"' if money else ''
    text_style = 13 if money else 1
    height = ' ht="28" customHeight="1"' if money else ''
    hints = _terminal_hints() if terminal else _money_hints(mode, headers[3]) if money else ''
    cells = ''.join(
        f'<c r="{chr(65 + i)}1"{heading} t="inlineStr"><is><t>{header}</t></is></c>'
        for i, header in enumerate(headers)
    )
    columns = ''.join(
        f'<col min="{i}" max="{i}" width="{width}" customWidth="1" style="{text_style if i in text_cols else 0}"/>'
        for i, width in enumerate(widths[:len(headers)], 1)
    )
    content = BytesIO()
    with ZipFile(content, 'w', compression=ZIP_DEFLATED) as archive:
        archive.writestr(
            '[Content_Types].xml',
            f'''<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
            <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
            <Default Extension="xml" ContentType="application/xml"/>
            <Override PartName="/xl/workbook.xml" ContentType="{_XLSX}.sheet.main+xml"/>
            <Override PartName="/xl/worksheets/sheet1.xml" ContentType="{_XLSX}.worksheet+xml"/>
            <Override PartName="/xl/styles.xml" ContentType="{_XLSX}.styles+xml"/>
            </Types>''',
        )
        archive.writestr(
            '_rels/.rels',
            f'''<Relationships xmlns="{_PKG}">
            <Relationship Id="rId1" Type="{_DOC}/officeDocument" Target="xl/workbook.xml"/>
            </Relationships>''',
        )
        archive.writestr(
            'xl/workbook.xml',
            f'''<workbook xmlns="{_MAIN}" xmlns:r="{_DOC}">
            <sheets><sheet name="{sheet_name}" sheetId="1" r:id="rId1"/></sheets></workbook>''',
        )
        archive.writestr(
            'xl/_rels/workbook.xml.rels',
            f'''<Relationships xmlns="{_PKG}">
            <Relationship Id="rId1" Type="{_DOC}/worksheet" Target="worksheets/sheet1.xml"/>
            <Relationship Id="rId2" Type="{_DOC}/styles" Target="styles.xml"/>
            </Relationships>''',
        )
        archive.writestr(
            'xl/styles.xml',
            Workbook(sheet_name)._styles() if money else f'''<styleSheet xmlns="{_MAIN}">
            <fonts count="1"><font><sz val="11"/><name val="Calibri"/></font></fonts>
            <fills count="2"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill></fills>
            <borders count="1"><border/></borders>
            <cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>
            <cellXfs count="2"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>
            <xf numFmtId="49" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/></cellXfs>
            <cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles></styleSheet>''',
        )
        archive.writestr(
            'xl/worksheets/sheet1.xml',
            f'''<worksheet xmlns="{_MAIN}">
            <sheetViews><sheetView workbookViewId="0"><pane xSplit="2" ySplit="1" topLeftCell="C2" state="frozen"/></sheetView></sheetViews>
            <cols>{columns}</cols><sheetData><row r="1"{height}>{cells}</row></sheetData>{hints}</worksheet>''',
        )
    return content.getvalue()


class _InflateBudget:
    """整本工作簿共享的实测解压字节预算，防止多个部件各自贴着单文件上限叠加放大。"""

    __slots__ = ('limit', 'used')

    def __init__(self, limit=_MAX_INFLATED):
        self.limit = int(limit)
        self.used = 0

    def charge(self, n):
        self.used += n
        if self.used > self.limit:
            raise _Invalid(_SIZE_ERROR)


def _attach_budget(archive, limit=_MAX_INFLATED):
    budget = _InflateBudget(limit)
    archive._hx_inflate_budget = budget
    return budget


def _chunks(archive, path, *, max_bytes=_MAX_INFLATED):
    total = 0
    budget = getattr(archive, '_hx_inflate_budget', None)
    with archive.open(path) as source:
        tail = b''
        while chunk := source.read(65536):
            total += len(chunk)
            if total > max_bytes:
                raise _Invalid(_SIZE_ERROR)
            if budget is not None:
                budget.charge(len(chunk))
            window = tail + chunk
            if b'<!DOCTYPE' in window or b'<!ENTITY' in window or b'\x00' in window:
                raise _Invalid('工作簿包含不支持的 XML 内容')
            tail = chunk[-8:]
            yield chunk


def _xml(archive, path):
    if archive.getinfo(path).file_size > 8 * 1024 * 1024:
        raise _Invalid(_SIZE_ERROR)
    return ET.fromstring(b''.join(_chunks(archive, path, max_bytes=8 * 1024 * 1024)))


def _records(archive, path, name):
    # 分块读取，每次只保留一行、一个共享字符串或一条批注；同时硬上限总 XML 节点数和单条记录文本长度。
    parser = ET.XMLPullParser(('start', 'end'))
    stack = []
    record = None
    nodes = 0
    total_nodes = 0
    record_chars = 0
    record_bytes = 0
    tag = f'{{{_MAIN}}}{name}'
    collection = {'row': 'sheetData', 'si': 'sst', 'comment': 'commentList'}[name]
    parent = f'{{{_MAIN}}}{collection}'
    for chunk in _chunks(archive, path):
        if record is not None:
            record_bytes += len(chunk)
            if record_bytes > _MAX_RECORD_XML_BYTES:
                raise _Invalid('RECORD_TEXT_TOO_LARGE')
        parser.feed(chunk)
        for event, element in parser.read_events():
            if event == 'start':
                total_nodes += 1
                if total_nodes > 8_000_000 or len(stack) >= 128:
                    raise _Invalid(_SIZE_ERROR)
                if element.tag == tag:
                    if record is not None or not stack or stack[-1].tag != parent:
                        raise _Invalid('工作簿的行或文本结构无效')
                    record, nodes, record_chars, record_bytes = element, 0, 0, 0
                if record is not None:
                    nodes += 1
                    if nodes > 65536:
                        raise _Invalid(_SIZE_ERROR)
                stack.append(element)
            else:
                stack.pop()
                if record is not None:
                    if element.text:
                        record_chars += len(element.text)
                    if element is not record and element.tail:
                        record_chars += len(element.tail)
                    if record_chars > _MAX_RECORD_TEXT_CHARS:
                        raise _Invalid('RECORD_TEXT_TOO_LARGE')
                if element is record:
                    yield element
                    record = None
                    record_chars = 0
                    record_bytes = 0
                if record is None:
                    element.clear()
                    if stack:
                        stack[-1].clear()
    parser.close()


def _workbook(archive):
    entries = archive.infolist()
    names = {entry.filename.casefold() for entry in entries}
    if len(entries) > 4096 or sum(entry.file_size for entry in entries) > _MAX_INFLATED:
        raise _Invalid(_SIZE_ERROR)
    if len(names) != len(entries) or min(entry.header_offset for entry in entries) != 0:
        raise _Invalid('请一次上传一份完整的 Excel 工作簿')
    if any(entry.flag_bits & 1 or entry.compress_type not in (0, ZIP_DEFLATED) for entry in entries):
        raise _Invalid('不支持加密或特殊压缩的工作簿')
    if any(
        'vbaproject' in name or name.startswith(('xl/externallinks/', 'xl/macrosheets/', 'xl/connections.'))
        for name in names
    ):
        raise _Invalid(_UNSAFE)
    types = _xml(archive, '[Content_Types].xml')
    if any(re.search('macro|vbaproject|externallink', e.get('ContentType', ''), re.IGNORECASE) for e in types):
        raise _Invalid(_UNSAFE)
    if not any(
        e.get('PartName') == '/xl/workbook.xml' and e.get('ContentType') == f'{_XLSX}.sheet.main+xml' for e in types
    ):
        raise _Invalid('文件不是有效的 .xlsx 工作簿')
    targets = {}
    comment_parts = defaultdict(list)
    for entry in entries:
        if not entry.filename.endswith('.rels'):
            continue
        for rel in _xml(archive, entry.filename):
            target = rel.attrib['Target']
            kind = rel.attrib['Type'].rsplit('/', 1)[-1].casefold()
            if (
                rel.get('TargetMode', 'Internal').lower() != 'internal'
                or kind in ('vbaproject', 'externallink', 'externallinkpath', 'xlmacrosheet')
                or ':' in target
                or target.startswith(('//', '\\'))
            ):
                raise _Invalid(_UNSAFE)
            if entry.filename == 'xl/_rels/workbook.xml.rels' and kind == 'worksheet':
                targets[rel.attrib['Id']] = posixpath.normpath(posixpath.join('/xl', target)).lstrip('/')
            elif kind == 'comments':
                # 相对地址以工作表所在目录为准，绝对地址以包内根目录为准。
                base = posixpath.dirname(posixpath.dirname(entry.filename))
                part = posixpath.normpath(posixpath.join('/', base, target)).lstrip('/')
                comment_parts[entry.filename].append(part)
    book = _xml(archive, 'xl/workbook.xml')
    if book.find(f'{{{_MAIN}}}externalReferences') is not None:
        raise _Invalid(_UNSAFE)
    props = book.find(f'{{{_MAIN}}}workbookPr')
    use_1904 = props is not None and props.get('date1904', '').lower() in ('1', 'true')
    sheets = []
    for sheet in book.findall(f'{{{_MAIN}}}sheets/{{{_MAIN}}}sheet'):
        if sheet.get('state', 'visible') == 'visible':
            rid = sheet.attrib.get(f'{{{_DOC}}}id')
            path = targets.get(rid) if rid else None
            if not path:
                # 跳过图表工作表 (chartsheet) 等非 worksheet 页签，避免 KeyError
                continue
            folder, name = posixpath.split(path)
            parts = comment_parts.get(posixpath.join(folder, '_rels', name + '.rels'), ())
            comments = parts[0] if len(parts) == 1 and parts[0] in archive.namelist() else None
            sheets.append((sheet.attrib['name'], path, comments))
    if len({path for _, path, _ in sheets}) != len(sheets):
        raise _Invalid('工作簿内存在重复工作表')
    if sum(archive.getinfo(part).file_size for _, _, part in sheets if part) > _MAX_INFLATED:
        raise _Invalid(_SIZE_ERROR)
    return use_1904, sheets


def _rich_text(element):
    # 拼接普通文本和富文本片段，跳过拼音注音。
    text = ''.join(t.text or '' for t in element.findall(f'{{{_MAIN}}}t'))
    text += ''.join(t.text or '' for t in element.findall(f'{{{_MAIN}}}r/{{{_MAIN}}}t'))
    return re.sub(r'_x(005F|000D|000A)_', lambda m: chr(int(m[1], 16)), text, flags=re.IGNORECASE)


def _context_notes(comments, column):
    # 标注表取复核列，含接收方的实测表取序号批注的签名段。重复批注按无效处理。
    pattern = re.compile(r'\$?' + column + r'\$?([1-9][0-9]{0,6})', re.IGNORECASE)
    notes = {}
    size = 0
    try:
        for comment in comments:
            ref = pattern.fullmatch(comment.get('ref', ''))
            if not ref or int(ref[1]) > 1_048_576:
                continue
            row = int(ref[1])
            text = comment.find(f'{{{_MAIN}}}text')
            note = _rich_text(text) if text is not None and row not in notes else ''
            size += len(note)
            if size > _MAX_CHARS:
                raise _Invalid(_SIZE_ERROR)
            notes[row] = note.split('\n\n', 1)[0] if column == 'C' else note
    except ET.ParseError:
        return {}
    return notes


def _strings(archive):
    strings = []
    size = 0
    if 'xl/sharedStrings.xml' in archive.namelist():
        for entry in _records(archive, 'xl/sharedStrings.xml', 'si'):
            text = _rich_text(entry)
            size += len(text)
            if len(strings) >= 1_000_000 or size > _MAX_CHARS:
                raise _Invalid(_SIZE_ERROR)
            strings.append(text)
    return strings


def _number_formats(archive):
    if 'xl/styles.xml' not in archive.namelist():
        return {}, set()
    styles = _xml(archive, 'xl/styles.xml')
    widths = {
        fmt.get('numFmtId'): len(fmt.get('formatCode'))
        for fmt in styles.findall(f'{{{_MAIN}}}numFmts/{{{_MAIN}}}numFmt')
        if re.fullmatch('0{2,32}', fmt.get('formatCode', ''))
    }
    percentages = {'9', '10'}
    for fmt in styles.findall(f'{{{_MAIN}}}numFmts/{{{_MAIN}}}numFmt'):
        if is_percent_format(fmt.get('formatCode', '')):
            percentages.add(fmt.get('numFmtId'))
    xfs = [xf.get('numFmtId') for xf in styles.findall(f'{{{_MAIN}}}cellXfs/{{{_MAIN}}}xf')]
    return ({str(i): widths[k] for i, k in enumerate(xfs) if k in widths},
            {str(i) for i, k in enumerate(xfs) if k in percentages})


def _cell(cell, strings, widths, tab, row):
    kind = cell.get('t', 'n')
    if cell.find(f'{{{_MAIN}}}f') is not None:
        raise _location(tab, row, '含公式，请粘贴为值后再导入')
    if kind == 'e':
        raise _location(tab, row, '含错误值，请修正后再导入')
    if kind == 'inlineStr':
        inline = cell.find(f'{{{_MAIN}}}is')
        return _rich_text(inline) if inline is not None else ''
    value = cell.findtext(f'{{{_MAIN}}}v', '')
    if not value:
        return ''
    if kind == 's':
        if not value.isdecimal() or len(value) > 10 or int(value) >= len(strings):
            raise _location(tab, row, '工作簿文本索引无效')
        return strings[int(value)]
    if kind == 'n':
        if len(value) > 64:
            raise _location(tab, row, '数字格式无效')
        try:
            number = Decimal(value)
        except InvalidOperation:
            raise _location(tab, row, '数字格式无效') from None
        if not number.is_finite() or abs(number.adjusted()) > 324:
            raise _location(tab, row, '数字格式无效')
        if cell.get('s') in widths and number == int(number):
            return str(int(number)).zfill(widths[cell.get('s')])
        return number
    if kind in ('b', 'd', 'str'):
        return value
    raise _location(tab, row, '单元格格式不支持')


def _column(ref, tab, row):
    pos = re.fullmatch(r'([A-Z]{1,3})([1-9][0-9]{0,6})', ref)
    if not pos or int(pos[2]) != row:
        raise _location(tab, row, '单元格位置无效')
    index = 0
    for char in pos[1]:
        index = index * 26 + ord(char) - 64
    return index


def _rows(archive, path, strings, widths, tab, percent_styles, percent_headers):
    previous = 0
    rate_columns = None
    for entry in _records(archive, path, 'row'):
        row = int(entry.get('r', previous + 1))
        if not previous < row <= 1_048_576:
            raise _Invalid('工作表行号无效或顺序错误')
        previous = row
        values = []
        row_chars = 0
        for cell in entry.findall(f'{{{_MAIN}}}c'):
            index = _column(cell.get('r'), tab, row) if 'r' in cell.attrib else len(values) + 1
            if index > MAX_COLS:
                raise _location(tab, row, 'Excel 数据列不能超过 128 列')
            if index <= len(values):
                raise _location(tab, row, '单元格顺序错误或列重复')
            values.extend([None] * (index - len(values) - 1))
            value = _cell(cell, strings, widths, tab, row)
            if isinstance(value, str):
                row_chars += len(value)
                if row_chars > _MAX_RECORD_TEXT_CHARS:
                    raise _Invalid('RECORD_TEXT_TOO_LARGE')
            if rate_columns and index - 1 in rate_columns and cell.get('s') in percent_styles and isinstance(value, Decimal):
                value *= 100
            values.append(value)
        if percent_headers and rate_columns is None and any(str(v or '').strip() for v in values):
            rate_columns = {i for i, h in enumerate(values) if str(h).strip().casefold() in percent_headers}
        yield row, values


def _input_sheets(sheets, rows):
    """仅在专页名称和表头同时匹配时，跳过同一报告的其他展示页。"""
    if len(sheets) < 2:
        return sheets
    tabs = [i for i, sheet in enumerate(sheets) if sheet[0] == FEEDBACK_SHEET]
    if not tabs:
        # 同名业务页不能吞掉，只有专用名称与完整表头都匹配时才跳过。
        auxiliary = {DEAL_CHANGE_SHEET: DEAL_CHANGE_HEADERS, DEAL_RECEIPT_SHEET: DEAL_RECEIPT_HEADERS}
        main = []
        for index, sheet in enumerate(sheets):
            if sheet[0] in auxiliary:
                header = next(iter(rows(index, sheet)), None)
                if header and tuple(_text(c).strip() for c in header[1]) == auxiliary[sheet[0]]:
                    continue
            main.append(sheet)
        if not main:
            raise _Invalid('缺少原始消息工作表')
        return main
    if len(tabs) > 1:
        raise _Invalid('行方跑批输入页重复，请核对工作簿')
    if tabs:
        tab = tabs[0]
        for number, cells in rows(tab, sheets[tab]):
            values = [_text(cell).strip() for cell in cells]
            if not any(values):
                continue
            if FEEDBACK_COLUMN not in values:
                return sheets
            columns, _ = _header(values, 'gold', tab, number)
            if 'receiver' not in columns:
                raise _location(tab, number, f'{FEEDBACK_SHEET}须使用含接收方的现券 18 列模板')
            return [sheets[tab]]
    return sheets


def _sheets(filename, raw, *, percent_headers=(), spot=False):
    if filename.lower().endswith('.xls'):
        if not raw.startswith(bytes.fromhex('D0CF11E0A1B11AE1')):
            raise _Invalid('请上传与扩展名一致的 .xls 工作簿')
        from .tester_xls import iter_xls_sheets

        try:
            sheets = iter_xls_sheets(raw, percent_headers=percent_headers)
            if spot:
                sheets = _input_sheets(list(sheets), lambda _, entry: enumerate(entry[1], 1))
            for title, rows in sheets:
                yield title, enumerate(rows, 1), False, ()
        except ValueError as exc:
            # BIFF 读取器的公开错误仅含固定提示和位置。
            raise _Invalid(str(exc)) from None
        return
    if not filename.lower().endswith('.xlsx'):
        raise _Invalid('仅支持 .xlsx 或 .xls 文件')
    end = raw.rfind(b'PK\x05\x06', max(0, len(raw) - 65557))
    if (
        not raw.startswith(b'PK\x03\x04')
        or end < 0
        or end + 22 + int.from_bytes(raw[end + 20 : end + 22], 'little') != len(raw)
    ):
        raise _Invalid('请上传一份与扩展名一致的完整 .xlsx 工作簿')
    with ZipFile(BytesIO(raw)) as archive:
        _attach_budget(archive)
        use_1904, sheets = _workbook(archive)
        strings = _strings(archive)
        widths, percent_styles = _number_formats(archive)

        def rows(tab, sheet):
            return _rows(archive, sheet[1], strings, widths, tab, percent_styles, percent_headers)

        if spot:
            sheets = _input_sheets(sheets, rows)
        for tab, sheet in enumerate(sheets):
            title, _, part = sheet
            comments = _records(archive, part, 'comment') if part else ()
            yield title, rows(tab, sheet), use_1904, comments


def _text(value):
    if value is None:
        return ''
    if isinstance(value, (Decimal, float)):
        number = format(Decimal(str(value)), 'f')
        return number.rstrip('0').rstrip('.') if '.' in number else number
    return str(value)


def _price_or_quantity(value):
    # Excel 的数字 XML 可带有二进制浮点回写尾差。只有还原前后是完全相同的
    # binary64 才缩短表示；文本、证券代码、可区分的真实价格差不做近似比较。
    if isinstance(value, Decimal) and -307 <= value.adjusted() <= 307 and len(value.as_tuple().digits) > 15:
        short = Decimal(format(value, '.15g'))
        if float(short) == float(value):
            return _text(short)
    return _text(value)


def _timestamp(value, use_1904, tab, row):
    text = _text(value).strip()
    if not text:
        return ''
    try:
        if isinstance(value, (float, int, Decimal)) or re.fullmatch(r'[0-9]{1,7}(?:\.[0-9]+)?', text):
            days = float(text)
            if days < 0:
                raise ValueError
            year, month, day = (1904, 1, 1) if use_1904 else (1899, 12, 30 if days >= 60 else 31)
            epoch = datetime(year, month, day, tzinfo=_LOCAL)
            instant = epoch + timedelta(milliseconds=round(days * 86_400_000))
            if days < 1:
                return instant.time().replace(tzinfo=_LOCAL).isoformat()
        elif re.fullmatch(r'\d{1,2}:\d{2}(:\d{2}(?:\.\d+)?)?(?:[+-]\d{2}:\d{2}|Z)?', text):
            if text[1] == ':':
                text = '0' + text
            clock = time.fromisoformat(text.replace('Z', '+00:00'))
            if clock.tzinfo is not None:
                return datetime.combine(datetime(2000, 1, 1), clock).astimezone(_LOCAL).timetz().isoformat()
            return clock.replace(tzinfo=_LOCAL).isoformat()
        else:
            parts = re.fullmatch(r'(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})(?:[ T](\d{1,2})(:.*))?', text)
            if parts:
                text = f'{parts[1]}-{parts[2]:0>2}-{parts[3]:0>2}'
                if parts[4]:
                    text += f'T{parts[4]:0>2}{parts[5]}'
            instant = datetime.fromisoformat(text.replace('Z', '+00:00'))
        # 先按源时间的完整精度排消息，统一到毫秒的动作留给工作流入站。
        if instant.tzinfo is None:
            instant = instant.replace(tzinfo=_LOCAL)
        return instant.astimezone(_LOCAL).isoformat()
    except (OverflowError, ValueError):
        raise _location(tab, row, '消息时间格式无效') from None


def _header(values, mode, tab, row, *, money=False):
    names, keys, business = (_MONEY_NAMES, MONEY_KEYS, _MONEY_GOLD) if money else (_NAMES, BATCH_KEYS, _GOLD)
    raw_headers = {v.strip().lstrip('\ufeff') for v in values}
    is_output = '解析状态' in raw_headers and '核对状态' not in raw_headers
    columns = {}
    for i, value in enumerate(values):
        key = names.get(value.strip().lstrip('\ufeff').casefold())
        if key:
            if key in columns:
                raise _location(tab, row, '表头存在重复字段')
            columns[key] = i
        elif money and value.strip() and i < len(keys):
            raise _location(tab, row, '表头与资金跑批模板不符，请下载资金原始或带标注模板')
    is_gold = (not is_output) and ('bank_feedback' in columns or any(key in columns for key in business))
    expected = keys if (is_gold or is_output) else MESSAGE_KEYS
    if 'receiver' not in columns:
        expected = tuple(k for k in expected if k != 'receiver')
    if any(columns.get(key) != index for index, key in enumerate(expected)):
        kind = '资金' if money else '现券'
        raise _location(tab, row, f'表头名称或顺序不符合{kind}跑批模板，请使用原始或带标注模板')
    if is_output:
        for k in business:
            columns.pop(k, None)
        columns.pop('bank_feedback', None)
        columns.pop('bank_scope', None)
    actual = 'gold' if is_gold else 'raw'
    if mode not in ('auto', actual):
        raise _location(tab, row, '表头与导入模式不符，请检查工作簿')
    return columns, actual


def _explicit_direction(value, tab, row):
    explicit = value.strip().lower()
    if explicit in ('发', '发送', '发出', '本方发送', '我方发送', 'sent', 'send'):
        return 'sent'
    if explicit in ('收', '接收', '收到', '对方发送', 'received', 'receive'):
        return 'received'
    if explicit:
        raise _location(tab, row, '收发方向请填写发送或接收')
    return None


_OWN_ROLE_RE = re.compile(r'(?:(?:我方|本方|本人)(?:交易员)?|交易员)[A-Za-z0-9]*')
_PEER_ROLE_RE = re.compile(r'(?:对方|对手方?|对方交易员|中介|broker)[A-Za-z0-9]*', re.I)


def _is_own_party_name(name, identity_profile=None):
    token = (name or '').strip()
    if not token:
        return False
    if _OWN_ROLE_RE.fullmatch(token):
        return True
    if (is_own_trader_name(token, identity_profile) or is_own_trader_uin(token, identity_profile)
            or is_own_bot_name(token, identity_profile) or is_own_bot_uin(token, identity_profile)):
        return True
    if isinstance(identity_profile, dict):
        canonical = str(identity_profile.get('canonical_name') or '').strip()
        if canonical and token == canonical:
            return True
        if token in (identity_profile.get('org_aliases') or ()):
            return True
    return False


def _role(fields, trader, tab, row, note_direction, *, identity_profile=None, has_note=False):
    sender = fields['sender'].strip()
    receiver = fields.get('receiver', '').strip()
    our = fields.get('trader', '').strip() or trader.strip()
    explicit = _explicit_direction(fields.get('direction', ''), tab, row)
    sender_org = fields.get('sender_org', '').strip()
    receiver_org = fields.get('receiver_org', '').strip()
    if explicit:
        sent = explicit == 'sent'
    elif our and (not receiver or our in (sender, receiver)):
        sent = sender == our
    elif note_direction:
        sent = note_direction == 'sent'
    else:
        sent = None
        if sender_org or receiver_org:
            s_tier = classify_institution_tier(sender_org, identity_profile) if sender_org else None
            r_tier = classify_institution_tier(receiver_org, identity_profile) if receiver_org else None
            if s_tier is not None and s_tier >= 2:
                sent = True
            elif r_tier is not None and r_tier >= 2 and s_tier == 0:
                sent = False
            elif s_tier == 0:
                sent = False
        if sent is None:
            sender_own = _is_own_party_name(sender, identity_profile)
            receiver_own = _is_own_party_name(receiver, identity_profile) if receiver else False
            sender_peer = bool(_PEER_ROLE_RE.fullmatch(sender))
            receiver_peer = bool(receiver and _PEER_ROLE_RE.fullmatch(receiver))
            if sender_own and not receiver_own:
                sent = True
            elif receiver_own and not sender_own:
                sent = False
            elif receiver_peer and not sender_peer:
                sent = True
            elif sender_peer and not receiver_peer:
                sent = False
            elif receiver and not has_note:
                sent = _private_direction(sender, receiver, our, identity_profile, tab, row) == 'sent'
            else:
                sent = sender_own
    if sent:
        return 'sent', sender, receiver or '对方'
    return 'received', receiver or (our if our and our != sender else '本方'), sender


def _complete_spot_parties(items):
    """旧模板没有接收人时，仅从同一会话唯一的另一方补角色元数据。保留原收发列。"""
    speakers = {}
    for item in items:
        role = 'our' if item['direction'] == 'sent' else 'peer'
        speakers.setdefault((item['session'], role), set()).add(item['sender'].strip())
    for item in items:
        if item['receiver']:
            continue
        role, placeholder = ('peer', '对方') if item['direction'] == 'sent' else ('our', '本方')
        candidates = speakers.get((item['session'], role), set())
        if item[role] == placeholder and len(candidates) == 1:
            item[role] = next(iter(candidates))


def _private_direction(sender, receiver, trader, identity_profile, tab, row):
    """普通五列没有角色列。对称核对双方，不把未登记的发言人一律当作对方。"""
    if not receiver or sender == receiver:
        raise _location(tab, row, '请填写不同的发送方和接收方')
    own = trader.strip()
    if own and own not in (sender, receiver):
        raise _location(tab, row, '本方身份必须与收发一方一致')
    evidence = set()
    for name, sent in ((sender, True), (receiver, False)):
        if name == own or _is_own_party_name(name, identity_profile):
            evidence.add(sent)
        if _PEER_ROLE_RE.fullmatch(name):
            evidence.add(not sent)
    if not evidence:
        raise _location(tab, row, '无法识别本方，请配置本方交易员姓名或 UIN，或明确收发方向')
    if len(evidence) != 1:
        raise _location(tab, row, '收发双方的本方身份冲突，请核对交易员配置')
    return 'sent' if evidence.pop() else 'received'


def _money_parties(fields, context, tab, row, *, trader='', identity_profile=None):
    """保留原始用户显示名，方向由角色、明确的收发字段或已校验批注确定。"""
    sender = fields['sender'].strip()
    receiver = fields.get('receiver', '').strip()
    directions = set()
    if sender in _MONEY_ROLES:
        expected = '对方' if sender == '我方' else '我方'
        if receiver and receiver != expected:
            raise _location(tab, row, '资金接收方应为发送方的另一方，请填写我方或对方')
        receiver = expected
        directions.add(sender == '我方')
    elif not receiver or receiver in _MONEY_ROLES or sender == receiver:
        raise _location(tab, row, '资金使用姓名时，请同时填写不同的发送方和接收方')
    explicit = _explicit_direction(fields.get('direction', ''), tab, row)
    if explicit:
        directions.add(explicit == 'sent')
    our = fields.get('trader', '').strip() or trader.strip()
    if our:
        if our not in (sender, receiver):
            raise _location(tab, row, '本方身份必须与收发一方一致')
        directions.add(our == sender)
    for key, sent_if in (('sender_role', '我方'), ('receiver_role', '对方')):
        role = fields.get(key, '').strip()
        if role:
            if role not in _MONEY_ROLES:
                raise _location(tab, row, '资金角色请填写我方或对方')
            directions.add(role == sent_if)
    if context:
        directions.add(context[1] == 'sent')
    if not directions:
        sender_org = fields.get('sender_org', '').strip()
        receiver_org = fields.get('receiver_org', '').strip()
        if sender_org or receiver_org:
            s_tier = classify_institution_tier(sender_org, identity_profile) if sender_org else None
            r_tier = classify_institution_tier(receiver_org, identity_profile) if receiver_org else None
            if s_tier is not None and s_tier >= 2 and r_tier is not None and r_tier >= 2:
                raise _location(tab, row, '收发双方的本方机构身份冲突，请核对机构配置')
            if s_tier is not None and s_tier >= 2:
                directions.add(True)
            elif r_tier is not None and r_tier >= 2:
                directions.add(False)
            elif s_tier == 0 and not _is_own_party_name(sender, identity_profile):
                directions.add(False)
    if not directions:
        directions.add(_private_direction(sender, receiver, our, identity_profile, tab, row) == 'sent')
    if not directions:
        raise _location(tab, row, '资金使用姓名时，请补充收发方向、角色或有效的序号批注')
    if len(directions) != 1:
        raise _location(tab, row, '收发方向与双方角色或序号批注冲突')
    sent = directions.pop()
    return sender, receiver, 'sent' if sent else 'received'


def _terminal_columns(values, mode, tab, row, *, money):
    """前 meta_width 列是唯一的消息输入。仅按明示的标准标注列评分，忽略导出中的解析结果。"""
    parsed = parse_terminal_header(values)
    if parsed is None:
        raise _location(tab, row, '八列表头或列次序错误')
    columns, meta_width = parsed
    names = tuple(v.strip().lstrip('\ufeff') for v in values)
    keys = MONEY_KEYS if money else BATCH_KEYS
    expected_keys = tuple(keys[len(MESSAGE_KEYS):])
    alias_map = _MONEY_NAMES if money else _NAMES
    is_output = '解析状态' in names and '核对状态' not in names
    normalized_slice = tuple(
        alias_map.get(v.casefold()) for v in names[meta_width:meta_width + len(expected_keys)]
    )
    gold = (not is_output) and normalized_slice == expected_keys
    if not gold and mode != 'raw':
        trailing_gold = (not is_output) and any(
            v.casefold() in _ALL_GOLD_ALIASES for v in names[meta_width:] if v
        )
        if mode == 'gold' or trailing_gold:
            raise _location(tab, row, '八列后请使用本业务的带标注模板')
    if gold and mode != 'raw':
        columns.update({k: i for i, k in enumerate(expected_keys, meta_width)})
        if '行方标注复核' in names:
            columns['reason'] = names.index('行方标注复核')
        if not money:
            if FEEDBACK_COLUMN in names:
                columns['bank_feedback'] = names.index(FEEDBACK_COLUMN)
            if '行方核对范围' in names:
                columns['bank_scope'] = names.index('行方核对范围')
        return columns, 'gold'
    return columns, 'raw'


def _terminal_item(fields, title, tab, row, value, use_1904):
    for key, label in (('our', '姓名'), ('peer', '对方姓名或昵称'), ('text', '消息内容'), ('time', '消息时间')):
        if not fields.get(key, '').strip():
            raise _location(tab, row, label + '不能为空')
    try:
        direction = direction_for_role(fields.get('message_role', ''))
    except ValueError as exc:
        raise _location(tab, row, str(exc)) from None
    if isinstance(value, str) and not re.search(r'\d[ T]\d{1,2}:\d{2}', value):
        raise _location(tab, row, '八列消息时间必须同时包含日期和时分')
    stamp = _timestamp(value, use_1904, tab, row)
    if 'T' not in stamp:
        raise _location(tab, row, '八列消息时间必须同时包含日期和时分')
    item = {key: fields.get(key, '').strip() for key in TERMINAL_KEYS}
    item['our_org'] = fields.get('our_org', '').strip()
    if item['our_org']:
        item['our_institution'] = item['our_org']
    sender, receiver = item['our'], item['peer']
    if direction == 'received':
        sender, receiver = receiver, sender
    item.update(terminal=True, sender=sender, receiver=receiver, direction=direction, time=stamp,
                text=fields['text'], tab=tab, row=row, sheet=title, gold=[])
    return item


def terminal_text_messages(rows, header=None):
    """支持模拟对话中粘贴的 7/8/9 列终端 TSV 及 CSV，包含带引号换行的单元格。"""
    col_map = None
    if header is not None:
        parsed = parse_terminal_header(header)
        if parsed is None:
            raise _Invalid('八列表头或列次序错误')
        col_map = parsed[0]
    items = []
    for n, cells in enumerate(rows, 2):
        if col_map is not None:
            values = [_text(x) for x in cells]
            if not any(v.strip() for v in values):
                continue
            fields = {k: (values[i] if i < len(values) else '') for k, i in col_map.items()}
        else:
            values = [_text(x) for x in cells[:8]]
            if not any(v.strip() for v in values):
                continue
            fields = dict(zip(TERMINAL_KEYS, values + [''] * 8))
        items.append(_terminal_item(fields, '', 0, n, fields.get('time', ''), False))
    if not items:
        raise _Invalid('没有有效消息')
    order_terminal_items(items)
    return [playback_message(a) for a in items]


def _order_legacy_five_gold_items(items: list[dict]) -> None:
    """旧五列带标注表（无分组/批注/引用/行方专页）按时间正序稳定重排并重建会话序号。"""
    from huaxia.terminal_messages import _inherit_plain_five_dates

    dated_days = [it['time'].split('T', 1)[0] for it in items if 'T' in (it.get('time') or '')]
    base_day = min(dated_days) if dated_days else datetime.now(_LOCAL).date().isoformat()

    def _raw_dt(stamp: str):
        if not stamp:
            return None
        full = stamp if 'T' in stamp else (base_day + 'T' + stamp)
        dt = datetime.fromisoformat(full)
        return dt.replace(tzinfo=_LOCAL) if dt.tzinfo is None else dt

    # 若原表非空时间已单调非降，保留原始 time（不覆写跨会话空白时间）与既有会话分段。
    timed_dts = [_raw_dt(it.get('time') or '') for it in items]
    non_null_dts = [dt for dt in timed_dts if dt is not None]
    if all(a <= b for a, b in zip(non_null_dts, non_null_dts[1:])):
        for it in items:
            it.pop('_five_gold_serial', None)
        return

    _inherit_plain_five_dates(items)

    def _time_key(item: dict):
        dt = _raw_dt(item.get('time') or '')
        if dt is None:
            return (1, datetime.max.replace(tzinfo=_LOCAL))
        return (0, dt)

    keys = {id(it): _time_key(it) for it in items}
    sorted_items = sorted(items, key=lambda it: (keys[id(it)], it['tab'], it['row']))
    if sorted_items == items:
        for it in items:
            it.pop('_five_gold_serial', None)
        return
    items[:] = sorted_items
    sessions: dict[tuple, tuple[int, str]] = {}
    next_session = 0
    for number, it in enumerate(items, 1):
        sent = it['direction'] == 'sent'
        our_org = it.get('sender_org' if sent else 'receiver_org', '') or ''
        peer_org = it.get('receiver_org' if sent else 'sender_org', '') or ''
        pair = (it['our'], it['peer'], our_org, peer_org)
        last, session = sessions.get(pair, (0, ''))
        has_serial = it.pop('_five_gold_serial', False)
        seq = it['seq'] if has_serial and (not session or it['seq'] > last) else last + 1
        if not session or seq <= last:
            next_session += 1
            session = f's{next_session}'
        sessions[pair] = (seq, session)
        it.update(seq=seq, mid=f'm{number}', session=session, chronological=True)


def is_legacy_batch_header(values):
    """识别旧跑批表的专用列。错写时间或正文列仍由跑批校验，不能退回四列拼接。"""
    names = [_NAMES.get(str(v or '').strip().lstrip('\ufeff').casefold()) for v in values[:len(MESSAGE_KEYS)]]
    return (names[:3] in (['sender', 'receiver', 'seq'], ['sender', 'seq', 'time'])
            or sum(a == b for a, b in zip(names, MESSAGE_KEYS)) >= 4)


class _LegacyBatchTemplate(Exception):
    """由标准跑批导入器重新校验所有工作表，避免按普通四列模拟文件拼接。"""


def _read(filename, raw, mode, trader, *, money=False, identity_profile=None, terminal_only=False, text_rows=None):
    items = []
    restored_sessions = set()
    terminal = None
    requested_mode = mode
    count = chars = sessions = 0
    sheets = (_sheets(filename, raw, percent_headers=_PERCENT_HEADERS if money else (), spot=not money)
              if text_rows is None else [('文本', enumerate(text_rows, 1), False, ())])
    gold = _MONEY_GOLD if money else _GOLD
    for tab, (title, rows, use_1904, comments) in enumerate(sheets):
        groups = {}
        indexed = {}
        note_groups = {}
        notes = {}
        times = {}
        columns = current = None
        current_group = ''
        previous = 0
        for row, cells in rows:
            if len(cells) > MAX_COLS:
                raise _location(tab, row, 'Excel 数据列不能超过 128 列')
            values = [_text(cell) for cell in cells]
            row_chars = sum(map(len, values))
            if row_chars > _MAX_RECORD_TEXT_CHARS:
                raise _Invalid('RECORD_TEXT_TOO_LARGE')
            chars += row_chars
            if chars > _MAX_CHARS:
                raise _Invalid(_SIZE_ERROR)
            if not any(value.strip() for value in values):
                continue
            if columns is None:
                uses_terminal = is_terminal_header(values)
                if terminal is not None and uses_terminal != terminal:
                    raise _location(tab, row, '同一文件不可混用八列与旧版输入')
                terminal = uses_terminal
                if terminal:
                    columns, sheet_mode = _terminal_columns(values, requested_mode, tab, row, money=money)
                    if mode != 'auto' and sheet_mode != mode:
                        raise _location(tab, row, '各工作表必须使用相同的模板')
                    mode = sheet_mode
                    continue
                if terminal_only:
                    trimmed = list(values)
                    while trimmed and not trimmed[-1].strip():
                        trimmed.pop()
                    if trimmed and trimmed[0].strip().lstrip('\ufeff') == '消息角色' and (
                        len(trimmed) >= 8 or any(v.strip() == '对方用户类型' for v in trimmed)
                    ):
                        raise _location(tab, row, '八列表头或列次序错误')
                    if is_legacy_batch_header(values):
                        raise _LegacyBatchTemplate
                    # 旧表仍由模拟页原读取器处理，继续检查其他工作表的表头，避免静默漏掉八列消息。
                    break
                columns, mode = _header(values, mode, tab, row, money=money)
                review_index = len(BATCH_KEYS) if 'receiver' in columns else len(HEADERS)
                if not money and columns.get('reason') == review_index:
                    notes = _context_notes(comments, chr(65 + review_index))
                elif 'receiver' in columns and (money or 'reason' not in columns):
                    notes = _context_notes(comments, 'C')
                continue
            count += 1
            if count > MAX_ROWS:
                raise _location(tab, row, 'Excel 非空数据行不能超过 50000 行')
            fields = {key: values[i] if i < len(values) else '' for key, i in columns.items()}
            group = fields.get('group', '').strip()
            detail = {key: fields.get(key, '') for key in gold} if mode == 'gold' else {}
            # 混合批次导出后重新导入，不能把未关联的原消息误作明确核对且无扣分的消息。
            scope = fields.get('bank_scope', '').strip() if 'bank_feedback' in fields else ''
            if scope and scope not in ('普通', '三类'):
                raise _location(tab, row, '行方核对范围应填普通或三类')
            if scope == '普通' and fields['bank_feedback'].strip():
                raise _location(tab, row, '普通范围不能填写三类反馈')
            if 'bank_feedback' in fields and scope != '普通':
                detail['bank_feedback'] = fields['bank_feedback']
            if mode == 'gold':
                for key in (MONEY_AMOUNTS | MONEY_RATES if money else KEYS[8:15]):
                    col = columns[key]
                    if col < len(cells) and isinstance(cells[col], Decimal):
                        detail[key] = _price_or_quantity(cells[col])
            has_detail = any(value.strip() for value in detail.values())
            if terminal:
                if any(fields.get(k, '').strip() for k in (*TERMINAL_KEYS, 'our_org')):
                    time_col = columns['time']
                    current = _terminal_item(fields, title, tab, row, cells[time_col] if time_col < len(cells) else None, use_1904)
                    if 'bank_feedback' in detail:
                        # 整条消息没有标注时仍需计入行方分母，不能为此伪造业务档位。
                        current['bank_input'] = True
                    items.append(current)
                elif has_detail:
                    if current is None or row != previous + 1:
                        raise _location(tab, row, '标注明细没有可连续归属的消息')
                    if scope and (scope == '三类') != bool(current.get('bank_input')):
                        raise _location(tab, row, '同一消息各档的行方核对范围应一致')
                    if not current.get('bank_input') and 'bank_feedback' in detail:
                        if detail['bank_feedback'].strip():
                            raise _location(tab, row, '同一消息各档的行方核对范围应一致')
                        del detail['bank_feedback']
                else:
                    current = None
                    continue
            elif any(fields.get(key, '').strip() for key in MESSAGE_KEYS):
                if not fields['sender'].strip() or not fields['text'].strip():
                    raise _location(tab, row, '发送方和消息内容不能为空')
                serial = fields['seq'].strip()
                if serial and not re.fullmatch(r'[0-9]{1,15}(?:\.0+)?', serial):
                    raise _location(tab, row, '序号应为非负整数')
                context = (
                    read_context_note(notes[row], fields['sender'], serial, fields['text'], fields.get('receiver'))
                    if row in notes else None
                )
                # 手填会话与批注代码各自分组；只有校验通过且无手填会话时才跨序号重置。
                plain_five = not context and mode == 'raw' and tuple(columns) == MESSAGE_KEYS
                if plain_five and not (money and fields['sender'].strip() in _MONEY_ROLES):
                    sender = fields['sender'].strip()
                    receiver = fields['receiver'].strip()
                    direction = _private_direction(sender, receiver, trader, identity_profile, tab, row)
                    fields['sender'] = sender
                    our, peer = (sender, receiver) if direction == 'sent' else (receiver, sender)
                elif money:
                    sender, receiver, direction = _money_parties(
                        fields, context, tab, row, trader=trader, identity_profile=identity_profile)
                    fields['sender'] = sender
                    our, peer = (sender, receiver) if direction == 'sent' else (receiver, sender)
                else:
                    receiver = fields.get('receiver', '').strip()
                    direction, our, peer = _role(
                        fields,
                        trader,
                        tab,
                        row,
                        context[1] if context else '',
                        identity_profile=identity_profile,
                        has_note=(row in notes),
                    )
                restored = context is not None and not group
                sessions_by_group = note_groups if restored else groups
                key = context[0] if restored else group
                # 交错的两人会话以无序双方隔离，回复时交换收发方不会另开会话。
                a = fields.get('sender_org', '').strip()
                b = fields.get('receiver_org', '').strip()
                if money and (sender not in _MONEY_ROLES or a or b):
                    key = (key, our, peer, a if direction == 'sent' else b, b if direction == 'sent' else a)
                elif a or b:
                    key = (key, *sorted(((fields['sender'].strip(), a), (receiver, b))))
                elif receiver and not restored and not money:
                    key = (group, *sorted((fields['sender'].strip(), receiver)))
                last_seq, session = sessions_by_group.get(key, (0, ''))
                seq = int(serial.split('.')[0]) if serial else last_seq + 1
                if not session or (not restored and seq <= last_seq):
                    sessions += 1
                    session = f's{sessions}'
                sessions_by_group[key] = seq, session
                if not money and restored and not trader and not fields.get('direction') and not fields.get('trader'):
                    restored_sessions.add(session)
                time_col = columns['time']
                stamp = _timestamp(cells[time_col] if time_col < len(cells) else None, use_1904, tab, row)
                prior = times.get(session, '')
                if stamp and 'T' not in stamp and 'T' in prior:
                    stamp = prior.split('T', 1)[0] + 'T' + stamp
                stamp = stamp or prior
                times[session] = stamp
                current_group = group
                current = {
                    'mid': f'm{len(items) + 1}',
                    'session': session,
                    'seq': seq,
                    'time': stamp,
                    'text': fields['text'],
                    'sender': fields['sender'],
                    'receiver': receiver,
                    'our': our,
                    'peer': peer,
                    'direction': direction,
                    'sheet': title,
                    'row': row,
                    'tab': tab,
                    'gold': [],
                }
                if group:
                    current['group'] = group
                elif restored:
                    current['restored_session'] = session
                elif plain_five:
                    current['_has_serial'] = bool(serial)
                elif mode == 'gold' and 'receiver' in columns and not context:
                    current['_five_gold_serial'] = bool(serial)
                if 'bank_feedback' in detail:
                    # 整条消息没有标注时仍需计入行方分母，不能为此伪造业务档位。
                    current['bank_input'] = True
                for name in ('sender_org', 'receiver_org'):
                    if fields.get(name, '').strip():
                        current[name] = fields[name].strip()
                if money:
                    if sender not in _MONEY_ROLES:
                        current['sender_role'] = '我方' if direction == 'sent' else '对方'
                        current['receiver_role'] = '对方' if direction == 'sent' else '我方'
                    reference = fields.get('reply_seq', '').strip()
                    slot = fields.get('reply_slot', '').strip()
                    if slot and (not reference or not re.fullmatch(r'[1-9][0-9]{0,4}', slot)):
                        raise _location(tab, row, '引用档位须为从 1 起的整数，并填写引用序号')
                    if reference:
                        if not re.fullmatch(r'[0-9]{1,15}', reference) or (session, int(reference)) not in indexed:
                            raise _location(tab, row, '引用序号须指向同一案例内已出现的消息')
                        current['reply_seq'] = int(reference)
                        current['reply_mid'] = indexed[session, int(reference)]
                        if slot:
                            current['reply_slot'] = int(slot)
                    indexed[session, seq] = current['mid']
                items.append(current)
            elif has_detail:
                if (
                    current is None
                    or row != previous + 1
                    or (group and group != current_group)
                    or fields.get('reply_seq', '').strip() or fields.get('reply_slot', '').strip()
                ):
                    raise _location(tab, row, '标注明细没有可连续归属的同会话消息')
                if scope and (scope == '三类') != bool(current.get('bank_input')):
                    raise _location(tab, row, '同一消息各档的行方核对范围应一致')
                if not current.get('bank_input') and 'bank_feedback' in detail:
                    if detail['bank_feedback'].strip():
                        raise _location(tab, row, '同一消息各档的行方核对范围应一致')
                    del detail['bank_feedback']
            else:
                current = None
                continue
            if has_detail:
                settle = columns['settle']
                if (
                    not money
                    and settle < len(cells)
                    and isinstance(cells[settle], (Decimal, int, float))
                    and 10_000 <= cells[settle] < 2_958_466
                ):
                    detail['settle'] = _timestamp(cells[settle], use_1904, tab, row)[:10]
                current['gold'].append(detail)
            previous = row
    if terminal_only and not terminal:
        return None
    if not items:
        raise _Invalid('工作簿中没有有效消息')
    if terminal:
        try:
            order_terminal_items(items)
        except ValueError as exc:
            raise _Invalid(str(exc)) from None
        for idx, item in enumerate(items, 1):
            item['source_order'] = idx
        return mode, items
    if all('_has_serial' in item for item in items):
        order_plain_five_items(items)
    else:
        for item in items:
            item.pop('_has_serial', None)
        if (
            mode == 'gold'
            and all('_five_gold_serial' in item for item in items)
            and not any(
                item.get('group') or item.get('restored_session') or item.get('reply_mid') or item.get('bank_input')
                for item in items
            )
            and any(item.get('time') for item in items)
        ):
            _order_legacy_five_gold_items(items)
        else:
            for item in items:
                item.pop('_five_gold_serial', None)
    for idx, item in enumerate(items, 1):
        item['source_order'] = idx
    if not money:
        _complete_spot_parties(items)
        attach_previous_private_messages(items)
    if restored_sessions:
        references = reoffer_references(items, restored_sessions)
        for item in items:
            if item['mid'] in references:
                item['prior_ticket'] = references[item['mid']]
    return mode, items


def _playback_profile(identity_profile):
    # 仅旧跑批表须读取账户配置来恢复收发角色，四列模拟和终端八列不额外访问后端。
    return identity_profile() if callable(identity_profile) else identity_profile


def legacy_text_messages(rows, *, domain, identity_profile=None):
    if domain not in ('spot_bond', MONEY_DOMAIN):
        raise ValueError('跑批类型无效')
    _, items = _read('', b'', 'auto', '', money=domain == MONEY_DOMAIN, text_rows=rows,
                     identity_profile=_playback_profile(identity_profile))
    return legacy_playback_messages(items)


def terminal_workbook_messages(filename: str, raw: bytes, *, domain='spot_bond', identity_profile=None):
    """终端八列和有序号的历史跑批表共用跑批导入器。普通模拟四列交回原读取器。"""
    if len(raw) > MAX_BYTES:
        raise ValueError('Excel 文件超过 16 MiB')
    try:
        result = _read(filename, raw, 'raw', '', terminal_only=True, money=domain == MONEY_DOMAIN)
    except _LegacyBatchTemplate:
        _, items = import_workbook(filename, raw, domain=domain, identity_profile=_playback_profile(identity_profile))
        return legacy_playback_messages(items)
    except _Invalid:
        raise
    except (ET.ParseError, BadZipFile, ZlibError, ArithmeticError, LookupError, OSError, EOFError, ValueError, RuntimeError):
        raise ValueError('Excel 文件损坏或格式不受支持') from None
    return None if result is None else [playback_message(item) for item in result[1]]


def _read_fuzzy(filename: str, raw: bytes, mode: str) -> tuple[str, list[dict]]:
    items: list[dict] = []
    resolved_mode = mode
    count = 0
    chars = 0
    for tab, (title, rows, _use_1904, _comments) in enumerate(_sheets(filename, raw)):
        header_parsed = False
        gold_col: int | None = None
        for row_no, cells in rows:
            if len(cells) > MAX_COLS:
                raise _location(tab, row_no, 'Excel 数据列不能超过 128 列')
            values = [_text(cell) for cell in cells]
            row_chars = sum(map(len, values))
            if row_chars > _MAX_RECORD_TEXT_CHARS:
                raise _Invalid('RECORD_TEXT_TOO_LARGE')
            chars += row_chars
            if chars > _MAX_CHARS:
                raise _Invalid(_SIZE_ERROR)
            if not any(v.strip() for v in values):
                continue
            if not header_parsed:
                headers = [v.strip().lstrip('\ufeff').strip() for v in values]
                while headers and not headers[-1]:
                    headers.pop()
                if not headers or headers[0] != '输入文本':
                    raise _location(tab, row_no, '表头不符合模糊匹配跑批模板，请使用「输入文本」或「输入文本、匹配结果」模板')
                if len(headers) == 1:
                    sheet_mode = 'raw'
                    gold_col = None
                elif len(headers) >= 2 and headers[1] in _FUZZY_GOLD_HEADER_ALIASES:
                    if len(headers) == 2 or (len(headers) == 4 and tuple(headers[2:]) == ('是否一致', '匹配结果')):
                        sheet_mode = 'gold'
                        gold_col = 1
                    else:
                        raise _location(tab, row_no, '表头不符合模糊匹配跑批模板，请使用「输入文本」或「输入文本、匹配结果」模板')
                else:
                    raise _location(tab, row_no, '表头不符合模糊匹配跑批模板，请使用「输入文本」或「输入文本、匹配结果」模板')
                if resolved_mode not in ('auto', sheet_mode):
                    raise _location(tab, row_no, '表头与导入模式不符，请检查工作簿')
                resolved_mode = sheet_mode
                header_parsed = True
                continue
            count += 1
            if count > MAX_ROWS:
                raise _location(tab, row_no, 'Excel 非空数据行不能超过 50000 行')
            text_val = values[0] if values else ''
            if not text_val.strip():
                raise _location(tab, row_no, '输入文本不能为空')
            gold_val = (values[gold_col] if gold_col is not None and gold_col < len(values) else '').strip()
            n = len(items) + 1
            items.append({
                'mid': f'm{n}',
                'session': f'm{n}',
                'seq': n,
                'row': row_no,
                'tab': tab,
                'sheet': title,
                'text': text_val,
                'gold_text': gold_val,
                'sender': '',
                'receiver': '',
                'time': '',
                'gold': [{'gold_text': gold_val}] if resolved_mode == 'gold' else [],
            })
    if not items:
        raise _Invalid('工作簿中没有有效语料')
    return resolved_mode, items


def import_fuzzy_workbook(filename: str, raw: bytes, mode: str = 'auto') -> tuple[str, list[dict]]:
    """导入模糊匹配跑批工作簿（支持 .xlsx 与 .xls），继承全部结构与安全上限。"""
    if mode not in ('auto', 'raw', 'gold'):
        raise ValueError('导入模式无效')
    if not raw:
        raise ValueError('上传文件为空')
    if len(raw) > MAX_BYTES:
        raise ValueError('Excel 文件不能超过 16 MiB')
    try:
        return _read_fuzzy(filename, raw, mode)
    except _Invalid:
        raise
    except (
        ET.ParseError,
        BadZipFile,
        ZlibError,
        ArithmeticError,
        LookupError,
        OSError,
        EOFError,
        ValueError,
        RuntimeError,
    ):
        raise ValueError('Excel 文件已损坏或格式不受支持，请检查后重新上传') from None


def associate_fuzzy(items: list[dict], labels: list[dict]) -> tuple[dict, list[dict]]:
    """按标准化输入文本出现顺序一对一关联原始语料与标注语料。"""
    def _norm_text(item: dict) -> str:
        return str(item.get('text') or '').replace('\r\n', '\n').replace('\r', '\n').strip()

    remaining: dict[str, deque[str]] = defaultdict(deque)
    for item in items:
        remaining[_norm_text(item)].append(item['mid'])
    links: dict[str, dict] = {}
    unmatched: list[dict] = []
    for label in labels:
        matches = remaining.get(_norm_text(label))
        if matches:
            links[matches.popleft()] = label
        else:
            unmatched.append(label)
    return links, unmatched


def import_workbook(filename: str, raw: bytes, mode: str = 'auto', trader: str = '', *,
                    domain: str = 'spot_bond', identity_profile=None) -> tuple[str, list[dict]]:
    """整份验证完成后才返回消息，拒绝部分成功及在错误里泄露单元格内容。"""
    if domain == FUZZY_DOMAIN:
        return import_fuzzy_workbook(filename, raw, mode=mode)
    if domain not in ('spot_bond', MONEY_DOMAIN):
        raise ValueError('跑批类型无效')
    if mode not in ('auto', 'raw', 'gold'):
        raise ValueError('导入模式无效')
    if not raw:
        raise ValueError('上传文件为空')
    if len(raw) > MAX_BYTES:
        raise ValueError('Excel 文件不能超过 16 MiB')
    try:
        return _read(filename, raw, mode, trader, money=domain == MONEY_DOMAIN, identity_profile=identity_profile)
    except _Invalid:
        raise
    except (
        ET.ParseError,
        BadZipFile,
        ZlibError,
        ArithmeticError,
        LookupError,
        OSError,
        EOFError,
        ValueError,
        RuntimeError,
    ):
        raise ValueError('Excel 文件已损坏或格式不受支持，请检查后重新上传') from None


def _key(item):
    if item.get('terminal'):
        return ('terminal', item['our'], item['peer'], item['peer_type'], item['peer_org'], item['time'],
                item['direction'], item['text'].replace('\r\n', '\n').replace('\r', '\n').strip())
    return tuple(item[field].replace('\r\n', '\n').replace('\r', '\n').strip() for field in ('sender', 'text'))


def associate(items: list[dict], labels: list[dict], *, partial_repeats=None) -> tuple[dict, list[dict]]:
    """按各自出现顺序一对一消费，保持两边所有原值及未匹配标注顺序。"""
    # 同文发给多人不能互相占档。旧表缺少接收方时，只有双方文件合起来至多
    # 一个明确收件人才能沿用原来的二元键。收件人有歧义的空白记录只对空白。
    recipients = defaultdict(set)
    for item in chain(items, labels):
        target = (item.get('receiver') or '').strip()
        if target:
            recipients[_key(item)].add(target)

    def parties(item):
        key = _key(item)
        target = (item.get('receiver') or '').strip()
        if not target and len(recipients[key]) == 1:
            target = next(iter(recipients[key]))
        return (*key, target)

    # 先限制到明确给出的同一机构、同一案例，只有一个可能值时才兼容缺列的老模板。
    dimensions = ('sender_org', 'receiver_org', 'group')
    scopes = defaultdict(set)
    for item in chain(items, labels):
        key = parties(item)
        for name in dimensions:
            value = str(item.get(name) or '').strip()
            if value:
                scopes[key, name].add(value)

    def identity(item):
        key = parties(item)
        suffix = []
        for name in dimensions:
            value = str(item.get(name) or '').strip()
            matches = scopes[key, name]
            if not value and len(matches) == 1:
                value = next(iter(matches))
            suffix.append(value)
        return (*key, *suffix)

    remaining = defaultdict(deque)
    for item in items:
        remaining[identity(item)].append(item['mid'])
    links, unmatched = {}, []
    for label in labels:
        matches = remaining.get(identity(label))
        if matches:
            links[matches.popleft()] = label
        else:
            unmatched.append(label)
    if partial_repeats is not None:
        for item in items:
            if item['mid'] in links and remaining[identity(item)]:
                partial_repeats.add(item['mid'])
    return links, unmatched
