"""现券跑批专用的工作簿导入、空模板与消息关联，不调用解析器。"""

from __future__ import annotations

import posixpath
import re
import xml.etree.ElementTree as ET
from collections import defaultdict, deque
from datetime import datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from io import BytesIO
from zipfile import ZIP_DEFLATED, BadZipFile, ZipFile
from zlib import error as ZlibError

from scripts.spot_eval.continuation import reoffer_references
from scripts.spot_eval.fields import FIELDS as HEADERS
from scripts.spot_eval.fields import KEYS, read_context_note

MAX_BYTES = 16 * 1024 * 1024
MAX_ROWS = 50_000
MAX_COLS = 128
_MAX_INFLATED = 192 * 1024 * 1024
_MAX_CHARS = 64 * 1024 * 1024
_LOCAL = timezone(timedelta(hours=8))

_OPTIONAL = {'行方标注复核': 'reason', '会话': 'group', '本方身份': 'trader', '收发方向': 'direction'}
_NAMES = {h.casefold(): k for h, k in zip(HEADERS, KEYS)} | _OPTIONAL
_GOLD = (*KEYS[4:], 'reason')

_MAIN = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'
_DOC = 'http://schemas.openxmlformats.org/officeDocument/2006/relationships'
_PKG = 'http://schemas.openxmlformats.org/package/2006/relationships'
_XLSX = 'application/vnd.openxmlformats-officedocument.spreadsheetml'
_SIZE_ERROR = 'Excel 内容过大，请拆分后再导入'
_UNSAFE = '工作簿含宏或外部链接，请移除后再导入'


class _Invalid(ValueError):
    """仅向前端传递固定提示与文件内的位置。"""


def _location(tab, row, message):
    return _Invalid(f'第 {tab + 1} 个工作表第 {row} 行：{message}')


def template_bytes(mode: str) -> bytes:
    if mode not in ('raw', 'gold'):
        raise ValueError('请选择原始或带标注模板')
    headers = HEADERS if mode == 'gold' else HEADERS[:4]
    cells = ''.join(
        f'<c r="{chr(65 + i)}1" t="inlineStr"><is><t>{header}</t></is></c>' for i, header in enumerate(headers)
    )
    columns = ''.join(
        f'<col min="{i}" max="{i}" width="{width}" customWidth="1" style="{int(i in (1, 4, 6, 16))}"/>'
        for i, width in enumerate(
            (19, 9, 24, 52, 15, 18, 22, 14, 14, 14, 14, 14, 14, 14, 14, 18, 22)[: len(headers)], 1
        )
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
            <sheets><sheet name="现券跑批" sheetId="1" r:id="rId1"/></sheets></workbook>''',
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
            <cols>{columns}</cols><sheetData><row r="1">{cells}</row></sheetData></worksheet>''',
        )
    return content.getvalue()


def _chunks(archive, path):
    with archive.open(path) as source:
        tail = b''
        while chunk := source.read(65536):
            window = tail + chunk
            if b'<!DOCTYPE' in window or b'<!ENTITY' in window or b'\x00' in window:
                raise _Invalid('工作簿包含不支持的 XML 内容')
            tail = chunk[-8:]
            yield chunk


def _xml(archive, path):
    if archive.getinfo(path).file_size > 8 * 1024 * 1024:
        raise _Invalid(_SIZE_ERROR)
    return ET.fromstring(b''.join(_chunks(archive, path)))


def _records(archive, path, name):
    # 分块读取，每次只保留一行、一个共享字符串或一条批注。
    parser = ET.XMLPullParser(('start', 'end'))
    stack = []
    record = None
    nodes = 0
    tag = f'{{{_MAIN}}}{name}'
    collection = {'row': 'sheetData', 'si': 'sst', 'comment': 'commentList'}[name]
    parent = f'{{{_MAIN}}}{collection}'
    for chunk in _chunks(archive, path):
        parser.feed(chunk)
        for event, element in parser.read_events():
            if event == 'start':
                if len(stack) >= 128:
                    raise _Invalid(_SIZE_ERROR)
                if element.tag == tag:
                    if record is not None or not stack or stack[-1].tag != parent:
                        raise _Invalid('工作簿的行或文本结构无效')
                    record, nodes = element, 0
                if record is not None:
                    nodes += 1
                    if nodes > 65536:
                        raise _Invalid(_SIZE_ERROR)
                stack.append(element)
            else:
                stack.pop()
                if element is record:
                    yield element
                    record = None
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
            path = targets[sheet.attrib[f'{{{_DOC}}}id']]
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


def _context_notes(comments):
    # 仅保留 R 列的批注文本。重复指向同一格的批注存在歧义，按无批注处理。
    notes = {}
    size = 0
    try:
        for comment in comments:
            ref = re.fullmatch(r'\$?R\$?([1-9][0-9]{0,6})', comment.get('ref', ''), re.IGNORECASE)
            if not ref or int(ref[1]) > 1_048_576:
                continue
            row = int(ref[1])
            text = comment.find(f'{{{_MAIN}}}text')
            note = _rich_text(text) if text is not None and row not in notes else ''
            size += len(note)
            if size > _MAX_CHARS:
                raise _Invalid(_SIZE_ERROR)
            notes[row] = note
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


def _zero_formats(archive):
    if 'xl/styles.xml' not in archive.namelist():
        return {}
    styles = _xml(archive, 'xl/styles.xml')
    widths = {
        fmt.get('numFmtId'): len(fmt.get('formatCode'))
        for fmt in styles.findall(f'{{{_MAIN}}}numFmts/{{{_MAIN}}}numFmt')
        if re.fullmatch('0{2,32}', fmt.get('formatCode', ''))
    }
    return {
        str(i): widths[xf.get('numFmtId')]
        for i, xf in enumerate(styles.findall(f'{{{_MAIN}}}cellXfs/{{{_MAIN}}}xf'))
        if xf.get('numFmtId') in widths
    }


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


def _rows(archive, path, strings, widths, tab):
    previous = 0
    for entry in _records(archive, path, 'row'):
        row = int(entry.get('r', previous + 1))
        if not previous < row <= 1_048_576:
            raise _Invalid('工作表行号无效或顺序错误')
        previous = row
        values = []
        for cell in entry.findall(f'{{{_MAIN}}}c'):
            index = _column(cell.get('r'), tab, row) if 'r' in cell.attrib else len(values) + 1
            if index > MAX_COLS:
                raise _location(tab, row, 'Excel 数据列不能超过 128 列')
            if index <= len(values):
                raise _location(tab, row, '单元格顺序错误或列重复')
            values.extend([None] * (index - len(values) - 1))
            values.append(_cell(cell, strings, widths, tab, row))
        yield row, values


def _sheets(filename, raw):
    if filename.lower().endswith('.xls'):
        if not raw.startswith(bytes.fromhex('D0CF11E0A1B11AE1')):
            raise _Invalid('请上传与扩展名一致的 .xls 工作簿')
        from .tester_xls import iter_xls_sheets

        try:
            for title, rows in iter_xls_sheets(raw):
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
        use_1904, sheets = _workbook(archive)
        strings, widths = _strings(archive), _zero_formats(archive)
        for tab, (title, path, part) in enumerate(sheets):
            comments = _records(archive, part, 'comment') if part else ()
            yield title, _rows(archive, path, strings, widths, tab), use_1904, comments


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
        elif re.fullmatch(r'\d{1,2}:\d{2}(:\d{2}(?:\.\d+)?)?', text):
            if text[1] == ':':
                text = '0' + text
            return time.fromisoformat(text).replace(tzinfo=_LOCAL).isoformat()
        else:
            parts = re.fullmatch(r'(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})(?:[ T](\d{1,2})(:.*))?', text)
            if parts:
                text = f'{parts[1]}-{parts[2]:0>2}-{parts[3]:0>2}'
                if parts[4]:
                    text += f'T{parts[4]:0>2}{parts[5]}'
            instant = datetime.fromisoformat(text.replace('Z', '+00:00'))
        if instant.tzinfo is None:
            instant = instant.replace(tzinfo=_LOCAL)
        return instant.astimezone(_LOCAL).isoformat()
    except (OverflowError, ValueError):
        raise _location(tab, row, '消息时间格式无效') from None


def _header(values, mode, tab, row):
    columns = {}
    for i, value in enumerate(values):
        key = _NAMES.get(value.strip().casefold())
        if key:
            if key in columns:
                raise _location(tab, row, '表头存在重复字段')
            columns[key] = i
    is_gold = any(key in columns for key in _GOLD)
    expected = KEYS if is_gold else KEYS[:4]
    if any(columns.get(key) != index for index, key in enumerate(expected)):
        raise _location(tab, row, '表头名称或顺序不符合现券跑批模板，请使用原始或带标注模板')
    actual = 'gold' if is_gold else 'raw'
    if mode not in ('auto', actual):
        raise _location(tab, row, '表头与导入模式不符，请检查工作簿')
    return columns, actual


def _role(fields, trader, tab, row, note_direction):
    sender = fields['sender'].strip()
    our = fields.get('trader', '').strip() or trader.strip()
    explicit = fields.get('direction', '').strip().lower()
    if explicit in ('发', '发送', '发出', '本方发送', '我方发送', 'sent', 'send'):
        sent = True
    elif explicit in ('收', '接收', '收到', '对方发送', 'received', 'receive'):
        sent = False
    elif explicit:
        raise _location(tab, row, '收发方向请填写发送或接收')
    elif our:
        sent = sender == our
    elif note_direction:
        sent = note_direction == 'sent'
    else:
        sent = bool(re.fullmatch(r'(?:本方|我方|交易员)[A-Za-z0-9]*', sender))
    if sent:
        return 'sent', sender, '对方'
    return 'received', our if our and our != sender else '本方', sender


def _read(filename, raw, mode, trader):
    items = []
    restored_sessions = set()
    count = chars = sessions = 0
    for tab, (title, rows, use_1904, comments) in enumerate(_sheets(filename, raw)):
        groups = {}
        note_groups = {}
        notes = {}
        times = {}
        columns = current = None
        previous = 0
        for row, cells in rows:
            if len(cells) > MAX_COLS:
                raise _location(tab, row, 'Excel 数据列不能超过 128 列')
            values = [_text(cell) for cell in cells]
            chars += sum(map(len, values))
            if chars > _MAX_CHARS:
                raise _Invalid(_SIZE_ERROR)
            if not any(value.strip() for value in values):
                continue
            if columns is None:
                columns, mode = _header(values, mode, tab, row)
                if columns.get('reason') == 17:
                    notes = _context_notes(comments)
                continue
            count += 1
            if count > MAX_ROWS:
                raise _location(tab, row, 'Excel 非空数据行不能超过 50000 行')
            fields = {key: values[i] if i < len(values) else '' for key, i in columns.items()}
            group = fields.get('group', '').strip()
            detail = {key: fields.get(key, '') for key in _GOLD} if mode == 'gold' else {}
            if mode == 'gold':
                for key in KEYS[8:15]:
                    col = columns[key]
                    if col < len(cells) and isinstance(cells[col], Decimal):
                        detail[key] = _price_or_quantity(cells[col])
            has_detail = any(value.strip() for value in detail.values())
            if any(fields[key].strip() for key in KEYS[:4]):
                if not fields['sender'].strip() or not fields['text'].strip():
                    raise _location(tab, row, '发送方和消息内容不能为空')
                serial = fields['seq'].strip()
                if serial and not re.fullmatch(r'[0-9]{1,15}(?:\.0+)?', serial):
                    raise _location(tab, row, '序号应为非负整数')
                context = (
                    read_context_note(notes[row], fields['sender'], serial, fields['text']) if row in notes else None
                )
                # 手填会话与批注代码各自分组；只有校验通过且无手填会话时才跨序号重置。
                restored = context is not None and not group
                sessions_by_group = note_groups if restored else groups
                key = context[0] if restored else group
                last_seq, session = sessions_by_group.get(key, (0, ''))
                seq = int(serial.split('.')[0]) if serial else last_seq + 1
                if not session or (not restored and seq <= last_seq):
                    sessions += 1
                    session = f's{sessions}'
                sessions_by_group[key] = seq, session
                if restored and not trader and not fields.get('direction') and not fields.get('trader'):
                    restored_sessions.add(session)
                direction, our, peer = _role(fields, trader, tab, row, context[1] if context else '')
                time_col = columns['time']
                stamp = _timestamp(cells[time_col] if time_col < len(cells) else None, use_1904, tab, row)
                prior = times.get(session, '')
                if stamp and 'T' not in stamp and 'T' in prior:
                    stamp = prior.split('T', 1)[0] + 'T' + stamp
                stamp = stamp or prior
                times[session] = stamp
                current = {
                    'mid': f'm{len(items) + 1}',
                    'session': session,
                    'seq': seq,
                    'time': stamp,
                    'text': fields['text'],
                    'sender': fields['sender'],
                    'our': our,
                    'peer': peer,
                    'direction': direction,
                    'sheet': title,
                    'row': row,
                    'tab': tab,
                    'gold': [],
                }
                items.append(current)
            elif has_detail:
                if (
                    current is None
                    or row != previous + 1
                    or (group and groups.get(group, (0, ''))[1] != current['session'])
                ):
                    raise _location(tab, row, '标注明细没有可连续归属的同会话消息')
            else:
                current = None
                continue
            if has_detail:
                settle = columns['settle']
                if (
                    settle < len(cells)
                    and isinstance(cells[settle], (Decimal, int, float))
                    and 10_000 <= cells[settle] < 2_958_466
                ):
                    detail['settle'] = _timestamp(cells[settle], use_1904, tab, row)[:10]
                current['gold'].append(detail)
            previous = row
    if not items:
        raise _Invalid('工作簿中没有有效消息，请填写发送方和消息内容')
    if restored_sessions:
        references = reoffer_references(items, restored_sessions)
        for item in items:
            if item['mid'] in references:
                item['prior_ticket'] = references[item['mid']]
    return mode, items


def import_workbook(filename: str, raw: bytes, mode: str = 'auto', trader: str = '') -> tuple[str, list[dict]]:
    """整份验证完成后才返回消息，拒绝部分成功及在错误里泄露单元格内容。"""
    if mode not in ('auto', 'raw', 'gold'):
        raise ValueError('导入模式无效')
    if not raw:
        raise ValueError('上传文件为空')
    if len(raw) > MAX_BYTES:
        raise ValueError('Excel 文件不能超过 16 MiB')
    try:
        return _read(filename, raw, mode, trader)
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
    return tuple(item[field].replace('\r\n', '\n').replace('\r', '\n').strip() for field in ('sender', 'text'))


def associate(items: list[dict], labels: list[dict]) -> tuple[dict, list[dict]]:
    """按各自出现顺序一对一消费，保持两边所有原值及未匹配标注顺序。"""
    remaining = defaultdict(deque)
    for item in items:
        remaining[_key(item)].append(item['mid'])
    links, unmatched = {}, []
    for label in labels:
        matches = remaining.get(_key(label))
        if matches:
            links[matches.popleft()] = label
        else:
            unmatched.append(label)
    return links, unmatched
