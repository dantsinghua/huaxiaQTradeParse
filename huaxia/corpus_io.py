"""华夏理财终端八列与旧版四列语料导入模板（XLSX/CSV）、安全反序列化及原始演示语料目录公共模块。

下沉至纯后端公共层后，独立前端（Nginx 静态托管）可直接调用 `msg_receiver` 的 `/v1/*` 接口完成
模板下载、XLSX/CSV 批量导入拆解与演示场景获取，彻底摆脱对有状态 Python BFF (`msg_tester_web`) 的依赖。
"""
from __future__ import annotations

import csv
import io
import json
import os
from pathlib import Path
import posixpath
import re
import sys
import tempfile
import xml.etree.ElementTree as ET
import zipfile
import zlib

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.export_excel_results import Workbook

XLSX_NS = {'m': 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'}
MAX_XLSX_UNCOMPRESSED_BYTES = 64 * 1024 * 1024
MAX_XLSX_ROWS = 50_000
MAX_XLSX_COLS = 64
MAX_IMPORT_TEXT_CHARS = 16 * 1024 * 1024
MAX_CSV_IMPORT_BYTES = 16 * 1024 * 1024
_CELL_REF_RE = re.compile(r'([A-Z]{1,3})([1-9]\d{0,6})')

TEMPLATE_SAMPLE_ROWS = [
    {
        'role': '我方',
        'our_party': '我方交易员',
        'counterparty': '平安信用债',
        'content': '4.4411Y+NY  242580011.IB  25工行永续债01BC  2.2575*/2.2575*  --*/1000*+4000*  AAA/AAA  平安  中债  2.2306/2.5074',
    },
    {
        'role': '我方',
        'our_party': '我方交易员',
        'counterparty': '平安信用债',
        'content': '我要收券，实际bid 2.255，询ofr 2.26 2000万',
    },
    {
        'role': '对方',
        'our_party': '我方交易员',
        'counterparty': '平安信用债',
        'content': '暂时坚持2575了',
    },
    {
        'role': '我方',
        'our_party': '我方交易员',
        'counterparty': '平安信用债',
        'content': '二永有什么ofr吗',
    },
    {
        'role': '对方',
        'our_party': '我方交易员',
        'counterparty': '平安信用债',
        'content': '4.54Y+5Y  232580016.IB  25农行二级资本债01A(BC)  AAA  2.16*/2.16  1000/1000*+3000*  中债估值:2.1348',
    },
    {
        'role': '对方',
        'our_party': '我方交易员',
        'counterparty': '平安信用债',
        'content': '4.48Y+N  242580017.IB  25农行永续债01BC  AAA  2.27*/2.265*  --/5000  中债估值:2.2327',
    },
    {
        'role': '我方',
        'our_party': '我方交易员',
        'counterparty': '平安信用债',
        'content': '25农行永续债01BC 27有出吗',
    },
    {
        'role': '对方',
        'our_party': '我方交易员',
        'counterparty': '平安信用债',
        'content': '4.44Y+N  242580011.IB  25工行永续债01BC  AAA  2.26/2.2575*  --/1000  中债估值:2.2306\n\n2.26 给你 2k',
    },
    {
        'role': '我方',
        'our_party': '我方交易员',
        'counterparty': '平安信用债',
        'content': '给我吧',
    },
    {
        'role': '对方',
        'our_party': '我方交易员',
        'counterparty': '平安信用债',
        'content': 'done',
    },
    {
        'role': '对方',
        'our_party': '我方交易员',
        'counterparty': '平安信用债',
        'content': '【平安】1) 4.44Y + N  242580011  25工行永续债01BC  2.26行权  2000  12.04+0 信银理财 出给 中国理财',
    },
]


def build_template_xlsx_bytes(*, layout: str = 'legacy') -> bytes:
    if layout == 'terminal':
        from huaxia.tester_batch_io import template_bytes
        return template_bytes('raw', layout='terminal')
    wb = Workbook('会话语料批量导入模板')
    wb.sheet(
        '会话导入语料',
        [
            ('role', '消息角色'),
            ('our_party', '我方'),
            ('counterparty', '对方'),
            ('content', '消息内容'),
        ],
        TEMPLATE_SAMPLE_ROWS,
        note='请从数据行起按对话先后顺序填写：消息角色（填“我方”或“对方”）、我方名称、对方名称、消息内容。同一对（我方+对方）将作为同一会话上下文逐条串行解析。',
        source='标准4列导入模板：消息角色 / 我方 / 对方 / 消息内容',
        freeze=4,
    )
    with tempfile.TemporaryDirectory(prefix='hx-tpl-') as td:
        tmp_path = Path(td) / 'template.xlsx'
        wb.save(tmp_path)
        return tmp_path.read_bytes()


def build_template_csv_bytes(*, layout: str = 'legacy') -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf)
    if layout == 'terminal':
        from huaxia.terminal_messages import TERMINAL_HEADERS
        writer.writerow(TERMINAL_HEADERS)
        return ('\ufeff' + buf.getvalue()).encode('utf-8')
    writer.writerow(['消息角色', '我方', '对方', '消息内容'])
    for r in TEMPLATE_SAMPLE_ROWS:
        writer.writerow([r['role'], r['our_party'], r['counterparty'], r['content']])
    return ('\ufeff' + buf.getvalue()).encode('utf-8')


def _col_index_from_ref(cell_ref: str) -> int:
    m = _CELL_REF_RE.fullmatch(str(cell_ref or '').strip().upper())
    if not m:
        raise ValueError('XLSX_CELL_REF_INVALID')
    idx = 0
    for ch in m.group(1):
        idx = idx * 26 + (ord(ch) - ord('A') + 1)
    col = idx - 1
    if col < 0 or col >= MAX_XLSX_COLS:
        raise ValueError('XLSX_COLUMN_LIMIT_EXCEEDED')
    return col


def rows_to_batch_messages(raw_rows: list[list[str]], *, domain='spot_bond', identity_profile=None) -> list[dict]:
    """带八列表头时与页面跑批共用校验、排序和双方映射。"""
    from huaxia.terminal_messages import is_terminal_header
    from huaxia.tester_batch_io import is_legacy_batch_header, legacy_text_messages
    for idx, row in enumerate(raw_rows):
        if not any(str(v or '').strip() for v in row):
            continue
        if is_terminal_header(row):
            from huaxia.tester_batch_io import terminal_text_messages
            return terminal_text_messages(raw_rows[idx + 1:], header=row)
        if is_legacy_batch_header(row):
            return legacy_text_messages(raw_rows[idx:], domain=domain, identity_profile=identity_profile)
        trimmed_row = list(row)
        while trimmed_row and not str(trimmed_row[-1] or '').strip():
            trimmed_row.pop()
        if str(row[0]).strip() == '消息角色' and (len(trimmed_row) >= 8 or '对方用户类型' in trimmed_row):
            raise ValueError('八列表头或列次序错误')
        break
    cleaned_rows = []
    for row in raw_rows:
        cols = [str(c or '').strip() for c in row]
        if not any(cols):
            continue
        c0 = cols[0].splitlines()[0].strip() if cols else ''
        if (
            c0 in ('消息角色', 'role', 'message_role')
            or '标准4列导入模板' in c0
            or '会话语料批量导入模板' in c0
            or c0.startswith('请从数据行起')
        ):
            continue
        if len(cols) < 4:
            if len(cols) == 2:
                cols = [cols[0], '我方交易员', '对手方', cols[1]]
            else:
                continue
        role_val, our_val, peer_val, content_val = cols[0], cols[1], cols[2], '\n'.join(cols[3:]).strip()
        if not content_val:
            continue
        our_p = our_val or '我方交易员'
        peer_p = peer_val or '对手方'
        cleaned_rows.append({
            'role': role_val or '我方',
            'our_party': our_p,
            'counterparty': peer_p,
            'session_id': f'{our_p}-{peer_p}',
            'raw_text': content_val,
        })
    if not cleaned_rows:
        raise ValueError('未识别到有效语料行，请确认包含 4 列：消息角色、我方、对方、消息内容')
    return cleaned_rows


_M = '{http://schemas.openxmlformats.org/spreadsheetml/2006/main}'
_REL_NS = '{http://schemas.openxmlformats.org/officeDocument/2006/relationships}'
_PKG_REL = '{http://schemas.openxmlformats.org/package/2006/relationships}'
# 单个工作簿所有 XML 部件累计的元素数上限（流式计数，超限即停，不先建整棵 DOM）。
MAX_XLSX_XML_NODES = 2_000_000
MAX_XLSX_SHARED_STRINGS = 1_000_000
_XML_READ_CHUNK = 64 * 1024


class _XlsxBudget:
    """整本工作簿共享的解压字节与 XML 节点预算。"""

    def __init__(self) -> None:
        self.bytes_used = 0
        self.nodes = 0


def _stream_xml(zf: zipfile.ZipFile, entry_name: str, budget: _XlsxBudget, on_end) -> None:
    """边解压边增量解析，`on_end(elem, stack)` 返回 True 的元素立即从父节点摘除以释放内存。"""
    info = zf.getinfo(entry_name)
    if info.file_size > MAX_XLSX_UNCOMPRESSED_BYTES - budget.bytes_used:
        raise ValueError('XLSX_ZIP_SIZE_LIMIT_EXCEEDED')
    parser = ET.XMLPullParser(events=('start', 'end'))
    stack: list[ET.Element] = []

    def drain() -> None:
        for event, elem in parser.read_events():
            if event == 'start':
                budget.nodes += 1
                if budget.nodes > MAX_XLSX_XML_NODES:
                    raise ValueError('XLSX_XML_NODE_LIMIT_EXCEEDED')
                stack.append(elem)
                continue
            stack.pop()
            if on_end(elem, stack) and stack:
                stack[-1].remove(elem)

    tail = b''
    with zf.open(info) as fp:
        while True:
            chunk = fp.read(_XML_READ_CHUNK)
            if not chunk:
                break
            budget.bytes_used += len(chunk)
            if budget.bytes_used > MAX_XLSX_UNCOMPRESSED_BYTES:
                raise ValueError('XLSX_ZIP_SIZE_LIMIT_EXCEEDED')
            probe = tail + chunk
            if b'<!DOCTYPE' in probe or b'<!ENTITY' in probe or b'\x00' in chunk:
                raise ValueError('XLSX_XML_UNSAFE')
            tail = chunk[-16:]
            parser.feed(chunk)
            drain()
    parser.close()
    drain()


def _xlsx_sheet_entry(target: str) -> str:
    target = str(target or '').replace('\\', '/')
    joined = target.lstrip('/') if target.startswith('/') else 'xl/' + target
    entry = posixpath.normpath(joined)
    if entry.startswith(('../', '/')) or entry in ('.', '..') or not entry.startswith('xl/'):
        raise ValueError('XLSX_WORKSHEET_TARGET_INVALID')
    return entry


def _xlsx_matrix(raw_bytes: bytes, *, sheet_ids=None) -> list[list[str]]:
    if len(raw_bytes) > MAX_XLSX_UNCOMPRESSED_BYTES:
        raise ValueError('XLSX_ZIP_SIZE_LIMIT_EXCEEDED')
    try:
        return _xlsx_matrix_stream(raw_bytes, sheet_ids=sheet_ids)
    except (zlib.error, EOFError):
        raise ValueError('XLSX_CORRUPT') from None


def _xlsx_matrix_stream(raw_bytes: bytes, *, sheet_ids=None) -> list[list[str]]:
    budget = _XlsxBudget()
    with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
        total_declared = sum(zi.file_size for zi in zf.infolist() if not zi.is_dir())
        if total_declared > MAX_XLSX_UNCOMPRESSED_BYTES:
            raise ValueError('XLSX_ZIP_SIZE_LIMIT_EXCEEDED')

        sheets = [] if sheet_ids is None else sheet_ids

        def on_workbook(elem, stack):
            if elem.tag == _M + 'sheet' and len(sheets) < 2:
                sheets.append(elem.attrib.get(_REL_NS + 'id') or '')
            return True

        _stream_xml(zf, 'xl/workbook.xml', budget, on_workbook)
        if not sheets:
            raise ValueError('XLSX_NO_WORKSHEET')

        rels: dict[str, str] = {}

        def on_rels(elem, stack):
            if 'Id' in elem.attrib and 'Target' in elem.attrib:
                rels.setdefault(elem.attrib['Id'], elem.attrib['Target'])
            return True

        _stream_xml(zf, 'xl/_rels/workbook.xml.rels', budget, on_rels)

        sst: list[str] = []
        if 'xl/sharedStrings.xml' in zf.namelist():
            sst_chars = [0]

            def on_sst(elem, stack):
                if elem.tag == _M + 'si' and len(stack) == 1:
                    text = ''.join(t.text or '' for t in elem.iter(_M + 't'))
                    sst_chars[0] += len(text)
                    if len(sst) >= MAX_XLSX_SHARED_STRINGS:
                        raise ValueError('XLSX_SHARED_STRING_LIMIT_EXCEEDED')
                    if sst_chars[0] > MAX_IMPORT_TEXT_CHARS * 4:
                        raise ValueError('XLSX_TEXT_LIMIT_EXCEEDED')
                    sst.append(text)
                    return True
                # si 内部节点留到 si 结束时一起取文本；其余层级随读随弃。
                return not any(s.tag == _M + 'si' for s in stack[1:2])

            _stream_xml(zf, 'xl/sharedStrings.xml', budget, on_sst)

        rid = sheets[0]
        if rid not in rels:
            raise ValueError('XLSX_WORKSHEET_REL_NOT_FOUND')
        sheet_entry = _xlsx_sheet_entry(rels[rid])
        matrix: list[list[str]] = []
        totals = {'rows': 0, 'chars': 0}

        def on_sheet(elem, stack):
            if elem.tag == _M + 'row' and stack and stack[-1].tag == _M + 'sheetData':
                totals['rows'] += 1
                if totals['rows'] > MAX_XLSX_ROWS:
                    raise ValueError('XLSX_ROW_LIMIT_EXCEEDED')
                row_cells: dict[int, str] = {}
                for c_idx, c in enumerate(elem.findall('m:c', XLSX_NS)):
                    ref = c.attrib.get('r')
                    col_idx = _col_index_from_ref(ref) if ref else c_idx
                    if col_idx >= MAX_XLSX_COLS:
                        raise ValueError('XLSX_COLUMN_LIMIT_EXCEEDED')
                    t = c.attrib.get('t')
                    if t == 's':
                        raw_s_idx = (c.findtext('m:v', '', XLSX_NS) or '').strip()
                        if not raw_s_idx:
                            val = ''
                        else:
                            try:
                                s_idx = int(raw_s_idx)
                            except ValueError:
                                raise ValueError('XLSX_SHARED_STRING_INDEX_INVALID') from None
                            if not (0 <= s_idx < len(sst)):
                                raise ValueError('XLSX_SHARED_STRING_INDEX_OUT_OF_RANGE')
                            val = sst[s_idx]
                    elif t == 'inlineStr':
                        val = ''.join(x.text or '' for x in c.findall('.//m:t', XLSX_NS))
                    else:
                        val = c.findtext('m:v', '', XLSX_NS) or ''
                    totals['chars'] += len(val)
                    if totals['chars'] > MAX_IMPORT_TEXT_CHARS:
                        raise ValueError('XLSX_TEXT_LIMIT_EXCEEDED')
                    row_cells[col_idx] = val
                if row_cells:
                    max_c = min(max(row_cells), MAX_XLSX_COLS - 1)
                    matrix.append([row_cells.get(i, '') for i in range(max_c + 1)])
                return True
            # 行内节点等行结束时统一处理；行外节点读完即弃。
            return not any(s.tag == _M + 'row' for s in stack)

        _stream_xml(zf, sheet_entry, budget, on_sheet)
    return matrix


def parse_four_column_xlsx(raw_bytes: bytes, *, domain='spot_bond', identity_profile=None) -> list[dict]:
    from huaxia.tester_batch_io import is_legacy_batch_header, terminal_workbook_messages
    def batch_messages():
        return terminal_workbook_messages('terminal.xlsx', raw_bytes, domain=domain, identity_profile=identity_profile)

    sheets = []
    try:
        rows = _xlsx_matrix(raw_bytes, sheet_ids=sheets)
    except ValueError as exc:
        # 旧模板的列数/记录上限较小。八列工作簿由与跑批相同的读取器独立执行全部预算校验。
        if str(exc) in ('XLSX_COLUMN_LIMIT_EXCEEDED', 'XLSX_ROW_LIMIT_EXCEEDED', 'XLSX_TEXT_LIMIT_EXCEEDED',
                        'XLSX_COLUMN_INVALID'):
            messages = batch_messages()
            if messages is not None:
                return messages
        raise
    from huaxia.terminal_messages import is_terminal_header
    header = next((row for row in rows if any(x.strip() for x in row)), ())
    if (len(sheets) > 1 or not header or is_terminal_header(header)
            or is_legacy_batch_header(header) or '对方用户类型' in header):
        messages = batch_messages()
        if messages is not None:
            return messages
    return rows_to_batch_messages(rows)


def parse_four_column_text(raw_text: str, *, domain='spot_bond', identity_profile=None) -> list[dict]:
    if len(raw_text) > MAX_IMPORT_TEXT_CHARS:
        raise ValueError('CSV_SIZE_LIMIT_EXCEEDED')
    s = raw_text.lstrip('\ufeff')
    if not s.strip():
        raise ValueError('EMPTY_IMPORT_TEXT')
    first_line = next(line for line in s.splitlines() if line.strip())
    delimiter = '\t' if '\t' in first_line else ','
    reader = csv.reader(io.StringIO(s), delimiter=delimiter)
    rows: list[list[str]] = []
    try:
        for idx, r in enumerate(reader, 1):
            if idx > MAX_XLSX_ROWS:
                raise ValueError('CSV_ROW_LIMIT_EXCEEDED')
            rows.append(r)
    except csv.Error:
        raise ValueError('CSV_FORMAT_INVALID') from None
    return rows_to_batch_messages(rows, domain=domain, identity_profile=identity_profile)


def decode_uploaded_messages(filename: str, raw: bytes, *, domain='spot_bond', identity_profile=None) -> list[dict]:
    options = dict(domain=domain, identity_profile=identity_profile)
    if filename.lower().endswith('.xlsx') or raw[:4] == b'PK\x03\x04':
        return parse_four_column_xlsx(raw, **options)
    if filename.lower().endswith('.xls'):
        from huaxia.tester_batch_io import terminal_workbook_messages
        return terminal_workbook_messages(filename, raw, **options) or rows_to_batch_messages([])
    if len(raw) > MAX_CSV_IMPORT_BYTES:
        raise ValueError('CSV_SIZE_LIMIT_EXCEEDED')
    text = None
    for enc in ('utf-8-sig', 'gb18030', 'utf-8'):
        try:
            text = raw.decode(enc)
            break
        except UnicodeDecodeError:
            continue
    if text is None:
        raise ValueError('无法解码导入文件，请使用 UTF-8 或 GBK 编码的 CSV 或标准 XLSX')
    return parse_four_column_text(text, **options)


def build_preset_catalog() -> list[dict]:
    """构建现券与资金真实原始对话语料目录（支持通过环境变量 `PRESET_FILE` 指定自定义 JSON 示例文件覆盖，零预置解析结果）。"""
    custom_preset_path = (os.environ.get('PRESET_FILE') or '').strip()
    if custom_preset_path:
        cp = Path(custom_preset_path) if Path(custom_preset_path).is_absolute() else (ROOT / custom_preset_path)
        if cp.is_file():
            loaded = json.loads(cp.read_text(encoding='utf-8-sig'))
            if isinstance(loaded, list) and loaded:
                return loaded
            if isinstance(loaded, dict) and isinstance(loaded.get('presets'), list) and loaded['presets']:
                return loaded['presets']
    c2_text = (
        'ofr: 1.59Y+2Y 256250.SH 24湖产06 中债1.7705 AAA/AAA 1.72*出2200 '
        '2.74Y 281148.SH 25松阳01 中债2.0732 AA/-- 2.03*出3000 '
        '2.92Y 281580.SH 26西创K1 中债1.9587 AA/-- 1.93*出4000 '
        '2.96Y+2Y 282071.SH 26环湖01 中债2.0613 AA/-- 2.03*出5000 '
        '2.96Y+2Y 282101.SH 26长国02 中债2.0113 AAA/-- 2.03*出5000 '
        '2.97Y 282171.SH 26衢产Z1 中债2.0152 AAA/-- 1.98*出4000 '
        '4.34Y 259439.SH 25芜控03 中债2.1137 AAA/-- 2.06*出4000 '
        '4.96Y 282131.SH 26湖城02 中债2.1973 AAA/AAA 2.15*出5000 '
        '5Y 520003.SZ 26锡科K2 中债0 AA+/-- 2.13*出5000'
    )
    msg_file = ROOT / 'datasets/spot_bond/messages.jsonl'
    c7_text = c2_text
    if msg_file.is_file():
        for ln in msg_file.read_text(encoding='utf-8').splitlines():
            if '"source_cell": "C7"' in ln and '"批量语料"' in ln:
                c7_text = json.loads(ln)['raw_text']
                break

    def _mk_msgs(our_p: str, peer_p: str, pairs: list[tuple[str, str]]) -> list[dict]:
        return [
            {
                'role': role,
                'our_party': our_p,
                'counterparty': peer_p,
                'session_id': f'{our_p}-{peer_p}',
                'raw_text': txt,
            }
            for role, txt in pairs
        ]

    return [
        {
            'preset_id': 'fuzzy_eryong',
            'domain': 'spot_bond',
            'label': '① 模糊询价二永 → 多候选成交',
            'description': '单券对峙后发起品种级模糊询价(sfi-xxxx)，对手贴农行二永多候选报价，挑券议价并生成正式成交单五要素',
            'our_party': '我方交易员',
            'counterparty': '平安信用债',
            'messages': _mk_msgs(
                '我方交易员',
                '平安信用债',
                [
                    ('我方', TEMPLATE_SAMPLE_ROWS[0]['content']),
                    ('我方', '2.26出吗'),
                    ('对方', TEMPLATE_SAMPLE_ROWS[2]['content']),
                    ('我方', TEMPLATE_SAMPLE_ROWS[3]['content']),
                    ('对方', TEMPLATE_SAMPLE_ROWS[4]['content']),
                    ('对方', TEMPLATE_SAMPLE_ROWS[5]['content']),
                    ('我方', TEMPLATE_SAMPLE_ROWS[6]['content']),
                    ('对方', TEMPLATE_SAMPLE_ROWS[7]['content']),
                    ('我方', TEMPLATE_SAMPLE_ROWS[8]['content']),
                    ('对方', TEMPLATE_SAMPLE_ROWS[9]['content']),
                    ('对方', TEMPLATE_SAMPLE_ROWS[10]['content']),
                ],
            ),
        },
        {
            'preset_id': 'bid_ask_ofr_highlight',
            'domain': 'spot_bond',
            'label': '② 收券 Bid 2.55 询 Ofr 2.60 高亮',
            'description': '我方收券实际 Bid 2.55 询 Ofr 2.60 目标侧高亮，非标尾数 57 还原改价并触发成交接口推送',
            'our_party': '我方交易员',
            'counterparty': '国利信用债',
            'messages': _mk_msgs(
                '我方交易员',
                '国利信用债',
                [
                    ('对方', '3.50Y+N 242580034.IB 25成都银行永续债01 AAA --/2.60* --/3000 中债估值:2.5680 【国利】'),
                    ('我方', '25成都银行永续债01 我要收券，实际bid 2.55，询ofr 2.60 2000万'),
                    ('对方', '2.57最低了，2000可以给'),
                    ('我方', '57给我吧'),
                    ('对方', '【国利】1) 3.50Y+N 242580034.IB 25成都银行永续债01 2.57行权 2000 12.08+0 招银理财 出给 中国理财'),
                ],
            ),
        },
        {
            'preset_id': 'batch_quotes_25',
            'domain': 'spot_bond',
            'label': '③ 批量私域报价(9+25只) + 单券成交',
            'description': '批量解析多段紧凑私域行情并推送批量报价接口，随后点选 25共享01 单券议价至口头 done',
            'our_party': '我方交易员',
            'counterparty': '上田信用债',
            'messages': _mk_msgs(
                '我方交易员',
                '上田信用债',
                [
                    ('对方', c2_text),
                    ('对方', c7_text),
                    ('我方', '25共享01 10有出吗，要2k'),
                    ('对方', '2.09可以给2000'),
                    ('我方', '给我吧'),
                    ('对方', 'done'),
                ],
            ),
        },
        {
            'preset_id': 'money_repo_flow',
            'domain': 'money_market',
            'label': '① 正回购询价 → 改利率改量改本方户',
            'description': '对手发7D分级起点行情，本方发起正回购六要素询价，连续经历改利率、减量、增量与更正本方账户',
            'our_party': '华夏资金交易员',
            'counterparty': '股份行资金台',
            'messages': _mk_msgs(
                '华夏资金交易员',
                '股份行资金台',
                [
                    ('对方', '7d 1.58 单笔5k起，1.57 单笔1亿起 押AAA存单或利率'),
                    ('我方', '青禾稳健19号借7D，6200万，1.57%，发海岳信托锦程8号。'),
                    ('对方', '上面这笔利率改成1.543%，其他不动。'),
                    ('我方', '这笔金额减到4800万。'),
                    ('我方', '还是这笔，金额再增加650万。'),
                    ('我方', '这笔本方账户改为青禾稳健20号。'),
                ],
            ),
        },
        {
            'preset_id': 'money_dual_inquiry_cancel',
            'domain': 'money_market',
            'label': '② 双单并行(隔夜+7D) → 定向修改与撤单',
            'description': '同一会话内并行发起隔夜正回购与7D逆回购两笔询价，分别按序数/期限精准改量改价，并撤消第一笔隔夜单',
            'our_party': '华夏资金交易员',
            'counterparty': '城商行资金台',
            'messages': _mk_msgs(
                '华夏资金交易员',
                '城商行资金台',
                [
                    ('我方', '第一笔：青禾稳健19号借隔夜8100万，1.49%，发海岳信托锦程8号。'),
                    ('我方', '另起第二笔：青禾稳健19号出7D 2650万，1.56%。'),
                    ('对方', '第一笔隔夜金额改为7950万。'),
                    ('我方', '第二笔7天利率更正为1.552%。'),
                    ('我方', '第一笔隔夜取消，第二笔7天保持。'),
                ],
            ),
        },
        {
            'preset_id': 'money_collateral_check',
            'domain': 'money_market',
            'label': '③ 资金询价 + 押券清单 + 逐券折扣验券',
            'description': '发起信用债质押正回购并提报3只拟押券清单，对手逐券返回通过/不通过与95折/90折结果（绝不误当回购利率）',
            'our_party': '华夏资金交易员',
            'counterparty': '券商资管资金台',
            'messages': _mk_msgs(
                '华夏资金交易员',
                '券商资管资金台',
                [
                    ('我方', '汇盈2号 借7天 1.5亿 1.52% 押信用债，先帮看下券'),
                    ('我方', '券清单\n1105001\n1680102\n102400866'),
                    ('对方', '1105001.IB  11工行01   不通过\n1680102.IB  16鄂科投债  95折 通过'),
                    ('对方', '102400866.IB 24首旅MTN011B 90折 通过'),
                    ('我方', '好，发海岳信托锦程8号'),
                ],
            ),
        },
    ]


def build_presets() -> dict[str, tuple[str, list[dict]]]:
    """兼容字典签名 `{preset_id: (domain, messages)}`。"""
    return {item['preset_id']: (item['domain'], item['messages']) for item in build_preset_catalog()}


def read_es_sample_bytes(kind: str) -> tuple[str, bytes] | None:
    clean_k = (kind or '').strip().lower()
    if clean_k not in ('bond', 'org', 'plan', 'prod'):
        return None
    fname = f'hx_yingmi_{clean_k}_es_sync_20261208.txt'
    for folder in ('es_templates', 'es_sync_samples'):
        sample_p = ROOT / 'datasets' / folder / fname
        if sample_p.is_file():
            return fname, sample_p.read_bytes()
    return None
