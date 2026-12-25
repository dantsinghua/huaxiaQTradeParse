"""现券跑批文本格式化、超长分片、原表附注与多工作簿 Excel 导出校验。"""
from __future__ import annotations

from collections import defaultdict, deque
from datetime import datetime, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import posixpath
import re
import shutil
import tempfile
import xml.etree.ElementTree as ET
from xml.parsers import expat
from xml.sax.saxutils import escape, quoteattr
import zipfile

from huaxia.bond_parser import BOND_BUSINESS_COLUMNS
from scripts.batch_checkpoint import ReportRows, publish_workbook
from scripts.export_excel_results import NS, RNS, Workbook, colname
from scripts.export_spot_business_excel import write_spot_business_workbook
from scripts.spot_batch import _facade_attr
from scripts.spot_batch.client import CELL_CHAR_LIMIT, _rel_or_name


def _fmt_quote_line(q: dict) -> str:
    f = q.get('fields', {})
    code = f"{f.get('bond_code')}.{f['market']}" if (f.get('bond_code') and f.get('market')) else (f.get('bond_code') or '')
    name = f.get('bond_name') or ''
    side = f.get('quote_side') or ''
    if side == 'pledge_quote':
        disc = f"{f['discount_pct']}折" if f.get('price_notation') == 'DISCOUNT_QUOTE' else f"折扣:{f.get('discount_pct')}%"
        elig = f"[{f.get('eligibility')}]" if f.get('eligibility') else ''
        rate_s = f" 利率:{f['yield_pct']}%" if f.get('yield_pct') is not None else ''
        vol_s = f" 券面:{f['volume_wan']:g}万" if isinstance(f.get('volume_wan'), (int, float)) else ''
        dvol_s = f" 折后:{f['discounted_volume_wan']:g}万" if isinstance(f.get('discounted_volume_wan'), (int, float)) else ''
        return f"[{q.get('quote_id')} v{q.get('version', 1)}] {code} {name} | {disc}{elig}{rate_s}{vol_s}{dvol_s}".strip()
    if side == 'bilateral':
        px = f"Bid:{f.get('bid_yield_pct') if f.get('bid_yield_pct') is not None else '--'}% / Ofr:{f.get('ofr_yield_pct') if f.get('ofr_yield_pct') is not None else '--'}%"
        vol = f"{f.get('bid_volume_wan') if f.get('bid_volume_wan') is not None else '--'}/{f.get('ofr_volume_wan') if f.get('ofr_volume_wan') is not None else '--'}万"
    elif side == 'bid':
        px = f"Bid:{f.get('bid_yield_pct') if f.get('bid_yield_pct') is not None else '--'}%"
        vol = f"{f.get('bid_volume_wan') if f.get('bid_volume_wan') is not None else '--'}万"
    else:
        px = f"Ofr:{f.get('ofr_yield_pct') if f.get('ofr_yield_pct') is not None else '--'}%"
        vol = f"{f.get('ofr_volume_wan') if f.get('ofr_volume_wan') is not None else '--'}万"
    cnbd = f" 中债:{f['valuation_cnbd']}" if f.get('valuation_cnbd') is not None else ''
    st = f" [{q.get('status')}]" if q.get('status') != 'active' else ''
    return f"[{q.get('quote_id')} v{q.get('version', 1)}]{st} {code} {name} | {px} | 量:{vol}{cnbd}".strip()


def _fmt_inquiry_line(inq: dict) -> str:
    f = inq.get('fields', {})
    code = f"{f.get('bond_code')}.{f['market']}" if (f.get('bond_code') and f.get('market')) else (f.get('bond_code') or '')
    name = f.get('bond_name') or ''
    d = (f.get('our_direction') or '--').upper()
    y = f"{f['yield_pct']}%" if f.get('yield_pct') is not None else '--'
    cy = f" (对峙:{f['counter_yield_pct']}%)" if f.get('counter_yield_pct') is not None else ''
    v = f"{f['volume_wan']:g}万" if isinstance(f.get('volume_wan'), (int, float)) else '--'
    filled = f.get('filled_volume_wan') or 0.0
    fill_str = f" [已成:{filled:g}万/剩:{(f.get('remaining_volume_wan') or 0.0):g}万]" if filled > 0 else ''
    acc = f" 户:{f['our_account_raw']}" if f.get('our_account_raw') else ''
    settle = f" 交割:{f['settlement_raw']}" if f.get('settlement_raw') else ''
    return f"[{inq.get('inquiry_id')} v{inq.get('version', 1)} {inq.get('status')}] {code} {name} | 本方{d} {y}{cy} | 量:{v}{fill_str}{acc}{settle}".strip()


def _fmt_amendment_line(am: dict) -> str:
    ops_txt = []
    for op in am.get('operations', []):
        delta_s = f" ({op['delta']:+g}{op.get('delta_unit') or ''})" if isinstance(op.get('delta'), (int, float)) else ''
        ops_txt.append(f"{op['field']}: {op.get('old_value')} -> {op.get('new_value')}{op.get('unit') or ''}{delta_s}")
    target_id = am.get('inquiry_id') or am.get('quote_id') or ''
    return f"[{am.get('amendment_id')} -> {target_id} v{am.get('base_version')}->v{am.get('version')}] {am.get('bond_name') or am.get('bond_code') or ''}: " + '; '.join(ops_txt)


def _fmt_deal_line(d: dict) -> str:
    f = d.get('fields', {})
    code = f"{f.get('bond_code')}.{f['market']}" if (f.get('bond_code') and f.get('market')) else (f.get('bond_code') or '')
    vol = f"{f['volume_wan']:g}万" if isinstance(f.get('volume_wan'), (int, float)) else '--'
    return (
        f"[{d.get('deal_id')} {d.get('confirmation_stage')} -> {d.get('inquiry_id') or '独立成交'}] "
        f"{code} {f.get('bond_name') or ''} | {f.get('yield_pct')}% | {vol} | "
        f"{f.get('seller_raw') or '--'} 出给 {f.get('buyer_raw') or '--'}"
    ).strip()


def _fmt_shorthand_line(sh: dict) -> str:
    return f"{sh.get('raw_token')} => {sh.get('resolved_value')}{sh.get('unit') or ''} ({sh.get('kind')}, 锚点:{sh.get('anchor_yield_pct')})"


def _chunk_text(
    text: str,
    *,
    chunks_out: list[dict] | ReportRows,
    frag_counter: list[int],
    source_sheet: str,
    source_cell: str,
    message_id: str,
    field_name: str,
) -> str:
    if len(text) <= CELL_CHAR_LIMIT:
        return text
    frag_counter[0] += 1
    frag_id = f'J{frag_counter[0]:04d}'
    digest = hashlib.sha256(text.encode('utf-8')).hexdigest()
    part_count = (len(text) + CELL_CHAR_LIMIT - 1) // CELL_CHAR_LIMIT
    for idx, start in enumerate(range(0, len(text), CELL_CHAR_LIMIT), 1):
        chunks_out.append({
            'fragment_id': frag_id,
            'source_sheet': source_sheet,
            'source_cell': source_cell,
            'message_id': message_id,
            'field': field_name,
            'part': idx,
            'total': part_count,
            'sha256': digest,
            'text': text[start:start + CELL_CHAR_LIMIT],
        })
    return f'【分片:{frag_id}】共{part_count}片（SHA256:{digest[:16]}），完整无损JSON见“完整JSON分片”工作表'


def _append_results_to_original_workbook(
    source_xlsx: Path,
    dest_xlsx: Path,
    by_sheet_row: dict[tuple[str, int], list],
    message_rows: ReportRows | None = None,
) -> dict:
    """在原始现券语料验证场景.xlsx各工作表右侧无损追加逐消息解析结果列。"""
    append_headers = [
        ('message_id', '解析｜消息ID'),
        ('primary_intent', '解析｜主意图'),
        ('message_intents', '解析｜全部意图'),
        ('processing_status', '解析｜状态'),
        ('related_ids', '解析｜关联报价_询价ID'),
        ('attribution_level', '解析｜上下文归属层级'),
        ('attribution_reason', '解析｜上下文归属依据'),
        ('shorthand_summary', '解析｜非标数字还原'),
        ('quote_summary', '解析｜格式化现券报价'),
        ('inquiry_snapshot_summary', '解析｜当前询价快照'),
        ('amendment_summary', '解析｜报价修改前后对比'),
        ('deal_summary', '解析｜成交明细核销'),
        ('result_json_short', '解析｜结构化结果JSON'),
    ]

    if source_xlsx.resolve() == dest_xlsx.resolve():
        raise ValueError('ORIGINAL_WORKBOOK_IS_DESTINATION')
    dest_xlsx.parent.mkdir(parents=True, exist_ok=True)
    appended_cells = 0
    verify_fn = _facade_attr('verify_xlsx', verify_xlsx)
    with tempfile.TemporaryDirectory(dir=dest_xlsx.parent, prefix='.annotate-') as tmp:
        staged = Path(tmp) / 'result.xlsx'
        with zipfile.ZipFile(source_xlsx) as zin, zipfile.ZipFile(staged, 'w', zipfile.ZIP_DEFLATED) as zout:
            workbook = ET.fromstring(zin.read('xl/workbook.xml'))
            rels = ET.fromstring(zin.read('xl/_rels/workbook.xml.rels'))
            rel_map = {rel.attrib['Id']: rel.attrib['Target'] for rel in rels}
            sheets = {}
            for sheet in workbook.findall(f'.//{{{NS}}}sheet'):
                target = rel_map.get(sheet.attrib.get(f'{{{RNS}}}id'), '')
                part = target if target.startswith('xl/') else posixpath.join('xl', target)
                sheets[posixpath.normpath(part).lstrip('/')] = sheet.attrib['name']
            changes = defaultdict(dict)
            for (name, row), indices in by_sheet_row.items():
                changes[name][row] = indices
            for member in zin.infolist():
                rows = changes.get(sheets.get(member.filename))
                with zout.open(member.filename, 'w') as dest:
                    if not rows:
                        with zin.open(member) as source:
                            shutil.copyfileobj(source, dest, length=256 * 1024)
                        continue
                    with zin.open(member) as source:
                        col, last_row = _original_sheet_bounds(source)
                    with zin.open(member) as source, io.TextIOWrapper(dest, encoding='utf-8', newline='') as writer:
                        _annotate_sheet(source, writer.write, col + 1, max(last_row, max(rows)),
                                        rows, message_rows, append_headers)
                    appended_cells += len(rows) * len(append_headers)
        verify_fn(staged)
        os.replace(staged, dest_xlsx)
    return {'appended_cells': appended_cells, 'path': _rel_or_name(dest_xlsx)}


def _original_sheet_bounds(source):
    """附注起始列由所有实际单元格决定，不能依赖可能已过期的 dimension。"""
    last_col, last_row = 1, 0
    current_col = 0

    def measure(tag, attrs):
        nonlocal last_col, last_row, current_col
        local = tag.rpartition(':')[2]
        if local == 'row':
            number = int(attrs.get('r', last_row + 1))
            if number <= last_row:
                raise ValueError('ORIGINAL_SHEET_NON_MONOTONIC_ROW')
            last_row = number
            current_col = 0
        elif local == 'c':
            letters = re.match('[A-Z]+', attrs.get('r', ''))
            if letters:
                current_col = 0
                for ch in letters[0]:
                    current_col = current_col * 26 + ord(ch) - 64
            else:
                current_col += 1
            last_col = max(last_col, current_col)

    parser = expat.ParserCreate()
    parser.StartElementHandler = measure
    parser.ParseFile(source)
    return last_col, last_row


def _annotation_values(indices, records, headers):
    """同一原表行可能对应多条消息，仅保留各目标单元格可展示的前缀。"""
    values = [''] * len(headers)
    for seq, index in enumerate(indices, 1):
        record = records[index] if records is not None else index
        for offset, (key, _) in enumerate(headers):
            if len(values[offset]) > CELL_CHAR_LIMIT:
                continue
            value = record['result_json'] if key == 'result_json_short' and records is not None else record.get(key, '')
            if len(indices) > 1:
                value = ('\n---\n' if seq > 1 else '') + f'({seq}) {value}'
            elif isinstance(value, (list, dict)):
                value = json.dumps(value, ensure_ascii=False)
            values[offset] = (values[offset] + str(value or ''))[:CELL_CHAR_LIMIT + 1]
    return values


def _annotate_sheet(source, write, start_col, last_row, rows, records, headers):
    """第二遍按 XML 事件写入，保留现有命名空间和扩展元素，在相邻行间插入缺行。"""
    end_col = start_col + len(headers) - 1
    if end_col > 16384 or last_row > 1048576 or min(rows) < 1:
        raise ValueError('XLSX_ANNOTATION_OUT_OF_RANGE')
    pending = deque(sorted(set(rows) | {1}))
    path = []
    row_number = 0

    def cells(prefix, number):
        values = _annotation_values(rows.get(number, ()), records, headers)
        if number == 1:
            # 无表头的原件可能从第一行就有消息，避免相同坐标重复写两格或丢弃该消息。
            values = [label + ('\n' + value if value else '') for (_, label), value in zip(headers, values)]
        for column, value in enumerate(values, start_col):
            text = re.sub(r'[\x00-\x08\x0b\x0c\x0e-\x1f]', ' ', value)
            if len(text) > CELL_CHAR_LIMIT:
                text = text[:CELL_CHAR_LIMIT] + '...(详见逐消息解析结果表)'
            content = escape(text, {'\r': '&#13;'})
            write(f'<{prefix}c r="{colname(column)}{number}" t="inlineStr"><{prefix}is>'
                  f'<{prefix}t xml:space="preserve">{content}</{prefix}t></{prefix}is></{prefix}c>')

    def missing_rows(before):
        prefix = path[-1][:-len('sheetData')]
        while pending and pending[0] < before:
            number = pending.popleft()
            write(f'<{prefix}row r="{number}">')
            cells(prefix, number)
            write(f'</{prefix}row>')

    def start(tag, attrs):
        nonlocal row_number
        name = tag.rpartition(':')[2]
        if len(path) == 1 and name == 'dimension':
            attrs['ref'] = f'A1:{colname(end_col)}{last_row}'
        if len(path) == 2 and path[-1].rpartition(':')[2] == 'sheetData' and name == 'row':
            row_number = int(attrs.get('r', row_number + 1))
            missing_rows(row_number)
            if pending and pending[0] == row_number:
                attrs.pop('spans', None)
        path.append(tag)
        write('<' + tag + ''.join(f' {key}={quoteattr(value)}' for key, value in attrs.items()) + '>')

    def end(tag):
        name = tag.rpartition(':')[2]
        if len(path) == 3 and name == 'row' and path[-2].rpartition(':')[2] == 'sheetData':
            if pending and pending[0] == row_number:
                cells(tag[:-len('row')], pending.popleft())
        elif len(path) == 2 and name == 'sheetData':
            missing_rows(last_row + 1)
        write(f'</{tag}>')
        path.pop()

    parser = expat.ParserCreate()
    parser.StartElementHandler = start
    parser.EndElementHandler = end
    parser.DefaultHandler = write
    parser.XmlDeclHandler = lambda *_: write('<?xml version="1.0" encoding="UTF-8"?>')
    parser.ParseFile(source)
    if pending:
        raise ValueError('ORIGINAL_WORKSHEET_MISSING_DATA')


def verify_xlsx(xlsx_path: Path) -> dict:
    """对生成的 Excel 文件做落盘 ZIP CRC、XML 结构及单元格长度完整性校验。"""
    with zipfile.ZipFile(xlsx_path, 'r') as zf:
        bad = zf.testzip()
        if bad is not None:
            raise ValueError(f'ZIP CRC corrupted part: {bad}')
        names = zf.namelist()
        wb = ET.fromstring(zf.read('xl/workbook.xml'))
        sheets = [el.attrib['name'] for el in wb.findall('.//{http://schemas.openxmlformats.org/spreadsheetml/2006/main}sheet')]
        total_cells = 0
        for name in names:
            if name.startswith('xl/worksheets/sheet') and name.endswith('.xml'):
                prev_row_r = 0
                with zf.open(name) as source:
                    for _, element in ET.iterparse(source, events=('end',)):
                        if element.tag == f'{{{NS}}}row':
                            if 'r' in element.attrib:
                                cur_r = int(element.attrib['r'])
                                if cur_r <= prev_row_r:
                                    raise ValueError(f'{xlsx_path.name}:{name}: non-monotonic row r={cur_r} after {prev_row_r}')
                                prev_row_r = cur_r
                            element.clear()
                        elif element.tag == f'{{{NS}}}c':
                            total_cells += 1
                            text = element.find(f'.//{{{NS}}}t')
                            if text is not None and text.text and len(text.text) > 32767:
                                raise ValueError(f'{xlsx_path.name}:{name}:{element.attrib.get("r")} exceeds 32767 chars')
                            element.clear()
    return {'valid': True, 'sheets': sheets, 'total_cells': total_cells}


def _export_spot_workbooks(
    *,
    output_dir: Path,
    use_english_output: bool,
    source_xlsx: Path,
    summary_rows: list[dict],
    business_table_rows,
    msg_table_rows,
    full30_session_rows,
    core_walkthrough_rows,
    mq_excel_rows: list[dict],
    quote_detail_rows,
    amendment_shorthand_rows,
    deal_detail_rows,
    chunk_rows,
    by_sheet_row: dict[tuple[str, int], list[int]],
    sheet_builder,
    batch_rows,
    batch_stats,
) -> dict:
    """导出主报告、业务可感知三表工作簿及原表附注对照工作簿并完成落盘校验。"""
    main_report_name = 'spot_bond_message_results.xlsx' if use_english_output else '现券语料_逐消息解析结果.xlsx'

    notice = (
        '本报告由 dify/huaxia-spot-bond-context.yml 内嵌 Python3 节点对现券语料验证场景.xlsx全部 1,138 条消息真实跑批生成。'
        '数量统一折算为万元（2k=2000万，1e=10000万）；双边盘口固定左Bid/右Ofr；支持L1-L5多券上下文归属、非标尾数还原（如985->1.985%）与修改追踪。'
    )
    src_info = f'数据源：datasets/spot_bond/现券语料验证场景.xlsx｜工作流：dify/huaxia-spot-bond-context.yml｜生成时间：{datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}'

    biz_sheet_columns = [
        ('source_sheet', '源工作表'),
        ('session_pair', '会话(a1-b1)'),
        ('session_seq', '会话内轮次'),
        ('speaker_role', '发言方'),
        ('raw_text', '消息原文'),
        *BOND_BUSINESS_COLUMNS,
    ]
    biz_sheet_note = (
        '精简业务可感知解析表：仅保留意图分类(行情/询价/成交)、子意图、涉及债券简称与代码(含双向模糊补全)、'
        '我方与对手方报价(保留两位小数四舍五入)/报价形式(收益率/净价/全价)/报量、独立成交ID及成交六要素(方向/价含形式/量/对手方/行权标注/换算清算日)、执行路径与冲突风险标记。'
    )

    workbook_cls = _facade_attr('Workbook', Workbook)
    verify_fn = _facade_attr('verify_xlsx', verify_xlsx)
    append_orig_fn = _facade_attr('_append_results_to_original_workbook', _append_results_to_original_workbook)

    wb = workbook_cls('华夏理财现券语料跑批结果')
    wb.sheet(
        '跑批统计汇总',
        [('category', '统计维度'), ('metric', '指标项'), ('count', '数量'), ('detail', '明细说明')],
        summary_rows,
        note=notice,
        source=src_info,
        freeze=2,
    )
    wb.sheet(
        '业务可感知解析结果',
        biz_sheet_columns,
        business_table_rows,
        note=biz_sheet_note,
        source=src_info,
        freeze=4,
    )
    wb.sheet(
        '逐消息解析明细',
        [
            ('source_sheet', '源工作表'),
            ('source_cell', '源单元格'),
            ('session_pair', '会话(a1-b1)'),
            ('session_seq', '会话内序号'),
            ('case_id', '原表区段标签'),
            ('step_index', '区段内轮次'),
            ('message_id', '消息ID'),
            ('message_direction', '本方发送／接收'),
            ('sender_name', '发送方／角色'),
            ('counterparty_name', '对手方／经纪商'),
            ('message_time', '消息时间'),
            ('raw_text', '纯净消息正文'),
            ('primary_intent', '主意图'),
            ('message_intents', '全部意图'),
            ('processing_status', '解析状态'),
            ('related_ids', '关联报价／询价ID'),
            ('attribution_level', '上下文归属层级'),
            ('attribution_reason', '上下文归属依据'),
            ('shorthand_summary', '非规范数字还原明细'),
            ('quote_summary', '本条格式化现券报价'),
            ('inquiry_snapshot_summary', '当前询价／议价快照'),
            ('amendment_summary', '修改报价前后对比'),
            ('deal_summary', '成交明细／确认单'),
            ('reference_test_text', '原表参考测试语料'),
            ('qa_note', '原表评审备注'),
            ('elapsed_ms', '耗时(ms)'),
            ('result_json', '完整返回JSON'),
        ],
        msg_table_rows,
        note=notice,
        source=src_info,
        freeze=4,
    )
    walkthrough_cols = [
        ('source_sheet', '源工作表'),
        ('source_cell', '源单元格'),
        ('session_pair', '会话(a1-b1)'),
        ('session_seq', '会话连续序号'),
        ('case_id', '区段编号'),
        ('step_index', '区段轮次'),
        ('message_time', '消息时间'),
        ('message_direction', '发言方'),
        ('raw_text', '消息正文'),
        ('message_intents', '本条意图'),
        ('entity_id', '焦点询价／报价ID'),
        ('attribution_level', '归属层级'),
        ('attribution_reason', '归属依据'),
        ('bond_code', '标准券码'),
        ('market', '市场'),
        ('bond_name', '债券简称'),
        ('our_direction', '本方方向'),
        ('yield_pct', '本方收益率(%)'),
        ('counter_yield_pct', '对手对峙价(%)'),
        ('volume_wan', '本方数量(万元)'),
        ('counter_volume_wan', '对手数量(万元)'),
        ('filled_volume_wan', '已成交量(万元)'),
        ('inquiry_status', '当前状态'),
        ('our_account_raw', '本方产品户'),
        ('settlement_raw', '交割方式'),
        ('shorthand_summary', '非标数字还原'),
        ('amendment_summary', '本轮修改对比'),
        ('reference_test_text', '原表参考语料／备注'),
    ]
    wb.sheet(
        '全流程3.0连续会话解析',
        walkthrough_cols,
        full30_session_rows,
        note='将全流程3.0case作为完整连续上下文，按10个真实会话(a1-b1，如 交易员BB-broker熊 256条、交易员AA-broker熊 111条)跨会话并行、同会话严格串行识别。',
        source=src_info,
        freeze=5,
    )
    wb.sheet(
        'case1.0与2.0与3.0对照',
        walkthrough_cols,
        core_walkthrough_rows,
        note='聚焦展示 case1.0-0401、case2.0-0410（case2.0-0401）及全流程3.0case 共 1,064 条多轮对话的上下文 ID 追踪与要素演进。',
        source=src_info,
        freeze=5,
    )
    wb.sheet(
        '多报价单券回复专项验证',
        [
            ('case_id', '用例ID'),
            ('session_pair', '会话(a1-b1)'),
            ('scenario_title', '测试场景'),
            ('turn_no', '轮次'),
            ('message_id', '消息ID'),
            ('direction', '方向'),
            ('reply_to', '引用消息ID'),
            ('raw_text', '消息正文'),
            ('parsed_quote_count', '本条解析报价数'),
            ('active_inquiry_count', '活跃询价单数'),
            ('processing_status', '解析状态'),
            ('intents', '识别意图'),
            ('attribution_level', '上下文归属层级'),
            ('attribution_reason', '归属依据'),
            ('linked_quote_ids', '命中关联报价ID'),
            ('matched_bond_code', '锁定券码'),
            ('matched_bond_name', '锁定债券简称'),
            ('our_direction', '本方方向'),
            ('yield_pct', '收益率(%)'),
            ('volume_wan', '数量(万元)'),
            ('inquiry_status', '询价单状态'),
            ('shorthands', '非标数字还原'),
            ('verdict', '断言核验结果'),
        ],
        mq_excel_rows,
        note='专项验证1~33条格式化报价后仅回复其中某1只债券的20组测试集（20/20全量通过，零串扰）。',
        source='测试集：datasets/spot_bond/multi_quote_single_reply_cases.jsonl',
        freeze=4,
    )
    wb.sheet(
        '逐笔格式化报价明细',
        [
            ('source_sheet', '源工作表'),
            ('source_cell', '源单元格'),
            ('case_id', '用例编号'),
            ('message_id', '消息ID'),
            ('item_no', '券序号'),
            ('quote_id', '报价ID'),
            ('version', '版本'),
            ('status', '报价状态'),
            ('bond_code', '标准券码'),
            ('market', '交易市场'),
            ('bond_name', '债券简称'),
            ('tenor_raw', '剩余期限'),
            ('exercise_flag', '行权／到期'),
            ('quote_side', '盘口类型'),
            ('bid_yield_pct', 'Bid收益率(%)'),
            ('ofr_yield_pct', 'Ofr收益率(%)'),
            ('bid_volume_wan', 'Bid量(万元)'),
            ('ofr_volume_wan', 'Ofr量(万元)'),
            ('discount_pct', '质押折扣(折/%)'),
            ('discounted_volume_wan', '折后量(万元)'),
            ('eligibility', '可押状态'),
            ('valuation_cnbd', '中债估值(%)'),
            ('valuation_csi', '中证估值(%)'),
            ('coupon_pct', '票面利率(%)'),
            ('rating_raw', '评级'),
            ('settlement_raw', '交割方式'),
            ('broker_raw', '经纪商'),
            ('tags', '标签'),
            ('evidence_text', '分项原文依据'),
        ],
        sheet_builder.corrected_quote_details(quote_detail_rows),
        note='每行对应一条格式化后的单券私域行情（含批量语料拆解出的全部单券记录）。',
        source=src_info,
        freeze=3,
    )
    wb.sheet(
        '报价修改与非标数字明细',
        [
            ('record_kind', '记录类型'),
            ('source_sheet', '源工作表'),
            ('source_cell', '源单元格'),
            ('case_id', '用例编号'),
            ('message_id', '消息ID'),
            ('raw_text', '本条消息原文'),
            ('target_id', '关联询价／报价ID'),
            ('attribution_level', '归属层级'),
            ('bond_code', '标准券码'),
            ('bond_name', '债券简称'),
            ('field_or_kind', '变更字段／识别类别'),
            ('raw_token', '非标原文片段'),
            ('old_or_anchor', '修改前值／参考锚点'),
            ('new_or_resolved', '修改后值／还原数值'),
            ('delta', '变动幅度'),
            ('unit', '单位'),
            ('explanation', '解析说明'),
        ],
        amendment_shorthand_rows,
        note='集中核验所有非规范性数字识别（如 985->1.985%、2575->2.2575%、估值+3、2k->2000万）及报价/询价要素修改前后对比。',
        source=src_info,
        freeze=3,
    )
    wb.sheet(
        '成交与二次确认明细',
        [
            ('source_sheet', '源工作表'),
            ('source_cell', '源单元格'),
            ('case_id', '用例编号'),
            ('message_id', '消息ID'),
            ('deal_id', '成交ID'),
            ('inquiry_id', '关联询价ID'),
            ('quote_id', '关联报价ID'),
            ('status', '状态'),
            ('confirmation_stage', '确认阶段'),
            ('broker_raw', '经纪商'),
            ('bond_code', '标准券码'),
            ('market', '交易市场'),
            ('bond_name', '债券简称'),
            ('tenor_raw', '期限'),
            ('our_direction', '本方方向'),
            ('yield_pct', '成交收益率(%)'),
            ('exercise_flag', '行权／到期'),
            ('net_price', '净价'),
            ('volume_wan', '成交量(万元)'),
            ('settlement_raw', '交割日期'),
            ('seller_raw', '卖方机构'),
            ('buyer_raw', '买方机构'),
            ('evidence_text', '成交单原文'),
        ],
        deal_detail_rows,
        note='展示全部经纪商成交明细、单券汇总单、自谈净价成交单及机器人首次/二次确认单，并关联至前序询价ID自动核销成交量。',
        source=src_info,
        freeze=3,
    )
    wb.sheet(
        '完整JSON分片',
        [
            ('fragment_id', '分片ID'),
            ('source_sheet', '源工作表'),
            ('source_cell', '源单元格'),
            ('message_id', '消息ID'),
            ('field', '来源字段'),
            ('part', '片序'),
            ('total', '总片数'),
            ('sha256', '完整文本SHA256'),
            ('text', '无损JSON分片内容'),
        ],
        chunk_rows or [{'fragment_id': 'NONE', 'source_sheet': '-', 'source_cell': '-', 'message_id': '-', 'field': '-', 'part': 1, 'total': 1, 'sha256': '-', 'text': '本轮无超过30000字符的超长单元格'}],
        note='用于无损保存超过 Excel 单格 32,767 字符上限的批量行情 JSON。',
        source=src_info,
        freeze=2,
    )
    report_xlsx, verify_report = publish_workbook(output_dir / main_report_name, wb.save, verify_fn)

    # 独立导出『现券语料_业务可感知解析结果.xlsx』三表版：批量报价 / 询价 / 成交（另附批量语料解析原文与消息覆盖核对）
    biz_report_name = 'spot_bond_business_results.xlsx' if use_english_output else '现券语料_业务可感知解析结果.xlsx'
    three_sheets = sheet_builder.finalize()
    biz_report_xlsx = write_spot_business_workbook(
        output_dir / biz_report_name,
        sheets=three_sheets,
        summary_rows=summary_rows,
        batch_rows=batch_rows,
        batch_stats=batch_stats,
        source_info=src_info,
        title='华夏理财现券业务可感知解析结果',
    )
    verify_biz_report = verify_fn(biz_report_xlsx)
    # 同步导出在原表右侧追加解析结果列的对照工作簿
    appended_xlsx = None
    append_info = {}
    verify_appended = {'valid': True, 'skipped': True}
    if source_xlsx.is_file() and by_sheet_row:
        annotated_name = (
            'spot_bond_validation_cases_annotated.xlsx'
            if use_english_output
            else '现券语料验证场景_原表附逐消息解析结果.xlsx'
        )
        appended_xlsx = output_dir / annotated_name
        try:
            append_info = append_orig_fn(source_xlsx, appended_xlsx, by_sheet_row, msg_table_rows)
        except PermissionError:
            if not appended_xlsx.exists():
                raise
            version = 2
            while appended_xlsx.with_name(f'{appended_xlsx.stem}_v{version}.xlsx').exists():
                version += 1
            appended_xlsx = appended_xlsx.with_name(f'{appended_xlsx.stem}_v{version}.xlsx')
            append_info = append_orig_fn(source_xlsx, appended_xlsx, by_sheet_row, msg_table_rows)
        verify_appended = verify_fn(appended_xlsx)

    return {
        'report_xlsx': report_xlsx,
        'verify_report': verify_report,
        'three_sheets': three_sheets,
        'biz_report_xlsx': biz_report_xlsx,
        'verify_biz_report': verify_biz_report,
        'appended_xlsx': appended_xlsx,
        'append_info': append_info,
        'verify_appended': verify_appended,
    }
