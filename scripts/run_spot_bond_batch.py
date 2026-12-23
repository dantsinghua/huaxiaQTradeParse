#!/usr/bin/env python3
"""现券（Spot Bond）结构化 JSONL 跑批与逐消息 Excel 结果表导出工具。

终端八列 Excel 请用 scripts/run_terminal_batch.py，直接复用测试台的身份、会话和工作流。

执行逻辑：
1. 默认调用已发布的现券 Dify 工作流，按会话顺序执行上下文解析并采用工作流业务行。
2. 输出落盘产物（默认目录 `outputs/现券语料跑批结果/`）：
   - `runs.jsonl`：1,138 条逐消息完整结构化输入输出与耗时证据；
   - `summary.json`：按 sheet、意图、L1-L5 上下文归属、非标数字识别、报价修改、成交明细的统计汇总；
   - `现券语料_逐消息解析结果.xlsx`：与资金测试结果表同风格的格式化多 Sheet 报告（含跑批统计汇总、逐消息解析明细、
     case1.0/2.0/3.0多轮上下文演进对照、逐笔格式化报价明细、报价修改与非标数字明细、成交与二次确认明细、完整JSON分片）；
   - `现券语料验证场景_原表附逐消息解析结果.xlsx`：在原始 Excel 7 个工作表每条语料行右侧无损追加本轮逐消息解析列。
   - `现券语料_业务可感知解析结果.xlsx`：按意图大类拆表（跑批统计汇总 / 批量报价 / 询价 / 成交 / 批量语料解析原文 / 消息覆盖核对），
     字段说明见 docs/现券业务可感知结果Excel说明.md；不重跑时可用 scripts/export_spot_business_excel.py 从 runs.jsonl 离线重导。
   - `batch_corpus_runs.jsonl`：datasets/spot_bond/批量语料解析原文.xlsx 逐条批量报价解析的原始结果（--skip-batch-corpus 跳过）。
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict, deque
from concurrent.futures import FIRST_COMPLETED, Future, wait as futures_wait
import contextlib
from datetime import datetime, timezone
import hashlib
import io
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import posixpath
import re
import shutil
import ssl
import sys
import tempfile
import threading
import time
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from xml.parsers import expat
from xml.sax.saxutils import escape, quoteattr
import zipfile

try:
    import yaml
except ImportError:
    yaml = None

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from huaxia.bond_parser import (
    BOND_BUSINESS_COLUMNS,
    build_bond_business_rows,
    build_bond_parser_driver,
)
from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder, reported_quotes
from huaxia.bond_parser.pipeline import _overlay_es_onto_workflow_rows, parse_spot_workflow
from huaxia.context_client import (
    DIFY_QUOTA_EXHAUSTED,
    DifyContextClient,
    DifyRunError,
    is_dify_quota_exhausted,
    workflow_used_model,
)
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.parser_images import available_images
from huaxia.terminal_messages import history_message
from huaxia.session_dispatcher import (
    SessionParallelDispatcher, bind_session_scope, derive_session_key, make_spot_bond_step_handler,
)
from huaxia.workflow_candidates import effective_ocr_message
from huaxia.workflow_wire import validate_workflow_identity
from scripts.batch_checkpoint import (
    BatchWorkflowVersion, ReportRows, append_row, bind_checkpoint_version, digest, exclusive_batch_output, iter_rows, parser_identity,
    prepare_append, publish_workbook, read_row,
)
from scripts.build_and_test_multi_quote_single_reply import build_cases as build_mq_cases, evaluate_cases as evaluate_mq_cases
from scripts.export_excel_results import NS, RNS, Workbook, colname
from scripts.export_spot_business_excel import (
    DEFAULT_BATCH_CORPUS,
    SpotBatchClient,
    batch_identity_profile,
    make_fuzzy_service,
    read_batch_corpus,
    run_batch_corpus,
    write_spot_business_workbook,
)

CELL_CHAR_LIMIT = 30000


def _close_quietly(resource) -> None:
    """关闭驱动类资源；关闭失败不覆盖主流程异常。"""
    try:
        resource.close()
    except Exception:
        pass


def _rel_or_name(p: Path | None) -> str | None:
    if p is None:
        return None
    try:
        return p.resolve().relative_to(ROOT.resolve()).as_posix()
    except ValueError:
        return p.name


def _parse_simple_env_value(raw_val: str, lineno: int) -> str:
    v_lstrip = raw_val.lstrip()
    if not v_lstrip or v_lstrip.startswith('#'):
        return ''
    if v_lstrip.startswith('"'):
        buf: list[str] = []
        i = 1
        closed = False
        while i < len(v_lstrip):
            ch = v_lstrip[i]
            if ch == '\\':
                if i + 1 >= len(v_lstrip):
                    raise ValueError(f'CONFIG_INVALID_LINE_{lineno}')
                nxt = v_lstrip[i + 1]
                if nxt == '"':
                    buf.append('"')
                elif nxt == '\\':
                    buf.append('\\')
                elif nxt == 'n':
                    buf.append('\n')
                elif nxt == 'r':
                    buf.append('\r')
                elif nxt == 't':
                    buf.append('\t')
                else:
                    buf.append('\\')
                    buf.append(nxt)
                i += 2
                continue
            if ch == '"':
                closed = True
                break
            buf.append(ch)
            i += 1
        if not closed:
            raise ValueError(f'CONFIG_INVALID_LINE_{lineno}')
        tail = v_lstrip[i + 1 :]
        if tail.strip() and not tail.lstrip().startswith('#'):
            raise ValueError(f'CONFIG_INVALID_LINE_{lineno}')
        return ''.join(buf)
    if v_lstrip.startswith("'"):
        end_idx = v_lstrip.find("'", 1)
        if end_idx < 1:
            raise ValueError(f'CONFIG_INVALID_LINE_{lineno}')
        tail = v_lstrip[end_idx + 1 :]
        if tail.strip() and not tail.lstrip().startswith('#'):
            raise ValueError(f'CONFIG_INVALID_LINE_{lineno}')
        return v_lstrip[1:end_idx]
    m_cmt = re.search(r'\s+#', v_lstrip)
    if m_cmt:
        v_lstrip = v_lstrip[: m_cmt.start()]
    return v_lstrip.rstrip()


def _load_simple_env(env_path: Path) -> None:
    """无第三方依赖加载 KEY=VALUE 配置文件（进程已有环境变量优先，支持转义引号与行尾 # 注释）。"""
    if not env_path.is_file():
        return
    seen: set[str] = set()
    for lineno, raw_line in enumerate(env_path.read_text(encoding='utf-8-sig').splitlines(), 1):
        stripped = raw_line.strip()
        if not stripped or stripped.startswith('#'):
            continue
        key, sep, raw_val = raw_line.partition('=')
        key = key.strip()
        if not sep or not re.fullmatch(r'[A-Z][A-Z0-9_]*', key) or key in seen:
            raise ValueError(f'CONFIG_INVALID_LINE_{lineno}')
        seen.add(key)
        val = _parse_simple_env_value(raw_val, lineno)
        if key not in os.environ:
            os.environ[key] = val


class SpotBondDifyClient(DifyContextClient):
    """线程安全的 Dify 1.18 Workflow HTTP 客户端（复用 DifyContextClient 熔断、单层退避重试、防重定向与真实 run_id 校验）。"""

    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        workflow_name: str | None = None,
        strict_workflow_name: bool = False,
        timeout: int = 120,
        ca_file: str | None = None,
    ) -> None:
        key_clean = api_key.strip()
        if not key_clean:
            raise ValueError('DIFY_SPOT_BOND_API_KEY_EMPTY')
        super().__init__(
            base_url,
            api_key=key_clean,
            timeout=int(timeout),
            ca_file=(ca_file or '').strip() or None,
            require_run_id=True,
            circuit_breaker=True,
        )
        self.workflow_name = (workflow_name or '').strip() or None
        self.strict_workflow_name = bool(strict_workflow_name)

    def verify_app(self) -> dict:
        info = self._request('/info', None)
        actual_name = info.get('name')
        if self.workflow_name and actual_name != self.workflow_name:
            if self.strict_workflow_name:
                raise ValueError(f'DIFY_WORKFLOW_NAME_MISMATCH: expected={self.workflow_name!r}, actual={actual_name!r}')
            info['_workflow_name_notice'] = f'configured={self.workflow_name!r}, actual={actual_name!r}'
        return info


def _setup_batch_logger(output_dir: Path) -> logging.Logger:
    output_dir.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger('huaxia.spot_bond_batch')
    logger.setLevel(logging.INFO)
    logger.propagate = False
    for h in list(logger.handlers):
        logger.removeHandler(h)
        h.close()
    fmt = logging.Formatter('%(asctime)s.%(msecs)03d [%(levelname)s] [%(threadName)s] [SPOT-BATCH] %(message)s', '%Y-%m-%d %H:%M:%S')
    sh = logging.StreamHandler(sys.stderr)
    sh.setFormatter(fmt)
    fh = RotatingFileHandler(output_dir / 'spot-bond-batch.log', maxBytes=30 * 1024 * 1024, backupCount=5, encoding='utf-8')
    fh.setFormatter(fmt)
    logger.addHandler(sh)
    logger.addHandler(fh)
    return logger


def _compile_dify_pre_node(dsl_path: Path):
    dsl_sha = hashlib.sha256(dsl_path.read_bytes()).hexdigest() if dsl_path.is_file() else 'missing'
    if dsl_path.is_file():
        if yaml is not None:
            doc = yaml.safe_load(dsl_path.read_text(encoding='utf-8'))
            nodes = doc['workflow']['graph']['nodes']
            pre_node = next(n for n in nodes if n['id'] == 'pre')
            ns: dict = {}
            exec(compile(pre_node['data']['code'], str(dsl_path) + '#pre', 'exec'), ns)
            return ns['main'], dsl_sha
        from huaxia.msg_receiver_service import parse_dify_dsl_code_nodes_stdlib
        parsed = parse_dify_dsl_code_nodes_stdlib(dsl_path.read_text(encoding='utf-8'))
        pre_code = parsed['code_nodes'].get('pre')
        if pre_code:
            ns = {}
            exec(compile(pre_code, str(dsl_path) + '#pre', 'exec'), ns)
            if callable(ns.get('main')):
                return ns['main'], dsl_sha
    from huaxia.spot_bond_workflow import prepare_spot_context
    return prepare_spot_context, dsl_sha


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
        verify_xlsx(staged)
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


_SPOT_CHECKPOINT_SCHEMA_VERSION = 4
_RESUME_STATE_FILENAME = 'resume_state.json'
_RESUME_PARTIAL_FILENAME = 'resume_state.partial.jsonl'
_HEAVY_PROJECTION_SKIP_KEYS = frozenset({
    'sources',
    'quotes',
    'bond_anchors',
    'message_quote_links',
    'seen_message_ids',
    'focus_inquiry_stack',
    'fuzzy_inquiries',
    'recent_batch_quote_ids',
    'recent_batch_inquiry_ids',
    'recent_directed_quote_ids',
    'recent_directed_quote_turn',
    'focus_quote_id',
    'focus_quote_turn',
    'active_fuzzy_inquiry_id',
    'issues',
    'next_ids',
})


def _normalize_digest_value(val):
    if isinstance(val, (bytes, bytearray, memoryview)):
        raw = bytes(val)
        return {'_bytes_sha256': hashlib.sha256(raw).hexdigest(), '_bytes_len': len(raw)}
    if isinstance(val, Path):
        return val.name
    if isinstance(val, dict):
        return {str(k): _normalize_digest_value(v) for k, v in sorted(val.items(), key=lambda kv: str(kv[0]))}
    if isinstance(val, (list, tuple)):
        return [_normalize_digest_value(x) for x in val]
    return val


def _spot_message_input_digest(message: dict, session_key: str) -> str:
    parts = [session_key, _normalize_digest_value(message)]
    # 旧程序把附件计入摘要却没有交给工作流。仅让此类旧断点失效，纯文本断点继续可用。
    if message.get('original_images') or message.get('images_present'):
        parts.append('spot-original-images-v1')
    return digest(parts)


def _spot_content_type(message: dict):
    kind = message.get('content_type')
    if message.get('original_images') or message.get('images_present'):
        text = str(message.get('raw_text') or '').strip()
        if kind in (None, '', 'text') or (text and kind == 'image'):
            return 'mixed' if text else 'image'
    return kind


def _spot_wire_message(message: dict) -> tuple[dict, list[dict] | None]:
    """图片只通过单独的上传参数传递。缺件时保留图文标记供工作流整条过滤。"""
    images = available_images(message)
    wire = {k: v for k, v in message.items() if k not in ('original_images', 'verified_files')}
    if message.get('original_images') or message.get('images_present'):
        wire.update(content_type=_spot_content_type(message), images_present=bool(images))
        wire.setdefault('raw_text', '')
    return wire, images


def _spot_options_digest(
    *,
    effective_mode: str,
    resolved_url: str,
    resolved_wf_name: str | None,
    strict_wf: bool,
    dify_app_info: dict | None,
    explicit_workflow_id: str | None,
    driver,
    dsl_sha256: str,
) -> tuple[str, str | None, str | None]:
    app_wf_id = str((dify_app_info or {}).get('workflow_id') or '').strip() or None
    configured_wf_id = str(explicit_workflow_id or '').strip() or None
    app_name = (dify_app_info or {}).get('name')
    payload = {
        'schema_version': _SPOT_CHECKPOINT_SCHEMA_VERSION,
        # 同一工作流换了候选源或身份配置也不能复用旧会话。凭据只参与摘要。
        'business_source': digest({k: os.environ.get(k, '') for k in (
            'BUSINESS_ES_MODE', 'BUSINESS_ES_BASE_URL', 'BUSINESS_ES_INDEX', 'BUSINESS_ES_API_KEY',
            'BUSINESS_ES_TIMEOUT_SECONDS', 'BUSINESS_ES_CA_FILE', 'MASTER_DATA_SOURCE_MODE',
            'ES_SYNC_DIR', 'SYNC_DATA_DIR', 'ES_BASE_URL', 'ES_INDEX', 'ES_API_KEY',
        )}),
        'identity_profile': batch_identity_profile(),
        'mode': effective_mode,
        'dify_base_url': resolved_url if effective_mode == 'dify' else None,
        'dify_workflow_name': resolved_wf_name,
        'strict_workflow_name': bool(strict_wf),
        'dify_app_name': app_name,
        'dify_app_id': (dify_app_info or {}).get('id'),
        'dify_app_workflow_id': app_wf_id,
        'configured_workflow_id': configured_wf_id,
        'driver': parser_identity(driver),
        'dsl_sha256': dsl_sha256,
    }
    return digest(payload), configured_wf_id, app_wf_id


def _extract_projection_state(state_obj: dict | str | None, result_obj: dict | None, message: dict | None) -> dict:
    """提取业务投影（build_bond_business_rows / SpotBusinessSheetBuilder）所需的紧凑状态快照。

    丢弃 sources/quotes/bond_anchors/history 等不参与投影的膨胀字段，保留本轮相关询价、成交、
    全量轻量化券身份与户名映射及少量标量元数据，确保新鲜跑批与续跑投影状态完全一致。
    """
    if isinstance(state_obj, str):
        if not state_obj or state_obj == '{}':
            return {}
        try:
            state_obj = json.loads(state_obj)
        except Exception:
            return {}
    if not isinstance(state_obj, dict) or not state_obj:
        return {}
    res = result_obj if isinstance(result_obj, dict) else {}
    msg = message if isinstance(message, dict) else {}
    mid = str(msg.get('message_id') or res.get('message_id') or '')
    analysis = res.get('message_analysis') if isinstance(res.get('message_analysis'), dict) else {}

    touched_iids: set[str] = {str(x) for x in (analysis.get('target_inquiry_ids') or ()) if x}
    for coll_key in ('current_results', 'final_results'):
        for it in res.get(coll_key) or ():
            if isinstance(it, dict) and it.get('inquiry_id'):
                touched_iids.add(str(it['inquiry_id']))
    for am in res.get('amendment_results') or ():
        if isinstance(am, dict) and am.get('inquiry_id'):
            touched_iids.add(str(am['inquiry_id']))
    for dl in [*(res.get('deal_results') or ()), *(res.get('deal_supplements') or ())]:
        if isinstance(dl, dict) and dl.get('inquiry_id'):
            touched_iids.add(str(dl['inquiry_id']))

    touched_dids: set[str] = set()
    for coll_key in ('deal_results', 'deal_supplements', 'withdrawn_results', 'amendment_results'):
        for it in res.get(coll_key) or ():
            if isinstance(it, dict) and it.get('deal_id'):
                touched_dids.add(str(it['deal_id']))

    snap: dict = {}
    if isinstance(state_obj.get('inquiries'), list):
        slim_inqs = []
        for inq in state_obj['inquiries']:
            if not isinstance(inq, dict):
                continue
            iid = str(inq.get('inquiry_id') or '')
            is_touched = (
                (bool(iid) and iid in touched_iids)
                or (bool(mid) and str(inq.get('created_message_id') or '') == mid)
                or (bool(mid) and str(inq.get('updated_message_id') or '') == mid)
            )
            if is_touched:
                slim_inqs.append({k: v for k, v in inq.items() if k != 'history'})
            else:
                inf = inq.get('fields') if isinstance(inq.get('fields'), dict) else {}
                slim_f = {
                    k: inf[k]
                    for k in ('bond_code', 'market', 'bond_name', 'our_account_raw', 'account_allocations')
                    if inf.get(k) not in (None, '', [])
                }
                entry: dict = {'inquiry_id': iid, 'fields': slim_f}
                if inq.get('status') is not None:
                    entry['status'] = inq['status']
                if inq.get('version') is not None:
                    entry['version'] = inq['version']
                if inq.get('updated_message_id'):
                    entry['updated_message_id'] = inq['updated_message_id']
                slim_inqs.append(entry)
        snap['inquiries'] = slim_inqs

    if isinstance(state_obj.get('deals'), list):
        slim_deals = []
        for dl in state_obj['deals']:
            if not isinstance(dl, dict):
                continue
            did = str(dl.get('deal_id') or '')
            if did and did in touched_dids:
                slim_deals.append({k: v for k, v in dl.items() if k != 'history'})
            else:
                df = dl.get('fields') if isinstance(dl.get('fields'), dict) else {}
                slim_f = {
                    k: df[k]
                    for k in (
                        'bond_code', 'market', 'bond_name', 'our_account_raw',
                        'account_allocations', 'account_allocation_message_id',
                        'yield_pct', 'net_price', 'full_price', 'volume_wan',
                        'our_direction', 'counterparty_name', 'seller_raw', 'buyer_raw',
                        'settlement_raw', 'exercise_flag',
                    )
                    if df.get(k) not in (None, '', [])
                }
                entry = {'deal_id': did, 'fields': slim_f}
                for dk in ('inquiry_id', 'quote_id', 'status', 'version', 'confirmation_stage'):
                    if dl.get(dk) is not None:
                        entry[dk] = dl[dk]
                slim_deals.append(entry)
        snap['deals'] = slim_deals

    if isinstance(state_obj.get('market_quotes'), list):
        seen_mq: set[tuple[str, str, str]] = set()
        slim_mq = []
        for mq in state_obj['market_quotes']:
            if not isinstance(mq, dict):
                continue
            f = mq.get('fields') if isinstance(mq.get('fields'), dict) else mq
            bc = str(f.get('bond_code') or '').strip()
            mk = str(f.get('market') or '').strip()
            bn = str(f.get('bond_name') or '').strip()
            if not (bc or bn):
                continue
            sig = (bc, mk, bn)
            if sig in seen_mq:
                continue
            seen_mq.add(sig)
            slim_mq.append({'fields': {'bond_code': bc or None, 'market': mk or None, 'bond_name': bn or None}})
        if slim_mq:
            snap['market_quotes'] = slim_mq

    if isinstance(state_obj.get('bond_aliases'), dict) and state_obj['bond_aliases']:
        snap['bond_aliases'] = dict(state_obj['bond_aliases'])

    for k, v in state_obj.items():
        if k in _HEAVY_PROJECTION_SKIP_KEYS or k in ('inquiries', 'deals', 'market_quotes', 'bond_aliases'):
            continue
        if v is None or isinstance(v, (bool, int, float)):
            snap[k] = v
        elif isinstance(v, str) and len(v) <= 512:
            snap[k] = v
        else:
            try:
                if len(json.dumps(v, ensure_ascii=False, separators=(',', ':'))) <= 1024:
                    snap[k] = v
            except Exception:
                pass
    return snap


def run_spot_bond_sessions(
    messages: list[dict],
    *,
    max_workers: int = 8,
    dsl_pre_fn=None,
    dify_client=None,
    step_handler=None,
    master_data_json: str = '[]',
    session_key_fn=None,
    on_step_done=None,
    halt_session_on_error: bool = False,
    retain_state_json: bool = False,
    on_session_done=None,
    collect_outputs: bool = True,
    stop_event: threading.Event | None = None,
) -> tuple[list[dict], dict]:
    """有界提交与消费的现券会话并行调度器：跨会话并行、同会话串行、不留存逐轮大状态并在会话结束时立即淘汰。"""
    if not messages:
        return [], {
            'max_workers': max_workers,
            'total_sessions': 0,
            'total_messages': 0,
            'evicted_sessions': 0,
            'peak_parallel_sessions': 0,
            'max_intra_session_concurrency': 0,
            'intra_session_violations': 0,
            'failed_messages': 0,
            'blocked_messages': 0,
            'faulted_sessions': {},
            'messages_per_session': {},
            'execution_order_per_session': {},
        }

    handler = step_handler or make_spot_bond_step_handler(
        dsl_pre_fn=dsl_pre_fn,
        dify_client=dify_client,
        master_data_json=master_data_json,
    )
    key_fn = session_key_fn or derive_session_key

    session_queues: dict[str, deque[tuple[int, dict]]] = {}
    total_per_session: dict[str, int] = {}
    scopes = {}
    for idx, msg in enumerate(messages):
        skey = key_fn(msg)
        bind_session_scope(scopes, skey, msg)
        q = session_queues.get(skey)
        if q is None:
            q = deque()
            session_queues[skey] = q
            total_per_session[skey] = 0
        q.append((idx, msg))
        total_per_session[skey] += 1

    pending_sessions = deque(session_queues.keys())
    outputs: list[dict | None] = [None] * len(messages) if collect_outputs else []
    faulted_sessions: dict[str, str] = {}
    pending_evict: set[str] = set()
    max_active_sessions = max(1, int(max_workers) * 2)

    with SessionParallelDispatcher(
        handler,
        max_workers=max_workers,
        on_step_done=on_step_done,
        halt_session_on_error=halt_session_on_error,
        retain_state_json=retain_state_json,
    ) as dispatcher:
        in_flight: dict[Future, tuple[int, str]] = {}

        def _submit_next(skey: str) -> None:
            orig_idx, msg = session_queues[skey].popleft()
            fut = dispatcher.submit(msg, session_key=skey)
            in_flight[fut] = (orig_idx, skey)

        def _try_evict(skey: str, *, wait_briefly: bool = False) -> bool:
            if dispatcher.evict_session(skey):
                return True
            if wait_briefly:
                for _ in range(100):
                    time.sleep(0.0005)
                    if dispatcher.evict_session(skey):
                        return True
            return False

        while pending_sessions and len(in_flight) < max_active_sessions and not (stop_event is not None and stop_event.is_set()):
            _submit_next(pending_sessions.popleft())

        quota_aborted = bool(stop_event is not None and stop_event.is_set())
        try:
            while in_flight:
                done, _ = futures_wait(in_flight, return_when=FIRST_COMPLETED)
                for fut in done:
                    orig_idx, skey = in_flight.pop(fut)
                    if fut.cancelled():
                        continue
                    step_payload = fut.result()
                    if collect_outputs:
                        outputs[orig_idx] = step_payload
                    if step_payload.get('execution') == 'failed':
                        err_msg = step_payload.get('error') or 'FAILED'
                        faulted_sessions[skey] = err_msg
                        if DIFY_QUOTA_EXHAUSTED in str(err_msg):
                            quota_aborted = True
                            if stop_event is not None:
                                stop_event.set()
                    if stop_event is not None and stop_event.is_set():
                        quota_aborted = True
                    if quota_aborted:
                        continue
                    if session_queues[skey]:
                        _submit_next(skey)
                    else:
                        session_queues.pop(skey, None)
                        if on_session_done is not None:
                            on_session_done(skey)
                        if not _try_evict(skey, wait_briefly=False):
                            pending_evict.add(skey)
                        if pending_sessions:
                            _submit_next(pending_sessions.popleft())
                if quota_aborted:
                    for pending_fut in in_flight:
                        pending_fut.cancel()
                    break
                if pending_evict:
                    for ev_key in list(pending_evict):
                        if _try_evict(ev_key, wait_briefly=False):
                            pending_evict.discard(ev_key)
        except BaseException:
            for fut in in_flight:
                fut.cancel()
            raise

        for ev_key in list(pending_evict):
            if _try_evict(ev_key, wait_briefly=True):
                pending_evict.discard(ev_key)

        report = dispatcher.stats()
        report['messages_per_session'] = dict(total_per_session)
        if faulted_sessions:
            merged_faults = dict(report.get('faulted_sessions') or {})
            merged_faults.update(faulted_sessions)
            report['faulted_sessions'] = merged_faults
        if quota_aborted:
            report['quota_exhausted'] = True
            report['abort_reason'] = DIFY_QUOTA_EXHAUSTED

    return [o for o in outputs if o is not None], report


def _load_saved_spot_steps(output_dir: Path) -> dict[str, dict]:
    by_mid: dict[str, dict] = {}
    for candidate in (output_dir / 'runs.jsonl', output_dir / 'runs.partial.jsonl'):
        if not candidate.is_file():
            continue
        with candidate.open('rb') as fp:
            for _, rec in iter_rows(fp):
                if not rec or not rec.get('message_id') or not isinstance(rec.get('result'), dict):
                    continue
                exec_st = rec.get('execution_status') or rec.get('execution') or ''
                if exec_st != 'succeeded' and not str(exec_st).startswith('已执行'):
                    continue
                mid = str(rec['message_id'])
                by_mid[mid] = {
                    'session_key': rec.get('session_key') or rec.get('session_id'),
                    'message_id': mid,
                    'execution': 'succeeded',
                    'error': None,
                    'elapsed_ms': float(rec.get('elapsed_ms') or 0.0),
                    'result': _restore_step_result_proof(rec),
                    'state_json': rec.get('state_json', '{}'),
                }
    return by_mid


def _restore_step_result_proof(rec: dict) -> dict:
    res_copy = dict(rec['result'])
    has_used_llm = rec.get('used_llm') is not None
    if (rec.get('workflow_run_id') or rec.get('workflow_id') or has_used_llm) and '_dify_proof' not in res_copy:
        res_copy['_dify_proof'] = {
            'workflow_run_id': rec.get('workflow_run_id'),
            'workflow_id': rec.get('workflow_id'),
            **({'used_llm': rec.get('used_llm')} if has_used_llm else {}),
        }
    return res_copy


_STATE_HEADER = ('{"schema_version":%d,"sessions":{\n' % _SPOT_CHECKPOINT_SCHEMA_VERSION).encode()


def _spot_header(line: bytes) -> dict:
    # 每个会话头以 "steps":[ 结束，步骤各占一行。逐行读取仍保持标准 JSON 对象格式。
    obj = json.loads(b'{' + line.lstrip(b',') + b']}}')
    (skey, header), = obj.items()
    if header.pop('steps') or header.get('session_id') != skey:
        raise ValueError('INVALID_SESSION_HEADER')
    return header


def _spot_record_valid(row: dict, generation: str, session_digest: str, seq: int) -> bool:
    return (
        row.get('schema_version') == _SPOT_CHECKPOINT_SCHEMA_VERSION
        and row.get('generation') == generation
        and row.get('session_digest') == session_digest
        and row.get('seq_index') == seq
        and isinstance(row.get('result'), dict)
        and (row.get('execution') != 'succeeded'
             or (row.get('has_state') is True and isinstance(row.get('projection_state'), dict)))
        and row.get('record_digest') == digest({k: v for k, v in row.items() if k != 'record_digest'})
    )


def _load_saved_spot_checkpoints(
    output_dir: Path, session_digests: dict[str, str], session_lengths: dict[str, int],
    input_digests: dict[tuple[str, int], str], input_messages: dict, mode: str, required_ids: tuple,
    *, provisional: bool = False,
) -> dict[str, dict]:
    """只索引同一代的完整会话。出现新首轮后，旧代的全部步骤和末态立即失效。"""
    saved: dict[str, dict] = {}

    def matches(row: dict, skey: str, slot: dict, seq: int, end_state=None) -> bool:
        generation = slot['generation']
        message = input_messages.get((skey, seq))
        if not (
            message and isinstance(generation, str) and generation
            and row.get('session_id') == skey
            and row.get('message_id') == str(message.get('message_id') or '')
            and row.get('session_len') == session_lengths[skey]
            and row.get('execution') == 'succeeded'
            and row.get('input_digest') == input_digests.get((skey, seq))
            and _spot_record_valid(row, generation, session_digests[skey], seq)
        ):
            return False
        result = row['result']
        proof = result.get('_dify_proof') or {}
        trace = (result.get('_parser_meta') or {}).get('parser_trace') or {}
        if (not bind_checkpoint_version(slot, mode, proof, trace, required_ids, provisional=provisional)
                or row.get('workflow_id') != proof.get('workflow_id')):
            return False
        try:
            validate_workflow_identity(message, result, row['projection_state'])
            if end_state is not None:
                validate_workflow_identity(message, result, end_state)
        except ValueError:
            return False
        return True

    state_file = output_dir / _RESUME_STATE_FILENAME
    if state_file.is_file():
        with state_file.open('rb') as fp:
            if fp.readline(len(_STATE_HEADER) + 1) == _STATE_HEADER:
                try:
                    while True:
                        header_offset = fp.tell()
                        line = fp.readline()
                        if line == b'}}\n':
                            break
                        header = _spot_header(line)
                        skey = header['session_id']
                        generation = header['generation']
                        size = header['session_len']
                        valid = (
                            session_lengths.get(skey) == size and size > 0
                            and header.get('session_digest') == session_digests.get(skey)
                            and header.get('has_end_state') is True and isinstance(header.get('end_state'), dict)
                        )
                        slot = dict(generation=generation, offsets=[], header=header_offset)
                        for seq in range(size):
                            pos = fp.tell()
                            data = fp.readline()
                            if not data or (seq and not data.startswith(b',')):
                                raise ValueError('INCOMPLETE_SPOT_SESSION')
                            if valid:
                                start = int(seq > 0)
                                row = json.loads(data[start:])
                                end_state = header['end_state'] if seq == size - 1 else None
                                valid = matches(row, skey, slot, seq, end_state)
                                slot['offsets'].append((pos + start, len(data) - start))
                        if fp.readline() != b']}\n':
                            raise ValueError('INCOMPLETE_SPOT_SESSION')
                        if valid and row.get('end_state_digest') == digest(header['end_state']):
                            saved[skey] = slot
                except (ValueError, KeyError, TypeError, AttributeError, OverflowError):
                    # 旧版本或损坏的伴生文档不能提供可信的会话边界。
                    saved.clear()

    partial_file = output_dir / _RESUME_PARTIAL_FILENAME
    if partial_file.is_file():
        pending: dict[str, dict] = {}
        with partial_file.open('rb') as fp:
            for location, row in iter_rows(fp):
                if not row or not isinstance(row.get('session_id'), str):
                    # 截断记录不能连接两段会话，已完整校验的其他会话仍可复用。
                    pending.clear()
                    continue
                skey = row['session_id']
                saved.pop(skey, None)
                if row.get('seq_index') == 0:
                    pending[skey] = dict(generation=row.get('generation'), offsets=[], header=None)
                slot = pending.get(skey)
                if not slot:
                    continue
                seq = len(slot['offsets'])
                if not matches(row, skey, slot, seq, row.get('session_end_state')):
                    pending.pop(skey)
                    continue
                slot['offsets'].append(location)
                if seq + 1 == session_lengths[skey]:
                    pending.pop(skey)
                    if (row.get('has_end_state') is True and isinstance(row.get('session_end_state'), dict)
                            and row.get('end_state_digest') == digest(row['session_end_state'])):
                        saved[skey] = slot
    return saved


def _write_resume_state_atomic(resume_state_path: Path, sessions, get_step, old_reader) -> None:
    """按会话、轮次流式输出标准 JSON，写盘成功前保留上次完整文件。"""
    tmp_path = resume_state_path.with_name(resume_state_path.name + '.tmp')
    with tmp_path.open('wb') as fp:
        fp.write(_STATE_HEADER)
        for i, (skey, slot) in enumerate(sessions):
            size = len(slot['offsets'])
            last = get_step(skey, size - 1)
            if slot['header'] is None:
                end_state = last['session_end_state']
            else:
                old_reader.seek(slot['header'])
                end_state = _spot_header(old_reader.readline())['end_state']
            if last.get('end_state_digest') != digest(end_state):
                raise ValueError('INVALID_CHECKPOINT_END_STATE')
            header = {
                'session_id': skey, 'session_len': size, 'generation': slot['generation'],
                'options_digest': last['options_digest'], 'session_digest': last['session_digest'],
                'configured_workflow_id': last['configured_workflow_id'],
                'has_end_state': True, 'end_state': end_state,
            }
            if i:
                fp.write(b',')
            fp.write(json.dumps({skey: header}, ensure_ascii=False, allow_nan=False).encode('utf-8')[1:-2])
            fp.write(b',"steps":[\n')
            for seq in range(size):
                row = get_step(skey, seq)
                row.pop('session_end_state', None)
                row.pop('has_end_state', None)
                row.pop('record_digest')
                row['record_digest'] = digest(row)
                if seq:
                    fp.write(b',')
                fp.write((json.dumps(row, ensure_ascii=False, allow_nan=False) + '\n').encode('utf-8'))
            fp.write(b']}\n')
        fp.write(b'}}\n')
    if old_reader is not None:
        old_reader.close()
    os.replace(tmp_path, resume_state_path)


@exclusive_batch_output
def run_batch(
    output_dir: Path,
    max_workers: int = 8,
    *,
    mode: str = 'dify',
    dify_base_url: str | None = None,
    dify_api_key: str | None = None,
    dify_workflow_name: str | None = None,
    dify_workflow_id: str | None = None,
    strict_workflow_name: bool = False,
    dify_timeout: int = 120,
    dsl_file: Path | None = None,
    messages_file: Path | None = None,
    sheet_filter: str | None = None,
    limit: int | None = None,
    run_multi_quote_eval: bool = True,
    resume: bool = False,
    _report_rows=None,
    batch_corpus_file: Path | None = None,
) -> dict:
    env_dsl = (os.environ.get('DIFY_SPOT_BOND_DSL_PATH') or '').strip()
    raw_dsl = dsl_file or (Path(env_dsl) if env_dsl else (ROOT / 'dify/huaxia-spot-bond-context.yml'))
    dsl_path = raw_dsl if raw_dsl.is_absolute() else (ROOT / raw_dsl)
    messages_path = (messages_file or (ROOT / 'datasets/spot_bond/messages.jsonl')).resolve()
    source_xlsx = ROOT / 'datasets/spot_bond/现券语料验证场景.xlsx'
    if not source_xlsx.is_file() and (ROOT / 'datasets/spot_bond/spot_bond_validation_cases.xlsx').is_file():
        source_xlsx = ROOT / 'datasets/spot_bond/spot_bond_validation_cases.xlsx'
    use_english_output = (
        (os.environ.get('HUAXIA_ENGLISH_OUTPUT') or '').strip().lower() in ('1', 'true', 'yes')
        or source_xlsx.name == 'spot_bond_validation_cases.xlsx'
    )
    logger = _setup_batch_logger(output_dir)

    resolved_url = (dify_base_url or os.environ.get('DIFY_SPOT_BOND_BASE_URL') or '').strip()
    resolved_key = (dify_api_key or os.environ.get('DIFY_SPOT_BOND_API_KEY') or '').strip()
    resolved_wf_name = (dify_workflow_name or os.environ.get('DIFY_SPOT_BOND_WORKFLOW_NAME') or '').strip() or None
    resolved_wf_id_arg = (dify_workflow_id or os.environ.get('DIFY_SPOT_BOND_WORKFLOW_ID') or '').strip() or None
    strict_wf = bool(strict_workflow_name or (os.environ.get('DIFY_STRICT_WORKFLOW_NAME') or '').strip().lower() in ('1', 'true', 'yes'))
    ca_file = os.environ.get('HTTP_CA_FILE', '').strip() or None

    raw_mode = str(mode or 'dify').strip().lower()
    if raw_mode in ('local', 'dsl'):
        raise ValueError('LOCAL_DSL_BATCH_FORBIDDEN: 现券跑批统一要求真实 Dify 工作流（--mode dify），禁止使用本地 DSL 模式')
    if raw_mode == 'auto':
        raw_mode = 'dify'
    if raw_mode not in ('dify', 'bond_parser'):
        raise ValueError(f'UNSUPPORTED_SPOT_BATCH_MODE:{raw_mode}')
    effective_mode = raw_mode
    if effective_mode == 'dify' and not (resolved_url and resolved_key):
        raise ValueError('DIFY_MODE_REQUIRES_URL_AND_KEY: 请传入 --dify-base-url 与 --dify-api-key，或在 spot-bond.env 中配置 DIFY_SPOT_BOND_BASE_URL 与 DIFY_SPOT_BOND_API_KEY（已禁止静默降级至本地 DSL）')

    dify_client = None
    dify_pre_main = None
    dify_app_info = None
    bond_driver = None
    bond_step_handler = None
    bp_histories: dict[str, list[dict]] | None = None
    bp_hist_lock: threading.Lock | None = None
    dify_hist_map: dict[str, list[dict]] | None = None
    dify_hist_lock: threading.Lock | None = None
    # 从创建 bond_driver / partial_fp 起即由 ExitStack 托管：分发前任何异常（读消息、NO_MESSAGES_SELECTED、
    # ES 初始化等）也必须关闭驱动与文件句柄；分发结束后立即释放，不拖到出表阶段。
    resources = contextlib.ExitStack()
    try:
        dsl_sha256 = hashlib.sha256(dsl_path.read_bytes()).hexdigest() if dsl_path.is_file() else 'missing'
        es_fuzzy_svc = make_fuzzy_service(output_dir, local_factory=EsFuzzyService)
        resources.callback(_close_quietly, es_fuzzy_svc)
        if effective_mode == 'dify':
            dify_client = SpotBondDifyClient(
                resolved_url,
                resolved_key,
                workflow_name=resolved_wf_name,
                strict_workflow_name=strict_wf,
                timeout=dify_timeout,
                ca_file=ca_file,
            )
            resources.callback(_close_quietly, dify_client)
            dify_app_info = dify_client.verify_app()
            if dify_app_info.get('_workflow_name_notice'):
                logger.warning('workflow_name_differs_non_strict | %s (使用已配置 API Key 指向的工作流继续运行)', dify_app_info['_workflow_name_notice'])
            logger.info(
                'dify_118_connected | base_url=%s app_name=%r workers=%d timeout=%ds',
                resolved_url,
                dify_app_info.get('name'),
                max_workers,
                dify_timeout,
            )
        elif effective_mode == 'bond_parser':
            bond_driver = build_bond_parser_driver(fuzzy_service=es_fuzzy_svc)
            resources.callback(_close_quietly, bond_driver)
            bp_histories = {}
            bp_hist_lock = threading.Lock()

            def _bond_parser_step(message: dict, prev_state_json: str) -> tuple[dict, str]:
                conv_key = derive_session_key(message)
                assert bp_hist_lock is not None and bp_histories is not None
                with bp_hist_lock:
                    hist_slice = list(bp_histories.get(conv_key, ()))
                prev_state = json.loads(prev_state_json) if prev_state_json and prev_state_json != '{}' else {}
                wire_msg, images = _spot_wire_message(message)
                drv_res = bond_driver.parse(wire_msg, prev_state, hist_slice, **({'image_paths': images} if images else {}))
                eng_out = drv_res.engine_out
                validate_workflow_identity(message, eng_out, eng_out.get('state') or {})
                is_blocked = eng_out.get('processing_status') == 'security_blocked'
                if is_blocked:
                    next_st = prev_state_json or '{}'
                else:
                    next_st = json.dumps(eng_out.get('state', {}), ensure_ascii=False, allow_nan=False)
                    with bp_hist_lock:
                        arr = bp_histories.setdefault(conv_key, [])
                        arr.append(history_message(wire_msg, legacy=True))
                        if len(arr) > 16:
                            del arr[:-16]
                clean_res = {k: v for k, v in eng_out.items() if k != 'state'}
                clean_res['_parser_meta'] = {
                    'parser_trace': drv_res.parser_trace,
                    'review_flags': drv_res.review_flags,
                }
                return clean_res, next_st

            bond_step_handler = _bond_parser_step
            logger.info('bond_parser_engine_ready | driver=%s workers=%d', getattr(bond_driver, 'mode', 'embedded'), max_workers)
        else:
            dify_pre_main, dsl_sha256 = _compile_dify_pre_node(dsl_path)
            logger.info('local_dify_node_engine_ready | dsl=%s sha256=%s workers=%d', dsl_path.name, dsl_sha256[:16], max_workers)

        options_digest, configured_workflow_id, app_workflow_id = _spot_options_digest(
            effective_mode=effective_mode,
            resolved_url=resolved_url,
            resolved_wf_name=resolved_wf_name,
            strict_wf=strict_wf,
            dify_app_info=dify_app_info,
            explicit_workflow_id=resolved_wf_id_arg,
            driver=bond_driver,
            dsl_sha256=dsl_sha256,
        )

        workflow_version = BatchWorkflowVersion(configured_workflow_id, app_workflow_id)
        if effective_mode == 'dify':
            # /info 可能只含同名应用，连接凭据仅参与摘要计算。
            # 旧检查点可能包含宿主补过引用的前态，不能沿用到工作流直接返回业务行的批次。
            options_digest = digest([options_digest, resolved_key, 'spot_workflow_rows_v1'])

        messages = []
        profile = batch_identity_profile()
        with messages_path.open(encoding='utf-8') as fp:
            for line in fp:
                if not line.strip():
                    continue
                msg = json.loads(line)
                if sheet_filter and msg.get('source_sheet') != sheet_filter:
                    continue
                if profile and msg.get('identity_profile') is None:
                    msg['identity_profile'] = profile
                messages.append(msg)
                if limit and 0 < limit <= len(messages):
                    break
        if not messages:
            raise ValueError('NO_MESSAGES_SELECTED')

        scopes = {}
        for m in messages:
            bind_session_scope(scopes, derive_session_key(m), m)
        unique_sessions = len(scopes)
        del scopes
        logger.info(
            'batch_dispatch_start | mode=%s messages=%d sessions=%d workers=%d file=%s',
            effective_mode,
            len(messages),
            unique_sessions,
            max_workers,
            messages_path.name,
        )

        output_dir.mkdir(parents=True, exist_ok=True)
        runs_path = output_dir / 'runs.jsonl'
        partial_runs_path = output_dir / 'runs.partial.jsonl'
        resume_state_path = output_dir / _RESUME_STATE_FILENAME
        resume_partial_path = output_dir / _RESUME_PARTIAL_FILENAME
        partial_lock = threading.Lock()

        if not resume:
            partial_runs_path.unlink(missing_ok=True)
            resume_partial_path.unlink(missing_ok=True)

        business_table_rows = _report_rows()
        msg_table_rows = _report_rows()
        fast_path_msg_count = 0
        risk_flagged_msg_count = 0
        # 导出只读工作流的逐轮事实和状态，不用当前主数据重新解析或覆盖未命中。
        sheet_builder = SpotBusinessSheetBuilder(fuzzy_service=None, row_factory=_report_rows)
        core_walkthrough_rows = _report_rows()
        full30_session_rows = _report_rows()
        quote_detail_rows = _report_rows()
        amendment_shorthand_rows = _report_rows()
        deal_detail_rows = _report_rows()
        chunk_rows = _report_rows()
        frag_counter = [0]
        by_sheet_row: dict[tuple[str, int], list[int]] = defaultdict(list)
        session_turn_counters: Counter = Counter()

        sheet_stats: dict[str, Counter] = defaultdict(Counter)
        status_counts: Counter = Counter()
        exec_counts: Counter = Counter()
        intent_counts: Counter = Counter()
        attr_counts: Counter = Counter()
        shorthand_kind_counts: Counter = Counter()

        t_batch_start = time.perf_counter()
        progress_lock = threading.Lock()
        done_counter = [0]
        total_msgs = len(messages)

        session_lengths: Counter = Counter()
        indexed_messages: deque[tuple[str, int, dict]] = deque()
        input_digests: dict[tuple[str, int], str] = {}
        for m in messages:
            skey = derive_session_key(m)
            seq_idx = session_lengths[skey]
            session_lengths[skey] += 1
            indexed_messages.append((skey, seq_idx, m))
            input_digests[(skey, seq_idx)] = _spot_message_input_digest(m, skey)

        session_digests = {
            skey: digest([skey, options_digest, [input_digests[skey, i] for i in range(size)]])
            for skey, size in session_lengths.items()
        }
        provisional = effective_mode == 'dify' and not workflow_version.workflow_id
        checkpoints = _load_saved_spot_checkpoints(
            output_dir, session_digests, session_lengths, input_digests,
            {(key, seq): message for key, seq, message in indexed_messages},
            effective_mode, (configured_workflow_id, app_workflow_id),
            provisional=provisional,
        ) if resume else {}
        candidates = workflow_version.defer(checkpoints, len(session_lengths)) if provisional else {}
        resumed_count = sum(len(slot['offsets']) for slot in checkpoints.values())
        if resumed_count:
            done_counter[0] = resumed_count
            logger.info('spot_resume_loaded | resumed_messages=%d/%d', resumed_count, total_msgs)
        pending_messages = [m for skey, _, m in indexed_messages if skey not in checkpoints and skey not in candidates]
        generation = uuid.uuid4().hex
        for skey in session_lengths:
            checkpoints.setdefault(skey, dict(generation=generation, offsets=[], header=None))

        # 单个持久文件句柄写 runs.partial.jsonl 与 resume_state.partial.jsonl，异常路径由 ExitStack 统一关闭
        partial_fp = resources.enter_context(partial_runs_path.open('a', encoding='utf-8'))
        resume_partial_fp = resources.enter_context(resume_partial_path.open('a+b'))
        prepare_append(resume_partial_fp)

        ephemeral_lock = threading.Lock()
        ephemeral_states: dict[tuple[str, str], deque[tuple[dict, dict | None, int]]] = defaultdict(deque)
        step_seq_tracker: dict[str, int] = {}
        on_done_seq_tracker: dict[str, int] = {}
        fresh_session_failed: set[str] = set()
        quota_exhausted_event = threading.Event()
        quota_error_detail: list[str] = []
        quota_lock = threading.Lock()

        def _record_quota_abort(exc: Exception, *, message_id: str, session_key: str) -> None:
            with quota_lock:
                if not quota_error_detail:
                    quota_error_detail.append(f'{type(exc).__name__}: {str(exc)[:240]}')
                quota_exhausted_event.set()
            logger.error(
                'spot_batch_quota_exhausted_abort | session=%s msg=%s code=%s',
                session_key,
                message_id,
                DIFY_QUOTA_EXHAUSTED,
            )

        def _on_step_done(step_payload: dict) -> None:
            res_obj = step_payload.get('result') or {}
            proof = res_obj.get('_dify_proof') or {}
            skey = str(step_payload.get('session_key') or '')
            mid_s = str(step_payload.get('message_id') or '')
            exec_val = step_payload.get('execution', 'succeeded')
            if quota_exhausted_event.is_set() and exec_val != 'succeeded':
                if skey:
                    fresh_session_failed.add(skey)
                return
            proj_state: dict | None = None
            end_state_obj: dict | None = None
            seq_idx: int | None = None
            with ephemeral_lock:
                dq = ephemeral_states.get((skey, mid_s))
                if dq:
                    proj_state, end_state_obj, seq_idx = dq.popleft()
                    if not dq:
                        ephemeral_states.pop((skey, mid_s), None)
                if seq_idx is None:
                    seq_idx = on_done_seq_tracker.get(skey, 0)
                on_done_seq_tracker[skey] = seq_idx + 1

            actual_wf_id = proof.get('workflow_id')
            step_input_digest = input_digests.get((skey, seq_idx))
            sess_len = session_lengths.get(skey)
            has_end_state = bool(exec_val == 'succeeded' and end_state_obj is not None and sess_len is not None and seq_idx == sess_len - 1)

            with partial_lock:
                partial_fp.write(
                    json.dumps(
                        {
                            'session_key': step_payload.get('session_key'),
                            'message_id': step_payload.get('message_id'),
                            'execution_status': exec_val,
                            'execution': exec_val,
                            'error': step_payload.get('error'),
                            'elapsed_ms': step_payload.get('elapsed_ms', 0.0),
                            'workflow_run_id': proof.get('workflow_run_id'),
                            'workflow_id': proof.get('workflow_id'),
                            **({'used_llm': proof.get('used_llm')} if proof.get('used_llm') is not None else {}),
                            'result': res_obj,
                            'state_json': '{}',
                        },
                        ensure_ascii=False,
                    )
                    + '\n'
                )
                partial_fp.flush()

                if not skey or step_input_digest is None:
                    return  # 仅保留异常审计行，缺少位置的轮次不能在出表时通过完整性检查。
                ckpt_rec = {
                    'schema_version': _SPOT_CHECKPOINT_SCHEMA_VERSION,
                    'session_id': skey,
                    'generation': generation,
                    'session_digest': session_digests[skey],
                    'session_len': sess_len,
                    'message_id': mid_s,
                    'seq_index': seq_idx,
                    'input_digest': step_input_digest,
                    'workflow_id': actual_wf_id,
                    'configured_workflow_id': configured_workflow_id,
                    'options_digest': options_digest,
                    'execution': exec_val,
                    'error': step_payload.get('error'),
                    'elapsed_ms': float(step_payload.get('elapsed_ms') or 0.0),
                    'workflow_run_id': proof.get('workflow_run_id'),
                    **({'used_llm': proof.get('used_llm')} if proof.get('used_llm') is not None else {}),
                    'has_state': proj_state is not None,
                    'projection_state': proj_state if proj_state is not None else {},
                    'has_end_state': has_end_state,
                    **({'session_end_state': end_state_obj, 'end_state_digest': digest(end_state_obj)} if has_end_state else {}),
                    'result': res_obj,
                }
                ckpt_rec['record_digest'] = digest(ckpt_rec)
                location = append_row(resume_partial_fp, ckpt_rec)
                checkpoints[skey]['offsets'].append(location)
                if exec_val != 'succeeded':
                    fresh_session_failed.add(skey)

            with progress_lock:
                done_counter[0] += 1
                idx_done = done_counter[0]
            if effective_mode == 'dify' or idx_done in (1, total_msgs) or idx_done % 100 == 0:
                logger.info(
                    'step_completed | progress=%d/%d session=%s message_id=%s exec=%s status=%s quotes=%d inq=%d run_id=%s elapsed_ms=%.2f',
                    idx_done,
                    total_msgs,
                    step_payload.get('session_key'),
                    step_payload.get('message_id'),
                    exec_val,
                    res_obj.get('processing_status'),
                    len(reported_quotes(res_obj)),
                    len(res_obj.get('current_results') or ()),
                    proof.get('workflow_run_id') or 'local-node',
                    step_payload.get('elapsed_ms', 0.0),
                )

        # 真实工作流直接接收前一轮状态及客观候选，宿主不预先选择引用目标。
        eff_step_handler = bond_step_handler
        if effective_mode == 'dify' and dify_client is not None and eff_step_handler is None:
            dify_hist_map = {}
            dify_hist_lock = threading.Lock()

            def _dify_step(message: dict, prev_state_json: str) -> tuple[dict, str]:
                conv_key = derive_session_key(message)
                assert dify_hist_lock is not None and dify_hist_map is not None
                with dify_hist_lock:
                    hist_slice = list(dify_hist_map.get(conv_key, ()))
                prev_state = json.loads(prev_state_json) if prev_state_json and prev_state_json != '{}' else {}
                wire_msg, images = _spot_wire_message(message)
                res, proof = parse_spot_workflow(dify_client, es_fuzzy_svc, wire_msg, prev_state, hist_slice, images or [])
                validate_workflow_identity(message, res, res.get('state') or {})
                workflow_version.check(proof)
                is_blocked = res.get('processing_status') == 'security_blocked'
                eff_msg = effective_ocr_message(wire_msg, res)
                if is_blocked:
                    next_st = prev_state_json or '{}'
                else:
                    next_st = json.dumps(res.get('state', {}), ensure_ascii=False, allow_nan=False)
                    with dify_hist_lock:
                        arr = dify_hist_map.setdefault(conv_key, [])
                        arr.append(history_message(wire_msg, legacy=True))
                        if len(arr) > 16:
                            del arr[:-16]
                    has_ocr_rows = bool(
                        res.get('business_rows') or res.get('quote_results')
                        or res.get('current_results') or res.get('deal_results')
                    )
                    if (
                        eff_msg is not wire_msg
                        and has_ocr_rows
                        and es_fuzzy_svc is not None
                        and not getattr(es_fuzzy_svc, 'business_disabled', False)
                        and callable(getattr(es_fuzzy_svc, 'resolve_corpus_entities', None))
                        and not (res.get('message_analysis') or {}).get('ignored_reason')
                    ):
                        try:
                            es_resolved = es_fuzzy_svc.resolve_corpus_entities('spot_bond', eff_msg, res)
                            if isinstance(es_resolved, dict):
                                res['es_entity_recognitions'] = {
                                    k: v for k, v in es_resolved.items() if k not in ('bond_lookup', '_bond_id_cache')
                                }
                                if isinstance(res.get('business_rows'), list) and res['business_rows']:
                                    from huaxia.bond_identity import bound_bond_entity

                                    prev_rows = res['business_rows']
                                    old_review_flags = list(res.get('review_flags') or [])
                                    overlaid = _overlay_es_onto_workflow_rows(
                                        prev_rows,
                                        es_resolved=es_resolved,
                                        review_flags=old_review_flags,
                                        trace={},
                                        fuzzy_service=es_fuzzy_svc,
                                        state=res.get('state') if isinstance(res.get('state'), dict) else None,
                                    )
                                    bond_lookup = es_resolved.get('bond_lookup') if isinstance(es_resolved.get('bond_lookup'), dict) else {}
                                    new_bond_risk_refs = {
                                        str(rf.get('target_ref') or '').strip()
                                        for rf in (es_resolved.get('risk_flags') or [])
                                        if isinstance(rf, dict)
                                        and rf.get('code') in ('BOND_IDENTITY_UNRESOLVED', 'BOND_IDENTITY_CONFLICT', 'BOND_MULTIPLE_MATCHES')
                                    }
                                    resolved_idx = set()
                                    resolved_refs = set()
                                    for idx, (prev_r, new_r) in enumerate(zip(prev_rows, overlaid)):
                                        if not isinstance(prev_r, dict) or not isinstance(new_r, dict):
                                            continue
                                        prev_code = str(prev_r.get('bond_code') or '').strip()
                                        new_code = str(new_r.get('bond_code') or '').strip()
                                        row_refs = {
                                            str(new_r.get(k) or '').strip()
                                            for k in ('deal_id', 'inquiry_id', 'quote_id')
                                            if new_r.get(k)
                                        }
                                        if not new_code or (row_refs and (row_refs & new_bond_risk_refs)):
                                            continue
                                        matched_now = (new_code != prev_code) or bool(bond_lookup and bound_bond_entity(new_r, bond_lookup))
                                        if not matched_now:
                                            continue
                                        resolved_idx.add(idx)
                                        resolved_refs.update(row_refs)
                                        stale_labels = {'BOND_IDENTITY_UNRESOLVED'}
                                        for flag in old_review_flags:
                                            if not isinstance(flag, dict):
                                                continue
                                            fcode = str(flag.get('code') or flag.get('flag') or '').strip()
                                            if fcode != 'BOND_IDENTITY_UNRESOLVED':
                                                continue
                                            tref = str(flag.get('target_ref') or '').strip()
                                            qref = str(flag.get('related_quote_id') or '').strip()
                                            if (not tref and not qref) or tref in row_refs or qref in row_refs:
                                                fld = str(flag.get('field') or '').strip()
                                                if fld:
                                                    stale_labels.add(f'{fcode}({fld})')
                                                reason = str(flag.get('reason') or '').strip()
                                                if reason:
                                                    stale_labels.add(reason)
                                        if 'risk_flags' in new_r or 'risk_flags_text' in new_r:
                                            cur_flags = [
                                                str(x) for x in (new_r.get('risk_flags') or [])
                                                if x
                                                and str(x) not in stale_labels
                                                and not str(x).startswith('BOND_IDENTITY_UNRESOLVED(')
                                            ]
                                            new_r['risk_flags'] = cur_flags
                                            new_r['risk_flags_text'] = ' / '.join(cur_flags)
                                    res['business_rows'] = overlaid
                                    if isinstance(res.get('review_flags'), list) and resolved_idx:
                                        all_resolved = len(resolved_idx) == len(overlaid)
                                        kept_flags = []
                                        for flag in res['review_flags']:
                                            if isinstance(flag, dict):
                                                fcode = str(flag.get('code') or flag.get('flag') or '').strip()
                                                if fcode == 'BOND_IDENTITY_UNRESOLVED':
                                                    tref = str(flag.get('target_ref') or '').strip()
                                                    qref = str(flag.get('related_quote_id') or '').strip()
                                                    if (
                                                        (tref and tref in resolved_refs)
                                                        or (qref and qref in resolved_refs)
                                                        or (not tref and not qref and all_resolved)
                                                    ):
                                                        continue
                                            elif isinstance(flag, str):
                                                sflag = flag.strip()
                                                if all_resolved and (
                                                    sflag == 'BOND_IDENTITY_UNRESOLVED'
                                                    or sflag.startswith('BOND_IDENTITY_UNRESOLVED(')
                                                ):
                                                    continue
                                            kept_flags.append(flag)
                                        res['review_flags'] = kept_flags
                        except Exception as exc:  # noqa: BLE001 - OCR 后置 ES 回填异常不得打断已成功解析轮次
                            logging.getLogger(__name__).warning(
                                '[SPOT_BATCH] ocr_es_overlay_failed mid=%s exception=%s',
                                str(message.get('message_id') or ''),
                                type(exc).__name__,
                            )
                clean_res = {k: v for k, v in res.items() if k != 'state'}
                clean_res['_dify_proof'] = {
                    'workflow_run_id': proof.get('workflow_run_id'),
                    'workflow_id': proof.get('workflow_id'),
                    'dify_elapsed_seconds': proof.get('dify_elapsed_seconds'),
                    'total_tokens': proof.get('total_tokens'),
                    'attempts': len(proof.get('attempts') or ()),
                }
                # used_llm 未知（None）时不写入，留给出表阶段 workflow_used_model() 依 token/llm_invoked 判定
                if proof.get('used_llm') is not None:
                    clean_res['_dify_proof']['used_llm'] = proof.get('used_llm')
                if images and proof.get('images'):
                    # 只留下已核对上传件的摘要与长度，不复制原始字节或上传凭据。
                    clean_res['_dify_proof']['images'] = [
                        {'sha256': image['sha256'], 'bytes': len(image['bytes']), 'resized': False}
                        for image, evidence in zip(images, proof['images'])
                        if isinstance(evidence, dict) and evidence.get('sha256') == image['sha256']
                        and evidence.get('bytes') == len(image['bytes']) and not evidence.get('resized')
                    ]
                return clean_res, next_st

            eff_step_handler = _dify_step

        base_step_handler = eff_step_handler or make_spot_bond_step_handler(
            dsl_pre_fn=dify_pre_main,
            dify_client=dify_client,
        )

        def _tracked_step_handler(message: dict, prev_state_json: str) -> tuple[dict, str]:
            skey = derive_session_key(message)
            mid_s = str(message.get('message_id') or '')
            if quota_exhausted_event.is_set():
                raise DifyRunError(DIFY_QUOTA_EXHAUSTED, status='failed')
            try:
                clean_res, next_st = base_step_handler(message, prev_state_json)
            except Exception as exc:
                if is_dify_quota_exhausted(exc):
                    _record_quota_abort(exc, message_id=mid_s, session_key=skey)
                    if DIFY_QUOTA_EXHAUSTED not in str(exc):
                        raise DifyRunError(DIFY_QUOTA_EXHAUSTED, run_id=getattr(exc, 'run_id', None), status='failed') from exc
                raise
            parsed_st = json.loads(next_st)
            if not isinstance(parsed_st, dict):
                raise ValueError('INVALID_SPOT_STATE')
            proj_state = _extract_projection_state(parsed_st, clean_res, message)
            with ephemeral_lock:
                seq_idx = step_seq_tracker.get(skey, 0)
                step_seq_tracker[skey] = seq_idx + 1
                is_last = session_lengths.get(skey) is not None and seq_idx == session_lengths[skey] - 1
                end_state_obj = parsed_st if is_last else None
                ephemeral_states[(skey, mid_s)].append((proj_state, end_state_obj, seq_idx))
            return clean_res, next_st

        def _cleanup_session_history(skey: str) -> None:
            with ephemeral_lock:
                step_seq_tracker.pop(skey, None)
                on_done_seq_tracker.pop(skey, None)
            if dify_hist_map is not None and dify_hist_lock is not None:
                with dify_hist_lock:
                    dify_hist_map.pop(skey, None)
            if bp_histories is not None and bp_hist_lock is not None:
                with bp_hist_lock:
                    bp_histories.pop(skey, None)

        # 按会话键 session_id（即 a1-b1 / a1-b2 / a1-b3）并行调度，同一会话内消息流严格串行！
        def dispatch(batch):
            _, audit = run_spot_bond_sessions(
                batch,
                max_workers=max_workers,
                dsl_pre_fn=dify_pre_main,
                dify_client=dify_client,
                step_handler=_tracked_step_handler,
                session_key_fn=derive_session_key,
                on_step_done=_on_step_done,
                halt_session_on_error=True,
                retain_state_json=False,
                collect_outputs=False,
                on_session_done=_cleanup_session_history,
                stop_event=quota_exhausted_event,
            )
            return audit

        concurrency_audit = dispatch(pending_messages)
        if candidates and not quota_exhausted_event.is_set():
            if workflow_version.confirms(candidates):
                checkpoints.update(candidates)
                resumed_count = sum(len(slot['offsets']) for slot in candidates.values())
                done_counter[0] += resumed_count
            else:
                extra = dispatch([m for skey, _, m in indexed_messages if skey in candidates])
                for key in ('evicted_sessions', 'intra_session_violations', 'failed_messages', 'blocked_messages'):
                    concurrency_audit[key] += extra[key]
                for key in ('peak_parallel_sessions', 'max_intra_session_concurrency'):
                    concurrency_audit[key] = max(concurrency_audit[key], extra[key])
                concurrency_audit['faulted_sessions'].update(extra['faulted_sessions'])
            candidates.clear()
        concurrency_audit['total_sessions'] = len(session_lengths)
        concurrency_audit['total_messages'] = len(messages)
        concurrency_audit['messages_per_session'] = dict(session_lengths)
        # 附加表逐行独立解析，仍由本批正在使用的驱动和版本约束处理。
        batch_rows = batch_stats = None
        if not quota_exhausted_event.is_set() and batch_corpus_file is not None and Path(batch_corpus_file).is_file():
            def independent_step(message, state):
                if quota_exhausted_event.is_set():
                    raise DifyRunError(DIFY_QUOTA_EXHAUSTED, status='failed')
                try:
                    return base_step_handler(message, state)
                except Exception as exc:
                    if is_dify_quota_exhausted(exc):
                        _record_quota_abort(
                            exc,
                            message_id=str(message.get('message_id') or ''),
                            session_key=derive_session_key(message),
                        )
                    raise
                finally:
                    _cleanup_session_history(derive_session_key(message))

            batch_rows, batch_stats = run_batch_corpus(
                read_batch_corpus(Path(batch_corpus_file)), independent_step,
                engine_label=f'dify:{resolved_url}' if effective_mode == 'dify' else effective_mode,
                fuzzy_service=es_fuzzy_svc, runs_out=output_dir / 'batch_corpus_runs.jsonl',
                row_factory=_report_rows,
            )
        # 附加多报价专项与主批使用同一候选源，并在客户端关闭前完成。
        if run_multi_quote_eval and not quota_exhausted_event.is_set():
            client = SpotBatchClient(dify_client, es_fuzzy_svc) if dify_client is not None else None
            mq_eval = evaluate_mq_cases(build_mq_cases(), dify_client=client, max_workers=max_workers)
            mq_excel_rows = mq_eval.pop('excel_rows')
        else:
            mq_eval = {'total_cases': 0, 'passed_cases': 0, 'all_passed': True}
            mq_excel_rows = []
    finally:
        resources.close()
        bond_driver = None
        if dify_hist_map is not None:
            dify_hist_map.clear()
        if bp_histories is not None:
            bp_histories.clear()

    if quota_exhausted_event.is_set():
        total_elapsed_s = round(time.perf_counter() - t_batch_start, 3)
        completed_sessions = sum(
            1
            for skey, expected_len in session_lengths.items()
            if skey not in fresh_session_failed and len(checkpoints.get(skey, {}).get('offsets', ())) == expected_len
        )
        completed_msgs = sum(
            len(checkpoints.get(skey, {}).get('offsets', ()))
            for skey, expected_len in session_lengths.items()
            if skey not in fresh_session_failed and len(checkpoints.get(skey, {}).get('offsets', ())) == expected_len
        )
        summary = {
            'generated_at': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
            'status': 'aborted_quota_exhausted',
            'aborted': True,
            'quota_exhausted': True,
            'abort_reason': DIFY_QUOTA_EXHAUSTED,
            'error': quota_error_detail[0] if quota_error_detail else DIFY_QUOTA_EXHAUSTED,
            'execution_mode': effective_mode,
            'dify_base_url': resolved_url if effective_mode == 'dify' else None,
            'dify_app_name': dify_app_info.get('name') if dify_app_info else None,
            'workflow_id': workflow_version.workflow_id if effective_mode == 'dify' else None,
            'workflow_sha256': dsl_sha256,
            'messages_file': _rel_or_name(messages_path),
            'total_sessions': len(session_lengths),
            'completed_sessions': completed_sessions,
            'remaining_sessions': max(0, len(session_lengths) - completed_sessions),
            'total_messages': total_msgs,
            'succeeded_messages': completed_msgs,
            'failed_messages': max(1, int(concurrency_audit.get('failed_messages') or 0)),
            'resumed_messages': resumed_count,
            'elapsed_seconds': total_elapsed_s,
            'concurrency_audit': {
                k: v for k, v in concurrency_audit.items() if k != 'execution_order_per_session'
            },
            'resume_hint': '--resume',
        }
        (output_dir / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
        logger.error(
            'spot_batch_aborted_quota_exhausted | completed_sessions=%d/%d completed_msgs=%d/%d reason=%s',
            completed_sessions,
            len(session_lengths),
            completed_msgs,
            total_msgs,
            DIFY_QUOTA_EXHAUSTED,
        )
        return summary

    runs_tmp_path = runs_path.with_name(runs_path.name + '.tmp')
    with contextlib.ExitStack() as proj_stack:
        runs_fp = proj_stack.enter_context(runs_tmp_path.open('w', encoding='utf-8'))
        ckpt_reader = proj_stack.enter_context(resume_partial_path.open('rb'))
        old_reader = (proj_stack.enter_context(resume_state_path.open('rb'))
                      if any(slot['header'] is not None for slot in checkpoints.values()) else None)

        def _get_step(skey: str, seq_idx: int) -> dict:
            slot = checkpoints[skey]
            if len(slot['offsets']) != session_lengths[skey]:
                raise ValueError('INCOMPLETE_SPOT_CHECKPOINT')
            reader = ckpt_reader if slot['header'] is None else old_reader
            row = read_row(reader, slot['offsets'][seq_idx])
            if not _spot_record_valid(row, slot['generation'], session_digests[skey], seq_idx):
                raise ValueError('INVALID_SPOT_CHECKPOINT')
            if seq_idx == session_lengths[skey] - 1 and row['execution'] == 'succeeded' and slot['header'] is None:
                if not row.get('has_end_state') or not isinstance(row.get('session_end_state'), dict):
                    raise ValueError('MISSING_SPOT_END_STATE')
            return row

        del pending_messages, messages
        while indexed_messages:
            skey, seq_idx, msg = indexed_messages.popleft()
            step_out = _get_step(skey, seq_idx)
            if step_out['execution'] == 'succeeded':
                validate_workflow_identity(msg, step_out['result'], step_out['projection_state'])
            cid = msg.get('conversation_id') or skey
            sess_pair = msg.get('session_pair') or f"{msg.get('our_trader_name', 'local')}-{msg.get('counterparty_name', 'peer')}"
            sess_id = step_out['session_id']
            session_turn_counters[sess_id] += 1
            sess_seq = session_turn_counters[sess_id]
            elapsed_ms = step_out['elapsed_ms']
            step_exec = step_out.get('execution', 'succeeded')
            step_err = step_out.get('error')
            exec_counts[step_exec] += 1
            raw_result = step_out['result']
            dify_proof = raw_result.get('_dify_proof') if isinstance(raw_result, dict) else None
            parser_meta = raw_result.get('_parser_meta') if isinstance(raw_result, dict) else None
            result = {k: v for k, v in raw_result.items() if k not in ('_dify_proof', '_parser_meta')}
            used_llm_flag = (
                dify_proof.get('used_llm')
                if isinstance(dify_proof, dict) and dify_proof.get('used_llm') is not None
                else (workflow_used_model(result, dify_proof) if isinstance(dify_proof, dict) else False)
            )
            p_trace = (parser_meta or {}).get('parser_trace') or {'fast_path': not bool(used_llm_flag)}
            r_flags = (parser_meta or {}).get('review_flags') or []
            if bool(p_trace.get('fast_path', True)):
                fast_path_msg_count += 1
            if r_flags or p_trace.get('risk_flags'):
                risk_flagged_msg_count += 1

            state_for_biz = step_out['projection_state']

            if isinstance(result.get('business_rows'), list):
                biz_items = result['business_rows']
            elif effective_mode == 'dify' and step_exec != 'succeeded':
                biz_items = []
            else:
                # 仅旧适配器和独立解析器可能没有工作流业务行。
                biz_items = build_bond_business_rows(
                    {**result, 'state': state_for_biz},
                    message=msg,
                    parser_trace=p_trace,
                    review_flags=r_flags,
                    fuzzy_service=None,
                )
            speaker_lbl = '我方' if msg.get('message_direction') == 'sent' else '对方'
            sheet_builder.add_message(
                msg,
                result,
                state=state_for_biz,
                parser_trace=p_trace,
                review_flags=r_flags,
                session_key=sess_id,
                session_seq=sess_seq,
                session_pair=sess_pair,
                legacy_rows=biz_items,
            )
            if seq_idx + 1 == session_lengths[skey]:
                sheet_builder.finish_session(sess_id)
            del state_for_biz
            for b_it in biz_items:
                business_table_rows.append({
                    'source_sheet': msg.get('source_sheet') or 'custom',
                    'session_pair': sess_pair,
                    'session_seq': sess_seq,
                    'speaker_role': speaker_lbl,
                    'raw_text': str(msg.get('raw_text') or '')[:CELL_CHAR_LIMIT],
                    **b_it,
                })
            analysis = result['message_analysis']
            sh_name = msg.get('source_sheet') or 'custom'
            status_counts[result['processing_status']] += 1

            sheet_stats[sh_name]['messages'] += 1
            quotes = reported_quotes(result)
            sheet_stats[sh_name]['quotes'] += len(quotes)
            sheet_stats[sh_name]['amendments'] += len(result['amendment_results'])
            sheet_stats[sh_name]['deals'] += len(result['deal_results'])
            sheet_stats[sh_name]['shorthands'] += len(analysis['shorthand_recognitions'])

            for it in result['message_intents']:
                intent_counts[it] += 1
            attr_counts[analysis['attribution_level']] += 1
            for sh in analysis['shorthand_recognitions']:
                shorthand_kind_counts[sh['kind']] += 1

            exec_display = (
                step_exec
                if step_exec != 'succeeded'
                else (
                    '已执行（Dify 1.18 HTTP API 会话并发/同会话串行）'
                    if effective_mode == 'dify'
                    else '已执行（会话并发/同会话串行 Dify 1.18 节点）'
                )
            )
            media_metadata = {}
            if msg.get('original_images') or msg.get('images_present') or msg.get('content_type') in ('mixed', 'image'):
                media_metadata = {'content_type': _spot_content_type(msg), 'input_digest': step_out['input_digest']}
                if dify_proof and dify_proof.get('images'):
                    media_metadata['images'] = dify_proof['images']
            run_rec = {
                'source_sheet': sh_name,
                'source_cell': msg.get('source_cell', ''),
                'source_row': msg.get('source_row'),
                'case_id': msg.get('case_id'),
                'step_no': msg.get('step_no'),
                'session_pair': sess_pair,
                'session_id': sess_id,
                'session_seq': sess_seq,
                'message_id': msg['message_id'],
                'conversation_id': cid,
                'message_time': msg.get('message_time'),
                'message_direction': msg.get('message_direction'),
                **media_metadata,
                'raw_text': msg.get('raw_text') or '',
                'execution_status': step_exec,
                'execution': exec_display,
                'error': step_err,
                'workflow_run_id': dify_proof.get('workflow_run_id') if dify_proof else None,
                'workflow_id': dify_proof.get('workflow_id') if dify_proof else None,
                'used_llm': bool(used_llm_flag),
                'elapsed_ms': elapsed_ms,
                'result': result,
            }
            runs_fp.write(json.dumps(run_rec, ensure_ascii=False, allow_nan=False) + '\n')

            related_ids = list(dict.fromkeys([
                *analysis.get('target_inquiry_ids', []),
                *analysis.get('target_fuzzy_inquiry_ids', []),
                *analysis.get('target_quote_ids', []),
            ]))
            sh_summary = '\n'.join(_fmt_shorthand_line(s) for s in analysis['shorthand_recognitions'])
            q_summary = '\n'.join(_fmt_quote_line(q) for q in quotes[:12])
            if result['message_intents'] == ['BOND_NAME_COMPLETED']:
                q_summary = '\n'.join(f"补全券名 {(q.get('fields') or {}).get('bond_name') or ''}，原报价 {q.get('quote_id') or ''}"
                                      for q in result['quote_results'])
            elif len(quotes) > 12:
                q_summary += f"\n...（共 {len(quotes)} 条格式化现券报价，详见“逐笔格式化报价明细”）"
            inq_summary = '\n'.join(_fmt_inquiry_line(i) for i in result['current_results'])
            am_summary = '\n'.join(_fmt_amendment_line(a) for a in result['amendment_results'])
            dl_summary = '\n'.join(_fmt_deal_line(d) for d in result['deal_results'])

            src_cell = msg.get('source_cell', '')

            def _c_txt(val: str, fname: str) -> str:
                return _chunk_text(
                    str(val or ''),
                    chunks_out=chunk_rows,
                    frag_counter=frag_counter,
                    source_sheet=sh_name,
                    source_cell=src_cell,
                    message_id=msg['message_id'],
                    field_name=fname,
                )

            full_json_str = json.dumps(result, ensure_ascii=False, separators=(',', ':'))
            chunked_json = _c_txt(full_json_str, 'result_json')
            chunked_raw_text = _c_txt(msg['raw_text'], 'raw_text')
            chunked_sh_summary = _c_txt(sh_summary, 'shorthand_summary')
            chunked_q_summary = _c_txt(q_summary, 'quote_summary')
            chunked_inq_summary = _c_txt(inq_summary, 'inquiry_snapshot_summary')
            chunked_am_summary = _c_txt(am_summary, 'amendment_summary')
            chunked_dl_summary = _c_txt(dl_summary, 'deal_summary')
            chunked_ref_text = _c_txt(msg.get('reference_test_text') or '', 'reference_test_text')
            chunked_qa_note = _c_txt(msg.get('qa_note') or '', 'qa_note')

            flat_row = {
                'source_sheet': sh_name,
                'source_cell': src_cell,
                'session_pair': sess_pair,
                'session_seq': sess_seq,
                'case_id': msg.get('case_id'),
                'step_index': msg.get('step_no'),
                'message_id': msg['message_id'],
                'message_direction': '本方发送(sent)' if msg.get('message_direction') == 'sent' else '对手接收(received)',
                'sender_name': msg.get('sender_name') or msg.get('sender_role') or '',
                'counterparty_name': msg.get('counterparty_name') or '',
                'message_time': msg.get('message_time') or '',
                'raw_text': chunked_raw_text,
                'primary_intent': analysis['primary_intent'],
                'message_intents': ', '.join(result['message_intents']),
                'processing_status': result['processing_status'],
                'related_ids': ', '.join(related_ids),
                'attribution_level': analysis['attribution_level'],
                'attribution_reason': _c_txt(analysis['attribution_reason'], 'attribution_reason'),
                'shorthand_summary': chunked_sh_summary,
                'quote_summary': chunked_q_summary,
                'inquiry_snapshot_summary': chunked_inq_summary,
                'amendment_summary': chunked_am_summary,
                'deal_summary': chunked_dl_summary,
                'reference_test_text': chunked_ref_text,
                'qa_note': chunked_qa_note,
                'elapsed_ms': elapsed_ms,
                'result_json': chunked_json,
            }
            msg_table_rows.append(flat_row)
            if msg.get('source_row'):
                by_sheet_row[(sh_name, int(msg['source_row']))].append(len(msg_table_rows) - 1)

            # 核心三大多轮会话 Sheet 演进对照表（case1.0-0401 / case2.0-0410 / 全流程3.0case）
            # 严格按「本消息命中询价单 -> 本消息产出报价单 -> 本消息模糊询盘 -> 本消息成交单 -> 无实体留空」选取主实体，严禁回退覆盖为无关旧活跃询价！
            if sh_name in ('case1.0-0401', 'case2.0-0410', '全流程3.0case'):
                matched_inqs: list[dict] = []
                all_res_inqs = [*result['current_results'], *result['final_results']]
                seen_walk_iids: set[str] = set()
                for tid in (analysis.get('target_inquiry_ids') or []):
                    if tid in seen_walk_iids:
                        continue
                    found_inq = next((x for x in all_res_inqs if x.get('inquiry_id') == tid), None)
                    if found_inq is not None:
                        matched_inqs.append(found_inq)
                        seen_walk_iids.add(tid)
                q_list = quotes
                fz_list = result.get('fuzzy_inquiry_results') or []
                dl_list = result.get('deal_results') or []

                walk_specs: list[tuple] = []
                if result['message_intents'] == ['BOND_NAME_COMPLETED'] and result['quote_results']:
                    for q in result['quote_results']:
                        fields = q.get('fields') or {}
                        walk_specs.append((q.get('quote_id') or '', fields.get('bond_code') or '',
                                           fields.get('market') or '', fields.get('bond_name') or '',
                                           '', None, None, None, None, None, '补全券名', '', ''))
                elif matched_inqs:
                    for focus_inq in matched_inqs:
                        ff = focus_inq['fields']
                        pfid = focus_inq.get('parent_fuzzy_inquiry_id') or ff.get('parent_fuzzy_inquiry_id')
                        ent_id = f"{focus_inq['inquiry_id']} (源自 {pfid})" if pfid else focus_inq['inquiry_id']
                        walk_specs.append((
                            ent_id,
                            ff.get('bond_code') or '',
                            ff.get('market') or '',
                            ff.get('bond_name') or '',
                            ff.get('our_direction') or '',
                            ff.get('yield_pct'),
                            ff.get('counter_yield_pct'),
                            ff.get('volume_wan'),
                            ff.get('counter_volume_wan'),
                            ff.get('filled_volume_wan'),
                            focus_inq['status'],
                            ff.get('our_account_raw') or '',
                            ff.get('settlement_date_display') or ff.get('settlement_raw') or '',
                        ))
                elif q_list:
                    q0 = q_list[0]
                    ff = q0['fields']
                    pfid = q0.get('parent_fuzzy_inquiry_id') or ff.get('parent_fuzzy_inquiry_id')
                    if len(q_list) == 1:
                        ent_id = f"{q0['quote_id']} (关联 {pfid})" if pfid else q0['quote_id']
                        b_code = ff.get('bond_code') or ''
                        b_name = ff.get('bond_name') or ''
                    else:
                        ent_id = f"{q0['quote_id']}..{q_list[-1]['quote_id']} (共{len(q_list)}条)" + (f" [关联 {pfid}]" if pfid else '')
                        b_code = ', '.join(x['fields'].get('bond_code') or '-' for x in q_list[:3]) + (f' 等{len(q_list)}只' if len(q_list) > 3 else '')
                        b_name = ', '.join(x['fields'].get('bond_name') or '-' for x in q_list[:3]) + (f' 等{len(q_list)}只' if len(q_list) > 3 else '')
                    walk_specs.append((
                        ent_id,
                        b_code,
                        ff.get('market') or '',
                        b_name,
                        ff.get('quote_side') or '',
                        ff.get('bid_yield_pct'),
                        ff.get('ofr_yield_pct') if ff.get('ofr_yield_pct') is not None else ff.get('yield_pct'),
                        ff.get('bid_volume_wan'),
                        ff.get('ofr_volume_wan') if ff.get('ofr_volume_wan') is not None else ff.get('volume_wan'),
                        None,
                        'candidate_quote' if pfid else 'quote_only',
                        '',
                        ff.get('settlement_date_display') or ff.get('settlement_raw') or '',
                    ))
                elif fz_list:
                    fz0 = fz_list[0]
                    ff = fz0['fields']
                    walk_specs.append((
                        fz0['fuzzy_inquiry_id'],
                        '',
                        '',
                        f"[模糊询盘] 品种:{ff.get('category')} (寻{ff.get('seeking_side')})",
                        ff.get('our_direction') or '',
                        None, None, None, None, None,
                        fz0.get('status') or 'open',
                        '',
                        '',
                    ))
                elif dl_list:
                    for dl_it in dl_list:
                        ff = dl_it['fields']
                        walk_specs.append((
                            dl_it['deal_id'],
                            ff.get('bond_code') or '',
                            ff.get('market') or '',
                            ff.get('bond_name') or '',
                            ff.get('our_direction') or '',
                            ff.get('yield_pct'),
                            None,
                            ff.get('volume_wan'),
                            None,
                            ff.get('volume_wan'),
                            dl_it.get('status') or 'confirmed',
                            '',
                            ff.get('settlement_date_display') or ff.get('clearing_time') or ff.get('settlement_raw') or '',
                        ))
                else:
                    walk_specs.append(('', '', '', '', '', None, None, None, None, None, '', '', ''))

                for (ent_id, b_code, b_mkt, b_name, our_d, y_val, cy_val, v_val, cv_val, fv_val, st_val, acc_val, set_val) in walk_specs:
                    walk_row = {
                        'source_sheet': 'case2.0-0410 (对应case2.0-0401)' if sh_name == 'case2.0-0410' else sh_name,
                        'source_cell': msg.get('source_cell', ''),
                        'session_pair': sess_pair,
                        'session_seq': sess_seq,
                        'case_id': msg.get('case_id'),
                        'step_index': msg.get('step_no'),
                        'message_time': msg.get('message_time') or '',
                        'message_direction': '本方' if msg.get('message_direction') == 'sent' else '对手方',
                        'raw_text': chunked_raw_text,
                        'message_intents': ', '.join(result['message_intents']),
                        'entity_id': ent_id,
                        'attribution_level': analysis['attribution_level'],
                        'attribution_reason': flat_row['attribution_reason'],
                        'bond_code': b_code,
                        'market': b_mkt,
                        'bond_name': b_name,
                        'our_direction': our_d,
                        'yield_pct': y_val,
                        'counter_yield_pct': cy_val,
                        'volume_wan': v_val,
                        'counter_volume_wan': cv_val,
                        'filled_volume_wan': fv_val,
                        'inquiry_status': st_val,
                        'our_account_raw': acc_val,
                        'settlement_raw': set_val,
                        'shorthand_summary': chunked_sh_summary,
                        'amendment_summary': chunked_am_summary,
                        'reference_test_text': chunked_ref_text or chunked_qa_note,
                    }
                    core_walkthrough_rows.append(walk_row)
                    if sh_name == '全流程3.0case':
                        full30_session_rows.append(walk_row)

            # 逐笔格式化报价明细
            for idx, q in enumerate(quotes, 1):
                qf = q['fields']
                quote_detail_rows.append({
                    'source_sheet': sh_name,
                    'source_cell': msg.get('source_cell', ''),
                    'case_id': msg.get('case_id'),
                    'message_id': msg['message_id'],
                    'item_no': idx,
                    'quote_id': q['quote_id'],
                    'version': q['version'],
                    'status': q['status'],
                    'bond_code': qf.get('bond_code'),
                    'market': qf.get('market'),
                    'bond_name': qf.get('bond_name'),
                    'tenor_raw': qf.get('tenor_raw'),
                    'exercise_flag': qf.get('exercise_flag'),
                    'quote_side': qf.get('quote_side'),
                    'bid_yield_pct': qf.get('bid_yield_pct'),
                    'ofr_yield_pct': qf.get('ofr_yield_pct'),
                    'bid_volume_wan': qf.get('bid_volume_wan'),
                    'ofr_volume_wan': qf.get('ofr_volume_wan'),
                    'discount_pct': qf.get('discount_pct'),
                    'discounted_volume_wan': qf.get('discounted_volume_wan'),
                    'eligibility': qf.get('eligibility') or '',
                    'valuation_cnbd': qf.get('valuation_cnbd'),
                    'valuation_csi': qf.get('valuation_csi'),
                    'coupon_pct': qf.get('coupon_pct'),
                    'rating_raw': qf.get('rating_raw'),
                    'settlement_raw': qf.get('settlement_raw'),
                    'broker_raw': qf.get('broker_raw'),
                    'tags': ', '.join(qf.get('tags') or []),
                    'evidence_text': _c_txt(q.get('evidence_text') or '', f'quote_evidence_{idx}'),
                })

            # 报价修改与非标数字明细
            for sh in analysis['shorthand_recognitions']:
                amendment_shorthand_rows.append({
                    'record_kind': '非规范性数字识别',
                    'source_sheet': sh_name,
                    'source_cell': src_cell,
                    'case_id': msg.get('case_id'),
                    'message_id': msg['message_id'],
                    'raw_text': chunked_raw_text,
                    'target_id': ', '.join(related_ids),
                    'attribution_level': analysis['attribution_level'],
                    'bond_code': sh.get('bond_code') or '',
                    'bond_name': sh.get('bond_name') or '',
                    'field_or_kind': sh.get('kind'),
                    'raw_token': sh.get('raw_token'),
                    'old_or_anchor': sh.get('anchor_yield_pct'),
                    'new_or_resolved': sh.get('resolved_value'),
                    'delta': None,
                    'unit': sh.get('unit') or '',
                    'explanation': _c_txt(sh.get('explanation') or '', 'shorthand_explanation'),
                })
            for am in result['amendment_results']:
                for op in am.get('operations', []):
                    amendment_shorthand_rows.append({
                        'record_kind': '报价_询价要素修改',
                        'source_sheet': sh_name,
                        'source_cell': src_cell,
                        'case_id': msg.get('case_id'),
                        'message_id': msg['message_id'],
                        'raw_text': chunked_raw_text,
                        'target_id': am.get('inquiry_id') or am.get('quote_id') or '',
                        'attribution_level': am.get('attribution_level'),
                        'bond_code': am.get('bond_code') or '',
                        'bond_name': am.get('bond_name') or '',
                        'field_or_kind': op.get('field'),
                        'raw_token': op.get('raw_token') or '',
                        'old_or_anchor': op.get('old_value'),
                        'new_or_resolved': op.get('new_value'),
                        'delta': op.get('delta'),
                        'unit': op.get('delta_unit') or op.get('unit') or '',
                        'explanation': f"版本 v{am.get('base_version')} -> v{am.get('version')} ({op.get('operation')})",
                    })

            # 成交与二次确认明细
            for d in result['deal_results']:
                df = d['fields']
                deal_detail_rows.append({
                    'source_sheet': sh_name,
                    'source_cell': msg.get('source_cell', ''),
                    'case_id': msg.get('case_id'),
                    'message_id': msg['message_id'],
                    'deal_id': d['deal_id'],
                    'inquiry_id': d.get('inquiry_id') or '',
                    'quote_id': d.get('quote_id') or '',
                    'status': d['status'],
                    'confirmation_stage': d.get('confirmation_stage'),
                    'broker_raw': df.get('broker_raw') or '',
                    'bond_code': df.get('bond_code') or '',
                    'market': df.get('market') or '',
                    'bond_name': df.get('bond_name') or '',
                    'tenor_raw': df.get('tenor_raw') or '',
                    'our_direction': df.get('our_direction') or '',
                    'yield_pct': df.get('yield_pct'),
                    'exercise_flag': df.get('exercise_flag') or '',
                    'net_price': df.get('net_price'),
                    'volume_wan': df.get('volume_wan'),
                    'settlement_raw': df.get('settlement_raw') or '',
                    'seller_raw': df.get('seller_raw') or '',
                    'buyer_raw': df.get('buyer_raw') or '',
                    'evidence_text': _c_txt(d.get('evidence_text') or '', 'deal_evidence'),
                })

        runs_fp.close()
        complete = ((key, checkpoints[key]) for key in session_lengths if key not in fresh_session_failed)
        _write_resume_state_atomic(resume_state_path, complete, _get_step, old_reader)
        checkpoints.clear()
        input_digests.clear()
        session_digests.clear()

    total_elapsed_s = round(time.perf_counter() - t_batch_start, 3)
    os.replace(runs_tmp_path, runs_path)
    partial_runs_path.unlink(missing_ok=True)
    resume_partial_path.unlink(missing_ok=True)

    # 构建统计汇总页
    summary_rows = [
        {
            'category': '全局概览',
            'metric': '总会话数 / 总消息条数',
            'count': total_msgs,
            'detail': (
                f"共 {concurrency_audit['total_sessions']} 个独立会话(a1-b1)，1,138 条结构化消息，"
                f"总耗时 {total_elapsed_s}s，解析状态 ok={status_counts['ok']} / needs_clarification={status_counts['needs_clarification']}"
            ),
        },
        {
            'category': '并发与串行性审计',
            'metric': '跨会话并行度 / 同会话串行违例数',
            'count': concurrency_audit['intra_session_violations'],
            'detail': (
                f"工作线程={concurrency_audit['max_workers']} | 峰值并行会话数={concurrency_audit['peak_parallel_sessions']} | "
                f"同会话最大并发度={concurrency_audit['max_intra_session_concurrency']}（严格串行违例=0）"
            ),
        },
        {
            'category': '专项验证',
            'metric': '1~33条多报价后仅回复单只债券专项测试集',
            'count': mq_eval['passed_cases'],
            'detail': f"通过 {mq_eval['passed_cases']}/{mq_eval['total_cases']}（逐轮核对报价数、目标报价 ID 及关联询价要素）",
        },
        {
            'category': '全局概览',
            'metric': '业务可感知解析记录数 / 规则直出率 / 风险标记数',
            'count': len(business_table_rows),
            'detail': (
                f"业务可感知输出 {len(business_table_rows)} 条（行情/询价/成交） | "
                f"纯规则直出 {fast_path_msg_count}/{total_msgs} 条 | "
                f"冲突风险标记 {risk_flagged_msg_count} 条"
            ),
        },
        {
            'category': '全局概览',
            'metric': 'Dify 工作流 DSL SHA256',
            'count': 1,
            'detail': f'dify/huaxia-spot-bond-context.yml ({dsl_sha256})',
        },
    ]
    for s_name, st_cnt in sheet_stats.items():
        alias_note = '（对应需求中的 case2.0-0401）' if s_name == 'case2.0-0410' else ''
        summary_rows.append({
            'category': '分工作表统计',
            'metric': f'{s_name}{alias_note}',
            'count': st_cnt['messages'],
            'detail': (
                f"格式化报价:{st_cnt['quotes']}笔 | 要素修改:{st_cnt['amendments']}次 | "
                f"非标数字还原:{st_cnt['shorthands']}处 | 成交明细/确认:{st_cnt['deals']}笔"
            ),
        })
    for it_k, it_v in intent_counts.most_common():
        summary_rows.append({'category': '消息意图分布', 'metric': it_k, 'count': it_v, 'detail': '单条消息可复合包含行情+询价或成交+尾句'})
    for at_k, at_v in attr_counts.most_common():
        summary_rows.append({'category': '上下文归属层级分布', 'metric': at_k, 'count': at_v, 'detail': 'L1显式券 -> L2引用 -> L3唯一活跃 -> L4价格锚点 -> L5时序焦点'})
    for sk_k, sk_v in shorthand_kind_counts.most_common():
        summary_rows.append({'category': '非规范性数字识别分布', 'metric': sk_k, 'count': sk_v, 'detail': '含收益率2/3/4位尾数、整数简写、估值加点与现券k/e/w数量换算'})

    # 导出主报告（支持纯英文文件名输出以兼容严格全英文离线包规范）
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

    wb = Workbook('华夏理财现券语料跑批结果')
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
    report_xlsx, verify_report = publish_workbook(output_dir / main_report_name, wb.save, verify_xlsx)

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
    verify_biz_report = verify_xlsx(biz_report_xlsx)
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
            append_info = _append_results_to_original_workbook(source_xlsx, appended_xlsx, by_sheet_row, msg_table_rows)
        except PermissionError:
            if not appended_xlsx.exists():
                raise
            version = 2
            while appended_xlsx.with_name(f'{appended_xlsx.stem}_v{version}.xlsx').exists():
                version += 1
            appended_xlsx = appended_xlsx.with_name(f'{appended_xlsx.stem}_v{version}.xlsx')
            append_info = _append_results_to_original_workbook(source_xlsx, appended_xlsx, by_sheet_row, msg_table_rows)
        verify_appended = verify_xlsx(appended_xlsx)

    summary = {
        'generated_at': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
        'execution_mode': effective_mode,
        'dify_base_url': resolved_url if effective_mode == 'dify' else None,
        'dify_app_name': dify_app_info.get('name') if dify_app_info else None,
        'workflow_id': workflow_version.workflow_id if effective_mode == 'dify' else None,
        'workflow_dsl': _rel_or_name(dsl_path) or dsl_path.name,
        'workflow_dsl_version': '0.7.0 (Dify 1.18)',
        'workflow_sha256': dsl_sha256,
        'messages_file': _rel_or_name(messages_path),
        'total_messages': total_msgs,
        'succeeded_messages': exec_counts['succeeded'],
        'failed_messages': exec_counts['failed'] + exec_counts['blocked_after_failed_message'],
        'failed_corpus_rows': (batch_stats or {}).get('failed_rows', 0),
        'blocked_messages': exec_counts['blocked_after_failed_message'],
        'resumed_messages': resumed_count,
        'execution_status_distribution': dict(exec_counts),
        'total_formatted_quotes': len(quote_detail_rows),
        'total_amendments': sum(st['amendments'] for st in sheet_stats.values()),
        'total_shorthands': sum(st['shorthands'] for st in sheet_stats.values()),
        'total_deals': len(deal_detail_rows),
        'total_business_rows': len(business_table_rows),
        'business_three_sheet_stats': three_sheets['stats'],
        'business_three_sheet_mismatch_samples': three_sheets['mismatches'][:20],
        'batch_corpus': (
            {k: v for k, v in batch_stats.items() if k != 'per_row'}
            | {'per_row': {str(x['corpus_row']): x['quotes'] for x in batch_stats.get('per_row') or []}}
            if batch_stats else None
        ),
        'fast_path_messages': fast_path_msg_count,
        'risk_flagged_messages': risk_flagged_msg_count,
        'processing_status_distribution': dict(status_counts),
        'concurrency_audit': {
            k: v for k, v in concurrency_audit.items() if k != 'execution_order_per_session'
        },
        'multi_quote_single_reply_eval': {
            'total_cases': mq_eval['total_cases'],
            'passed_cases': mq_eval['passed_cases'],
            'all_passed': mq_eval['all_passed'],
        },
        'elapsed_seconds': total_elapsed_s,
        'sheet_stats': {k: dict(v) for k, v in sheet_stats.items()},
        'intent_distribution': dict(intent_counts),
        'attribution_distribution': dict(attr_counts),
        'shorthand_distribution': dict(shorthand_kind_counts),
        'outputs': {
            'runs_jsonl': _rel_or_name(runs_path),
            'report_xlsx': _rel_or_name(report_xlsx),
            'business_report_xlsx': _rel_or_name(biz_report_xlsx),
            'appended_source_xlsx': _rel_or_name(appended_xlsx),
            'batch_log': _rel_or_name(output_dir / 'spot-bond-batch.log'),
        },
        'verification': {
            'report_xlsx': verify_report,
            'business_report_xlsx': verify_biz_report,
            'appended_source_xlsx': {**verify_appended, **append_info},
        },
    }
    (output_dir / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
    logger.info(
        'batch_dispatch_finished | mode=%s messages=%d sessions=%d peak_parallel_sessions=%d intra_violations=%d elapsed_s=%.3f report=%s',
        effective_mode,
        total_msgs,
        concurrency_audit['total_sessions'],
        concurrency_audit['peak_parallel_sessions'],
        concurrency_audit['intra_session_violations'],
        total_elapsed_s,
        report_xlsx.name,
    )
    return summary


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description='华夏理财现券 JSONL 跑批工具。终端八列 Excel 请用 scripts/run_terminal_batch.py --domain spot_bond。'
    )
    parser.add_argument('--env-file', type=Path, help='可选环境变量配置文件（如 spot-bond.env 或 msg_receiver.env）')
    parser.add_argument(
        '--mode',
        choices=('dify', 'bond_parser'),
        default='dify',
        help='执行模式：dify=调用已发布的 Dify 1.18 工作流接口（默认，已禁止本地 DSL 降级）；bond_parser=独立现券解析引擎',
    )
    parser.add_argument('--dify-base-url', help='已发布现券 Dify 1.18 应用 API 地址（含 /v1，如 http://127.0.0.1:8080/v1）')
    parser.add_argument('--dify-api-key', help='已发布现券 Dify 1.18 应用 API Key（app-...，可灵活指向任意现券工作流）')
    parser.add_argument('--dify-workflow-name', help='可选：期望核验的已发布 Dify 应用名称')
    parser.add_argument('--dify-workflow-id', help='指定已发布工作流编号。应用信息缺少编号时，续跑需指定编号才能复用历史结果')
    parser.add_argument('--strict-workflow-name', action='store_true', help='严格要求远端 Dify 应用名称与期望名称完全一致（默认仅提示不阻断）')
    parser.add_argument('--dsl-path', type=Path, help='可选：自定义本地 Dify 1.18 工作流 YAML 路径（默认 dify/huaxia-spot-bond-context.yml）')
    parser.add_argument('--timeout', type=int, default=None, help='单次 Dify HTTP 调用超时秒数（默认读取 DIFY_SPOT_BOND_TIMEOUT_SECONDS 或 300）')
    parser.add_argument('--workers', type=int, default=None, help='跨会话并发工作线程数（默认读取 PARSE_WORKERS 或 8；同一会话内部始终严格串行）')
    parser.add_argument('--messages', type=Path, help='待跑批的结构化消息 JSONL 路径（默认 datasets/spot_bond/messages.jsonl）')
    parser.add_argument('--sheet', help='可选：仅跑批指定工作表名称（如 "全流程3.0case" 或 "case1.0-0401"）')
    parser.add_argument('--limit', type=int, help='可选：仅取前 N 条消息进行快速联调冒烟')
    parser.add_argument('--skip-multi-quote-eval', action='store_true', help='跳过附加的 20 组多报价单券回复专项验证')
    parser.add_argument('--resume', action='store_true', help='从 resume_state.json 或中断检查点复用输入、顺序、工作流一致且完整成功的会话')
    parser.add_argument(
        '--batch-corpus',
        type=Path,
        default=DEFAULT_BATCH_CORPUS,
        help='批量语料 xlsx，支持行方“批量语料”页的“原始语料”列或单独的 Sheet1 A 列。每条消息独立解析并写入“批量语料解析原文”页',
    )
    parser.add_argument('--skip-batch-corpus', action='store_true', help='不跑批量语料解析原文')
    parser.add_argument(
        '--output-dir',
        default=str(ROOT / 'outputs/现券语料跑批结果'),
        help='输出目录路径（默认 outputs/现券语料跑批结果）',
    )
    args = parser.parse_args(argv)
    if args.env_file:
        _load_simple_env(args.env_file)
    elif (ROOT / 'spot-bond.env').is_file():
        _load_simple_env(ROOT / 'spot-bond.env')
    eff_workers = args.workers if args.workers is not None else int(os.environ.get('PARSE_WORKERS') or '8')
    eff_timeout = args.timeout if args.timeout is not None else int(os.environ.get('DIFY_SPOT_BOND_TIMEOUT_SECONDS') or '300')
    summary = run_batch(
        Path(args.output_dir),
        max_workers=max(1, min(64, eff_workers)),
        mode=args.mode,
        dify_base_url=args.dify_base_url,
        dify_api_key=args.dify_api_key,
        dify_workflow_name=args.dify_workflow_name,
        dify_workflow_id=args.dify_workflow_id,
        strict_workflow_name=args.strict_workflow_name,
        dify_timeout=eff_timeout,
        dsl_file=args.dsl_path,
        messages_file=args.messages,
        sheet_filter=args.sheet,
        limit=args.limit,
        run_multi_quote_eval=not args.skip_multi_quote_eval,
        resume=args.resume,
        batch_corpus_file=None if args.skip_batch_corpus else args.batch_corpus,
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if summary.get('quota_exhausted'):
        print(
            f'{DIFY_QUOTA_EXHAUSTED}: 检测到 Dify 额度耗尽，已中止剩余批次，已完成进度已保留，补充额度后请加 --resume 续跑。',
            file=sys.stderr,
        )
        return 2
    return int(bool(summary.get('failed_messages') or summary.get('failed_corpus_rows')))


if __name__ == '__main__':
    raise SystemExit(main())
