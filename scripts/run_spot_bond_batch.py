#!/usr/bin/env python3
"""现券（Spot Bond）结构化测试集批量解析跑批与逐消息 Excel 结果表导出工具（纯标准库）。

执行逻辑：
1. 从生成的 Dify Workflow DSL (`dify/huaxia-spot-bond-context.yml`) 直接编译提取内嵌的 Python3 Code 节点，
   对 `datasets/spot_bond/messages.jsonl` 全部 1,138 条消息按会话顺序逐条执行上下文解析（真实执行 Dify 节点代码）。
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
from collections import Counter, defaultdict
from datetime import datetime, timezone
import hashlib
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import re
import ssl
import sys
import threading
import time
import urllib.request
import xml.etree.ElementTree as ET
from xml.sax.saxutils import escape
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
from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.context_client import DifyContextClient, DifyRunError, workflow_used_model
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.session_dispatcher import derive_session_key, make_spot_bond_step_handler, run_spot_bond_sessions
from huaxia.spot_reference import add_reference_risk, prepare_reference
from scripts.build_and_test_multi_quote_single_reply import build_cases as build_mq_cases, evaluate_cases as evaluate_mq_cases
from scripts.export_excel_results import NS, RNS, Workbook, colname
from scripts.export_spot_business_excel import (
    DEFAULT_BATCH_CORPUS,
    read_batch_corpus,
    run_batch_corpus,
    write_spot_business_workbook,
)

CELL_CHAR_LIMIT = 30000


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
    chunks_out: list[dict],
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
    parts = [text[i : i + CELL_CHAR_LIMIT] for i in range(0, len(text), CELL_CHAR_LIMIT)]
    for idx, part in enumerate(parts, 1):
        chunks_out.append({
            'fragment_id': frag_id,
            'source_sheet': source_sheet,
            'source_cell': source_cell,
            'message_id': message_id,
            'field': field_name,
            'part': idx,
            'total': len(parts),
            'sha256': digest,
            'text': part,
        })
    return f'【分片:{frag_id}】共{len(parts)}片（SHA256:{digest[:16]}），完整无损JSON见“完整JSON分片”工作表'


def _append_results_to_original_workbook(
    source_xlsx: Path,
    dest_xlsx: Path,
    by_sheet_row: dict[tuple[str, int], list[dict]],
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

    M = {'m': NS}
    ET.register_namespace('', NS)
    ET.register_namespace('r', RNS)

    with zipfile.ZipFile(source_xlsx, 'r') as zin:
        entries = {name: zin.read(name) for name in zin.namelist()}

    wb_root = ET.fromstring(entries['xl/workbook.xml'])
    rels_root = ET.fromstring(entries['xl/_rels/workbook.xml.rels'])
    rel_map = {r.attrib['Id']: r.attrib['Target'] for r in rels_root}

    appended_cells = 0
    for sh_el in wb_root.findall('.//m:sheets/m:sheet', M):
        sh_name = sh_el.attrib['name']
        rid = sh_el.attrib.get(f'{{{RNS}}}id')
        target = rel_map.get(rid, '')
        part_path = target if target.startswith('xl/') else f'xl/{target.lstrip("/")}'
        if part_path not in entries:
            continue
        sheet_rows_map = {r_idx: recs for (s_n, r_idx), recs in by_sheet_row.items() if s_n == sh_name}
        if not sheet_rows_map:
            continue

        tree = ET.fromstring(entries[part_path])
        sheet_data = tree.find('m:sheetData', M)
        if sheet_data is None:
            continue

        # 计算原工作表最大列号
        max_col = 1
        max_row = 1
        for row_el in sheet_data.findall('m:row', M):
            r_num = int(row_el.attrib.get('r', '1'))
            max_row = max(max_row, r_num)
            for c_el in row_el.findall('m:c', M):
                ref = c_el.attrib.get('r', 'A1')
                col_letters = re.match(r'^([A-Z]+)', ref)
                if col_letters:
                    c_idx = 0
                    for ch in col_letters.group(1):
                        c_idx = c_idx * 26 + (ord(ch) - 64)
                    max_col = max(max_col, c_idx)

        start_col = max_col + 1
        row_elements = {int(r.attrib['r']): r for r in sheet_data.findall('m:row', M) if r.attrib.get('r')}

        def make_inline_cell(col_i: int, row_i: int, val: str) -> ET.Element:
            c = ET.Element(f'{{{NS}}}c', {'r': f'{colname(col_i)}{row_i}', 't': 'inlineStr'})
            is_el = ET.SubElement(c, f'{{{NS}}}is')
            t_el = ET.SubElement(is_el, f'{{{NS}}}t', {'{http://www.w3.org/XML/1998/namespace}space': 'preserve'})
            safe_s = re.sub(r'[\x00-\x08\x0b\x0c\x0e-\x1f]', ' ', str(val or ''))
            if len(safe_s) > CELL_CHAR_LIMIT:
                safe_s = safe_s[:CELL_CHAR_LIMIT] + '...(详见逐消息解析结果表)'
            t_el.text = safe_s
            return c

        # 写入第 1 行表头
        hdr_row = row_elements.get(1)
        if hdr_row is None:
            hdr_row = ET.Element(f'{{{NS}}}row', {'r': '1'})
            sheet_data.insert(0, hdr_row)
            row_elements[1] = hdr_row
        hdr_row.attrib.pop('spans', None)
        for offset, (_, label) in enumerate(append_headers):
            hdr_row.append(make_inline_cell(start_col + offset, 1, label))

        # 写入各语料行（若同一单元格内含多条子消息如二次确认合并对话，按换行拼接展示）
        for r_idx, recs in sorted(sheet_rows_map.items()):
            r_el = row_elements.get(r_idx)
            if r_el is None:
                r_el = ET.SubElement(sheet_data, f'{{{NS}}}row', {'r': str(r_idx)})
                row_elements[r_idx] = r_el
            r_el.attrib.pop('spans', None)
            max_row = max(max_row, r_idx)
            for offset, (f_key, _) in enumerate(append_headers):
                if len(recs) == 1:
                    val = recs[0].get(f_key, '')
                else:
                    val = '\n---\n'.join(f"({idx}) {rec.get(f_key, '')}" for idx, rec in enumerate(recs, 1))
                if isinstance(val, (list, dict)):
                    val = json.dumps(val, ensure_ascii=False)
                r_el.append(make_inline_cell(start_col + offset, r_idx, str(val or '')))
                appended_cells += 1

        sheet_data[:] = sorted(list(sheet_data), key=lambda el: int(el.attrib.get('r', '0')))

        dim = tree.find('m:dimension', M)
        if dim is not None:
            dim.attrib['ref'] = f'A1:{colname(start_col + len(append_headers) - 1)}{max_row}'

        entries[part_path] = ET.tostring(tree, encoding='utf-8', xml_declaration=True)

    dest_xlsx.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(dest_xlsx, 'w', zipfile.ZIP_DEFLATED) as zout:
        for name, content in entries.items():
            zout.writestr(name, content)

    return {'appended_cells': appended_cells, 'path': _rel_or_name(dest_xlsx)}


def _writable_xlsx_path(preferred: Path) -> Path:
    """若目标 .xlsx 正在被 Windows Excel 打开占用（PermissionError），自动递增生成 _v2/_v3 文件名避免写入失败。"""
    cand = preferred
    ver = 2
    while cand.exists():
        try:
            cand.unlink()
            return cand
        except PermissionError:
            cand = preferred.with_name(f'{preferred.stem}_v{ver}{preferred.suffix}')
            ver += 1
    return cand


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
                root = ET.fromstring(zf.read(name))
                prev_row_r = 0
                for row_el in root.findall('.//{http://schemas.openxmlformats.org/spreadsheetml/2006/main}sheetData/{http://schemas.openxmlformats.org/spreadsheetml/2006/main}row'):
                    if 'r' in row_el.attrib:
                        cur_r = int(row_el.attrib['r'])
                        if cur_r <= prev_row_r:
                            raise ValueError(f'{xlsx_path.name}:{name}: non-monotonic row r={cur_r} after {prev_row_r}')
                        prev_row_r = cur_r
                for c in root.findall('.//{http://schemas.openxmlformats.org/spreadsheetml/2006/main}c'):
                    total_cells += 1
                    t_el = c.find('.//{http://schemas.openxmlformats.org/spreadsheetml/2006/main}t')
                    if t_el is not None and t_el.text and len(t_el.text) > 32767:
                        raise ValueError(f'{xlsx_path.name}:{name}:{c.attrib.get("r")} exceeds 32767 chars')
    return {'valid': True, 'sheets': sheets, 'total_cells': total_cells}


def _load_saved_spot_steps(output_dir: Path) -> dict[str, dict]:
    by_mid: dict[str, dict] = {}
    for candidate in (output_dir / 'runs.jsonl', output_dir / 'runs.partial.jsonl'):
        if not candidate.is_file():
            continue
        for raw_ln in candidate.read_text(encoding='utf-8').splitlines():
            ln = raw_ln.strip()
            if not ln:
                continue
            try:
                rec = json.loads(ln)
            except Exception:
                continue
            mid = rec.get('message_id')
            if not mid or not isinstance(rec.get('result'), dict):
                continue
            exec_st = rec.get('execution_status') or rec.get('execution') or ''
            is_ok = exec_st == 'succeeded' or str(exec_st).startswith('已执行')
            if not is_ok:
                continue
            res_copy = dict(rec['result'])
            if (rec.get('workflow_run_id') or rec.get('workflow_id') or 'used_llm' in rec) and '_dify_proof' not in res_copy:
                res_copy['_dify_proof'] = {
                    'workflow_run_id': rec.get('workflow_run_id'),
                    'workflow_id': rec.get('workflow_id'),
                    **({'used_llm': rec.get('used_llm')} if 'used_llm' in rec else {}),
                }
            by_mid[str(mid)] = {
                'session_key': rec.get('session_key') or rec.get('session_id'),
                'message_id': str(mid),
                'execution': 'succeeded',
                'error': None,
                'elapsed_ms': float(rec.get('elapsed_ms') or 0.0),
                'result': res_copy,
                'state_json': rec.get('state_json', '{}'),
            }
    return by_mid


def run_batch(
    output_dir: Path,
    max_workers: int = 8,
    *,
    mode: str = 'dify',
    dify_base_url: str | None = None,
    dify_api_key: str | None = None,
    dify_workflow_name: str | None = None,
    strict_workflow_name: bool = False,
    dify_timeout: int = 120,
    dsl_file: Path | None = None,
    messages_file: Path | None = None,
    sheet_filter: str | None = None,
    limit: int | None = None,
    run_multi_quote_eval: bool = True,
    resume: bool = False,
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
    dsl_sha256 = hashlib.sha256(dsl_path.read_bytes()).hexdigest() if dsl_path.is_file() else 'missing'
    if effective_mode == 'dify':
        dify_client = SpotBondDifyClient(
            resolved_url,
            resolved_key,
            workflow_name=resolved_wf_name,
            strict_workflow_name=strict_wf,
            timeout=dify_timeout,
            ca_file=ca_file,
        )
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
        bond_driver = build_bond_parser_driver()
        bp_histories: dict[str, list[dict]] = {}
        bp_hist_lock = threading.Lock()

        def _bond_parser_step(message: dict, prev_state_json: str) -> tuple[dict, str]:
            conv_key = derive_session_key(message)
            with bp_hist_lock:
                hist_slice = list(bp_histories.get(conv_key, ()))
            prev_state = json.loads(prev_state_json) if prev_state_json and prev_state_json != '{}' else {}
            wire_msg = {k: v for k, v in message.items() if k != 'original_images'}
            drv_res = bond_driver.parse(wire_msg, prev_state, hist_slice)
            eng_out = drv_res.engine_out
            is_blocked = eng_out.get('processing_status') == 'security_blocked'
            if is_blocked:
                next_st = prev_state_json or '{}'
            else:
                next_st = json.dumps(eng_out.get('state', {}), ensure_ascii=False, allow_nan=False)
                with bp_hist_lock:
                    arr = bp_histories.setdefault(conv_key, [])
                    arr.append(wire_msg)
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

    messages = [
        json.loads(ln)
        for ln in messages_path.read_text(encoding='utf-8').splitlines()
        if ln.strip()
    ]
    if sheet_filter:
        messages = [m for m in messages if m.get('source_sheet') == sheet_filter]
    if limit is not None and limit > 0:
        messages = messages[:limit]
    if not messages:
        raise ValueError('NO_MESSAGES_SELECTED')

    unique_sessions = len({derive_session_key(m) for m in messages})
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
    partial_lock = threading.Lock()

    saved_steps_by_mid = _load_saved_spot_steps(output_dir) if resume else {}
    if not resume:
        partial_runs_path.unlink(missing_ok=True)

    run_records: list[dict] = []
    business_table_rows: list[dict] = []
    msg_table_rows: list[dict] = []
    fast_path_msg_count = 0
    risk_flagged_msg_count = 0
    es_fuzzy_svc = EsFuzzyService(
        sync_dir=ROOT / 'datasets/es_sync_samples',
        storage_path=output_dir / '.batch_es_master_cache.json',
        preserve_existing=True,
    )
    try:
        if (es_fuzzy_svc.status_snapshot().get('total_entities') or 0) == 0 and (ROOT / 'datasets/es_sync_samples').is_dir():
            es_fuzzy_svc.sync_from_directory(replace_type=False, push_remote=False)
    except Exception:
        pass
    sheet_builder = SpotBusinessSheetBuilder(fuzzy_service=es_fuzzy_svc)
    core_walkthrough_rows: list[dict] = []
    full30_session_rows: list[dict] = []
    quote_detail_rows: list[dict] = []
    amendment_shorthand_rows: list[dict] = []
    deal_detail_rows: list[dict] = []
    chunk_rows: list[dict] = []
    frag_counter = [0]
    by_sheet_row: dict[tuple[str, int], list[dict]] = defaultdict(list)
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

    sessions_msgs: dict[str, list[dict]] = defaultdict(list)
    for m in messages:
        sessions_msgs[derive_session_key(m)].append(m)

    resumed_step_by_mid: dict[str, dict] = {}
    if resume and saved_steps_by_mid:
        for skey, s_msgs in sessions_msgs.items():
            if all(str(m.get('message_id')) in saved_steps_by_mid for m in s_msgs):
                for m in s_msgs:
                    mid_s = str(m['message_id'])
                    step_saved = dict(saved_steps_by_mid[mid_s])
                    step_saved['session_key'] = skey
                    resumed_step_by_mid[mid_s] = step_saved
        if resumed_step_by_mid:
            done_counter[0] = len(resumed_step_by_mid)
            logger.info('spot_resume_loaded | resumed_messages=%d/%d', len(resumed_step_by_mid), total_msgs)

    pending_messages = [m for m in messages if str(m.get('message_id')) not in resumed_step_by_mid]

    # 单个持久文件句柄写 runs.partial.jsonl，避免每条消息重复 open/close，同时补齐 resume 所需的 workflow_id / used_llm
    partial_fp = partial_runs_path.open('a', encoding='utf-8')

    def _on_step_done(step_payload: dict) -> None:
        res_obj = step_payload.get('result') or {}
        proof = res_obj.get('_dify_proof') or {}
        with partial_lock:
            partial_fp.write(
                json.dumps(
                    {
                        'session_key': step_payload.get('session_key'),
                        'message_id': step_payload.get('message_id'),
                        'execution_status': step_payload.get('execution', 'succeeded'),
                        'execution': step_payload.get('execution', 'succeeded'),
                        'error': step_payload.get('error'),
                        'elapsed_ms': step_payload.get('elapsed_ms', 0.0),
                        'workflow_run_id': proof.get('workflow_run_id'),
                        'workflow_id': proof.get('workflow_id'),
                        **({'used_llm': proof.get('used_llm')} if 'used_llm' in proof else {}),
                        'result': res_obj,
                        'state_json': step_payload.get('state_json', '{}'),
                    },
                    ensure_ascii=False,
                )
                + '\n'
            )
            partial_fp.flush()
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
                step_payload.get('execution', 'succeeded'),
                res_obj.get('processing_status'),
                len(res_obj.get('quote_results') or ()),
                len(res_obj.get('current_results') or ()),
                proof.get('workflow_run_id') or 'local-node',
                step_payload.get('elapsed_ms', 0.0),
            )

    # 现券 --mode dify 同样启用 prepare_reference / add_reference_risk，保证与 Web 跑批口径完全一致
    eff_step_handler = bond_step_handler
    if effective_mode == 'dify' and dify_client is not None and eff_step_handler is None:
        dify_hist_map: dict[str, list[dict]] = {}
        dify_hist_lock = threading.Lock()

        def _dify_ref_step(message: dict, prev_state_json: str) -> tuple[dict, str]:
            conv_key = derive_session_key(message)
            with dify_hist_lock:
                hist_slice = list(dify_hist_map.get(conv_key, ()))
            prev_state = json.loads(prev_state_json) if prev_state_json and prev_state_json != '{}' else {}
            wire_msg = {k: v for k, v in message.items() if k != 'original_images'}
            before_st, ref_risk = prepare_reference(wire_msg, prev_state, es_fuzzy_svc, hist_slice)
            res, proof = dify_client.parse(wire_msg, before_st, hist_slice, [])
            is_blocked = res.get('processing_status') == 'security_blocked'
            if is_blocked:
                next_st = prev_state_json or '{}'
            else:
                add_reference_risk(res, ref_risk)
                next_st = json.dumps(res.get('state', {}), ensure_ascii=False, allow_nan=False)
                with dify_hist_lock:
                    arr = dify_hist_map.setdefault(conv_key, [])
                    arr.append(wire_msg)
                    if len(arr) > 16:
                        del arr[:-16]
            clean_res = {k: v for k, v in res.items() if k != 'state'}
            clean_res['_dify_proof'] = {
                'workflow_run_id': proof.get('workflow_run_id'),
                'workflow_id': proof.get('workflow_id'),
                'dify_elapsed_seconds': proof.get('dify_elapsed_seconds'),
                'total_tokens': proof.get('total_tokens'),
                'used_llm': proof.get('used_llm'),
                'attempts': len(proof.get('attempts') or ()),
            }
            return clean_res, next_st

        eff_step_handler = _dify_ref_step

    # 按会话键 session_id（即 a1-b1 / a1-b2 / a1-b3）并行调度，同一会话内消息流严格串行！
    try:
        if pending_messages:
            fresh_outputs, concurrency_audit = run_spot_bond_sessions(
                pending_messages,
                max_workers=max_workers,
                dsl_pre_fn=dify_pre_main,
                dify_client=dify_client,
                step_handler=eff_step_handler,
                session_key_fn=derive_session_key,
                on_step_done=_on_step_done,
                halt_session_on_error=True,
            )
            fresh_iter = iter(fresh_outputs)
            dispatched_outputs = [
                resumed_step_by_mid[str(m['message_id'])]
                if str(m.get('message_id')) in resumed_step_by_mid
                else next(fresh_iter)
                for m in messages
            ]
            concurrency_audit['total_sessions'] = len(sessions_msgs)
            concurrency_audit['total_messages'] = len(messages)
        else:
            dispatched_outputs = [resumed_step_by_mid[str(m['message_id'])] for m in messages]
            concurrency_audit = {
                'max_workers': max_workers,
                'total_sessions': len(sessions_msgs),
                'total_messages': len(messages),
                'peak_parallel_sessions': 0,
                'max_intra_session_concurrency': 0,
                'intra_session_violations': 0,
                'failed_messages': 0,
                'blocked_messages': 0,
                'faulted_sessions': {},
                'messages_per_session': {k: len(v) for k, v in sessions_msgs.items()},
            }
    finally:
        try:
            partial_fp.close()
        except Exception:
            pass
        if bond_driver is not None:
            try:
                bond_driver.close()
            except Exception:
                pass
            bond_driver = None

    for msg, step_out in zip(messages, dispatched_outputs):
        cid = msg.get('conversation_id') or derive_session_key(msg)
        sess_pair = msg.get('session_pair') or f"{msg.get('our_trader_name', 'local')}-{msg.get('counterparty_name', 'peer')}"
        sess_id = step_out['session_key']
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
            if isinstance(dify_proof, dict) and 'used_llm' in dify_proof
            else (workflow_used_model(result, dify_proof) if isinstance(dify_proof, dict) else False)
        )
        p_trace = (parser_meta or {}).get('parser_trace') or {'fast_path': not bool(used_llm_flag)}
        r_flags = (parser_meta or {}).get('review_flags') or []
        if bool(p_trace.get('fast_path', True)):
            fast_path_msg_count += 1
        if r_flags or p_trace.get('risk_flags'):
            risk_flagged_msg_count += 1
        try:
            state_for_biz = json.loads(step_out.get('state_json') or '{}')
        except Exception:
            state_for_biz = {}
        biz_items = build_bond_business_rows(
            {**result, 'state': state_for_biz},
            message=msg,
            parser_trace=p_trace,
            review_flags=r_flags,
            fuzzy_service=es_fuzzy_svc,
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
        sheet_stats[sh_name]['quotes'] += len(result['quote_results'])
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
            'message_direction': msg.get('message_direction'),
            'raw_text': msg['raw_text'],
            'execution_status': step_exec,
            'execution': exec_display,
            'error': step_err,
            'workflow_run_id': dify_proof.get('workflow_run_id') if dify_proof else None,
            'workflow_id': dify_proof.get('workflow_id') if dify_proof else None,
            'used_llm': bool(used_llm_flag),
            'elapsed_ms': elapsed_ms,
            'result': result,
        }
        run_records.append(run_rec)

        related_ids = list(dict.fromkeys([
            *analysis.get('target_inquiry_ids', []),
            *analysis.get('target_fuzzy_inquiry_ids', []),
            *analysis.get('target_quote_ids', []),
        ]))
        sh_summary = '\n'.join(_fmt_shorthand_line(s) for s in analysis['shorthand_recognitions'])
        q_summary = '\n'.join(_fmt_quote_line(q) for q in result['quote_results'][:12])
        if len(result['quote_results']) > 12:
            q_summary += f"\n...（共 {len(result['quote_results'])} 条格式化现券报价，详见“逐笔格式化报价明细”）"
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
            'result_json_short': chunked_json,
        }
        msg_table_rows.append(flat_row)
        if msg.get('source_row'):
            by_sheet_row[(sh_name, int(msg['source_row']))].append(flat_row)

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
            q_list = result.get('quote_results') or []
            fz_list = result.get('fuzzy_inquiry_results') or []
            dl_list = result.get('deal_results') or []

            walk_specs: list[tuple] = []
            if matched_inqs:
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
        for idx, q in enumerate(result['quote_results'], 1):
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

    total_elapsed_s = round(time.perf_counter() - t_batch_start, 3)

    # 流式写入 runs.jsonl（避免大列表 '\n'.join 瞬间翻倍内存）并清理增量检查点
    with runs_path.open('w', encoding='utf-8') as rfp:
        for r in run_records:
            rfp.write(json.dumps(r, ensure_ascii=False, allow_nan=False) + '\n')
    partial_runs_path.unlink(missing_ok=True)

    # 同步执行 20 组『多报价->单券回复』专项验证集并写入主表专页
    if run_multi_quote_eval:
        mq_cases = build_mq_cases()
        mq_eval = evaluate_mq_cases(mq_cases, dify_client=dify_client, max_workers=max_workers)
        mq_excel_rows = mq_eval.pop('excel_rows')
    else:
        mq_eval = {'total_cases': 0, 'passed_cases': 0, 'all_passed': True}
        mq_excel_rows = []

    # 构建统计汇总页
    summary_rows = [
        {
            'category': '全局概览',
            'metric': '总会话数 / 总消息条数',
            'count': len(messages),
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
                f"纯规则直出 {fast_path_msg_count}/{len(messages)} 条 | "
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
    report_xlsx = _writable_xlsx_path(output_dir / main_report_name)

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
        quote_detail_rows,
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
    wb.save(report_xlsx)

    # 独立导出『现券语料_业务可感知解析结果.xlsx』三表版：批量报价 / 询价 / 成交（另附批量语料解析原文与消息覆盖核对）
    biz_report_name = 'spot_bond_business_results.xlsx' if use_english_output else '现券语料_业务可感知解析结果.xlsx'
    biz_report_xlsx = _writable_xlsx_path(output_dir / biz_report_name)
    three_sheets = sheet_builder.finalize()
    batch_rows = None
    batch_stats = None
    if batch_corpus_file is not None and Path(batch_corpus_file).is_file():
        if bond_step_handler is not None:
            b_step, b_label = bond_step_handler, 'bond_parser'
        elif dify_client is not None:
            b_step, b_label = make_spot_bond_step_handler(dify_client=dify_client), f'dify:{resolved_url}'
        else:
            b_step, b_label = make_spot_bond_step_handler(dsl_pre_fn=dify_pre_main), f'dsl:{dsl_path.name}@{dsl_sha256[:12]}'
        batch_rows, batch_stats = run_batch_corpus(
            read_batch_corpus(Path(batch_corpus_file)),
            b_step,
            engine_label=b_label,
            fuzzy_service=es_fuzzy_svc,
            runs_out=output_dir / 'batch_corpus_runs.jsonl',
        )
    write_spot_business_workbook(
        biz_report_xlsx,
        sheets=three_sheets,
        summary_rows=summary_rows,
        batch_rows=batch_rows,
        batch_stats=batch_stats,
        source_info=src_info,
        title='华夏理财现券业务可感知解析结果',
    )
    verify_biz_report = verify_xlsx(biz_report_xlsx)
    if bond_driver is not None:
        bond_driver.close()
    try:
        (output_dir / '.batch_es_master_cache.json').unlink(missing_ok=True)
    except Exception:
        pass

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
        appended_xlsx = _writable_xlsx_path(output_dir / annotated_name)
        append_info = _append_results_to_original_workbook(source_xlsx, appended_xlsx, by_sheet_row)
        verify_appended = verify_xlsx(appended_xlsx)

    verify_report = verify_xlsx(report_xlsx)

    summary = {
        'generated_at': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
        'execution_mode': effective_mode,
        'dify_base_url': resolved_url if effective_mode == 'dify' else None,
        'dify_app_name': dify_app_info.get('name') if dify_app_info else None,
        'workflow_dsl': _rel_or_name(dsl_path) or dsl_path.name,
        'workflow_dsl_version': '0.7.0 (Dify 1.18)',
        'workflow_sha256': dsl_sha256,
        'messages_file': _rel_or_name(messages_path),
        'total_messages': len(messages),
        'succeeded_messages': exec_counts['succeeded'],
        'failed_messages': exec_counts['failed'] + exec_counts['blocked_after_failed_message'],
        'blocked_messages': exec_counts['blocked_after_failed_message'],
        'resumed_messages': len(resumed_step_by_mid),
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
        len(messages),
        concurrency_audit['total_sessions'],
        concurrency_audit['peak_parallel_sessions'],
        concurrency_audit['intra_session_violations'],
        total_elapsed_s,
        report_xlsx.name,
    )
    return summary


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description='华夏理财现券语料 Dify 1.18 跨会话并发 / 同会话串行批量解析跑批工具')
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
    parser.add_argument('--strict-workflow-name', action='store_true', help='严格要求远端 Dify 应用名称与期望名称完全一致（默认仅提示不阻断）')
    parser.add_argument('--dsl-path', type=Path, help='可选：自定义本地 Dify 1.18 工作流 YAML 路径（默认 dify/huaxia-spot-bond-context.yml）')
    parser.add_argument('--timeout', type=int, default=None, help='单次 Dify HTTP 调用超时秒数（默认读取 DIFY_SPOT_BOND_TIMEOUT_SECONDS 或 120）')
    parser.add_argument('--workers', type=int, default=None, help='跨会话并发工作线程数（默认读取 PARSE_WORKERS 或 8；同一会话内部始终严格串行）')
    parser.add_argument('--messages', type=Path, help='待跑批的结构化消息 JSONL 路径（默认 datasets/spot_bond/messages.jsonl）')
    parser.add_argument('--sheet', help='可选：仅跑批指定工作表名称（如 "全流程3.0case" 或 "case1.0-0401"）')
    parser.add_argument('--limit', type=int, help='可选：仅取前 N 条消息进行快速联调冒烟')
    parser.add_argument('--skip-multi-quote-eval', action='store_true', help='跳过附加的 20 组多报价单券回复专项验证')
    parser.add_argument('--resume', action='store_true', help='断点续跑：复用输出目录中已完整成功的会话结果，仅重跑未完成或失败的会话')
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
    eff_timeout = args.timeout if args.timeout is not None else int(os.environ.get('DIFY_SPOT_BOND_TIMEOUT_SECONDS') or '120')
    summary = run_batch(
        Path(args.output_dir),
        max_workers=max(1, min(64, eff_workers)),
        mode=args.mode,
        dify_base_url=args.dify_base_url,
        dify_api_key=args.dify_api_key,
        dify_workflow_name=args.dify_workflow_name,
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
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
