#!/usr/bin/env python3
"""现券业务可感知结果 Excel（三表版）导出 / 离线重导工具。

输出一个 Excel，按意图大类拆 sheet：
- 跑批统计汇总：原跑批统计 + 「三表计数」（批量报价 / 询价 / 成交分别计数，撤回单列）；
- 批量报价：每条行情 / 批量报价逐券一行，返回 bid/ofr 双边字段；
- 询价：沿用旧表询价列（我方/对手方报价不变），另加对手行情 bid/ofr 对峙列（只展示，不改我方列）；
- 成交：按成交要素平铺，撤回单列且不计成交笔数；
- 批量语料解析原文：datasets/spot_bond/批量语料解析原文.xlsx 逐条跑批量报价解析的逐券结果；
- 消息覆盖核对：逐消息列出三表行数与旧表行数，无业务行的消息写明原因。

离线重导（不重跑引擎，只读已有跑批目录的 runs.jsonl）::

    python scripts/export_spot_business_excel.py \
        --runs-dir outputs/corpus_regression_20261211_fix/spot_dify \
        --output outputs/现券语料跑批结果_20261211/现券语料_业务可感知解析结果_三表样例.xlsx

批量语料默认用本地 Dify DSL 内嵌节点（dify/huaxia-spot-bond-context.yml）解析；
``--batch-engine source`` 改用仓库源码引擎，``--batch-engine dify`` 走已发布的 Dify 应用（读 DIFY_SPOT_BOND_* 环境变量），
``--skip-batch-corpus`` 跳过。
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
import tempfile
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia.workflow_wire import loads_workflow_object  # noqa: E402
from huaxia.identity import build_identity_profile_from_env  # noqa: E402
from huaxia.session_dispatcher import derive_session_key  # noqa: E402
from huaxia.workflow_candidates import workflow_candidates  # noqa: E402
from huaxia.bond_parser.pipeline import parse_spot_workflow  # noqa: E402
from huaxia.bond_parser.business_sheets import (  # noqa: E402
    BATCH_CORPUS_SHEET_COLUMNS,
    COVERAGE_SHEET_COLUMNS,
    DEAL_SHEET_COLUMNS,
    INQUIRY_SHEET_COLUMNS,
    QUOTE_SHEET_COLUMNS,
    SpotBusinessSheetBuilder,
    build_three_sheet_summary_rows,
)
from scripts.batch_checkpoint import publish_workbook  # noqa: E402
from scripts.export_excel_results import Workbook, validate_file  # noqa: E402

DEFAULT_BATCH_CORPUS = ROOT / 'datasets/spot_bond/批量语料解析原文.xlsx'
if not DEFAULT_BATCH_CORPUS.is_file() and (ROOT / 'datasets/spot_bond/batch_quote_corpus.xlsx').is_file():
    # 离线包内文件名只允许 ASCII，打包时改名为 batch_quote_corpus.xlsx
    DEFAULT_BATCH_CORPUS = ROOT / 'datasets/spot_bond/batch_quote_corpus.xlsx'
SUMMARY_COLUMNS = [('category', '统计维度'), ('metric', '指标项'), ('count', '数量'), ('detail', '明细说明')]
CN_TZ = timezone(timedelta(hours=8))

SHEET_NOTES = {
    '批量报价': (
        '每条行情/批量报价逐券一行：bid价/量、ofr价/量固定左Bid右Ofr，价格形式区分收益率/净价/全价/质押折扣；'
        '“业务归类”说明该券在旧表中的去向（行情 / 已并入询价或成交 / 对方补方向转询价）。'
    ),
    '询价': (
        '询价单逐轮一行：我方/对手方报价列沿用旧表口径；“对手行情”列取对手最近一次行情的 bid/ofr 双边盘口，'
        '只作展示和留痕，任何时候都不写我方报价列（S9）。'
    ),
    '成交': (
        '成交单逐轮一行：成交ID、询价ID、方向、成交价(含形式)、量、对手方、行权、清算日(含换算)、交易日、状态与版本；'
        '[withdraw msg] 撤回行单列“撤回”，不计入成交笔数（S8）；成交后的账户分配补充写入本方户名/分配明细（S7）。'
    ),
    '批量语料解析原文': '输入文件的每条批量原文独立解析，按券列出买卖两侧的价格和数量。未识别到报价时单列说明。',
    '消息覆盖核对': '逐消息核对：旧表行数 vs 三表行数；没有业务行的消息写明原因（闲聊、确认应答、撤回等）。',
}


# ---------------------------------------------------------------------------
# 读取跑批产物
# ---------------------------------------------------------------------------
def load_runs(runs_dir: Path) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    runs_path = runs_dir / 'runs.jsonl'
    if not runs_path.is_file():
        raise FileNotFoundError(f'runs.jsonl not found under {runs_dir}')
    records = [json.loads(ln) for ln in runs_path.read_text(encoding='utf-8').splitlines() if ln.strip()]
    summary: dict[str, Any] = {}
    if (runs_dir / 'summary.json').is_file():
        try:
            summary = json.loads((runs_dir / 'summary.json').read_text(encoding='utf-8'))
        except Exception:  # noqa: BLE001
            summary = {}
    return records, summary


def _message_session(msg: dict) -> str:
    explicit = msg.get('session_id') or msg.get('session_key')
    if explicit:
        return str(explicit).strip()
    try:
        return derive_session_key(msg)
    except ValueError:
        return ''


def load_messages(messages_file: Path | None) -> dict[tuple[str, str], dict[str, Any]]:
    """同一消息号允许出现在不同私聊，重复的同会话键不能任取一条。"""
    if not messages_file or not messages_file.is_file():
        return {}
    out = {}
    duplicates = set()
    with messages_file.open(encoding='utf-8') as fp:
        for ln in fp:
            if not ln.strip():
                continue
            m = json.loads(ln)
            key = (_message_session(m), str(m.get('message_id') or ''))
            if not all(key) or key in duplicates:
                continue
            if key in out:
                del out[key]
                duplicates.add(key)
                continue
            out[key] = {k: v for k, v in m.items() if k not in ('original_images', 'verified_files')}
    return out


def make_fuzzy_service(cache_dir: Path | None = None, *, offline: bool = False, local_factory=None):
    """默认仅用原文。显式 configured 才启用原有配置源，不复用其他批次的主数据缓存。"""
    from huaxia.es_sync_fuzzy import EsFuzzyService, business_es_override

    # 保留原调用方的 cache_dir 形参，但不读写可跨批次复用的缓存文件。
    if offline and (os.environ.get('BUSINESS_ES_MODE') or '').strip().lower() in ('', 'raw', 'remote'):
        return None
    reader = business_es_override(os.environ, tester=True)
    if reader is not None:
        return reader
    if (os.environ.get('ES_BASE_URL') or '').strip() or os.environ.get('MASTER_DATA_SOURCE_MODE') == 'db_direct':
        if offline:
            return None
        from huaxia.bond_parser.pipeline import _default_fuzzy_service
        return _default_fuzzy_service()
    selected = (os.environ.get('ES_SYNC_DIR') or os.environ.get('SYNC_DATA_DIR') or '').strip()
    directory = ROOT / (selected or 'datasets/es_sync_samples')
    svc = (local_factory or EsFuzzyService)(
        sync_dir=directory, preserve_existing=True, use_env_credentials=False,
    )
    try:
        # status_snapshot() 的真实计数键是 total_documents；sync_from_directory 不接受 replace_type
        # （preserve_existing=True 已负责保留既有文档）。
        if (svc.status_snapshot().get('total_documents') or 0) == 0 and directory.is_dir():
            svc.sync_from_directory(push_remote=False)
    except Exception:
        svc.close()
        raise
    return svc


def batch_identity_profile():
    """仅在命令配置了本方身份时提供缺省值，保留消息自己的身份快照。"""
    if any(k.startswith('OWN_') and v.strip() for k, v in os.environ.items()):
        return build_identity_profile_from_env(os.environ, production_default_masks=True)
    return None


def projection_service(service, result):
    """业务行含空列表均是本轮工作流结论。不能在制表时另查远端或反向补交易。"""
    if (isinstance(result.get('business_rows'), list) or isinstance(result.get('es_entity_recognitions'), dict)
            or result.get('processing_status') == 'security_blocked' or hasattr(service, 'business_disabled')
            or getattr(service, 'es_base_url', None) or getattr(service, 'source_mode', None) == 'db_direct'):
        return None
    return service


class SpotBatchClient:
    """供独立语料和附加会话复用与主批相同的逐轮候选和身份配置。"""

    def __init__(self, client, service):
        self.client = client
        self.service = service
        self.profile = batch_identity_profile()

    def parse(self, message, state, history, image_paths=None, master_data=None):
        if self.profile and message.get('identity_profile') is None:
            message = dict(message, identity_profile=self.profile)
        return parse_spot_workflow(self.client, self.service, message, state, history, image_paths or [])


def rebuild_from_runs(
    records: list[dict[str, Any]],
    *,
    messages_by_id: dict[tuple[str, str] | str, dict[str, Any]] | None = None,
    execution_mode: str | None = None,
    fuzzy_service: Any | None = None,
) -> dict[str, Any]:
    """从 runs.jsonl 记录离线重建三表。

    直接沿用工作流保存的业务行（包括空列表）。旧记录缺业务行时，仍用每轮结果和会话行情近似还原状态。
    """
    messages_by_id = messages_by_id or {}
    legacy_counts = (Counter(str(r.get('message_id') or '') for r in records)
                     if any(isinstance(k, str) for k in messages_by_id) else {})
    builder = SpotBusinessSheetBuilder(fuzzy_service=None)
    session_quotes: dict[str, list[dict[str, Any]]] = defaultdict(list)
    session_inqs: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    seq_counter: dict[str, int] = defaultdict(int)
    for rec in records:
        mid = str(rec.get('message_id') or '')
        skey = _message_session(rec)
        base_msg = messages_by_id.get((skey, mid)) or {}
        if not base_msg and skey and legacy_counts.get(mid) == 1:
            legacy = messages_by_id.get(mid) or {}
            # 早期回执把 conversation_id 直接作为会话键。源消息若无显式会话号，
            # 不能让双方名称推导出的键遮住这一相同的会话标识。
            direct = (not (legacy.get('session_id') or legacy.get('session_key'))
                      and legacy.get('conversation_id') == skey)
            if direct or _message_session(legacy) == skey:
                base_msg = legacy
        if any(rec.get(k) and base_msg.get(k) and str(rec[k]) != str(base_msg[k])
               for k in ('message_id', 'conversation_id', 'source_account_id')):
            base_msg = {}
        skey = skey or 'default'
        msg = {
            **base_msg,
            'message_id': mid,
            'message_time': rec.get('message_time') if rec.get('message_time') not in (None, '') else base_msg.get('message_time', ''),
            'raw_text': rec.get('raw_text') if rec.get('raw_text') is not None else base_msg.get('raw_text', ''),
            'message_direction': rec.get('message_direction') or base_msg.get('message_direction'),
            'source_sheet': rec.get('source_sheet') or base_msg.get('source_sheet'),
            'session_pair': rec.get('session_pair') or base_msg.get('session_pair'),
        }
        seq_counter[skey] += 1
        raw_result = rec.get('result') if isinstance(rec.get('result'), dict) else {}
        parser_meta = raw_result.get('_parser_meta') or {}
        result = {k: v for k, v in raw_result.items() if k not in ('_dify_proof', '_parser_meta')}
        used_llm_val = rec.get('used_llm')
        default_fast = (not bool(used_llm_val)) if used_llm_val is not None else ((execution_mode or 'local') != 'dify')
        p_trace = parser_meta.get('parser_trace') or {'fast_path': default_fast}
        r_flags = parser_meta.get('review_flags') or []
        is_sec_blocked = result.get('processing_status') == 'security_blocked'
        inq_map: dict[str, dict[str, Any]] = {}
        if not is_sec_blocked:
            for it in [*(result.get('final_results') or []), *(result.get('current_results') or [])]:
                if isinstance(it, dict) and it.get('inquiry_id'):
                    inq_map[str(it['inquiry_id'])] = it
        carried = session_inqs[skey]
        if not is_sec_blocked and result.get('message_analysis') is not None:
            cancelled_ids: set[str] = set()
            intents = result.get('message_intents') or []
            has_cancel_intent = any(str(x).upper() in ('CANCEL', 'CANCEL_INQUIRY') for x in intents)
            if has_cancel_intent:
                analysis = result.get('message_analysis') or {}
                for tid in (analysis.get('target_inquiry_ids') or []):
                    if tid:
                        cancelled_ids.add(str(tid))
            for ch in (result.get('changes') or []):
                if not isinstance(ch, dict):
                    continue
                act = str(ch.get('action') or ch.get('type') or ch.get('change_type') or '').upper()
                st = str(ch.get('status') or ch.get('new_status') or '').lower()
                if act in ('CANCEL', 'CANCEL_INQUIRY', 'WITHDRAW') or st == 'cancelled':
                    cid = ch.get('inquiry_id') or ch.get('target_id') or ch.get('entity_id')
                    if cid:
                        cancelled_ids.add(str(cid))
            for am in (result.get('amendment_results') or []):
                if not isinstance(am, dict):
                    continue
                act = str(am.get('action') or am.get('amendment_type') or '').upper()
                st = str(am.get('status') or '').lower()
                ops = am.get('operations') or []
                op_cancel = any(
                    isinstance(op, dict)
                    and str(op.get('field') or '').lower() == 'status'
                    and str(op.get('new_value') or '').lower() == 'cancelled'
                    for op in ops
                )
                if act in ('CANCEL', 'CANCEL_INQUIRY', 'WITHDRAW') or st == 'cancelled' or op_cancel:
                    aid = am.get('inquiry_id') or am.get('target_id')
                    if aid:
                        cancelled_ids.add(str(aid))
            for iid, old in list(carried.items()):
                if iid not in inq_map and (
                    iid in cancelled_ids
                    or (
                        has_cancel_intent
                        and not cancelled_ids
                        and old.get('status') not in ('filled', 'matched', 'deal_locked', 'expired', 'cancelled')
                    )
                ):
                    carried[iid] = {**old, 'status': 'cancelled'} if old.get('status') != 'cancelled' else old
            carried.update(inq_map)
        if not is_sec_blocked:
            session_quotes[skey].extend(q for q in (result.get('quote_results') or []) if isinstance(q, dict))
        pseudo_state = {'inquiries': list(carried.values()), 'market_quotes': list(session_quotes[skey])}
        builder.fuzzy_service = projection_service(fuzzy_service, result)
        builder.add_message(
            msg,
            result,
            state=pseudo_state,
            parser_trace=p_trace,
            review_flags=r_flags,
            session_key=skey,
            session_seq=rec.get('session_seq') or seq_counter[skey],
            session_pair=msg.get('session_pair'),
            legacy_rows=result.get('business_rows'),
        )
    return builder.finalize()


def summary_rows_from_summary_json(summary: dict[str, Any]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    if not summary:
        return rows
    sd = summary.get('processing_status_distribution') or {}
    rows.append({
        'category': '全局概览',
        'metric': '总消息条数',
        'count': summary.get('total_messages'),
        'detail': (
            f"执行模式={summary.get('execution_mode')}，成功={summary.get('succeeded_messages')}，失败={summary.get('failed_messages')}，"
            f"解析状态：" + '，'.join(f'{k}={v}' for k, v in sd.items())
        ),
    })
    rows.append({
        'category': '全局概览',
        'metric': '工作流 DSL SHA256',
        'count': 1,
        'detail': f"{summary.get('workflow_dsl')} ({summary.get('workflow_sha256')})；跑批生成时间 {summary.get('generated_at')}",
    })
    for s_name, st in (summary.get('sheet_stats') or {}).items():
        rows.append({
            'category': '分工作表统计',
            'metric': s_name,
            'count': st.get('messages'),
            'detail': f"格式化报价:{st.get('quotes', 0)}笔 | 要素修改:{st.get('amendments', 0)}次 | 非标数字还原:{st.get('shorthands', 0)}处 | 成交明细/确认:{st.get('deals', 0)}笔",
        })
    for k, v in sorted((summary.get('intent_distribution') or {}).items(), key=lambda kv: -kv[1]):
        rows.append({'category': '消息意图分布', 'metric': k, 'count': v, 'detail': '单条消息可复合包含行情+询价或成交+尾句'})
    return rows


# ---------------------------------------------------------------------------
# 批量语料解析原文
# ---------------------------------------------------------------------------
def _xlsx_corpus_column(xlsx_path: Path) -> list[tuple[int, str | None]]:
    """读取行方「批量语料」表的原始语料列，兼容单列文件（优先 Sheet1）的 A 列。
    离线包要求零第三方依赖（python -I -S -B），所以不用 openpyxl。"""
    import re as _re
    import xml.etree.ElementTree as _ET
    import zipfile as _zip

    ns = {'m': 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'}
    rel_ns = '{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id'
    with _zip.ZipFile(xlsx_path) as zf:
        names = set(zf.namelist())
        wb = _ET.fromstring(zf.read('xl/workbook.xml'))
        rels = {el.attrib['Id']: el.attrib['Target']
                for el in _ET.fromstring(zf.read('xl/_rels/workbook.xml.rels'))
                if 'Id' in el.attrib and 'Target' in el.attrib}
        sheets = wb.findall('.//m:sheet', ns)
        if not sheets:
            raise ValueError('XLSX_NO_WORKSHEET')
        default_sheet = next((s for s in sheets if s.attrib.get('name') == 'Sheet1'), sheets[0])
        sheet = next((s for s in sheets if s.attrib.get('name') == '批量语料'), default_sheet)
        target = rels[sheet.attrib.get(rel_ns, '')].lstrip('/')
        entry = target if target.startswith('xl/') else f'xl/{target}'
        sst: list[str] = []
        if 'xl/sharedStrings.xml' in names:
            for si in _ET.fromstring(zf.read('xl/sharedStrings.xml')).findall('m:si', ns):
                sst.append(''.join(t.text or '' for t in si.findall('.//m:t', ns)))
        root = _ET.fromstring(zf.read(entry))
    def cell_text(c):
        t = c.attrib.get('t')
        if t == 's':
            idx = (c.findtext('m:v', '', ns) or '').strip()
            return sst[int(idx)] if idx else ''
        if t == 'inlineStr':
            return ''.join(x.text or '' for x in c.findall('.//m:t', ns))
        return c.findtext('m:v', None, ns)

    source_col = 'A'
    if sheet.attrib.get('name') == '批量语料':
        column_names = []
        for cell in root.findall('.//m:sheetData/m:row[@r="1"]/m:c', ns):
            match = _re.fullmatch(r'([A-Z]+)1', cell.attrib.get('r', ''))
            if match and (cell_text(cell) or '').strip() == '原始语料':
                column_names.append(match[1])
        if len(column_names) == 1:
            source_col = column_names[0]
        elif column_names or any(not _re.fullmatch(r'A\d+', c.get('r', '')) and cell_text(c)
                                 for c in root.findall('.//m:sheetData/m:row/m:c', ns)):
            raise ValueError('批量语料工作表需要唯一的“原始语料”列')
    out: list[tuple[int, str | None]] = []
    for r in root.findall('.//m:sheetData/m:row', ns):
        row_no = int(r.attrib.get('r') or (out[-1][0] + 1 if out else 1))
        val: str | None = None
        for c in r.findall('m:c', ns):
            ref = c.attrib.get('r', '')
            col = _re.match(r'[A-Z]+', ref)
            if col and col.group(0) != source_col:
                continue
            val = cell_text(c)
            break
        out.append((row_no, val))
    return out


def read_batch_corpus(xlsx_path: Path) -> list[tuple[int, str]]:
    out: list[tuple[int, str]] = []
    for i, val in _xlsx_corpus_column(xlsx_path):
        if i == 1 and str(val or '').strip() == '原始语料':
            continue
        if val is None or not str(val).strip():
            continue
        out.append((i, str(val)))
    return out


def make_batch_step(engine: str, *, dsl_path: Path | None = None, fuzzy_service=None) -> tuple[Callable[[dict, str], tuple[dict, str]], str]:
    from huaxia.session_dispatcher import make_spot_bond_step_handler

    if engine == 'dify':
        from scripts.run_spot_bond_batch import SpotBondDifyClient
        url = (os.environ.get('DIFY_SPOT_BOND_BASE_URL') or '').strip()
        key = (os.environ.get('DIFY_SPOT_BOND_API_KEY') or '').strip()
        if not (url and key):
            raise ValueError('batch-engine=dify 需要 DIFY_SPOT_BOND_BASE_URL / DIFY_SPOT_BOND_API_KEY')
        client = SpotBondDifyClient(url, key, timeout=int(os.environ.get('DIFY_SPOT_BOND_TIMEOUT_SECONDS') or '300'))
        try:
            client.verify_app()
            step = make_spot_bond_step_handler(dify_client=SpotBatchClient(client, fuzzy_service))
        except Exception:
            client.close()
            raise
        step.close = client.close
        return step, f'dify:{url}'
    if engine == 'source':
        from huaxia.spot_bond_workflow import prepare_spot_context as pre_fn
        label = 'source:huaxia.spot_bond_workflow'
    else:
        from scripts.run_spot_bond_batch import _compile_dify_pre_node
        dsl = dsl_path or (ROOT / 'dify/huaxia-spot-bond-context.yml')
        dsl = dsl if dsl.is_absolute() else ROOT / dsl
        pre_fn, sha = _compile_dify_pre_node(dsl)
        label = f'dsl:{dsl.name}@{sha[:12]}'

    def with_candidates(message_json, state_json, history_json, images_present, master_json):
        master = workflow_candidates(fuzzy_service, 'spot_bond', json.loads(message_json), json.loads(history_json))
        return pre_fn(message_json, state_json, history_json, images_present,
                      json.dumps(master, ensure_ascii=False) if master else master_json)

    return make_spot_bond_step_handler(dsl_pre_fn=with_candidates), label


def run_batch_corpus(
    corpus: list[tuple[int, str]],
    step: Callable[[dict, str], tuple[dict, str]],
    *,
    engine_label: str,
    fuzzy_service: Any | None = None,
    message_time: str | None = None,
    runs_out: Path | None = None,
    row_factory=list,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """每条原文作为一条对手发来的独立消息（独立会话、空状态）解析，逐券出行；没解析出报价的原文出一行说明。"""
    m_time = message_time or datetime.now(CN_TZ).replace(hour=9, minute=30, second=0, microsecond=0).isoformat()
    rows = row_factory()
    parsed = unparsed = failed = 0
    run_lines = row_factory() if runs_out is not None else None
    profile = batch_identity_profile()
    for row_no, text in corpus:
        # 每行是独立会话。上一行的引用历史、询价和明细都不参与下一行。
        mid = f'batch_corpus::r{row_no}'
        msg = {
            'message_id': mid,
            'conversation_id': mid,
            'session_id': mid,
            'source_sheet': '批量语料解析原文',
            'session_pair': f'批量语料-r{row_no}',
            'message_direction': 'received',
            'sender_name': '对手',
            'counterparty_name': '对手',
            'our_trader_name': '交易员',
            'message_time': m_time,
            'raw_text': text,
            'content_type': 'text',
        }
        if profile:
            msg['identity_profile'] = profile
        err = None
        try:
            result, state_json = step(msg, '{}')
            state = loads_workflow_object(state_json or '{}', 'state')
        except Exception as exc:  # noqa: BLE001
            result, state, err = {}, {}, type(exc).__name__
        clean = {k: v for k, v in (result or {}).items() if k not in ('_dify_proof', '_parser_meta')}
        builder = SpotBusinessSheetBuilder(fuzzy_service=projection_service(fuzzy_service, clean))
        builder.add_message(msg, clean, state=state, session_key=mid, session_seq=1,
                            source_kind='批量语料解析原文', legacy_rows=clean.get('business_rows'))
        q_rows = builder.quote_rows
        if q_rows:
            parsed += 1
            for r in q_rows:
                rows.append({**r, 'corpus_row': row_no})
        else:
            if err:
                failed += 1
            else:
                unparsed += 1
            why = err or (
                f"未解析出报价：意图={','.join(clean.get('message_intents') or []) or '无'}，"
                f"状态={clean.get('processing_status') or '无结果'}"
            )
            rows.append({
                'corpus_row': row_no,
                'message_id': mid,
                'raw_text': text[:30000],
                'source_kind': '批量语料解析原文',
                'intent_category': '执行失败' if err else '未解析出报价',
                'parse_note': why,
            })
        if run_lines is not None:
            run_lines.append({'corpus_row': row_no, 'message': msg, 'result': clean, 'error': err})
    if runs_out is not None:
        runs_out.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=runs_out.parent, prefix='.batch-corpus-') as stage:
            tmp = Path(stage) / runs_out.name
            with tmp.open('w', encoding='utf-8') as fp:
                for line in run_lines:
                    fp.write(json.dumps(line, ensure_ascii=False, allow_nan=False) + '\n')
            os.replace(tmp, runs_out)
    per_row_counts = Counter(
        r.get('corpus_row') for r in rows if r.get('intent_category') not in ('未解析出报价', '执行失败')
    )
    stats = {
        'corpus_rows': len(corpus),
        'parsed_rows': parsed,
        'unparsed_rows': unparsed,
        'failed_rows': failed,
        'quote_rows': sum(per_row_counts.values()),
        'engine': engine_label,
        'per_row': [
            {'corpus_row': rn, 'quotes': per_row_counts.get(rn, 0)}
            for rn, _ in corpus
        ],
    }
    return rows, stats


# ---------------------------------------------------------------------------
# 写 Excel
# ---------------------------------------------------------------------------
def write_spot_business_workbook(
    path: Path,
    *,
    sheets: dict[str, Any],
    summary_rows: list[dict[str, Any]],
    batch_rows: list[dict[str, Any]] | None = None,
    batch_stats: dict[str, Any] | None = None,
    source_info: str = '',
    title: str = '华夏理财现券业务可感知解析结果',
    summary_note: str | None = None,
) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    all_summary = [*summary_rows, *build_three_sheet_summary_rows(sheets['stats'], batch_stats)]
    wb = Workbook(title)
    wb.sheet('跑批统计汇总', SUMMARY_COLUMNS, all_summary,
             note=summary_note or '现券业务可感知结果按意图大类拆表：批量报价 / 询价 / 成交；统计按三类分别计数，撤回单列。',
             source=source_info, freeze=2)
    wb.sheet('批量报价', list(QUOTE_SHEET_COLUMNS), sheets['quote_rows'], note=SHEET_NOTES['批量报价'], source=source_info, freeze=5)
    wb.sheet('询价', list(INQUIRY_SHEET_COLUMNS), sheets['inquiry_rows'], note=SHEET_NOTES['询价'], source=source_info, freeze=5)
    wb.sheet('成交', list(DEAL_SHEET_COLUMNS), sheets['deal_rows'], note=SHEET_NOTES['成交'], source=source_info, freeze=5)
    if batch_rows is not None:
        wb.sheet('批量语料解析原文', list(BATCH_CORPUS_SHEET_COLUMNS), batch_rows,
                 note=SHEET_NOTES['批量语料解析原文'] + (f"（引擎：{batch_stats.get('engine')}）" if batch_stats else ''),
                 source=source_info, freeze=3)
    wb.sheet('消息覆盖核对', list(COVERAGE_SHEET_COLUMNS), sheets['coverage_rows'], note=SHEET_NOTES['消息覆盖核对'], source=source_info, freeze=5)
    saved, _ = publish_workbook(path, wb.save, lambda staged: validate_file(staged.resolve(), wb))
    return saved


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='现券业务可感知结果 Excel（批量报价/询价/成交三表）导出与离线重导')
    ap.add_argument('--runs-dir', type=Path, required=True, help='已有跑批输出目录（含 runs.jsonl，可选 summary.json）')
    ap.add_argument('--env-file', type=Path, help='与现券跑批共用的环境文件，进程环境变量优先')
    ap.add_argument('--messages', type=Path, default=ROOT / 'datasets/spot_bond/messages.jsonl', help='结构化消息 JSONL（补消息时间等）')
    ap.add_argument('--output', type=Path, help='输出 xlsx 路径（默认 <runs-dir>/现券语料_业务可感知解析结果_三表.xlsx）')
    ap.add_argument('--batch-corpus', type=Path, default=DEFAULT_BATCH_CORPUS, help='行方“批量语料”页的“原始语料”列，或单独的 Sheet1 A 列')
    ap.add_argument('--skip-batch-corpus', action='store_true', help='不跑批量语料解析原文')
    ap.add_argument('--batch-engine', choices=('dsl', 'source', 'dify'), default='dsl', help='批量语料解析引擎（默认本地 DSL 内嵌节点）')
    ap.add_argument('--dsl-path', type=Path, help='batch-engine=dsl 时的工作流 YAML（默认 dify/huaxia-spot-bond-context.yml）')
    ap.add_argument('--batch-message-time', help='批量语料消息时间（ISO8601，默认当天 09:30+08:00；影响清算日换算）')
    args = ap.parse_args(argv)

    runs_dir = args.runs_dir if args.runs_dir.is_absolute() else ROOT / args.runs_dir
    records, summary = load_runs(runs_dir)
    msgs = load_messages(args.messages if args.messages.is_absolute() else ROOT / args.messages)
    exec_mode = summary.get('execution_mode') or ('dify' if any(r.get('workflow_run_id') for r in records[:20]) else 'local')
    corpus_path = args.batch_corpus if args.batch_corpus.is_absolute() else ROOT / args.batch_corpus
    include_corpus = not args.skip_batch_corpus and corpus_path.is_file()
    if args.env_file or (include_corpus and args.batch_engine == 'dify' and (ROOT / 'spot-bond.env').is_file()):
        from scripts.run_spot_bond_batch import _load_simple_env
        _load_simple_env(args.env_file or (ROOT / 'spot-bond.env'))
    with ExitStack() as resources:
        svc = make_fuzzy_service(offline=not include_corpus or args.batch_engine != 'dify')
        if svc is not None:
            resources.callback(svc.close)
        sheets = rebuild_from_runs(records, messages_by_id=msgs, execution_mode=exec_mode, fuzzy_service=svc)
        batch_rows = batch_stats = None
        out = args.output or (runs_dir / '现券语料_业务可感知解析结果_三表.xlsx')
        out = out if out.is_absolute() else ROOT / out
        if include_corpus:
            step, label = make_batch_step(args.batch_engine, dsl_path=args.dsl_path, fuzzy_service=svc)
            if hasattr(step, 'close'):
                resources.callback(step.close)
            batch_rows, batch_stats = run_batch_corpus(
                read_batch_corpus(corpus_path), step, engine_label=label, fuzzy_service=svc,
                message_time=args.batch_message_time, runs_out=out.with_name(out.stem + '_批量语料runs.jsonl'),
            )
    try:
        rel_runs = runs_dir.resolve().relative_to(ROOT).as_posix()
    except ValueError:
        rel_runs = runs_dir.name
    src_info = (
        f"离线重导：{rel_runs}/runs.jsonl（执行模式 {exec_mode}，{len(records)} 条消息）｜"
        f"生成时间：{datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}"
    )
    out = write_spot_business_workbook(
        out, sheets=sheets, summary_rows=summary_rows_from_summary_json(summary),
        batch_rows=batch_rows, batch_stats=batch_stats, source_info=src_info,
    )
    report = {
        'output': str(out),
        'stats': sheets['stats'],
        'mismatch_samples': sheets['mismatches'][:20],
        'batch_corpus': {k: (v if k != 'per_row' else {str(x['corpus_row']): x['quotes'] for x in v}) for k, v in (batch_stats or {}).items()},
    }
    print(json.dumps(report, ensure_ascii=False))
    return int(bool((batch_stats or {}).get('failed_rows')))


if __name__ == '__main__':
    raise SystemExit(main())
