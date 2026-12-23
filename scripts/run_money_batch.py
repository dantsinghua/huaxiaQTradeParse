#!/usr/bin/env python3
"""资金（Money Market）多轮上下文与验券专项测试集批量解析跑批与逐消息 Excel 结果表导出工具（100% 纯标准库）。

支持两种执行模式：
1. `--mode dify`（或配置了 `DIFY_MONEY_BASE_URL` + `DIFY_MONEY_API_KEY` 时的 `--mode auto`）：
   按“不同会话多线程并发、同一会话内部严格串行”调用已发布的 Dify 1.18 资金工作流接口（`/v1/workflows/run`），
   完整记录每条消息的真实 `workflow_run_id`、端到端耗时、逐消息检查点核对与终态核对结果。
2. `--mode repo_parser` 使用显式指定的资金解析器。离线 DSL 不作为真实工作流跑批结果。

评测范围：
- 主集：`datasets/context/cases.jsonl`（27 组多轮回购询价上下文金标会话，共 222 条逐消息检查点）；
- 专项集：`datasets/collateral-context-20261116.jsonl`（14 组验券/对券/兑券与质押折扣上下文案例，共 18 轮消息）。

输出产物（默认目录 `outputs/资金语料跑批结果/`）：
- `资金语料_逐消息解析结果.xlsx`：5 张格式化工作表（跑批统计汇总、多轮回购逐消息解析明细、终态逐笔逐字段核对、验券对券专项验证明细、完整JSON分片），并执行全单元格 ZIP/XML 回读校验；
- `资金语料_Kafka主题解析结果.xlsx`：按 Kafka Topic 表结构导出（huaxia.repo.quote / deal（询价、成交两张）/ collateral.match / collateral.verify / message），
  每行一条真实报文，另有跑批统计汇总、券明细、字段对账、报文校验；可用 scripts/export_money_kafka_excel.py 从 runs.jsonl 离线重导；
- `runs.jsonl`：全部消息的完整输入、输出、`workflow_run_id` 与耗时证据流水；
- `runs.resume.jsonl` 保存续跑校验摘要，须与同目录的 `runs.jsonl` 配套使用。
- `summary.json`：规模、并发与同会话串行 0 违例审计、分层耗时分布与客观准确率汇总；
- `money-batch.log`：按线程与会话打印的详尽跑批日志。
"""
from __future__ import annotations

import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait as futures_wait
import contextlib
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import logging
from logging.handlers import RotatingFileHandler
import math
import os
from pathlib import Path
import re
import shutil
import ssl
import sys
import threading
import time
import urllib.request
import uuid
import xml.etree.ElementTree as ET
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from huaxia.context_client import (
    DIFY_QUOTA_EXHAUSTED,
    DifyContextClient,
    is_dify_quota_exhausted,
    workflow_used_model,
)
from huaxia.context_engine import _scope_date, validate_deal_condition_rule
from huaxia.conversation_storage import (
    money_turn_input, money_write_day, physical_reference, rejected_reference, repo_parser_state, same_private_source,
    state_peer_conflict,
)
from huaxia.identity import build_identity_profile_from_env
from huaxia.msg_receiver_service import get_or_compile_dsl_executor
from huaxia.parser_images import available_images
from huaxia.repo_parser import (
    REPO_BUSINESS_COLUMNS,
    build_repo_business_rows,
    build_repo_parser_driver,
)
from huaxia.repo_parser.fuzzy_enrichment import enrich_authoritative_ocr_result
from huaxia.repo_parser.money_rows import validate_money_workflow_rows
from huaxia.repo_parser.ocr_projection import complete_ocr_rows
from huaxia.repo_parser.rules import sync_repo_deals
from huaxia.repo_parser.targets import money_effect_blocked
from huaxia.terminal_messages import history_message
from huaxia.workflow_candidates import effective_ocr_message, workflow_candidates
from huaxia.workflow_wire import validate_workflow_identity
from scripts.batch_checkpoint import (
    BatchWorkflowVersion, ReportRows, append_row, bind_checkpoint_version, digest, exclusive_batch_output, iter_rows, parser_identity,
    prepare_append, publish_workbook, read_row,
)
from scripts.export_excel_results import NS, Workbook, sanitize_xml_text, scalar
from scripts.export_money_kafka_excel import (
    DEFAULT_FILE_NAME as KAFKA_XLSX_NAME,
    DEFAULT_FILE_NAME_EN as KAFKA_XLSX_NAME_EN,
    attach_runtime_repo_mq,
    build_local_fuzzy_service,
    export_money_kafka_workbook,
    retain_batch_bond_lookup,
)

CELL_CHAR_LIMIT = 30000

MESSAGE_FIELDS = (
    'message_id',
    'conversation_id',
    'source_account_id',
    'sender_id',
    'message_direction',
    'message_time',
    'raw_text',
)
BUSINESS_FIELDS = (
    'our_account_raw',
    'funding_direction',
    'huaxia_repo_direction',
    'tenor',
    'amount_wan',
    'rate_pct',
    'counterparty_account_raw',
    'counterparty_institution_raw',
    'our_trader_raw',
    'counterparty_trader_raw',
)
FIELDS = BUSINESS_FIELDS + ('status',)


class _BatchQuotaExhausted(RuntimeError):
    """Dify 额度耗尽时中止当前跑批，避免继续消耗调用并把剩余行全部标错。"""


def _close_quietly(resource) -> None:
    """关闭驱动类资源；关闭失败不覆盖主流程异常。"""
    try:
        resource.close()
    except Exception:
        pass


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


class MoneyMarketDifyClient(DifyContextClient):
    """线程安全的资金 Dify 1.18 Workflow HTTP 客户端（支持私有 CA、应用名核验与流式闪断指数退避重连）。"""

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
            raise ValueError('DIFY_MONEY_API_KEY_EMPTY')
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
    logger = logging.getLogger('huaxia.money_batch')
    logger.setLevel(logging.INFO)
    logger.propagate = False
    for h in list(logger.handlers):
        logger.removeHandler(h)
        h.close()
    fmt = logging.Formatter('%(asctime)s.%(msecs)03d [%(levelname)s] [%(threadName)s] [MONEY-BATCH] %(message)s', '%Y-%m-%d %H:%M:%S')
    sh = logging.StreamHandler(sys.stderr)
    sh.setFormatter(fmt)
    fh = RotatingFileHandler(output_dir / 'money-batch.log', maxBytes=30 * 1024 * 1024, backupCount=5, encoding='utf-8')
    fh.setFormatter(fmt)
    logger.addHandler(sh)
    logger.addHandler(fh)
    return logger


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return round(sorted_vals[0], 2)
    rank = (pct / 100.0) * (len(sorted_vals) - 1)
    lo = int(math.floor(rank))
    hi = int(math.ceil(rank))
    val = sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (rank - lo)
    return round(val, 2)


def _latency_stats(values_ms: list[float]) -> dict:
    if not values_ms:
        return {
            'count': 0,
            'mean_ms': 0.0,
            'std_ms': 0.0,
            'p50_ms': 0.0,
            'p90_ms': 0.0,
            'p95_ms': 0.0,
            'p99_ms': 0.0,
            'min_ms': 0.0,
            'max_ms': 0.0,
        }
    s = sorted(values_ms)
    mean_v = sum(s) / len(s)
    var_v = sum((x - mean_v) ** 2 for x in s) / len(s)
    return {
        'count': len(s),
        'mean_ms': round(mean_v, 2),
        'std_ms': round(math.sqrt(var_v), 2),
        'p50_ms': _percentile(s, 50),
        'p90_ms': _percentile(s, 90),
        'p95_ms': _percentile(s, 95),
        'p99_ms': _percentile(s, 99),
        'min_ms': round(s[0], 2),
        'max_ms': round(s[-1], 2),
    }


def _core_message(source: dict, *, profile=None, deal_rule='') -> dict:
    out = {k: source[k] for k in MESSAGE_FIELDS}
    for key in ('content_type', 'source_text_complete', 'conversation_type', 'reply_reference',
                'reply_to_message_id', 'reply_snapshot', 'reference_conversation_id', 'reference_source_account_id',
                'target_ordinal', 'target_quote_id', 'counterparty_id', 'reference_counterparty_id',
                'target_record_id', 'collateral_record_id', 'list_revision',
                'counterparty_type', 'counterparty_name', 'counterparty_institution', 'counterparty_remark',
                'our_institution', 'our_trader_name', 'sender_name', 'sender_party_role', 'identity_profile',
                'source_sequence', 'deal_condition_rule'):
        if source.get(key) not in (None, ''):
            out[key] = source[key]
    if profile:
        out.setdefault('identity_profile', profile)
    rule = validate_deal_condition_rule(source.get('deal_condition_rule')) or validate_deal_condition_rule(deal_rule)
    if rule:
        out['deal_condition_rule'] = rule
    if source.get('original_images') and out.get('content_type', 'text') == 'text':
        out['content_type'] = 'mixed' if out['raw_text'].strip() else 'image'
    # 支持接收器原消息的精确回放。路由仅作来源记录，绝不据此切换客户端。
    if type(source.get('send_time_ms')) is int:
        out['send_time_ms'] = source['send_time_ms']
    route = source.get('route_decision')
    if isinstance(route, dict) and route.get('domain') == 'money_market' and route.get('target_parser') == 'repo_parser':
        out['route_decision'] = {k: route[k] for k in (
            'target_parser', 'domain', 'matched_layer', 'reason', 'collector_id', 'confidence', 'signals'
        ) if k in route}
    return out


def _scope(message: dict) -> tuple[str, str, str]:
    return message['source_account_id'], message['conversation_id'], _scope_date(message)


def _case_input(message, states, histories):
    scope = _scope(message)
    keys = [scope]
    if message.get('reply_to_message_id') or message.get('reply_reference') or message.get('reply_snapshot'):
        keys = [key for key in states if key[:2] == scope[:2]]
        ref, error = physical_reference(message)
        if ref and not error:
            # 无版本的旧单日协议不认识双日输入。只允许沿用已校验的原消息物理日。
            matched = [key for key in keys if any(
                item.get('message_id') == ref and same_private_source(message, item)
                for item in histories.get(key, ()))]
            if len(matched) == 1 and matched[0][2] < scope[2] and message.get('conversation_type', 'single') == 'single':
                old = states[matched[0]]
                if (not old.get('schema_version') and not state_peer_conflict(message, old)
                        and old.get('business_date', matched[0][2]) == matched[0][2]):
                    validate_workflow_identity(message, {}, old)
                    return matched[0][2], deepcopy(old), deepcopy(histories[matched[0]])
    return money_turn_input(message, {key[2]: states.get(key) for key in keys},
                            {key[2]: histories.get(key, ()) for key in keys})


def _remember_message(message, scope, histories):
    defaults = {'conversation_type': 'single', 'content_type': 'text', 'source_text_complete': True}
    history = histories.setdefault(scope, [])
    facts = history_message({**defaults, **message})
    facts.update({key: message[key] for key in ('counterparty_id', 'source_sequence') if key in message})
    history.append(facts)
    del history[:-16]


def _extract_fields(record: dict) -> dict:
    values = dict(record.get('fields', record))
    values['status'] = record.get('status')
    return {k: values[k] for k in FIELDS if k in values}


def _equivalent(expected: dict, actual: dict) -> bool:
    return all(k in actual and actual[k] == v for k, v in expected.items())


def _compare_records(expected: list[dict] | None, actual: list[dict]) -> dict:
    """最大二分图精确匹配 + 账户辅助差异诊断（与 test_context_dify.py 官方评分口径完全一致）。"""
    if expected is None:
        return {
            'full_match': None,
            'reason': 'NO_INDEPENDENT_GOLD',
            'records': [],
            'expected_count': None,
            'actual_count': len(actual),
        }
    want = [_extract_fields(x) for x in expected]
    got = [_extract_fields(x) for x in actual]
    remaining = set(range(len(got)))
    pairs: dict[int, int] = {}
    owners: dict[int, int] = {}

    def assign(i: int, seen: set[int]) -> bool:
        for j in sorted(remaining):
            if j in seen or not _equivalent(want[i], got[j]):
                continue
            seen.add(j)
            if j not in owners or assign(owners[j], seen):
                owners[j] = i
                return True
        return False

    for i in range(len(want)):
        assign(i, set())
    for j, i in owners.items():
        pairs[i] = j
        remaining.remove(j)

    for i, item in enumerate(want):
        if i in pairs:
            continue
        candidates = [
            j
            for j in remaining
            if item.get('our_account_raw') is not None and got[j].get('our_account_raw') == item['our_account_raw']
        ]
        if candidates:
            j = max(candidates, key=lambda idx: (sum(k in got[idx] and got[idx][k] == v for k, v in item.items()), -idx))
            pairs[i] = j
            remaining.remove(j)

    rows = []
    for i, item in enumerate(want):
        j = pairs.get(i)
        observed = got[j] if j is not None else None
        differences = {
            k: {
                'expected': v,
                'actual': (observed or {}).get(k),
                'actual_present': observed is not None and k in observed,
            }
            for k, v in item.items()
            if observed is None or k not in observed or observed[k] != v
        }
        rows.append({
            'expected_index': i,
            'actual_index': j,
            'expected': item,
            'actual': observed,
            'differences': differences,
            'match': observed is not None and not differences,
            'kind': 'matched_candidate' if observed is not None else 'missing_record',
            'unannotated_fields': [k for k in FIELDS if k not in item],
        })
    for j in sorted(remaining):
        rows.append({
            'expected_index': None,
            'actual_index': j,
            'expected': None,
            'actual': got[j],
            'differences': {'record': 'UNEXPECTED_RECORD'},
            'match': False,
            'kind': 'unexpected_record',
            'unannotated_fields': [],
        })
    return {
        'full_match': all(r['match'] for r in rows),
        'records': rows,
        'expected_count': len(want),
        'actual_count': len(got),
    }


def _fmt_inquiry_summary(records: list[dict]) -> str:
    if not records:
        return '（无活跃询价单）'
    lines = []
    for r in records:
        f = r.get('fields', r)
        iid = r.get('inquiry_id') or '--'
        st = r.get('status') or '--'
        acct = f.get('our_account_raw') or '未定本方户'
        fdir = f.get('funding_direction') or '--'
        rdir = f.get('huaxia_repo_direction') or '--'
        tenor = f.get('tenor') or '--'
        amt = f"{f['amount_wan']:g}万" if isinstance(f.get('amount_wan'), (int, float)) else '--'
        rate = f"{f['rate_pct']}%" if f.get('rate_pct') is not None else '--'
        cp = f.get('counterparty_account_raw') or f.get('counterparty_institution_raw') or '--'
        lines.append(f"[{iid} | {st}] {acct} | {fdir}({rdir}) | {tenor} | {amt} | {rate} | 对手:{cp}")
    return '\n'.join(lines)


def _score_collateral_step(step: dict, public: dict, previous_records: list[dict], known_ids: set[str], contract: dict) -> tuple[bool, list[str]]:
    """按 test_collateral_context_acceptance.py 官方契约核验单步验券/对券公开输出。"""
    mismatches: list[str] = []
    if 'collateral_results' not in public or not isinstance(public.get('collateral_results'), list):
        return False, ['MISSING_COLLATERAL_RESULTS_ARRAY']
    records = public['collateral_results']
    rec_ids = []
    for rec in records:
        rid = rec.get('record_id')
        if not isinstance(rid, str) or not rid:
            mismatches.append('EMPTY_RECORD_ID')
        rec_ids.append(rid)
        sids = rec.get('source_message_ids')
        if not isinstance(sids, list) or not sids or not (set(sids) <= known_ids):
            mismatches.append('INVALID_SOURCE_MESSAGE_IDS')
        if rec.get('verification_status') != 'not_executed':
            mismatches.append(f"UNEXPECTED_VERIFICATION_STATUS:{rec.get('verification_status')}")
        if rec.get('extraction_status') not in ('parsed', 'needs_review'):
            mismatches.append(f"INVALID_EXTRACTION_STATUS:{rec.get('extraction_status')}")
        if rec.get('extraction_status') == 'needs_review' and not rec.get('issues'):
            mismatches.append('NEEDS_REVIEW_WITHOUT_ISSUES')
    if len(rec_ids) != len(set(rec_ids)):
        mismatches.append('DUPLICATE_RECORD_IDS')

    def _bview(rec: dict) -> dict:
        keys = set(contract['request_defaults']) | set(contract['bond_group_defaults'])
        val = {k: rec.get(k) for k in keys if k != 'bond_items'}
        val['kind'] = rec.get('kind')
        val['bond_items'] = [{k: b.get(k) for k in contract['bond_defaults']} for b in rec.get('bond_items', [])]
        return val

    expectation = step['expected']
    mid = step['input']['message_id']
    if expectation.get('preserve_prior_business_facts'):
        if [_bview(x) for x in records] != [_bview(x) for x in previous_records]:
            mismatches.append('PRIOR_BUSINESS_FACTS_MUTATED')
        current = []
    else:
        current = [r for r in records if mid in r.get('source_message_ids', [])]
        wanted_list = expectation.get('collateral_results', [])
        if len(current) != len(wanted_list):
            mismatches.append(f'COLLATERAL_COUNT_MISMATCH:got={len(current)},want={len(wanted_list)}')
        else:
            for got, wanted in zip(current, wanted_list):
                for k, v in wanted.items():
                    if k != 'bond_items' and got.get(k) != v:
                        mismatches.append(f'FIELD_{k}:got={got.get(k)!r},want={v!r}')
                got_bonds = got.get('bond_items', [])
                want_bonds = wanted.get('bond_items', [])
                if len(got_bonds) != len(want_bonds):
                    mismatches.append(f'BOND_COUNT_MISMATCH:got={len(got_bonds)},want={len(want_bonds)}')
                else:
                    for gb, wb in zip(got_bonds, want_bonds):
                        for bf, default in contract['bond_defaults'].items():
                            if gb.get(bf, default) != wb.get(bf, default):
                                mismatches.append(f'BOND_{bf}:got={gb.get(bf, default)!r},want={wb.get(bf, default)!r}')
                for af in ('borrower_account_raw', 'lender_account_raw', 'tenor', 'counterparty_grade_raw'):
                    if got.get(af) != wanted.get(af):
                        mismatches.append(f'ACCT_{af}:got={got.get(af)!r},want={wanted.get(af)!r}')
        for rec in current:
            if rec.get('extraction_status') != expectation.get('extraction_status'):
                mismatches.append(f"EXTRACTION_STATUS:got={rec.get('extraction_status')},want={expectation.get('extraction_status')}")
            req_ctx = set(expectation.get('required_context_message_ids', []))
            if not (req_ctx <= set(rec.get('source_message_ids', []))):
                mismatches.append('MISSING_REQUIRED_CONTEXT_MESSAGE_IDS')

    if expectation.get('no_repo_output'):
        if public.get('current_results') or public.get('final_results') or public.get('quote_results'):
            mismatches.append('UNEXPECTED_REPO_OUTPUT_ON_COLLATERAL_ONLY')
    if expectation.get('review_required') and not current:
        if not (public.get('issues') or public.get('processing_status') in ('needs_review', 'needs_clarification', 'blocked', 'security_blocked')):
            mismatches.append('MISSING_REVIEW_REQUIRED_FLAG')
    return (len(mismatches) == 0), mismatches


def _chunk_text(
    text: str,
    *,
    chunks_out: list[dict] | ReportRows,
    frag_counter: list[int],
    suite_name: str,
    case_id: str,
    message_id: str,
    field_name: str,
) -> str:
    if len(text) <= CELL_CHAR_LIMIT:
        return text
    frag_counter[0] += 1
    frag_id = f'MJ{frag_counter[0]:04d}'
    digest = hashlib.sha256(text.encode('utf-8')).hexdigest()
    part_count = (len(text) + CELL_CHAR_LIMIT - 1) // CELL_CHAR_LIMIT
    for idx, start in enumerate(range(0, len(text), CELL_CHAR_LIMIT), 1):
        chunks_out.append({
            'fragment_id': frag_id,
            'suite': suite_name,
            'case_id': case_id,
            'message_id': message_id,
            'field': field_name,
            'part': idx,
            'total': part_count,
            'sha256': digest,
            'text': text[start:start + CELL_CHAR_LIMIT],
        })
    return f'【分片:{frag_id}】共{part_count}片（SHA256:{digest[:16]}），完整内容见“完整JSON分片”工作表'


def _verify_workbook_cells(xlsx_path: Path, book: Workbook) -> dict:
    checked = 0
    with zipfile.ZipFile(xlsx_path) as archive:
        for number, sheet in enumerate(book.sheets, 1):
            # 沿用 export_excel_results 的流式 XML 读取，保留资金报表逐格精确比较。
            count = 0
            with archive.open(f'xl/worksheets/sheet{number}.xml') as fp:
                for _, row in ET.iterparse(fp, events=('end',)):
                    if row.tag != f'{{{NS}}}row':
                        continue
                    count += 1
                    if count <= 4:
                        row.clear()
                        continue
                    if count - 4 > len(sheet['rows']):
                        raise ValueError(f"XLSX_ROW_COUNT_MISMATCH:{sheet['name']}")
                    source = sheet['rows'][count - 5]
                    if len(row) != len(sheet['columns']):
                        raise ValueError(f"XLSX_COLUMN_COUNT_MISMATCH:{sheet['name']}")
                    for (key, _), cell in zip(sheet['columns'], row):
                        expected = scalar(source.get(key))
                        if cell.get('t') == 'inlineStr':
                            actual = ''.join(cell.itertext())
                            expected_cmp = None if expected is None else sanitize_xml_text(expected)
                        else:
                            v_el = cell.find(f'{{{NS}}}v')
                            actual = None if v_el is None else float(v_el.text)
                            expected_cmp = expected
                        if actual != expected_cmp:
                            raise ValueError(f"XLSX_CELL_MISMATCH:{sheet['name']}:{key}")
                        checked += 1
                    row.clear()
            if count != len(sheet['rows']) + 4:
                raise ValueError(f"XLSX_ROW_COUNT_MISMATCH:{sheet['name']}")
    with xlsx_path.open('rb') as fp:
        file_sha = hashlib.file_digest(fp, 'sha256').hexdigest()
    return {
        'valid': True,
        'sheets': [s['name'] for s in book.sheets],
        'total_cells': checked,
        'sha256': file_sha,
    }


def _security_blocked_audit_result(res: dict, msg: dict, *, include_collateral: bool = False) -> dict:
    """安全拦截轮次仅保留审计状态，不留业务结果或会话状态。"""
    audit: dict = {
        'message_id': res.get('message_id') or msg.get('message_id'),
        'conversation_id': res.get('conversation_id') or msg.get('conversation_id'),
        'processing_status': 'security_blocked',
        'message_intents': list(res.get('message_intents') or []),
        'issues': list(res.get('issues') or []),
    }
    if res.get('error'):
        audit['error'] = res['error']
    if include_collateral:
        audit['collateral_results'] = []
    return audit


_MONEY_INDEX = 'runs.resume.jsonl'


class _MoneyTurns:
    """按输出顺序多次读取已落盘轮次，报表只需迭代和长度。"""

    def __init__(self, path: Path, offset: int, count: int):
        self.path, self.offset, self.count = path, offset, count

    def __len__(self):
        return self.count

    def __iter__(self):
        with self.path.open('rb') as fp:
            fp.seek(self.offset)
            for _ in range(self.count):
                yield json.loads(fp.readline())


def _money_checkpoint(row: dict, generation: str, case_index: int, case_digest: str) -> dict:
    return {
        'generation': generation,
        'case_index': case_index,
        'case_digest': case_digest,
        'record_digest': digest([generation, case_index, case_digest, row]),
    }


def _load_saved_money_turns(
    output_dir: Path, case_digests: dict, case_sizes: dict, input_digests: dict, mode: str, required_ids: tuple,
    *, provisional: bool = False,
) -> dict:
    """只信同代、逐行摘要一致且连续成功的完整用例。历史裸 runs 文件不能续跑。"""
    saved = {}
    index_path = output_dir / _MONEY_INDEX
    for partial, path in ((False, output_dir / 'runs.jsonl'), (True, output_dir / 'runs.partial.jsonl')):
        if not path.is_file() or (not partial and not index_path.is_file()):
            continue
        pending = {}
        with contextlib.ExitStack() as stack:
            fp = stack.enter_context(path.open('rb'))
            index = None if partial else iter_rows(stack.enter_context(index_path.open('rb')))
            for location, row in iter_rows(fp):
                meta = (row or {}).pop('_checkpoint', None) if partial else next(index, (None, None))[1]
                if not row or not isinstance(meta, dict) or not isinstance(row.get('suite'), str):
                    # 截断记录不能连接两段会话，已完整校验的其他会话仍可复用。
                    pending.clear()
                    continue
                idx = meta.get('case_index')
                if type(idx) is not int:
                    continue
                key = (row['suite'], idx)
                saved.pop(key, None)
                generation = meta.get('generation')
                if (key not in case_digests or not isinstance(generation, str) or not generation
                        or row.get('execution') != 'succeeded' or row.get('total_turns') != case_sizes[key]
                        or meta != _money_checkpoint(row, generation, idx, case_digests[key])):
                    pending.pop(key, None)
                    continue
                if row.get('turn_index') == 1:
                    pending[key] = dict(generation=generation, partial=partial, offsets=[])
                slot = pending.get(key)
                if (not slot or slot['generation'] != generation
                        or row.get('turn_index') != len(slot['offsets']) + 1):
                    pending.pop(key, None)
                    continue
                evidence = row.get('evidence') or {}
                message = row.get('message')
                result = row.get('result')
                if (not isinstance(evidence, dict) or not isinstance(message, dict) or not isinstance(result, dict)
                        or digest(message) != input_digests[key, row['turn_index']]
                        or not bind_checkpoint_version(slot, mode, evidence, evidence.get('parser_trace') or {},
                                                       required_ids, provisional=provisional)):
                    pending.pop(key)
                    continue
                try:
                    validate_workflow_identity(message, result, result.get('state') or {})
                    if 'state' in row:
                        validate_workflow_identity(message, result, row['state'])
                except ValueError:
                    pending.pop(key)
                    continue
                slot['offsets'].append((location, meta['record_digest']))
                if len(slot['offsets']) == case_sizes[key]:
                    saved[key] = pending.pop(key)
    return saved


def _publish_money_turns(output_dir: Path, slots: dict, case_digests: dict, case_sizes: dict) -> int:
    """重排时一次只读一轮，公开 runs.jsonl 不增加内部检查点字段。"""
    runs_path = output_dir / 'runs.jsonl'
    index_path = output_dir / _MONEY_INDEX
    partial = output_dir / 'runs.partial.jsonl'
    tmp = runs_path.with_suffix('.jsonl.tmp')
    index_tmp = index_path.with_suffix('.jsonl.tmp')
    with contextlib.ExitStack() as stack:
        readers = {True: stack.enter_context(partial.open('rb'))}
        if any(not slot['partial'] for slot in slots.values()):
            readers[False] = stack.enter_context(runs_path.open('rb'))
        runs = stack.enter_context(tmp.open('wb'))
        index = stack.enter_context(index_tmp.open('wb'))
        collateral_offset = 0
        for key, case_digest in case_digests.items():
            slot = slots[key]
            if len(slot['offsets']) != case_sizes[key]:
                raise ValueError('INCOMPLETE_MONEY_CHECKPOINT')
            for location, expected in slot['offsets']:
                row = read_row(readers[slot['partial']], location)
                row.pop('_checkpoint', None)
                meta = _money_checkpoint(row, slot['generation'], key[1], case_digest)
                if meta['record_digest'] != expected:
                    raise ValueError('INVALID_MONEY_CHECKPOINT')
                runs.write((json.dumps(row, ensure_ascii=False, allow_nan=False) + '\n').encode('utf-8'))
                index.write((json.dumps(meta) + '\n').encode('utf-8'))
            if key[0] == 'repo_context':
                collateral_offset = runs.tell()
    # 先替换轻量索引。若结果文件被占用，恢复原索引并保留完整增量日志。
    backup = index_path.with_suffix('.jsonl.previous') if index_path.is_file() else None
    if backup is not None:
        shutil.copyfile(index_path, backup)
    try:
        os.replace(index_tmp, index_path)
    except BaseException:
        if backup is not None:
            backup.unlink(missing_ok=True)
        raise
    try:
        os.replace(tmp, runs_path)
    except BaseException:
        if backup is not None:
            os.replace(backup, index_path)
        else:
            index_path.unlink(missing_ok=True)
        raise
    if backup is not None:
        backup.unlink(missing_ok=True)
    partial.unlink(missing_ok=True)
    return collateral_offset


@exclusive_batch_output
def run_batch(
    output_dir: Path,
    *,
    max_workers: int = 8,
    mode: str = 'dify',
    dify_base_url: str | None = None,
    dify_api_key: str | None = None,
    dify_workflow_name: str | None = None,
    dify_workflow_id: str | None = None,
    strict_workflow_name: bool = False,
    dify_timeout: int = 120,
    dsl_file: Path | None = None,
    context_dataset: Path | None = None,
    collateral_dataset: Path | None = None,
    limit: int | None = None,
    skip_collateral: bool = False,
    resume: bool = False,
    _report_rows=None,
) -> dict:
    output_dir.mkdir(parents=True, exist_ok=True)
    logger = _setup_batch_logger(output_dir)

    env_dsl = (os.environ.get('DIFY_MONEY_DSL_PATH') or '').strip()
    raw_dsl = dsl_file or (Path(env_dsl) if env_dsl else (ROOT / 'dify/huaxia-context.yml'))
    dsl_path = raw_dsl if raw_dsl.is_absolute() else (ROOT / raw_dsl)
    dsl_sha256 = hashlib.sha256(dsl_path.read_bytes()).hexdigest() if dsl_path.is_file() else 'missing'

    resolved_url = (dify_base_url or os.environ.get('DIFY_MONEY_BASE_URL') or '').strip()
    resolved_key = (dify_api_key or os.environ.get('DIFY_MONEY_API_KEY') or '').strip()
    resolved_wf_name = (dify_workflow_name or os.environ.get('DIFY_MONEY_WORKFLOW_NAME') or '').strip() or None
    strict_wf = bool(strict_workflow_name or (os.environ.get('DIFY_STRICT_WORKFLOW_NAME') or '').strip().lower() in ('1', 'true', 'yes'))
    ca_file = (os.environ.get('HTTP_CA_FILE') or '').strip() or None

    raw_mode = str(mode or 'dify').strip().lower()
    if raw_mode in ('local', 'dsl'):
        raise ValueError('LOCAL_DSL_BATCH_FORBIDDEN: 资金跑批统一要求真实 Dify 工作流（--mode dify），禁止使用本地 DSL 模式')
    if raw_mode == 'auto':
        raw_mode = 'dify'
    if raw_mode not in ('dify', 'repo_parser'):
        raise ValueError(f'UNSUPPORTED_MONEY_BATCH_MODE:{raw_mode}')
    effective_mode = raw_mode

    dify_client: MoneyMarketDifyClient | None = None
    dify_app_info: dict = {}
    local_executor = None
    repo_driver = None

    # 从创建 repo_driver / partial_fp 起即由 ExitStack 托管：分发前任何异常（读数据集、Dify verify_app 等）
    # 也必须关闭驱动与文件句柄；分发结束后立即释放，不拖到出表阶段。
    resources = contextlib.ExitStack()
    try:
        if effective_mode == 'dify':
            if not resolved_url or not resolved_key:
                raise ValueError('DIFY_MONEY_CONFIG_MISSING: 请通过 money-batch.env 或 --dify-base-url / --dify-api-key 提供资金 Dify 1.18 接口配置')
            dify_client = MoneyMarketDifyClient(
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
            logger.info('dify_money_connected | url=%s app_name=%s dsl_sha256=%s', resolved_url, dify_app_info.get('name'), dsl_sha256[:12])
        elif effective_mode == 'repo_parser':
            from huaxia.es_sync_fuzzy import business_es_override
            reader = business_es_override(os.environ, tester=True)
            rp_fuzzy = reader if reader is not None else build_local_fuzzy_service()
            if rp_fuzzy is not None:
                resources.callback(_close_quietly, rp_fuzzy)
            repo_driver = build_repo_parser_driver(fuzzy_service=rp_fuzzy)
            resources.callback(_close_quietly, repo_driver)

            def _close_repo_driver_fuzzy(drv=repo_driver, owned=rp_fuzzy) -> None:
                for pipe in (
                    getattr(drv, 'pipeline', None),
                    getattr(getattr(drv, 'fallback_embedded', None), 'pipeline', None),
                ):
                    fs = getattr(pipe, 'fuzzy_service', None)
                    if fs is not None and fs is not owned:
                        _close_quietly(fs)

            resources.callback(_close_repo_driver_fuzzy)
            logger.info('repo_parser_engine_ready | driver=%s dsl_sha256=%s', getattr(repo_driver, 'mode', 'embedded'), dsl_sha256[:12])
        else:
            local_executor = get_or_compile_dsl_executor(dsl_path, domain='money_market')
            logger.info('local_money_dsl_compiled | dsl=%s sha256=%s nodes=%s', dsl_path.name, dsl_sha256[:12], local_executor.compiled_nodes)

        ctx_file = context_dataset or (ROOT / 'datasets/context/cases.jsonl')
        col_file = collateral_dataset or (ROOT / 'datasets/collateral-context-20261116.jsonl')
        contract = json.loads((ROOT / 'schemas/contract.json').read_text(encoding='utf-8'))

        # 会话级并发与同会话严格串行审计器
        audit_lock = threading.Lock()
        active_sessions: set[str] = set()
        active_per_session: dict[str, int] = {}
        peak_parallel_sessions = 0
        max_intra_concurrency = 0
        intra_violations = 0
        messages_per_session: dict[str, int] = {}

        session_locks: dict[str, threading.Lock] = {}
        session_lock_refs: dict[str, int] = {}

        def _acquire_case_locks(sess_keys: list[str]) -> list:
            with audit_lock:
                locks = [session_locks.setdefault(sk, threading.Lock()) for sk in sess_keys]
                for sk in sess_keys:
                    session_lock_refs[sk] = session_lock_refs.get(sk, 0) + 1
            for lock in locks:
                lock.acquire()
            return locks

        def _enter_turn(sk: str) -> None:
            nonlocal peak_parallel_sessions, max_intra_concurrency, intra_violations
            with audit_lock:
                cur = active_per_session.get(sk, 0) + 1
                active_per_session[sk] = cur
                if cur > 1:
                    intra_violations += 1
                if cur > max_intra_concurrency:
                    max_intra_concurrency = cur
                active_sessions.add(sk)
                if len(active_sessions) > peak_parallel_sessions:
                    peak_parallel_sessions = len(active_sessions)
                messages_per_session[sk] = messages_per_session.get(sk, 0) + 1

        def _leave_turn(sk: str) -> None:
            with audit_lock:
                cur = active_per_session.get(sk, 1) - 1
                if cur <= 0:
                    active_per_session.pop(sk, None)
                    active_sessions.discard(sk)
                else:
                    active_per_session[sk] = cur

        def _state_for_engine(prev_state: dict) -> dict:
            # 资金 Kafka 编号账本只在跑批侧传递，不送进 Dify / 本地 DSL
            if isinstance(prev_state, dict) and '_repo_mq_ledger' in prev_state:
                return {k: v for k, v in prev_state.items() if k != '_repo_mq_ledger'}
            return prev_state

        from huaxia.es_sync_fuzzy import business_es_override
        mq_fuzzy_service = None
        if effective_mode in ('dify', 'local'):
            reader = business_es_override(os.environ, tester=True)
            mq_fuzzy_service = reader if reader is not None else build_local_fuzzy_service()
        if mq_fuzzy_service is not None:
            resources.callback(_close_quietly, mq_fuzzy_service)
        quota_exhausted_event = threading.Event()
        quota_error_detail: list[str] = []
        quota_lock = threading.Lock()

        def _trigger_quota_abort(exc: Exception, *, case_id: str, turn_idx: int, total_turns: int, message_id: str) -> None:
            with quota_lock:
                if not quota_error_detail:
                    quota_error_detail.append(f'{type(exc).__name__}: {str(exc)[:240]}')
                quota_exhausted_event.set()
            logger.error(
                'money_batch_quota_exhausted_abort | case=%s (%d/%d) msg=%s code=%s',
                case_id,
                turn_idx,
                total_turns,
                message_id,
                DIFY_QUOTA_EXHAUSTED,
            )

        def _attach_mq(result: dict, message: dict, prev_state: dict, ev: dict) -> None:
            # 每会话已由 session_locks 保证串行且 EsFuzzyService 线程安全，移除全局 mq_lock 释放跨会话并行度
            try:
                authoritative = ev.get('workflow_authoritative', False)
                eff_deal_rule = str(message.get('deal_condition_rule') or deal_rule or '').strip() or None
                ev['repo_mq_count'] = attach_runtime_repo_mq(
                    result, message, prev_state, None if authoritative else mq_fuzzy_service,
                    workflow_authoritative=authoritative,
                    deal_condition_rule=eff_deal_rule,
                )
            except Exception as exc:  # noqa: BLE001
                ev['repo_mq_error'] = f'{type(exc).__name__}: {str(exc)[:240]}'
                logger.warning('repo_mq_build_failed | msg=%s err=%s', message.get('message_id'), ev['repo_mq_error'])

        def _invoke_single(message: dict, states: dict, histories: dict, source: dict):
            t0 = time.perf_counter()
            scope = _scope(message)
            input_day, before, history = _case_input(message, states, histories)
            before = before or {}

            def selected_scope(after):
                if input_day != scope[2]:
                    validate_workflow_identity(message, {}, after)
                    if state_peer_conflict(message, after):
                        raise ValueError('RESPONSE_SCOPE_MISMATCH')
                    if after.get('business_date', input_day) != input_day:
                        raise ValueError('RESPONSE_DATE_MISMATCH')
                    return (*scope[:2], input_day)
                day = money_write_day(message, before, after)
                return (*scope[:2], day)

            images = available_images(source)
            image_args = {'image_paths': images} if images else {}
            if effective_mode == 'dify' and dify_client is not None:
                hist_slice = history[-16:]
                master = workflow_candidates(mq_fuzzy_service, 'money_market', message, hist_slice)
                parse_kwargs = {'state': _state_for_engine(before), 'history': hist_slice}
                if master is not None:
                    parse_kwargs['master_data'] = master
                result, proof = dify_client.parse(message, **parse_kwargs, **image_args)
                validate_workflow_identity(message, result, result.get('state') or {})
                workflow_version.check(proof)
                is_blocked = result.get('processing_status') == 'security_blocked'
                effective = effective_ocr_message(message, result)
                if is_blocked:
                    result.pop('state', None)
                else:
                    scope = selected_scope(result.get('state'))
                    prev_state = states.get(scope, {})
                    # 老版接口可只返回询价快照，不据此补造业务行或成交。
                    # 声明宽表时必须同时提供关联列，不能将缺列解释为明确空结果。
                    if 'money_rows' in result or 'money_row_links' in result:
                        validate_money_workflow_rows(result)
                    elif (not isinstance(result.get('state'), dict)
                          or not isinstance(result.get('current_results'), list)
                          or not isinstance(result.get('business_rows', []), list)
                          or not all(isinstance(row, dict) for row in result.get('business_rows', []))):
                        raise ValueError('MONEY_WORKFLOW_RESULT_INVALID')
                    if (effective is not message and mq_fuzzy_service is not None
                            and not getattr(mq_fuzzy_service, 'business_disabled', False)
                            and not money_effect_blocked(result)):
                        flags = result.get('review_flags') or []
                        prev_deals_snap = deepcopy(prev_state.get('deals') or []) if isinstance(prev_state, dict) else []
                        prev_deal_seq_snap = int(prev_state.get('deal_seq') or 0) if isinstance(prev_state, dict) else 0
                        eff_deal_rule = str(
                            effective.get('deal_condition_rule') or message.get('deal_condition_rule') or deal_rule or ''
                        ).strip() or None
                        result, resolved = enrich_authoritative_ocr_result(
                            result, message=effective, fuzzy_service=mq_fuzzy_service,
                            previous_collaterals=prev_state.get('collateral_records'),
                            prev_deals=prev_deals_snap,
                            prev_deal_seq=prev_deal_seq_snap,
                            deal_condition_rule=eff_deal_rule,
                        )
                        complete_ocr_rows(result, resolved, previous_flags=flags)
                        retain_batch_bond_lookup(result, resolved)
                elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
                used_llm_flag = (
                    proof.get('used_llm')
                    if isinstance(proof, dict) and proof.get('used_llm') is not None
                    else workflow_used_model(result, proof)
                )
                p_trace = {'fast_path': not bool(used_llm_flag)}
                ev = {
                    'workflow_run_id': proof.get('workflow_run_id'),
                    'workflow_id': proof.get('workflow_id'),
                    'used_llm': bool(used_llm_flag),
                    'total_tokens': proof.get('total_tokens'),
                    'dify_elapsed_seconds': proof.get('dify_elapsed_seconds'),
                    'elapsed_ms': elapsed_ms,
                    'attempts': proof.get('attempts', []),
                    'parser_trace': p_trace,
                    'workflow_authoritative': True,
                    'review_flags': list(result.get('review_flags') or []),
                    'business_rows': [] if is_blocked else list(result.get('business_rows') or []),
                }
                if images:
                    ev['images'] = [{k: item[k] for k in ('sha256', 'bytes', 'resized') if k in item}
                                    for item in proof.get('images') or []]
                if not is_blocked:
                    _attach_mq(result, effective, prev_state, ev)
                return result, ev, scope
            if effective_mode == 'repo_parser' and repo_driver is not None:
                local_states = {key[2]: value for key, value in states.items() if key[:2] == scope[:2]}
                rp_resp = repo_driver.parse(message, repo_parser_state(before, local_states), history[-16:], **image_args)
                elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
                res = dict(rp_resp.result)
                validate_workflow_identity(message, res, res.get('state') or {})
                response_state = getattr(rp_resp, 'state', None)
                validate_workflow_identity(message, res, response_state or {})
                is_blocked = res.get('processing_status') == 'security_blocked'
                if is_blocked:
                    res.pop('state', None)
                elif response_state is not None:
                    res['state'] = response_state
                if not is_blocked:
                    scope = selected_scope(res.get('state'))
                    retain_batch_bond_lookup(res, getattr(rp_resp, 'es_resolved', None))
                trace = dict(rp_resp.parser_trace or {'fast_path': True})
                r_flags = [f if isinstance(f, dict) else f.to_dict() for f in (rp_resp.review_flags or [])]
                ev = {
                    'workflow_run_id': f'repo-parser-{hashlib.sha1(message["message_id"].encode()).hexdigest()[:16]}',
                    'workflow_id': f"repo-parser:{trace.get('driver') or 'embedded'}:{trace.get('rule_version') or 'repo-rules-2.0'}",
                    'dify_elapsed_seconds': round(elapsed_ms / 1000.0, 4),
                    'elapsed_ms': elapsed_ms,
                    'attempts': [{'attempt': 1, 'status': 'succeeded'}],
                    'parser_trace': trace,
                    'review_flags': r_flags,
                    'business_rows': [] if is_blocked else list(rp_resp.business_rows or []),
                }
                return res, ev, scope
            assert local_executor is not None
            res, engine_tag = local_executor.execute_money_market(message, _state_for_engine(before), history[-16:])
            is_blocked = res.get('processing_status') == 'security_blocked'
            if is_blocked:
                res.pop('state', None)
            else:
                scope = selected_scope(res.get('state'))
                prev_state = states.get(scope, {})
            if not is_blocked and not res.get('deals_synced'):
                eff_deal_rule = str(message.get('deal_condition_rule') or deal_rule or '').strip() or None
                sync_repo_deals(
                    res['state'], res, message,
                    prev_deals=prev_state.get('deals') or [],
                    prev_deal_seq=prev_state.get('deal_seq') or 0,
                    deal_condition_rule=eff_deal_rule,
                )
            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
            ev = {
                'workflow_run_id': f'local-{hashlib.sha1(message["message_id"].encode()).hexdigest()[:16]}',
                'workflow_id': engine_tag,
                'dify_elapsed_seconds': round(elapsed_ms / 1000.0, 4),
                'elapsed_ms': elapsed_ms,
                'attempts': [{'attempt': 1, 'status': 'succeeded'}],
                'parser_trace': {'fast_path': True},
                'review_flags': [],
                'business_rows': [] if is_blocked else build_repo_business_rows(res, message=message, parser_trace={'fast_path': True}),
            }
            if not is_blocked:
                _attach_mq(res, message, prev_state, ev)
            return res, ev, scope

        runs_path = output_dir / 'runs.jsonl'
        partial_runs_path = output_dir / 'runs.partial.jsonl'
        partial_lock = threading.Lock()
        configured_wf_id = (dify_workflow_id or os.environ.get('DIFY_MONEY_WORKFLOW_ID') or '').strip() or None
        app_wf_id = str(dify_app_info.get('workflow_id') or '').strip() or None
        workflow_version = BatchWorkflowVersion(configured_wf_id, app_wf_id)
        profile = (build_identity_profile_from_env(os.environ, production_default_masks=True)
                   if any(k.startswith('OWN_') and v.strip() for k, v in os.environ.items()) else None)
        deal_rule = validate_deal_condition_rule(os.environ.get('REPO_DEAL_CONDITION_RULE'))
        options_digest = digest({
            'schema_version': 3, 'mode': effective_mode, 'dsl': dsl_sha256, 'contract': contract,
            'profile': profile, 'deal_rule': deal_rule,
            'business_source': digest({k: os.environ.get(k, '') for k in (
                'BUSINESS_ES_MODE', 'BUSINESS_ES_BASE_URL', 'BUSINESS_ES_INDEX', 'BUSINESS_ES_API_KEY',
                'BUSINESS_ES_TIMEOUT_SECONDS', 'BUSINESS_ES_CA_FILE', 'MASTER_DATA_SOURCE_MODE',
                'ES_SYNC_DIR', 'SYNC_DATA_DIR', 'ES_BASE_URL', 'ES_INDEX', 'ES_API_KEY',
            )}),
            'app_binding': resolved_key if effective_mode == 'dify' else None,
            'url': resolved_url if effective_mode == 'dify' else None,
            'driver': parser_identity(repo_driver), 'workflow_name': resolved_wf_name,
            'strict_workflow_name': strict_wf, 'app_name': dify_app_info.get('name'),
            'app_id': dify_app_info.get('id'), 'workflow_id': app_wf_id,
            'configured_workflow_id': configured_wf_id,
        })
        generation = uuid.uuid4().hex
        case_digests, case_sizes, case_locations, inputs = {}, {}, {}, {}
        repo_finals = []
        input_digests = {}
        for suite, path, field in (('repo_context', ctx_file, 'messages'), ('collateral_context', col_file, 'steps')):
            if suite == 'collateral_context' and (skip_collateral or not path.is_file()):
                continue
            fp = inputs[suite] = resources.enter_context(path.open('rb'))
            idx = 0
            while not limit or limit < 0 or idx < limit:
                offset = fp.tell()
                raw = fp.readline()
                if not raw:
                    break
                if not raw.strip():
                    continue
                idx += 1
                case = json.loads(raw)
                if not case[field]:
                    raise ValueError('EMPTY_MONEY_CASE')
                key = (suite, idx)
                case_locations[key] = (offset, len(raw))
                case_digests[key] = digest([suite, idx, options_digest, case])
                case_sizes[key] = len(case[field])
                if resume:
                    for turn, item in enumerate(case[field], 1):
                        msg = item if suite == 'repo_context' else item['input']
                        input_digests[key, turn] = digest(_core_message(msg, profile=profile, deal_rule=deal_rule))
                if suite == 'repo_context':
                    repo_finals.append(case.get('expected_final') if case.get('expectation_available') else None)
        repo_final_total = len(repo_finals)
        col_cases_total = len(case_digests) - repo_final_total
        provisional = effective_mode == 'dify' and not workflow_version.workflow_id
        slots = _load_saved_money_turns(
            output_dir, case_digests, case_sizes, input_digests, effective_mode, (configured_wf_id, app_wf_id),
            provisional=provisional,
        ) if resume else {}
        input_digests.clear()
        candidates = workflow_version.defer(slots, len(case_digests)) if provisional else {}
        if not resume:
            partial_runs_path.unlink(missing_ok=True)
        partial_fp = resources.enter_context(partial_runs_path.open('a+b'))
        prepare_append(partial_fp)

        def _append_partial_turn(row: dict, idx: int, offsets: list) -> None:
            meta = _money_checkpoint(row, generation, idx, case_digests[row['suite'], idx])
            with partial_lock:
                location = append_row(partial_fp, {**row, '_checkpoint': meta})
            offsets.append((location, meta['record_digest']))

        def _release_case_locks(sess_keys: list[str], locks: list[threading.Lock]) -> None:
            for lk in reversed(locks):
                lk.release()
            with audit_lock:
                for sk in sess_keys:
                    rem = session_lock_refs.get(sk, 1) - 1
                    if rem <= 0:
                        session_lock_refs.pop(sk, None)
                        session_locks.pop(sk, None)
                    else:
                        session_lock_refs[sk] = rem

        def _execute_repo_case(idx: int, case: dict) -> list:
            sess_keys = sorted({f"repo::{case['case_id']}::{m['source_account_id']}-{m['conversation_id']}" for m in case['messages']})
            locks = _acquire_case_locks(sess_keys)
            states: dict[tuple[str, str, str], dict] = {}
            views: dict[tuple[str, str, str], list[dict]] = {}
            histories: dict[tuple[str, str, str], list[dict]] = {}
            try:
                checkpoints = {cp['after_message_id']: cp['expected'] for cp in case['checkpoints']}
                offsets = []
                blocked = False

                for turn_idx, src_msg in enumerate(case['messages'], 1):
                    if quota_exhausted_event.is_set():
                        raise _BatchQuotaExhausted(DIFY_QUOTA_EXHAUSTED)
                    msg = _core_message(src_msg, profile=profile, deal_rule=deal_rule)
                    sc = _scope(msg)
                    sk = f"repo::{case['case_id']}::{msg['source_account_id']}-{msg['conversation_id']}"
                    _enter_turn(sk)
                    turn_public: dict = {}
                    try:
                        if blocked:
                            execution = 'blocked_after_failed_message'
                            ev = {'workflow_run_id': None, 'workflow_id': None, 'elapsed_ms': 0.0, 'attempts': []}
                            err_detail = 'BLOCKED_AFTER_PREVIOUS_ERROR'
                        else:
                            res, ev, sc = _invoke_single(msg, states, histories, src_msg)
                            execution = 'succeeded'
                            err_detail = None
                            is_sec_blocked = res.get('processing_status') == 'security_blocked'
                            next_state = res.pop('state', None)
                            if is_sec_blocked:
                                # 被拦截消息仅保留审计状态，不覆盖会话状态/有效业务视图，也不进入后续历史
                                next_state = None
                                turn_public = _security_blocked_audit_result(res, msg, include_collateral=False)
                            else:
                                if not rejected_reference(res):
                                    if isinstance(next_state, dict):
                                        states[sc] = next_state
                                    views[sc] = deepcopy(res.get('current_results', []))
                                    _remember_message(msg, sc, histories)
                                turn_public = res
                            del res, next_state
                    except Exception as exc:
                        if is_dify_quota_exhausted(exc):
                            _trigger_quota_abort(
                                exc,
                                case_id=case['case_id'],
                                turn_idx=turn_idx,
                                total_turns=len(case['messages']),
                                message_id=msg['message_id'],
                            )
                            raise _BatchQuotaExhausted(DIFY_QUOTA_EXHAUSTED) from exc
                        blocked = True
                        execution = 'failed'
                        turn_public = {}
                        ev = {'workflow_run_id': getattr(exc, 'run_id', None), 'workflow_id': None, 'elapsed_ms': 0.0, 'attempts': getattr(exc, 'attempts', [])}
                        err_detail = f'{type(exc).__name__}: {str(exc)[:240]}'
                    finally:
                        _leave_turn(sk)

                    actual_all = deepcopy([item for cur in views.values() for item in cur])
                    expected_cp = checkpoints.get(msg['message_id']) if case.get('expectation_available') else None
                    comp = _compare_records(expected_cp, actual_all)
                    if execution != 'succeeded':
                        comp['full_match'] = False
                        comp['reason'] = err_detail or 'EXECUTION_FAILED'

                    _append_partial_turn({
                        'suite': 'repo_context',
                        'case_id': case['case_id'],
                        'turn_index': turn_idx,
                        'total_turns': len(case['messages']),
                        'session_key': sk,
                        'scope': '|'.join(sc),
                        'message': msg,
                        'execution': execution,
                        'error': err_detail,
                        'evidence': ev,
                        'result': turn_public,
                        'expected': expected_cp,
                        'actual': actual_all,
                        'comparison': comp,
                        'gold_image_gap': bool(src_msg.get('contains_image_placeholder') and not src_msg.get('image_available')),
                    }, idx, offsets)
                    logger.info(
                        'repo_turn_done | case=%s (%d/%d) msg=%s status=%s match=%s elapsed_ms=%.1f run_id=%s',
                        case['case_id'],
                        turn_idx,
                        len(case['messages']),
                        msg['message_id'],
                        execution,
                        comp['full_match'],
                        ev.get('elapsed_ms') or 0.0,
                        ev.get('workflow_run_id'),
                    )

                return offsets
            finally:
                states.clear()
                views.clear()
                histories.clear()
                _release_case_locks(sess_keys, locks)

        def _execute_collateral_case(idx: int, case: dict) -> list:
            sess_keys = sorted({f"collateral::{case['case_id']}::{s['input']['source_account_id']}-{s['input']['conversation_id']}" for s in case['steps']})
            locks = _acquire_case_locks(sess_keys)
            states: dict[tuple[str, str, str], dict] = {}
            histories: dict[tuple[str, str, str], list[dict]] = {}
            previous_records_by_scope: dict[tuple[str, str, str], list[dict]] = {}
            try:
                known_ids: set[str] = set()
                offsets = []
                blocked = False

                for step_idx, step in enumerate(case['steps'], 1):
                    if quota_exhausted_event.is_set():
                        raise _BatchQuotaExhausted(DIFY_QUOTA_EXHAUSTED)
                    msg = _core_message(step['input'], profile=profile, deal_rule=deal_rule)
                    sc = _scope(msg)
                    sk = f"collateral::{case['case_id']}::{msg['source_account_id']}-{msg['conversation_id']}"
                    known_ids.add(msg['message_id'])
                    _enter_turn(sk)
                    try:
                        if blocked:
                            execution = 'blocked_after_failed_message'
                            err_detail = 'BLOCKED_AFTER_PREVIOUS_ERROR'
                            public = {}
                            ev = {'workflow_run_id': None, 'workflow_id': None, 'elapsed_ms': 0.0, 'attempts': []}
                            passed = False
                            mismatches = ['BLOCKED_AFTER_PREVIOUS_ERROR']
                        else:
                            res, ev, sc = _invoke_single(msg, states, histories, step['input'])
                            execution = 'succeeded'
                            err_detail = None
                            is_sec_blocked = res.get('processing_status') == 'security_blocked'
                            next_state = res.pop('state', None)
                            if is_sec_blocked:
                                # 被拦截消息仅保留审计状态，不覆盖会话状态/最近有效验券视图，也不进入后续历史
                                next_state = None
                                public = _security_blocked_audit_result(res, msg, include_collateral=True)
                                passed, mismatches = _score_collateral_step(
                                    step,
                                    public,
                                    previous_records_by_scope.get(sc, []),
                                    known_ids,
                                    contract,
                                )
                            else:
                                if not rejected_reference(res):
                                    if isinstance(next_state, dict):
                                        states[sc] = next_state
                                    _remember_message(msg, sc, histories)
                                public = res
                                passed, mismatches = _score_collateral_step(
                                    step,
                                    public,
                                    previous_records_by_scope.get(sc, []),
                                    known_ids,
                                    contract,
                                )
                                if not rejected_reference(res):
                                    previous_records_by_scope[sc] = deepcopy(public.get('collateral_results', []))
                            del res, next_state
                    except Exception as exc:
                        if is_dify_quota_exhausted(exc):
                            _trigger_quota_abort(
                                exc,
                                case_id=case['case_id'],
                                turn_idx=step_idx,
                                total_turns=len(case['steps']),
                                message_id=msg['message_id'],
                            )
                            raise _BatchQuotaExhausted(DIFY_QUOTA_EXHAUSTED) from exc
                        blocked = True
                        execution = 'failed'
                        public = {}
                        ev = {'workflow_run_id': getattr(exc, 'run_id', None), 'workflow_id': None, 'elapsed_ms': 0.0, 'attempts': getattr(exc, 'attempts', [])}
                        err_detail = f'{type(exc).__name__}: {str(exc)[:240]}'
                        passed = False
                        mismatches = [err_detail]
                    finally:
                        _leave_turn(sk)

                    _append_partial_turn({
                        'suite': 'collateral_context',
                        'case_id': case['case_id'],
                        'title': case.get('title', ''),
                        'turn_index': step_idx,
                        'total_turns': len(case['steps']),
                        'session_key': sk,
                        'scope': '|'.join(sc),
                        'message': msg,
                        'execution': execution,
                        'error': err_detail,
                        'evidence': ev,
                        'result': public,
                        'passed': passed,
                        'mismatches': mismatches,
                    }, idx, offsets)
                    logger.info(
                        'collateral_turn_done | case=%s (%d/%d) msg=%s status=%s passed=%s elapsed_ms=%.1f run_id=%s',
                        case['case_id'],
                        step_idx,
                        len(case['steps']),
                        msg['message_id'],
                        execution,
                        passed,
                        ev.get('elapsed_ms') or 0.0,
                        ev.get('workflow_run_id'),
                    )
                return offsets
            finally:
                states.clear()
                histories.clear()
                previous_records_by_scope.clear()
                _release_case_locks(sess_keys, locks)

        def _read_case(key):
            case = read_row(inputs[key[0]], case_locations[key])
            if digest([*key, options_digest, case]) != case_digests[key]:
                raise ValueError('MONEY_BATCH_INPUT_CHANGED')
            return case

        wall_t0 = time.perf_counter()
        first_pending = None
        if candidates:
            first_pending = next(k for k in case_digests if k not in candidates)
            execute = _execute_repo_case if first_pending[0] == 'repo_context' else _execute_collateral_case
            try:
                offsets = execute(first_pending[1], _read_case(first_pending))
            except _BatchQuotaExhausted:
                offsets = None
                first_pending = None
            else:
                if workflow_version.confirms(candidates):
                    slots.update(candidates)
                candidates.clear()
        resumed_cases_count = len(slots)
        resumed_turns_count = sum(len(slot['offsets']) for slot in slots.values())
        if first_pending is not None:
            slots[first_pending] = dict(generation=generation, partial=True, offsets=offsets)
        max_in_flight = max(1, max_workers * 2)
        tasks = (k for k in case_digests if k != first_pending)
        if not quota_exhausted_event.is_set():
            with ThreadPoolExecutor(max_workers=max_workers) as pool:
                in_flight: dict = {}
                try:
                    while True:
                        while len(in_flight) < max_in_flight and not quota_exhausted_event.is_set():
                            key = next(tasks, None)
                            if key is None:
                                break
                            suite, idx = key
                            case = _read_case(key)
                            fn = _execute_repo_case if suite == 'repo_context' else _execute_collateral_case
                            if key in slots:
                                msgs = case['messages'] if suite == 'repo_context' else (st['input'] for st in case['steps'])
                                prefix = 'repo' if suite == 'repo_context' else 'collateral'
                                with audit_lock:
                                    for msg in msgs:
                                        sk = f"{prefix}::{case['case_id']}::{msg['source_account_id']}-{msg['conversation_id']}"
                                        messages_per_session[sk] = messages_per_session.get(sk, 0) + 1
                                continue
                            in_flight[pool.submit(fn, idx, case)] = key
                        if not in_flight:
                            break
                        done, _ = futures_wait(in_flight, return_when=FIRST_COMPLETED)
                        for fut in done:
                            key = in_flight.pop(fut)
                            if fut.cancelled():
                                continue
                            try:
                                case_offsets = fut.result()
                            except _BatchQuotaExhausted:
                                for pending_fut in in_flight:
                                    pending_fut.cancel()
                                continue
                            slots[key] = dict(generation=generation, partial=True, offsets=case_offsets)
                        if quota_exhausted_event.is_set():
                            for pending_fut in in_flight:
                                pending_fut.cancel()
                except BaseException:
                    for fut in in_flight:
                        fut.cancel()
                    raise
    finally:
        resources.close()
        repo_driver = None
    wall_elapsed_s = round(time.perf_counter() - wall_t0, 3)

    if quota_exhausted_event.is_set():
        total_cases_all = len(case_digests)
        completed_cases_cnt = len(slots)
        total_msgs_all = sum(case_sizes.values())
        completed_msgs_cnt = sum(len(slot['offsets']) for slot in slots.values())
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
            'total_cases': total_cases_all,
            'completed_cases': completed_cases_cnt,
            'remaining_cases': max(0, total_cases_all - completed_cases_cnt),
            'total_messages': total_msgs_all,
            'succeeded_messages': completed_msgs_cnt,
            'failed_messages': 1,
            'resumed_cases': resumed_cases_count,
            'resumed_messages': resumed_turns_count,
            'wall_elapsed_seconds': wall_elapsed_s,
            'resume_hint': '--resume',
        }
        (output_dir / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
        logger.error(
            'money_batch_aborted_quota_exhausted | completed_cases=%d/%d completed_msgs=%d/%d reason=%s',
            completed_cases_cnt,
            total_cases_all,
            completed_msgs_cnt,
            total_msgs_all,
            DIFY_QUOTA_EXHAUSTED,
        )
        return summary

    col_start = _publish_money_turns(output_dir, slots, case_digests, case_sizes)
    repo_count = sum(size for (suite, _), size in case_sizes.items() if suite == 'repo_context')
    col_count = sum(case_sizes.values()) - repo_count
    slots.clear()
    case_locations.clear()
    case_sizes.clear()
    case_digests.clear()
    repo_turns = _MoneyTurns(runs_path, 0, repo_count)
    col_turns = _MoneyTurns(runs_path, col_start, col_count)
    all_turns = _MoneyTurns(runs_path, 0, repo_count + col_count)
    all_lat_ms, repo_lat_ms, col_lat_ms, llm_branch_ms, fast_branch_ms = [], [], [], [], []
    unique_run_ids = set()
    succeeded_messages = blocked_messages = 0
    repo_cp_total = repo_cp_matched = repo_final_matched = 0
    col_cases_passed = col_steps_passed = 0
    col_steps_total = len(col_turns)

    chunk_rows = _report_rows()
    frag_counter = [0]

    # 统计终态逐字段准确率（未完整执行完的会话严禁使用中断前残留状态计入匹配通过）
    annotated_field_checks = 0
    matched_field_checks = 0
    final_field_rows = _report_rows()
    case_incomplete = False
    repo_idx = 0
    for last_turn in repo_turns:
        if last_turn['expected'] is not None:
            repo_cp_total += 1
        if last_turn['comparison']['full_match'] is True:
            repo_cp_matched += 1
        case_incomplete |= last_turn['execution'] != 'succeeded'
        if last_turn['turn_index'] != last_turn['total_turns']:
            continue
        last_mid = last_turn['message']['message_id']
        final_comp = _compare_records(repo_finals[repo_idx], last_turn['actual'])
        repo_idx += 1
        if not case_incomplete and final_comp['full_match'] is True:
            repo_final_matched += 1
        for rec in final_comp['records']:
            exp = rec['expected'] or {}
            act = rec['actual'] or {}
            for fld in FIELDS:
                is_ann = fld in exp
                if not is_ann:
                    is_match = None
                elif case_incomplete:
                    is_match = False
                else:
                    is_match = rec['actual'] is not None and fld in act and exp[fld] == act[fld]
                if is_ann:
                    annotated_field_checks += 1
                    if is_match:
                        matched_field_checks += 1
                exp_val_s = json.dumps(exp.get(fld), ensure_ascii=False) if is_ann else ''
                act_val_s = json.dumps(act.get(fld), ensure_ascii=False) if fld in act else ''
                final_field_rows.append({
                    'case_id': last_turn['case_id'],
                    'record_kind': rec['kind'],
                    'expected_index': rec['expected_index'],
                    'actual_index': rec['actual_index'],
                    'field': fld,
                    'annotated': '是' if is_ann else '否',
                    'expected_value': _chunk_text(
                        exp_val_s,
                        chunks_out=chunk_rows,
                        frag_counter=frag_counter,
                        suite_name='repo_final_fields',
                        case_id=last_turn['case_id'],
                        message_id=last_mid,
                        field_name=f'expected_{fld}',
                    ),
                    'actual_value': _chunk_text(
                        act_val_s,
                        chunks_out=chunk_rows,
                        frag_counter=frag_counter,
                        suite_name='repo_final_fields',
                        case_id=last_turn['case_id'],
                        message_id=last_mid,
                        field_name=f'actual_{fld}',
                    ),
                    'match': '通过' if is_match is True else ('不匹配' if is_match is False else '未标注免评'),
                    'last_workflow_run_id': last_turn['evidence'].get('workflow_run_id') or '',
                })

        case_incomplete = False

    repo_finals.clear()
    col_case_passed = True
    repo_business_rows = _report_rows()
    repo_deal_total = 0
    repo_fast_path_turns = 0
    repo_risk_flagged_turns = 0
    for t in all_turns:
        msg = t['message']
        res = t.get('result') or {}
        ev = t.get('evidence') or {}
        if ev.get('workflow_run_id'):
            unique_run_ids.add(ev['workflow_run_id'])
        if t['execution'] == 'succeeded':
            succeeded_messages += 1
            elapsed = ev.get('elapsed_ms')
            if elapsed:
                all_lat_ms.append(elapsed)
                (repo_lat_ms if t['suite'] == 'repo_context' else col_lat_ms).append(elapsed)
            if elapsed is not None:
                (llm_branch_ms if ev.get('used_llm') is True else fast_branch_ms).append(elapsed)
        elif t['execution'] == 'blocked_after_failed_message':
            blocked_messages += 1
        if t['suite'] == 'collateral_context':
            col_steps_passed += int(bool(t['passed']))
            col_case_passed &= bool(t['passed'])
            if t['turn_index'] == t['total_turns']:
                col_cases_passed += int(col_case_passed)
                col_case_passed = True
        p_trace = ev.get('parser_trace') or {'fast_path': effective_mode != 'dify'}
        r_flags = ev.get('review_flags') or []
        if bool(p_trace.get('fast_path', True)):
            repo_fast_path_turns += 1
        if r_flags or p_trace.get('risk_flags'):
            repo_risk_flagged_turns += 1
        repo_deal_total += len(res.get('deal_results') or ())
        b_rows = ev.get('business_rows')
        if b_rows is None:
            b_rows = build_repo_business_rows(res, message=msg, parser_trace=p_trace, review_flags=r_flags)
        suite_cn = '回购多轮上下文' if t.get('suite') == 'repo_context' else '验券对券专项'
        speaker_lbl = '我方' if msg.get('message_direction') == 'sent' else '对方'
        for b_it in b_rows:
            repo_business_rows.append({
                'suite_cn': suite_cn,
                'case_id': t['case_id'],
                'turn_index': t['turn_index'],
                'speaker_role': speaker_lbl,
                'raw_text': str(msg.get('raw_text') or '')[:CELL_CHAR_LIMIT],
                **b_it,
            })

    lat_overall = _latency_stats(all_lat_ms)
    lat_repo = _latency_stats(repo_lat_ms)
    lat_col = _latency_stats(col_lat_ms)
    lat_llm = _latency_stats(llm_branch_ms)
    lat_fast = _latency_stats(fast_branch_ms)

    # 构建 Excel 多工作表报表
    wb = Workbook('华夏理财资金语料跑批解析结果')
    src_note = (
        f"执行模式: {effective_mode} | Dify应用: {dify_app_info.get('name') or '本地DSL/repo_parser'} | "
        f"DSL: dify/huaxia-context.yml (SHA256:{dsl_sha256[:16]})"
    )

    summary_sheet_rows = [
        {'category': '全局规模', 'metric': '执行引擎模式', 'value': effective_mode, 'note': resolved_url or 'dify/huaxia-context.yml 本地节点'},
        {'category': '全局规模', 'metric': '总评测会话数', 'value': repo_final_total + col_cases_total, 'note': f'多轮回购询价 {repo_final_total} 组 + 验券对券专项 {col_cases_total} 组'},
        {'category': '全局规模', 'metric': '总消息轮次数', 'value': len(all_turns), 'note': f'回购上下文 {len(repo_turns)} 条 + 验券专项 {len(col_turns)} 条'},
        {'category': '全局规模', 'metric': '唯一 workflow_run_id 数量', 'value': len(unique_run_ids), 'note': f'覆盖率 {len(unique_run_ids)}/{len(all_turns)} ({len(unique_run_ids) * 100.0 / len(all_turns):.2f}%)' if all_turns else '-'},
        {'category': '并发与串行审计', 'metric': '配置跨会话工作线程数', 'value': max_workers, 'note': '跨不同会话并行调用 Dify，同一会话互斥串行'},
        {'category': '并发与串行审计', 'metric': '实测峰值并行会话数', 'value': peak_parallel_sessions, 'note': f'独立会话总数 {len(messages_per_session)} 个'},
        {'category': '并发与串行审计', 'metric': '同会话最大并发度 / 乱序违例', 'value': f'{max_intra_concurrency} / {intra_violations}', 'note': '0 违例代表同会话严格按 m1->m2->m3 串行传递状态'},
        {'category': '耗时与吞吐', 'metric': '端到端总挂钟耗时 (s)', 'value': wall_elapsed_s, 'note': f'单消息累计串行耗时 {round(sum(all_lat_ms)/1000.0, 3)} s'},
        {'category': '耗时与吞吐', 'metric': '全量单消息平均 / P50 / P95 (ms)', 'value': f"{lat_overall['mean_ms']} / {lat_overall['p50_ms']} / {lat_overall['p95_ms']}", 'note': f"Min={lat_overall['min_ms']} ms, Max={lat_overall['max_ms']} ms"},
        {'category': '耗时与吞吐', 'metric': '大模型推理分支条数 / P50 (ms)', 'value': f"{lat_llm['count']} 条 / {lat_llm['p50_ms']} ms", 'note': f"Mean={lat_llm['mean_ms']} ms, P95={lat_llm['p95_ms']} ms"},
        {'category': '耗时与吞吐', 'metric': '快速规则沙箱分支条数 / P50 (ms)', 'value': f"{lat_fast['count']} 条 / {lat_fast['p50_ms']} ms", 'note': f"Mean={lat_fast['mean_ms']} ms, P95={lat_fast['p95_ms']} ms"},
        {'category': '全局规模', 'metric': '业务可感知解析记录数 / 独立成交记录数', 'value': f"{len(repo_business_rows)} 条 / 成交 {repo_deal_total} 笔", 'note': f'纯规则直出 {repo_fast_path_turns}/{len(all_turns)} 轮 | 冲突风险标记 {repo_risk_flagged_turns} 轮'},
        {'category': '客观准确率', 'metric': '多轮回购逐消息检查点准确率', 'value': f"{repo_cp_matched}/{repo_cp_total} ({round(repo_cp_matched*100.0/max(1, repo_cp_total), 2)}%)", 'note': '严格比对每轮 API 返回的公开 current_results 全部金标字段与状态'},
        {'category': '客观准确率', 'metric': '多轮回购会话终态完整匹配率', 'value': f"{repo_final_matched}/{repo_final_total} ({round(repo_final_matched*100.0/max(1, repo_final_total), 2)}%)", 'note': '覆盖正回购、逆回购、多户拆单、跨日昨日更正、重复投递幂等、改价改量、撤单'},
        {'category': '客观准确率', 'metric': '终态已标注业务字段级准确率', 'value': f"{matched_field_checks}/{annotated_field_checks} ({round(matched_field_checks*100.0/max(1, annotated_field_checks), 2)}%)", 'note': '逐笔逐字段（本方户/方向/期限/金额/利率/对手户/状态）严格核对'},
        {'category': '客观准确率', 'metric': '验券对券与质押折扣专项通过率', 'value': f"会话 {col_cases_passed}/{col_cases_total} ({round(col_cases_passed*100.0/max(1, col_cases_total), 2)}%) | 轮次 {col_steps_passed}/{col_steps_total}", 'note': '覆盖验券/对券/兑券、95折/打折-10/93.37/92%精度、缺图待复核与短回复关联'},
    ]
    wb.sheet(
        '跑批统计汇总',
        [
            ('category', '统计维度'),
            ('metric', '指标名称'),
            ('value', '实测数值'),
            ('note', '审计与口径说明'),
        ],
        summary_sheet_rows,
        note='华夏理财资金语料（多轮回购询价 + 验券对券质押折扣）真实 Dify 1.18 工作流跑批汇总。',
        source=src_note,
        freeze=2,
    )
    repo_biz_cols = [
        ('suite_cn', '测试集'),
        ('case_id', '会话/用例ID'),
        ('turn_index', '轮次'),
        ('speaker_role', '发言方'),
        ('raw_text', '消息原文'),
        *REPO_BUSINESS_COLUMNS,
    ]
    repo_biz_note = (
        '精简资金业务可感知解析表：仅保留意图分类(行情/询价/成交)、子意图、我方方向/回购方向、期限、'
        '我方与对手方报价(%)/报量(万)、独立成交ID(rd-... 与询价ID i-... 完全隔离)、成交量/成交利率、本方户/对手方/清算速度/押券要求、执行路径与冲突风险标记。'
    )
    wb.sheet(
        '业务可感知解析结果',
        repo_biz_cols,
        repo_business_rows or [{'suite_cn': '-', 'case_id': '-', 'turn_index': 0, 'speaker_role': '-', 'raw_text': '无业务事件', 'intent_category': '-', 'sub_intent': '-', 'our_direction': '', 'repo_direction': '', 'tenor': '', 'our_rate_pct': None, 'our_amount_wan': None, 'counter_rate_pct': None, 'counter_amount_wan': None, 'deal_id': '', 'inquiry_id': '', 'deal_amount_wan': None, 'deal_rate_pct': None, 'our_account': '', 'counterparty_name': '', 'settlement_speed': '', 'collateral_summary': '', 'fast_path_label': '', 'risk_flags_text': ''}],
        note=repo_biz_note,
        source=src_note,
        freeze=4,
    )

    repo_detail_rows = _report_rows()
    for t in repo_turns:
        msg = t['message']
        res = t['result']
        diffs = [r for r in t['comparison']['records'] if not r['match']]
        raw_res_json = json.dumps(res, ensure_ascii=False)
        inq_sum = _fmt_inquiry_summary(t['actual'])
        exp_sum = _fmt_inquiry_summary(t['expected'] or [])
        diffs_s = json.dumps(diffs, ensure_ascii=False) if diffs else ''
        repo_detail_rows.append({
            'case_id': t['case_id'],
            'turn_index': t['turn_index'],
            'message_id': msg['message_id'],
            'direction': msg['message_direction'],
            'sender_id': msg['sender_id'],
            'message_time': msg['message_time'],
            'raw_text': _chunk_text(
                str(msg['raw_text'] or ''),
                chunks_out=chunk_rows,
                frag_counter=frag_counter,
                suite_name='repo_context',
                case_id=t['case_id'],
                message_id=msg['message_id'],
                field_name='raw_text',
            ),
            'execution': t['execution'],
            'processing_status': res.get('processing_status', ''),
            'intents': ','.join(res.get('message_intents', [])),
            'inquiry_summary': _chunk_text(
                inq_sum,
                chunks_out=chunk_rows,
                frag_counter=frag_counter,
                suite_name='repo_context',
                case_id=t['case_id'],
                message_id=msg['message_id'],
                field_name='inquiry_summary',
            ),
            'expected_summary': _chunk_text(
                exp_sum,
                chunks_out=chunk_rows,
                frag_counter=frag_counter,
                suite_name='repo_context',
                case_id=t['case_id'],
                message_id=msg['message_id'],
                field_name='expected_summary',
            ),
            'checkpoint_match': '通过' if t['comparison']['full_match'] is True else ('不匹配' if t['comparison']['full_match'] is False else '无金标'),
            'differences': _chunk_text(
                diffs_s,
                chunks_out=chunk_rows,
                frag_counter=frag_counter,
                suite_name='repo_context',
                case_id=t['case_id'],
                message_id=msg['message_id'],
                field_name='differences',
            ),
            'elapsed_ms': t['evidence'].get('elapsed_ms'),
            'workflow_run_id': t['evidence'].get('workflow_run_id') or '',
            'result_json': _chunk_text(
                raw_res_json,
                chunks_out=chunk_rows,
                frag_counter=frag_counter,
                suite_name='repo_context',
                case_id=t['case_id'],
                message_id=msg['message_id'],
                field_name='result_json',
            ),
        })
    wb.sheet(
        '多轮回购逐消息解析明细',
        [
            ('case_id', '用例ID'),
            ('turn_index', '轮次'),
            ('message_id', '消息ID'),
            ('direction', '收发方向'),
            ('sender_id', '发送方'),
            ('message_time', '消息时间'),
            ('raw_text', '原始聊天语料'),
            ('execution', '执行状态'),
            ('processing_status', '业务处理状态'),
            ('intents', '识别意图'),
            ('inquiry_summary', '实际解析活跃询价单快照'),
            ('expected_summary', '独立人工金标预期快照'),
            ('checkpoint_match', '逐轮核对结论'),
            ('differences', '字段差异明细'),
            ('elapsed_ms', '端到端耗时(ms)'),
            ('workflow_run_id', 'Dify Workflow Run ID'),
            ('result_json', '完整返回JSON'),
        ],
        repo_detail_rows,
        note='仅根据每条消息 Dify 公开返回的 current_results 与独立金标逐轮比对，内部 state 不参与评分。',
        source=src_note,
        freeze=3,
    )

    wb.sheet(
        '终态逐笔逐字段核对',
        [
            ('case_id', '用例ID'),
            ('record_kind', '记录匹配类型'),
            ('expected_index', '金标笔序'),
            ('actual_index', '实际笔序'),
            ('field', '核对字段'),
            ('annotated', '金标是否标注'),
            ('expected_value', '金标预期值'),
            ('actual_value', 'Dify实际解析值'),
            ('match', '核对结论'),
            ('last_workflow_run_id', '终态Run ID'),
        ],
        final_field_rows,
        note='对 27 组多轮会话终态的每一笔回购询价逐字段核验（含本方户、借出方向、正逆回购、期限、金额、利率、对手户与状态）。',
        source=src_note,
        freeze=2,
    )

    col_detail_rows = _report_rows()
    for t in col_turns:
        msg = t['message']
        res = t['result']
        col_recs = res.get('collateral_results', [])
        col_json_s = json.dumps(col_recs, ensure_ascii=False)
        mismatches_s = '; '.join(t['mismatches'])
        col_detail_rows.append({
            'case_id': t['case_id'],
            'title': t['title'],
            'turn_index': t['turn_index'],
            'message_id': msg['message_id'],
            'direction': msg['message_direction'],
            'raw_text': _chunk_text(
                str(msg['raw_text'] or ''),
                chunks_out=chunk_rows,
                frag_counter=frag_counter,
                suite_name='collateral_context',
                case_id=t['case_id'],
                message_id=msg['message_id'],
                field_name='raw_text',
            ),
            'execution': t['execution'],
            'processing_status': res.get('processing_status', ''),
            'collateral_count': len(col_recs),
            'collateral_json': _chunk_text(
                col_json_s,
                chunks_out=chunk_rows,
                frag_counter=frag_counter,
                suite_name='collateral_context',
                case_id=t['case_id'],
                message_id=msg['message_id'],
                field_name='collateral_json',
            ),
            'passed': '通过' if t['passed'] else '不通过',
            'mismatches': _chunk_text(
                mismatches_s,
                chunks_out=chunk_rows,
                frag_counter=frag_counter,
                suite_name='collateral_context',
                case_id=t['case_id'],
                message_id=msg['message_id'],
                field_name='mismatches',
            ),
            'elapsed_ms': t['evidence'].get('elapsed_ms'),
            'workflow_run_id': t['evidence'].get('workflow_run_id') or '',
        })
    wb.sheet(
        '验券对券专项验证明细',
        [
            ('case_id', '专项用例ID'),
            ('title', '测试场景标题'),
            ('turn_index', '轮次'),
            ('message_id', '消息ID'),
            ('direction', '方向'),
            ('raw_text', '原始语料'),
            ('execution', '执行状态'),
            ('processing_status', '处理状态'),
            ('collateral_count', '公开验券记录数'),
            ('collateral_json', '验券对券与折扣解析结果JSON'),
            ('passed', '契约断言结论'),
            ('mismatches', '差异项'),
            ('elapsed_ms', '端到端耗时(ms)'),
            ('workflow_run_id', 'Dify Workflow Run ID'),
        ],
        col_detail_rows or [{'case_id': '-', 'title': '未执行验券专项', 'turn_index': 0, 'message_id': '-', 'direction': '-', 'raw_text': '-', 'execution': '-', 'processing_status': '-', 'collateral_count': 0, 'collateral_json': '[]', 'passed': '-', 'mismatches': '', 'elapsed_ms': 0.0, 'workflow_run_id': ''}],
        note='验证资金场景下验券/对券/兑券请求、逐券通过/不通过、折扣率精度（95折/打折-10/93.37/92%）、缺图待复核及跨轮「券都过了」上下文绑定。',
        source=src_note,
        freeze=2,
    )

    wb.sheet(
        '完整JSON分片',
        [
            ('fragment_id', '分片ID'),
            ('suite', '所属测试集'),
            ('case_id', '用例ID'),
            ('message_id', '消息ID'),
            ('field', '来源字段'),
            ('part', '片序'),
            ('total', '总片数'),
            ('sha256', '完整文本SHA256'),
            ('text', '无损JSON分片内容'),
        ],
        chunk_rows or [{'fragment_id': 'NONE', 'suite': '-', 'case_id': '-', 'message_id': '-', 'field': '-', 'part': 1, 'total': 1, 'sha256': '-', 'text': '本轮无超过30000字符的超长单元格'}],
        note='用于无损保存超过 Excel 单格字符上限的 JSON 内容。',
        source=src_note,
        freeze=2,
    )

    use_english_output = (os.environ.get('HUAXIA_ENGLISH_OUTPUT') or '').strip().lower() in ('1', 'true', 'yes')
    report_xlsx, xlsx_verify = publish_workbook(
        output_dir / ('money_market_message_results.xlsx' if use_english_output else '资金语料_逐消息解析结果.xlsx'),
        wb.save, lambda path: _verify_workbook_cells(path, wb),
    )

    wb_biz = Workbook('华夏理财资金业务可感知解析结果')
    wb_biz.sheet(
        '跑批统计汇总',
        [
            ('category', '统计维度'),
            ('metric', '指标名称'),
            ('value', '实测数值'),
            ('note', '审计与口径说明'),
        ],
        summary_sheet_rows,
        note=repo_biz_note,
        source=src_note,
        freeze=2,
    )
    wb_biz.sheet(
        '业务可感知解析结果',
        repo_biz_cols,
        repo_business_rows or [{'suite_cn': '-', 'case_id': '-', 'turn_index': 0, 'speaker_role': '-', 'raw_text': '无业务事件', 'intent_category': '-', 'sub_intent': '-', 'our_direction': '', 'repo_direction': '', 'tenor': '', 'our_rate_pct': None, 'our_amount_wan': None, 'counter_rate_pct': None, 'counter_amount_wan': None, 'deal_id': '', 'inquiry_id': '', 'deal_amount_wan': None, 'deal_rate_pct': None, 'our_account': '', 'counterparty_name': '', 'settlement_speed': '', 'collateral_summary': '', 'fast_path_label': '', 'risk_flags_text': ''}],
        note=repo_biz_note,
        source=src_note,
        freeze=4,
    )
    biz_report_xlsx, biz_xlsx_verify = publish_workbook(
        output_dir / ('money_market_business_results.xlsx' if use_english_output else '资金语料_业务可感知解析结果.xlsx'),
        wb_biz.save, lambda path: _verify_workbook_cells(path, wb_biz),
    )

    def _rel_or_name(p: Path) -> str:
        try:
            return p.resolve().relative_to(ROOT.resolve()).as_posix()
        except ValueError:
            return p.name

    summary = {
        'generated_at': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
        'execution_mode': effective_mode,
        'dify_base_url': resolved_url if effective_mode == 'dify' else None,
        'dify_app_name': dify_app_info.get('name') if dify_app_info else None,
        'workflow_id': workflow_version.workflow_id if effective_mode == 'dify' else None,
        'workflow_dsl': _rel_or_name(dsl_path),
        'workflow_dsl_version': '0.7.0 (Dify 1.18)',
        'workflow_sha256': dsl_sha256,
        'total_cases': repo_final_total + col_cases_total,
        'total_messages': len(all_turns),
        'succeeded_messages': succeeded_messages,
        'failed_messages': len(all_turns) - succeeded_messages,
        'blocked_messages': blocked_messages,
        'resumed_cases': resumed_cases_count,
        'resumed_messages': resumed_turns_count,
        'unique_workflow_run_ids': len(unique_run_ids),
        'wall_elapsed_seconds': wall_elapsed_s,
        'cumulative_request_seconds': round(sum(all_lat_ms) / 1000.0, 3),
        'concurrency_audit': {
            'max_workers': max_workers,
            'total_sessions': len(messages_per_session),
            'total_messages': len(all_turns),
            'peak_parallel_sessions': peak_parallel_sessions,
            'max_intra_session_concurrency': max_intra_concurrency,
            'intra_session_violations': intra_violations,
        },
        'latency_distribution': {
            'overall': lat_overall,
            'repo_context_suite': lat_repo,
            'collateral_context_suite': lat_col,
            'llm_branch': lat_llm,
            'fast_branch': lat_fast,
        },
        'accuracy_summary': {
            'repo_context_cases': repo_final_total,
            'repo_context_final_matched': repo_final_matched,
            'repo_context_final_pass_rate_pct': round(repo_final_matched * 100.0 / max(1, repo_final_total), 2),
            'repo_checkpoints_total': repo_cp_total,
            'repo_checkpoints_matched': repo_cp_matched,
            'repo_checkpoints_pass_rate_pct': round(repo_cp_matched * 100.0 / max(1, repo_cp_total), 2),
            'annotated_final_fields_total': annotated_field_checks,
            'annotated_final_fields_matched': matched_field_checks,
            'annotated_final_fields_pass_rate_pct': round(matched_field_checks * 100.0 / max(1, annotated_field_checks), 2),
            'collateral_cases_total': col_cases_total,
            'collateral_cases_passed': col_cases_passed,
            'collateral_cases_pass_rate_pct': round(col_cases_passed * 100.0 / max(1, col_cases_total), 2) if col_cases_total else 100.0,
            'collateral_turns_total': col_steps_total,
            'collateral_turns_passed': col_steps_passed,
            'collateral_turns_pass_rate_pct': round(col_steps_passed * 100.0 / max(1, col_steps_total), 2) if col_steps_total else 100.0,
        },
        'outputs': {
            'runs_jsonl': _rel_or_name(runs_path),
            'report_xlsx': _rel_or_name(report_xlsx),
            'business_report_xlsx': _rel_or_name(biz_report_xlsx),
            'batch_log': _rel_or_name(output_dir / 'money-batch.log'),
        },
        'business_summary': {
            'total_business_rows': len(repo_business_rows),
            'total_repo_deals': repo_deal_total,
            'fast_path_turns': repo_fast_path_turns,
            'risk_flagged_turns': repo_risk_flagged_turns,
        },
        'verification': {
            'report_xlsx': xlsx_verify,
            'business_report_xlsx': biz_xlsx_verify,
        },
    }
    # 按 Kafka Topic 表结构导出（每个 Topic 一张 sheet，每行一条报文）；失败不影响跑批主产物
    try:
        kafka_report = export_money_kafka_workbook(
            all_turns,
            output_dir / (KAFKA_XLSX_NAME_EN if use_english_output else KAFKA_XLSX_NAME),
            mq_source='auto',
            batch_summary=summary,
            source_label=_rel_or_name(runs_path),
        )
        summary['outputs']['kafka_topic_report_xlsx'] = _rel_or_name(Path(kafka_report['file_abs']))
        summary['verification']['kafka_topic_report_xlsx'] = kafka_report['xlsx_verification']
        summary['kafka_topic_summary'] = {
            k: kafka_report[k]
            for k in ('mq_source', 'mq_source_note', 'topic_counts', 'bond_rows', 'row_reconciliation',
                      'missing_doc_fields', 'extra_fields', 'validation_issues', 'validation_issue_rules', 'rebuild_errors')
        }
    except Exception as exc:  # noqa: BLE001
        logger.exception('kafka_topic_export_failed')
        summary['kafka_topic_summary'] = {'error': f'{type(exc).__name__}: {str(exc)[:300]}'}
    (output_dir / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
    logger.info(
        'money_batch_finished | mode=%s cases=%d msgs=%d repo_cp=%d/%d repo_final=%d/%d col=%d/%d wall_s=%.3f',
        effective_mode,
        summary['total_cases'],
        summary['total_messages'],
        repo_cp_matched,
        repo_cp_total,
        repo_final_matched,
        repo_final_total,
        col_cases_passed,
        col_cases_total,
        wall_elapsed_s,
    )
    return summary


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description='华夏理财资金语料 Dify 1.18 跨会话并发 / 同会话串行批量解析跑批工具（纯标准库）')
    parser.add_argument('--env-file', type=Path, help='可选环境变量配置文件（如 money-batch.env 或 msg_receiver.env）')
    parser.add_argument(
        '--mode',
        choices=('dify', 'repo_parser'),
        default='dify',
        help='执行模式：dify=调用已发布的资金 Dify 1.18 工作流接口（默认，已禁止本地 DSL 降级）；repo_parser=独立资金解析引擎',
    )
    parser.add_argument('--dify-base-url', help='已发布资金 Dify 1.18 应用 API 地址（含 /v1，如 http://127.0.0.1:18094/v1）')
    parser.add_argument('--dify-api-key', help='已发布资金 Dify 1.18 应用 API Key（app-...，可灵活指向任意资金工作流）')
    parser.add_argument('--dify-workflow-name', help='可选：期望核验的已发布 Dify 应用名称')
    parser.add_argument('--dify-workflow-id', help='指定已发布工作流编号。应用信息缺少编号时，续跑需指定编号才能复用历史结果')
    parser.add_argument('--strict-workflow-name', action='store_true', help='严格要求远端 Dify 应用名称与期望名称完全一致（默认仅提示不阻断）')
    parser.add_argument('--dsl-path', type=Path, help='可选：自定义本地 Dify 1.18 工作流 YAML 路径（默认 dify/huaxia-context.yml）')
    parser.add_argument('--timeout', type=int, default=None, help='单次 Dify HTTP 调用超时秒数（默认读取 DIFY_MONEY_TIMEOUT_SECONDS 或 300）')
    parser.add_argument('--workers', type=int, default=None, help='跨会话并发工作线程数（默认读取 PARSE_WORKERS 或 8；同一会话内部始终严格串行）')
    parser.add_argument('--context-dataset', type=Path, help='资金多轮上下文数据集路径（默认 datasets/context/cases.jsonl）')
    parser.add_argument('--collateral-dataset', type=Path, help='资金验券对券专项数据集路径（默认 datasets/collateral-context-20261116.jsonl）')
    parser.add_argument('--skip-collateral', action='store_true', help='跳过附加的 14 组验券对券专项测试集')
    parser.add_argument('--limit', type=int, help='可选：每个测试集仅取前 N 组会话快速冒烟验证')
    parser.add_argument('--resume', action='store_true', help='使用 runs.resume.jsonl 校验 runs.jsonl，或恢复中断检查点。仅复用输入、标注及工作流一致的完整用例')
    parser.add_argument(
        '--output-dir',
        default=str(ROOT / 'outputs/资金语料跑批结果'),
        help='输出目录路径（默认 outputs/资金语料跑批结果）',
    )
    args = parser.parse_args(argv)
    if args.env_file:
        _load_simple_env(args.env_file)
    elif (ROOT / 'money-batch.env').is_file():
        _load_simple_env(ROOT / 'money-batch.env')

    eff_workers = args.workers if args.workers is not None else int(os.environ.get('PARSE_WORKERS') or '8')
    eff_timeout = args.timeout if args.timeout is not None else int(os.environ.get('DIFY_MONEY_TIMEOUT_SECONDS') or '300')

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
        context_dataset=args.context_dataset,
        collateral_dataset=args.collateral_dataset,
        limit=args.limit,
        skip_collateral=args.skip_collateral,
        resume=args.resume,
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if summary.get('quota_exhausted'):
        print(
            f'{DIFY_QUOTA_EXHAUSTED}: 检测到 Dify 额度耗尽，已中止剩余批次，已完成进度已保留，补充额度后请加 --resume 续跑。',
            file=sys.stderr,
        )
        return 2
    return int(bool(summary.get('failed_messages')))


if __name__ == '__main__':
    raise SystemExit(main())
