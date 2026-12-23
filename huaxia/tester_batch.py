"""现券、资金各自持有独立批次。只运行解析和只读匹配，不接入交易投递或实时会话。"""

from __future__ import annotations

import hashlib
import http.client
import inspect
import itertools
import json
import logging
import os
import re
import secrets
import threading
import time
import unicodedata
import urllib.error
import zlib
from bisect import bisect_left, insort
from collections import Counter, OrderedDict, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path

from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.context_client import (
    DIFY_QUOTA_EXHAUSTED, DifyContextClient, DifyRunError, is_dify_quota_exhausted, workflow_used_model,
)
from huaxia.context_engine import validate_deal_condition_rule
from huaxia.conversation_storage import money_turn_input, money_write_day, rejected_reference
from huaxia.es_sync_fuzzy import (
    ENABLED_ENTITY_TYPES,
    ENTITY_TYPE_LABELS,
    EsFuzzyService,
    business_es_override,
    discover_sync_txt_files,
    normalize_requested_types,
    validate_es_sync_dir,
)
from huaxia.fuzzy_errors import MatchInputError, fuzzy_error_response
from huaxia.identity import build_identity_profile_from_env
from huaxia.money_fields import MONEY_DOMAIN, MONEY_LABELS, money_detail
from huaxia.money_scoring import money_compare
from huaxia.persistence import MessageIdConflictError, compute_immutable_message_sha256
from huaxia.repo_parser.fuzzy_enrichment import enrich_repo_result_with_fuzzy_entities
from huaxia.repo_parser.money_rows import project_money_rows, validate_money_workflow_rows
from huaxia.repo_parser.rules import sync_repo_deals
from huaxia.repo_parser.targets import reconcile_money_target
from huaxia.spot_reference import add_reference_risk, prepare_reference
from huaxia.workflow_candidates import workflow_candidates
from huaxia.terminal_messages import SPOT_DEAL_FIELDS, legacy_playback_message, playback_message
from huaxia.tester_batch_io import (
    FUZZY_DOMAIN,
    HEADERS,
    KEYS,
    associate,
    associate_fuzzy,
    import_fuzzy_workbook,
    import_workbook,
)
from huaxia.tester_replay import WORKFLOW_RESULT_ERRORS, workflow_error_id
from scripts.spot_eval.bank_review import adjudicate, is_bank_feedback
from scripts.spot_eval.fields import filled, message, quote_parts
from scripts.spot_eval.project import (
    bond_info_records,
    bond_match,
    convert,
    inquiry_ids,
    local_fuzzy_service,
)
from scripts.spot_eval.scoring import score_message
from scripts.spot_eval.original import business_rows, pair_details, projection_context

_LABELS = dict(zip(KEYS[4:], HEADERS[4:], strict=True))
_DEFAULT_TURN_SNAPSHOTS_MAX_BYTES = max(
    1024,
    int(os.environ.get('BATCH_TURN_SNAPSHOTS_MAX_BYTES') or (64 * 1024 * 1024)),
)
_FIELDS = {**_LABELS, 'code': '证券代码或简称'}

# 日志里可能带出凭证片段，一律脱敏；批次错误日志仅记录白名单分类与运行号，不落盘原始响应正文。
_SECRET_RE = re.compile(r'(?i)\b(app|sk)-[A-Za-z0-9_\-]{4,}|\bBearer\s+[^\s,;"\']+')
_BATCH_VALUE_CODES = frozenset({
    'workflow_blocked', 'workflow_identity', 'MONEY_WORKFLOW_RESULT_INVALID',
    'MONEY_WORKFLOW_ROWS_INVALID', 'MONEY_ROW_LINKS_MISMATCH', 'MONEY_WORKFLOW_ROWS_BLOCKED',
    'MONEY_DEAL_PROOF_INVALID',
})
_MONEY_RESULT_REASONS = {
    'result_invalid': 'result_json 不是对象',
    'result_empty': 'result_json 为空',
    'message_id_missing': '缺少 message_id',
    'message_id_mismatch': 'message_id 不匹配',
    'state_invalid': 'state_json 不是对象',
    'state_empty': 'state_json 为空',
    'conversation_id_missing': '缺少 state.conversation_id',
    'conversation_id_mismatch': 'state.conversation_id 不匹配',
}
_SAFE_DIFY_CODES = frozenset({
    'unauthorized',
    'invalid_api_key',
    'access_denied',
    'forbidden',
    'not_found',
    'bad_request',
    'invalid_param',
    'app_unavailable',
    'workflow_not_found',
    'workflow_not_published',
    'workflow_failed',
    'workflow_blocked',
    'workflow_not_succeeded',
    'workflow_request_error',
    'completion_request_error',
    'provider_not_initialize',
    'provider_quota_exceeded',
    'model_currently_not_support',
    'too_many_requests',
    'rate_limit_exceeded',
    'quota_exceeded',
    'internal_server_error',
    'bad_gateway',
    'service_unavailable',
    'gateway_timeout',
    'payload_too_large',
    'file_too_large',
    'unsupported_file_type',
    'circuit_open',
    'dify_circuit_open',
    'dify_circuit_half_open_busy',
    'dify_run_id_missing',
    'dify_invalid_response_body',
    'dify_upload_id_missing',
    'invalid_business_input',
    'timeout',
})
_BATCH_ROW_FILTERS = frozenset({'all', 'failed', 'passed', 'pending', 'skipped'})
TASK_TYPE_LABELS = {
    'spot_bond': '现券解析',
    'money_market': '资金解析',
    FUZZY_DOMAIN: '模糊匹配',
}
_ACTIVE_PHASES = ('starting', 'queued', 'running', 'degraded_running')
_TERMINAL_PHASES = ('completed', 'failed', 'stopped')
_JOB_SEQ = itertools.count(1)
_FUZZY_EMPTY_GOLD = frozenset({'', '无', '无匹配', '未匹配', 'none', 'null', '-'})


def _now_beijing_str() -> str:
    return datetime.now(timezone(timedelta(hours=8))).strftime('%Y-%m-%d %H:%M:%S')


def validate_fuzzy_options(top_k=5, entity_types=None) -> tuple[int, list[str]]:
    if isinstance(top_k, bool):
        raise BatchError(400, '结果集数量须在 1 到 10 之间。')
    if isinstance(top_k, int):
        k = top_k
    elif isinstance(top_k, str):
        raw_k = top_k.strip()
        if not re.fullmatch(r'[+-]?\d+', raw_k):
            raise BatchError(400, '结果集数量须在 1 到 10 之间。')
        k = int(raw_k)
    else:
        raise BatchError(400, '结果集数量须在 1 到 10 之间。')
    if not 1 <= k <= 10:
        raise BatchError(400, '结果集数量须在 1 到 10 之间。')

    if entity_types is None or entity_types == '':
        types_out = list(ENABLED_ENTITY_TYPES)
    elif isinstance(entity_types, str):
        raw_str = entity_types.strip()
        if not raw_str:
            types_out = list(ENABLED_ENTITY_TYPES)
        else:
            parts = [p.strip() for p in re.split(r'[,，]', raw_str) if p.strip()]
            if not parts:
                raise BatchError(400, '匹配的实体类型无效，仅支持机构、债券、资管计划、产品。')
            try:
                types_out = normalize_requested_types(parts)
            except (MatchInputError, ValueError):
                raise BatchError(400, '匹配的实体类型无效，仅支持机构、债券、资管计划、产品。') from None
    elif isinstance(entity_types, (list, tuple)):
        if len(entity_types) == 0:
            types_out = list(ENABLED_ENTITY_TYPES)
        else:
            parts = []
            has_non_empty_raw = False
            for elem in entity_types:
                if not isinstance(elem, str):
                    raise BatchError(400, '匹配的实体类型无效，仅支持机构、债券、资管计划、产品。')
                if elem.strip():
                    has_non_empty_raw = True
                for piece in re.split(r'[,，]', elem):
                    piece = piece.strip()
                    if piece:
                        parts.append(piece)
            if not parts:
                if has_non_empty_raw:
                    raise BatchError(400, '匹配的实体类型无效，仅支持机构、债券、资管计划、产品。')
                types_out = list(ENABLED_ENTITY_TYPES)
            else:
                try:
                    types_out = normalize_requested_types(parts)
                except (MatchInputError, ValueError):
                    raise BatchError(400, '匹配的实体类型无效，仅支持机构、债券、资管计划、产品。') from None
    else:
        raise BatchError(400, '匹配的实体类型无效，仅支持机构、债券、资管计划、产品。')
    return k, types_out


def format_fuzzy_matches(matches: list[dict]) -> str:
    parts: list[str] = []
    for m in matches or ():
        if not isinstance(m, dict):
            continue
        text = str(
            m.get('full_name')
            or m.get('standard_name')
            or m.get('short_name')
            or m.get('matched_value')
            or m.get('code')
            or ''
        ).strip()
        if text:
            parts.append(text)
    return ','.join(parts)


def fuzzy_hit_matches_gold(matches: list[dict], gold_text: str) -> bool:
    def _norm(s) -> str:
        return unicodedata.normalize('NFKC', str(s or '')).strip().casefold()

    clean_matches = [m for m in (matches or ()) if isinstance(m, dict)]
    g_norm = _norm(gold_text)
    if g_norm in _FUZZY_EMPTY_GOLD:
        return len(clean_matches) == 0

    candidates: set[str] = set()
    for m in clean_matches:
        for field in ('full_name', 'standard_name', 'short_name', 'code', 'matched_value', 'primary_key', 'entity_id'):
            val = _norm(m.get(field))
            if val:
                candidates.add(val)
                if field == 'code' and '.' in val:
                    bare = val.split('.', 1)[0].strip()
                    if bare:
                        candidates.add(bare)
        for list_field in ('aliases', 'codes'):
            items = m.get(list_field)
            if isinstance(items, (list, tuple)):
                for elem in items:
                    if isinstance(elem, str):
                        val = _norm(elem)
                        if val:
                            candidates.add(val)
                            if list_field == 'codes' and '.' in val:
                                bare = val.split('.', 1)[0].strip()
                                if bare:
                                    candidates.add(bare)

    if g_norm in candidates:
        return True
    for tok in re.split(r'[,，;；|]+', str(gold_text or '')):
        t_norm = _norm(tok)
        if t_norm and t_norm in candidates:
            return True
    return False


def _redact_secrets(text):
    def repl(m):
        if m.group(1):
            return m.group(1) + '-***'
        return 'Bearer ***'
    return _SECRET_RE.sub(repl, str(text or ''))


def _classify_batch_exception(exc):
    """把批次执行异常映射为白名单安全分类与运行号，禁止透传原始响应体或业务文本。"""
    raw_status = getattr(exc, 'http_status', None)
    if raw_status is None:
        raw_status = getattr(exc, 'code', None)
    http_status = (
        raw_status
        if isinstance(raw_status, int) and not isinstance(raw_status, bool) and 100 <= raw_status <= 599
        else None
    )
    raw_code = str(getattr(exc, 'dify_code', '') or '').strip().lower()
    dify_code = raw_code if raw_code in _SAFE_DIFY_CODES else ''

    raw_run_id = getattr(exc, 'run_id', None)
    if not raw_run_id and isinstance(getattr(exc, 'attempts', None), list):
        for att in reversed(exc.attempts):
            if isinstance(att, dict) and att.get('workflow_run_id'):
                raw_run_id = att['workflow_run_id']
                break
    run_id = workflow_error_id(str(raw_run_id or '').strip()) or '-'

    if http_status in (401, 403) or dify_code in ('unauthorized', 'invalid_api_key', 'access_denied', 'forbidden'):
        category = 'auth_failed'
    elif http_status == 404 or dify_code in ('not_found', 'workflow_not_found', 'workflow_not_published', 'app_unavailable'):
        category = 'workflow_unavailable'
    elif http_status == 429 or dify_code in ('too_many_requests', 'rate_limit_exceeded', 'quota_exceeded', 'provider_quota_exceeded'):
        category = 'rate_limited'
    elif http_status and 400 <= http_status < 500:
        category = 'client_error'
    elif http_status and 500 <= http_status <= 599:
        category = 'upstream_http_error'
    elif isinstance(exc, DifyRunError):
        status_tag = str(getattr(exc, 'status', '') or '').strip().lower()
        msg_code = str(exc).strip().lower()
        if status_tag == 'circuit_open' or msg_code in ('dify_circuit_open', 'dify_circuit_half_open_busy'):
            category = 'circuit_open'
        elif msg_code == 'dify_run_id_missing':
            category = 'run_id_missing'
        elif msg_code == 'dify_invalid_response_body':
            category = 'invalid_response'
        elif msg_code in _SAFE_DIFY_CODES or str(exc) in WORKFLOW_RESULT_ERRORS:
            category = msg_code
        else:
            category = 'workflow_failed'
    elif isinstance(exc, TimeoutError):
        category = 'request_timeout'
    elif isinstance(exc, ValueError) and str(exc) in _BATCH_VALUE_CODES:
        category = str(exc).lower()
    elif isinstance(exc, (http.client.HTTPException, ConnectionError, OSError)):
        category = 'network_error'
    else:
        category = 'parse_exception'

    diag_tag = ''
    if http_status:
        code_hint = {
            'workflow_not_published': '，Dify 工作流尚未发布',
            'workflow_not_found': '，Dify 工作流未初始化或不存在',
            'payload_too_large': '，输入超出工作流字段长度上限',
        }.get(dify_code, '')
        diag_tag = f'（HTTP {http_status}{(" " + dify_code) if dify_code else ""}{code_hint}）'
    elif category == 'money_deal_proof_invalid':
        diag_tag = '（MONEY_DEAL_PROOF_INVALID，成交回执不完整或与本轮账本不一致）'
    elif isinstance(exc, DifyRunError):
        field = getattr(exc, 'output_field', '')
        suffix = f'，{field}' if field in ('result_json', 'state_json') else ''
        diag_tag = f'（Dify {dify_code or category}{suffix}）'
    elif isinstance(exc, TimeoutError):
        diag_tag = '（请求超时）'
    elif isinstance(exc, ValueError) and str(exc) in _BATCH_VALUE_CODES:
        reason = _MONEY_RESULT_REASONS.get(getattr(exc, 'result_reason', ''))
        diag_tag = f'（{exc}，{reason}）' if reason else f'（{exc}）'

    return http_status, dify_code, run_id, category, diag_tag


_MONEY_LOCAL_KINDS = ('org', 'bond', 'plan', 'prod')
_MONEY_LOCAL_LOCK = threading.Lock()
_MONEY_LOCAL_CACHE = {}


def _load_money_local_service(repo):
    try:
        directory = validate_es_sync_dir(repo / 'datasets/es_sync_samples')
        found = discover_sync_txt_files(directory)
        files = []
        for kind in _MONEY_LOCAL_KINDS:
            path = found.get(kind)
            if not path or path.is_symlink() or not path.stat().st_size:
                continue
            files.append({'filename': path.name, 'content': path.read_bytes(), 'file_kind': kind})
        if not files:
            return None
        service = EsFuzzyService(preserve_existing=True, use_env_credentials=False)
        service.sync_files_payload(files, push_remote=False)
    except (OSError, ValueError):
        logging.getLogger(__name__).warning('[BATCH] money local master data load failed', exc_info=True)
        return None
    return service if any(service.counts_by_type().values()) else None


def money_local_fuzzy_service(root=None):
    """资金独立降级：一次性加载机构/债券/资管计划/产品四类本地示例，进程内单例复用（只读检索）。"""
    repo = (Path(__file__).resolve().parents[1] if root is None else Path(root)).resolve()
    key = str(repo)
    with _MONEY_LOCAL_LOCK:
        if key not in _MONEY_LOCAL_CACHE:
            _MONEY_LOCAL_CACHE[key] = _load_money_local_service(repo)
        return _MONEY_LOCAL_CACHE[key]


_QUOTA_NOTICE = '模型额度已耗尽，本批已停止，已完成的结果仍可查看。请在额度恢复后重新导入。'


class BatchError(Exception):
    """只把固定的业务提示返回给测试人员。"""

    def __init__(self, status, hint):
        super().__init__(hint)
        self.status = status


def _workflow_records(turn):
    """字段换名供现有核对器使用。没有源消息解析、价格推断或跨轮补值。"""
    engine = turn.get('engine_result') or {}
    if turn['domain'] == MONEY_DOMAIN:
        if isinstance(engine.get('money_rows'), list):
            return engine['money_rows']
        return [
            {k: row.get(label) for k, label in MONEY_LABELS.items()}
            for row in (turn.get('ui_view') or {}).get('money_rows') or []
        ]
    records = []
    for row in turn.get('business_rows') or []:
        kind = row.get('intent_category')
        rec = convert({
            **row,
            'deal_yield_pct': row.get('yield_pct'), 'deal_net_price': row.get('net_price'),
            'deal_full_price': row.get('full_price'),
        }, kind)
        if kind == '成交':
            rec.update(
                deal_id=row.get('deal_id'), agreement_no=row.get('agreement_no'), deal_price_form=row.get('deal_price_form'),
                deal_yield_pct=row.get('yield_pct'), deal_net_price=row.get('net_price'),
                deal_full_price=row.get('full_price'), deal_volume_wan=row.get('deal_volume_wan'),
                our_account=row.get('our_account_raw'), counter_account=row.get('counterparty_account_raw'),
                deal_version=row.get('deal_version'), deal_status=row.get('deal_status'),
                account_allocations_text=row.get('account_allocations_text'),
                exercise_type=row.get('exercise_type'), seller_raw=row.get('seller_raw'),
                buyer_raw=row.get('buyer_raw'),
            )
        if row.get('inquiry_id') and kind == '询价':
            rec['verified_inquiry'] = True
        if row.get('broker_name'):
            rec['broker_name'] = row['broker_name']
        if row.get('risk_flags_text'):
            rec['risk'] = row['risk_flags_text']
        records.append(rec)
    # P1-03: 补齐同消息内的只读重复回执与修订确认展示行（counts_as_deal=False），按 deal_id 去重
    analysis = engine.get('message_analysis') or {}
    if engine.get('message_intents') != ['DUPLICATE_IGNORED']:
        seen_dids = {str(r.get('deal_id')) for r in records if r.get('deal_id')}
        state_deals = {
            str(d.get('deal_id')): d
            for d in ((engine.get('state') or {}).get('deals') or ())
            if isinstance(d, dict) and d.get('deal_id')
        }
        ro_entries = []
        for rc in analysis.get('receipt_confirmations') or ():
            if isinstance(rc, dict) and rc.get('counts_as_deal') is False:
                ro_entries.append(rc)
        for rev in analysis.get('deal_revisions') or ():
            if isinstance(rev, dict) and rev.get('status') == 'confirmed' and rev.get('deal_id'):
                rdid = str(rev.get('deal_id'))
                dsnap = state_deals.get(rdid) or {}
                ro_entries.append({
                    'deal_id': rdid,
                    'original_deal_id': rdid,
                    'inquiry_id': rev.get('inquiry_id') or dsnap.get('inquiry_id'),
                    'status': 'confirmed',
                    'counts_as_deal': False,
                    'version': rev.get('version') or dsnap.get('version', 1),
                    'fields': dict(dsnap.get('fields') or {}),
                })
        for rc in ro_entries:
            did = str(rc.get('original_deal_id') or rc.get('deal_id') or '')
            if not did or did in seen_dids:
                continue
            seen_dids.add(did)
            rf = rc.get('fields') if isinstance(rc.get('fields'), dict) else {}
            row_in = {
                **rf,
                'intent_category': '成交',
                'deal_id': did,
                'deal_yield_pct': rf.get('yield_pct'),
                'deal_net_price': rf.get('net_price'),
                'deal_full_price': rf.get('full_price'),
                'deal_volume_wan': rf.get('volume_wan'),
                'counts_as_deal': False,
            }
            rec = convert(row_in, '成交')
            rec.update(
                deal_id=did,
                agreement_no=rf.get('agreement_no'),
                deal_price_form=rf.get('price_form'),
                deal_yield_pct=rf.get('yield_pct'),
                deal_net_price=rf.get('net_price'),
                deal_full_price=rf.get('full_price'),
                deal_volume_wan=rf.get('volume_wan'),
                our_account=rf.get('our_account_raw'),
                counter_account=rf.get('counterparty_account_raw'),
                deal_version=rc.get('version', 1),
                deal_status='confirmed',
                counts_as_deal=False,
                exercise_type=rf.get('exercise_type') or rf.get('exercise_flag'),
                seller_raw=rf.get('seller_raw'),
                buyer_raw=rf.get('buyer_raw'),
            )
            records.append(rec)
    return records


class ReceiverReplayParser:
    """每批在私有接收器中独立执行，页面进程不持有工作流密钥或第二套解析配置。"""

    def __init__(self, gateway, domain):
        self.gateway = gateway
        self.domain = domain
        self.local = threading.local()
        self.handle = ''
        self.timeout = 0
        self.last_messages = {}

    def begin(self, items):
        self.last_messages = {item['session']: item['mid'] for item in items}
        status, out = self.gateway.call('POST', '/v1/tester/replay', {'action': 'begin', 'domain': self.domain})
        if status != 200 or not out.get('handle'):
            raise BatchError(503, '当前业务没有可用的真实 Dify 工作流，请检查测试台工作流配置。')
        self.handle = out['handle']
        self.timeout = max(float(getattr(self.gateway, 'timeout', 0)), float(out['timeout']) + 60.0,
                           float(out.get('wait_seconds') or 0))

    def close(self):
        if self.handle:
            try:
                self.gateway.call('POST', '/v1/tester/replay', {'action': 'close', 'handle': self.handle}, timeout=10)
            except (OSError, ValueError, http.client.HTTPException):
                logging.getLogger(__name__).warning('Replay cleanup deferred to receiver expiry')

    @property
    def turn(self):
        return getattr(self.local, 'turn', None)

    @property
    def last_used_llm(self):
        return (self.turn or {}).get('used_llm')

    @property
    def last_workflow_id(self):
        return (self.turn or {}).get('workflow_id') or ''

    def __call__(self, payload):
        self.local.turn = None
        code, response = self.gateway.call(
            'POST', '/v1/tester/replay',
            {'action': 'turn', 'handle': self.handle, 'message': payload,
             'last_message': payload['message_id'].endswith('-' + self.last_messages[payload['session_id']])},
            timeout=self.timeout,
        )
        if code != 200 and response.get('error') == DIFY_QUOTA_EXHAUSTED:
            exc = BatchError(429, _QUOTA_NOTICE)
            exc.run_id = response.get('run_id') or ''
            exc.workflow_id = response.get('workflow_id') or ''
            raise exc
        if code == 409:
            if response.get('error') == 'REPLAY_MESSAGE_DUPLICATE':
                raise BatchError(409, '同一源编号的消息已受理，本批停止。请核对首次运行记录。')
            exc = BatchError(409, '工作流版本、身份配置或回放会话已变化。本批已停止，请重新导入。')
            exc.run_id = response.get('run_id') or ''
            exc.workflow_id = response.get('workflow_id') or ''
            raise exc
        if code != 200:
            reason = response.get('reason')
            if not isinstance(reason, str) or reason not in WORKFLOW_RESULT_ERRORS:
                reason = 'workflow_failed'
            exc = DifyRunError(reason, run_id=response.get('run_id'))
            exc.output_field = response.get('output_field')
            exc.workflow_id = response.get('workflow_id') or ''
            raise exc
        turn = response['turn']
        if (turn.get('domain') != self.domain or turn.get('session_id') != payload['session_id']
                or (turn.get('message') or {}).get('message_id') != payload['message_id']):
            raise ValueError('workflow_identity')
        if not turn.get('workflow_id') or not turn.get('workflow_run_id'):
            raise DifyRunError('DIFY_RUN_ID_MISSING')
        if (turn.get('engine_result') or {}).get('processing_status') == 'security_blocked':
            exc = DifyRunError('workflow_blocked', run_id=turn['workflow_run_id'])
            exc.workflow_id = turn.get('workflow_id') or ''
            raise exc
        records = _workflow_records(turn)
        self.local.turn = turn
        return records, turn['workflow_run_id']


class WorkflowParser:
    """每个批次独立持有状态（支持跨会话线程并发、同会话严格串行）。请求失败时不推进会话，也不复制标注到请求中。"""

    def __init__(self, client, workflow_id='', fuzzy_service=None, *, _owns_client=False, _owns_fuzzy_service=False):
        self.client = client
        self.workflow_id = workflow_id
        self.sessions = {}
        self.fuzzy_service = fuzzy_service
        self._owns_client = bool(_owns_client)
        self._owns_fuzzy_service = bool(_owns_fuzzy_service)
        self._state_lock = threading.Lock()
        self._tls = threading.local()
        self._last_business_rows = None
        self._last_used_llm = None
        self._last_workflow_id = ''

    def close(self):
        if self._owns_client and callable(getattr(self.client, 'close', None)):
            try:
                self.client.close()
            except Exception:
                pass
        if self._owns_fuzzy_service and callable(getattr(self.fuzzy_service, 'close', None)):
            try:
                self.fuzzy_service.close()
            except Exception:
                pass

    @property
    def last_business_rows(self):
        return getattr(self._tls, 'last_business_rows', self._last_business_rows)

    @last_business_rows.setter
    def last_business_rows(self, value):
        self._tls.last_business_rows = value
        self._last_business_rows = value

    @property
    def last_used_llm(self):
        return getattr(self._tls, 'last_used_llm', self._last_used_llm)

    @last_used_llm.setter
    def last_used_llm(self, value):
        self._tls.last_used_llm = value
        self._last_used_llm = value

    @property
    def last_workflow_id(self):
        return getattr(self._tls, 'last_workflow_id', self._last_workflow_id)

    @last_workflow_id.setter
    def last_workflow_id(self, value):
        self._tls.last_workflow_id = value
        self._last_workflow_id = value

    def __call__(self, payload, *, prior_ticket=None):
        self.last_business_rows = None
        self.last_used_llm = None
        self.last_workflow_id = ''
        if isinstance(self.fuzzy_service, _TesterBondLookup):
            self.fuzzy_service.unavailable = False
            self.fuzzy_service.match_warning = ''
        sid = payload['conversation_id']
        with self._state_lock:
            if sid not in self.sessions:
                self.sessions[sid] = ({}, deque(maxlen=16), SpotBusinessSheetBuilder(fuzzy_service=self.fuzzy_service))
            state, history, builder = self.sessions[sid]
        # 同一会话严格串行，深拷贝放在全局锁外，避免跨会话并发互相阻塞
        state_copy = deepcopy(state)
        history_list = list(history)
        if isinstance(DifyContextClient, type) and isinstance(self.client, DifyContextClient):
            # 真实工作流自行选择标的、方向和短数锚点，宿主只提供原始上下文与主数据候选。
            master = workflow_candidates(self.fuzzy_service, 'spot_bond', payload, history_list)
            result, evidence = self.client.parse(payload, state=state_copy, history=history_list, master_data=master)
            risk = None
        else:
            before, risk = prepare_reference(payload, state_copy, self.fuzzy_service, history_list, prior_ticket=prior_ticket)
            result, evidence = self.client.parse(payload, state=deepcopy(before), history=history_list)
        ev = evidence if isinstance(evidence, dict) else {}
        if self.workflow_id and ev.get('workflow_id') != self.workflow_id:
            raise BatchError(409, '解析工作流版本已变化，本批已停止，请核对配置后重新导入。')
        if not isinstance(result, dict):
            raise ValueError('workflow_identity')
        if result.get('processing_status') == 'security_blocked':
            if result.get('message_id') not in (None, payload['message_id']):
                raise ValueError('workflow_identity')
            exc = DifyRunError('workflow_blocked', run_id=ev.get('workflow_run_id'))
            exc.workflow_id = str(ev.get('workflow_id') or '')
            raise exc
        after = result.pop('state', None)
        if (not isinstance(after, dict)
                or result.get('message_id') != payload['message_id']
                or after.get('conversation_id', sid) != sid):
            raise ValueError('workflow_identity')
        add_reference_risk(result, risk)
        # 工作流已返回 business_rows（含空列表）即本轮权威结论：制表时不再另查主数据，
        # 空列表也不得按本地投影重写（与 export_spot_business_excel.projection_service 同口径）。
        workflow_rows = result.get('business_rows') if isinstance(result.get('business_rows'), list) else None
        builder.fuzzy_service = None if workflow_rows is not None else self.fuzzy_service
        records = _project(builder, payload, result, after)
        analysis = result.get('message_analysis') or {}
        has_readonly_receipts = bool(
            result.get('message_intents') != ['DUPLICATE_IGNORED']
            and (any(isinstance(rc, dict) and rc.get('counts_as_deal') is False
                     for rc in analysis.get('receipt_confirmations') or ())
                 or any(isinstance(rv, dict) and rv.get('status') == 'confirmed'
                        for rv in analysis.get('deal_revisions') or ()))
        )
        if workflow_rows == [] and not has_readonly_receipts:
            records = []
            self.last_business_rows = []
        else:
            context = projection_context(payload, result, after, inquiry_ids(result, after, sid))
            if workflow_rows == [] and not context.get('receipt_confirmations'):
                records = []
                self.last_business_rows = []
            else:
                self.last_business_rows = business_rows({'records': records, **context})
                if has_readonly_receipts:
                    if workflow_rows == []:
                        records = list(self.last_business_rows)
                    else:
                        seen_dids = {str(r.get('deal_id')) for r in records if isinstance(r, dict) and r.get('deal_id')}
                        for br in self.last_business_rows:
                            if not isinstance(br, dict) or br.get('counts_as_deal') is not False:
                                continue
                            bdid = str(br.get('deal_id') or '')
                            if bdid and bdid not in seen_dids:
                                seen_dids.add(bdid)
                                records.append(br)
        self.last_used_llm = ev.get('used_llm') if 'used_llm' in ev else workflow_used_model(result, ev)
        self.last_workflow_id = str(ev.get('workflow_id') or '')
        with self._state_lock:
            hist_entry = {k: v for k, v in payload.items() if k not in ('identity_profile', 'preceding_private_messages')}
            history.append(hist_entry)
            self.sessions[sid] = after, history, builder
        return records, ev.get('workflow_run_id', '')

    def release_session(self, sid):
        with self._state_lock:
            self.sessions.pop(sid, None)


def _project(builder, payload, result, after):
    sid = payload['conversation_id']
    ids = inquiry_ids(result, after, sid)
    tails = {
        q['quote_id']
        for q in result.get('quote_results') or []
        if q.get('quote_id') and (q.get('fields') or {}).get('has_trailing_phrase')
    }
    try:
        builder.add_message(payload, result, state=after, session_key=sid, source_kind='现券测试台批量解析')
        records = []
        for kind, rows in (
            ('行情', builder.quote_rows),
            ('询价', builder.inquiry_rows),
            ('成交', builder.deal_rows),
        ):
            for row in rows:
                rec = convert(row, kind)
                for issue in result.get('issues') or []:
                    if issue.get('source') == 'bond_identity' and issue.get('target_ref') in (
                        rec.get('inq_id'), rec.get('quote_id'), rec.get('deal_id')
                    ):
                        rec['risk'] = ' / '.join(filter(None, [issue.get('reason'), rec.get('risk')]))
                if row.get('broker_name'):
                    rec['broker_name'] = row['broker_name']
                if kind == '询价':
                    rec['verified_inquiry'] = rec.get('inq_id') in ids
                if rec.get('quote_id') in tails:
                    rec['tail'] = True
                records.append(rec)
            rows.clear()
        records.extend(rec for mid, rec in bond_info_records(builder.legacy_rows) if mid == payload['message_id'])
        return records
    finally:
        builder.quote_rows.clear()
        builder.inquiry_rows.clear()
        builder.deal_rows.clear()
        if hasattr(builder, 'receipt_rows'):
            builder.receipt_rows.clear()
        builder.coverage_rows.clear()
        builder.legacy_rows.clear()


def local_parts(item, fuzzy_service=None):
    """拆段仅生成核对参考，既不消费正式会话也不调用模型。"""
    from huaxia.spot_bond_context import process_spot_message

    parts = quote_parts(item['text'])
    if not parts:
        return None
    state, result = {}, []
    builder = SpotBusinessSheetBuilder(fuzzy_service=fuzzy_service)
    for number, text in enumerate(parts, 1):
        payload = message(
            'part-' + str(number),
            'evaluation',
            item['sender'],
            item.get('our', '本方'),
            item.get('peer', '对方'),
            item.get('direction', 'received'),
            item.get('time', ''),
            text,
            number,
        )
        snapshot = process_spot_message(payload, state)
        state = snapshot.pop('state')
        result.append({'run': None, 'records': _project(builder, payload, snapshot, state)})
    head, tail = result
    # 本方转发的头段现在只产出标的。是否有可核对的旧盘口由整句实测决定。
    kinds = ('行情', '券信息') if item.get('direction') == 'sent' else ('行情',)
    heads = [x for x in head['records'] if x['intent'] in kinds]
    if len(heads) != 1 or not any(bond_match(heads[0], x) for x in tail['records']):
        return None
    return result


class _LocalDslClient:
    """按工作流客户端约定执行包内文本节点。本地执行没有 Dify 运行号。"""

    def __init__(self, domain='spot_bond'):
        from huaxia.msg_receiver_service import get_or_compile_dsl_executor

        self.domain = domain
        path = 'dify/huaxia-context.yml' if domain == MONEY_DOMAIN else 'dify/huaxia-spot-bond-context.yml'
        try:
            self.executor = get_or_compile_dsl_executor(path, domain=domain)
        except (OSError, ValueError, SyntaxError, ImportError):
            kind = '资金' if domain == MONEY_DOMAIN else '现券'
            raise BatchError(503, f'本地{kind}工作流加载失败，请检查离线包中的 {path}。') from None

    def parse(self, payload, *, state, history):
        if self.domain == MONEY_DOMAIN:
            result, _ = self.executor.execute_money_market(payload, state, history)
            return result, {}
        result, _ = self.executor.execute_spot_bond(payload, state, history)
        return result, {}


class _FallbackEsFuzzyService(EsFuzzyService):
    """降级纯规则跑批主数据检索器：优先走测试接收器实时 ES，网关异常时无缝回退本地只读主数据。"""

    def __init__(self, gateway=None, local_service=None):
        super().__init__(use_env_credentials=False, preserve_existing=True)
        self.gateway = gateway
        self._local_service = local_service
        self._local_loaded = local_service is not None
        self._cache = OrderedDict()
        self._cache_lock = threading.Lock()
        self._gateway_dead = False

    def _get_local_service(self):
        if not self._local_loaded:
            with self._cache_lock:
                if not self._local_loaded:
                    self._local_service = money_local_fuzzy_service() or local_fuzzy_service()
                    self._local_loaded = True
        return self._local_service

    def fuzzy_match_cached(self, payload, *, respect_circuit_breaker=True):
        return self.fuzzy_match(payload)

    def fuzzy_match(self, payload):
        if not isinstance(payload, dict):
            return {'matches': []}
        text = str(payload.get('text') or '')
        types_key = tuple(sorted(payload.get('entity_types') or ()))
        size = payload.get('size', 10)
        key = (text, types_key, size)
        with self._cache_lock:
            if key in self._cache:
                self._cache.move_to_end(key)
                return deepcopy(self._cache[key])
        if self.gateway is not None and not self._gateway_dead:
            try:
                status, res = self.gateway.call('POST', '/v1/entities/fuzzy-match', {**payload, 'business_lookup': True})
                if status == 200 and isinstance(res, dict) and isinstance(res.get('matches'), list):
                    with self._cache_lock:
                        self._cache[key] = deepcopy(res)
                        self._cache.move_to_end(key)
                        if len(self._cache) > 2048:
                            self._cache.popitem(last=False)
                    return res
            except Exception:
                self._gateway_dead = True
        local_svc = self._get_local_service()
        if local_svc is not None:
            try:
                res = local_svc.fuzzy_match_cached(payload, respect_circuit_breaker=False)
                if isinstance(res, dict) and isinstance(res.get('matches'), list):
                    with self._cache_lock:
                        self._cache[key] = deepcopy(res)
                        self._cache.move_to_end(key)
                        if len(self._cache) > 2048:
                            self._cache.popitem(last=False)
                    return res
            except Exception:
                pass
        return {'matches': []}


class LocalPureRuleBatchParser:
    """Dify 不通或执行失败时的本地纯规则回放解析器（llm_enabled=False，零大模型依赖）。

    内部使用隔离的 SessionEngineHub(engine_mode='dsl', llm_enabled=False, replay_mode=True)
    执行本地编译的纯规则工作流，产出与正式回放同构的完整 turn / ui_view / records，
    不写库、不发 Kafka MQ、不推下游。
    """

    def __init__(
        self,
        domain: str,
        *,
        identity_profile=None,
        deal_condition_rule: str = '',
        gateway=None,
        fuzzy_service=None,
        started_day: str = '',
    ):
        from huaxia.msg_receiver_service import SessionEngineHub

        self.domain = domain
        self.started_day = started_day or datetime.now(timezone(timedelta(hours=8))).date().isoformat()
        self.deal_condition_rule = str(deal_condition_rule or '').strip()
        self.local = threading.local()
        self._warmup_lock = threading.Lock()
        self._session_locks: dict[str, threading.Lock] = {}
        self._warmed_sessions: set[str] = set()
        self._owns_es = False

        if isinstance(fuzzy_service, EsFuzzyService) and not isinstance(fuzzy_service, _MoneyLookup):
            es_svc = fuzzy_service
        else:
            eff_gw = gateway if gateway is not None else getattr(fuzzy_service, 'gateway', None)
            es_svc = _FallbackEsFuzzyService(gateway=eff_gw)
            self._owns_es = True
        self.fuzzy_service = es_svc
        self.hub = SessionEngineHub(
            engine_mode='dsl',
            llm_enabled=False,
            es_service=es_svc,
            start_background_workers=False,
            tester_sandbox=True,
            replay_mode=True,
        )
        if identity_profile:
            prof = dict(deepcopy(identity_profile))
            prof['persist_env'] = False
            self.hub.update_own_identity(prof)
        if domain == MONEY_DOMAIN and self.deal_condition_rule:
            self.hub.deal_condition_rule = self.deal_condition_rule

    @property
    def turn(self):
        return getattr(self.local, 'turn', None)

    @property
    def last_used_llm(self):
        return False

    @property
    def last_workflow_id(self):
        return 'local-pure-rules'

    def build_payload(self, job_id: str, item: dict) -> dict:
        key = item['mid']
        sess_key = item['session']
        if item.get('terminal'):
            msg = playback_message(item)
            msg['message_id'] = job_id + '-' + key
        else:
            msg = legacy_playback_message(item, self.started_day)
            msg.update(session_id=sess_key, message_id=job_id + '-' + key)
        if self.domain == 'spot_bond' and item.get('preceding_private_messages'):
            msg['preceding_private_messages'] = item['preceding_private_messages']
        if self.domain == MONEY_DOMAIN:
            if 'reply_mid' in item:
                msg['reply_to_message_id'] = job_id + '-' + item['reply_mid']
                if 'reply_slot' in item:
                    msg['target_ordinal'] = item['reply_slot']
            if self.deal_condition_rule:
                msg['deal_condition_rule'] = self.deal_condition_rule
        return msg

    def warmup_session(self, session_id: str, prior_payloads: list[dict]) -> None:
        with self._warmup_lock:
            if session_id in self._warmed_sessions:
                return
            sess_lock = self._session_locks.setdefault(session_id, threading.Lock())
        with sess_lock:
            with self._warmup_lock:
                if session_id in self._warmed_sessions:
                    return
                self._warmed_sessions.add(session_id)
            for payload in prior_payloads:
                self.hub.parse_message(dict(payload, domain=self.domain))

    def __call__(self, payload: dict):
        self.local.turn = None
        turn = self.hub.parse_message(dict(payload, domain=self.domain))
        turn['degraded_to_rules'] = True
        turn['used_llm'] = False
        turn['workflow_id'] = 'local-pure-rules'
        turn['workflow_run_id'] = ''
        turn['execution_engine'] = 'dsl-local-fallback'
        records = _workflow_records(turn)
        self.local.turn = turn
        return records, ''

    def close(self) -> None:
        try:
            self.hub.close()
        except Exception:
            pass
        if self._owns_es and callable(getattr(self.fuzzy_service, 'close', None)):
            try:
                self.fuzzy_service.close()
            except Exception:
                pass


def _batch_mode(domain='spot_bond'):
    common = os.environ.get('MSG_TESTER_BATCH_MODE', '').strip().lower() or 'dify'
    if domain == MONEY_DOMAIN:
        return os.environ.get('MSG_TESTER_MONEY_BATCH_MODE', '').strip().lower() or common
    return common


def _gateway_match(lookup, payload):
    """仅查询失败时保留本条首个故障。正常零命中仍可缓存，不影响解析状态。"""
    try:
        status, result = lookup.gateway.call('POST', '/v1/entities/fuzzy-match', {**payload, 'business_lookup': True})
    except Exception as exc:
        status, result = fuzzy_error_response(exc, gateway=True)
    if status == 200 and isinstance(result, dict) and isinstance(result.get('matches'), list):
        return result
    if not lookup.unavailable:
        lookup.unavailable = True
        data = result if isinstance(result, dict) else {}
        reason = {
            'ES_TIMEOUT': 'ES 匹配超时', 'ES_QUERY_FAILED': 'ES 接口报错',
            'ES_UNAVAILABLE': 'ES 不可用', 'ES_BUSY': 'ES 繁忙',
            'RECEIVER_TIMEOUT': '接收端转发超时', 'RECEIVER_UNAVAILABLE': '接收端连接失败',
            'RECEIVER_INVALID_RESPONSE': '接收端响应异常', 'RECEIVER_ERROR': '接收端返回错误',
            'FUZZY_INTERNAL_ERROR': '匹配程序异常',
            'MASTER_REFRESH_TIMEOUT': '主数据刷新超时', 'MASTER_REFRESH_FAILED': '主数据刷新失败',
        }.get(data.get('error')) if isinstance(data.get('error'), str) else None
        if not reason:
            reason = '匹配输入有误' if status == 422 else '模糊匹配服务不可用'
        rid = data.get('request_id')
        lookup.match_warning = reason + '，主数据未核实'
        if isinstance(rid, str) and re.fullmatch(r'[A-Za-z0-9._:-]{1,128}', rid):
            lookup.match_warning += ' · 请求编号 ' + rid
    return None


class _MoneyLookup(EsFuzzyService):
    """复用与测试台相同的实体消歧，仅经配置的私有端口检索，缓存限本批（线程安全）。"""

    def __init__(self, gateway):
        super().__init__(use_env_credentials=False, preserve_existing=True)
        self.gateway = gateway
        self.cache = OrderedDict()
        self.bonds = OrderedDict()
        self.bond_hits = 0
        self._cache_lock = threading.Lock()
        self._tls = threading.local()
        self._unavailable = False
        self._match_warning = ''

    @property
    def unavailable(self):
        return getattr(self._tls, 'unavailable', self._unavailable)

    @unavailable.setter
    def unavailable(self, value):
        self._tls.unavailable = bool(value)
        self._unavailable = bool(value)

    @property
    def match_warning(self):
        return getattr(self._tls, 'match_warning', self._match_warning)

    @match_warning.setter
    def match_warning(self, value):
        self._tls.match_warning = str(value or '')
        self._match_warning = str(value or '')

    def fuzzy_match_cached(self, payload, *, respect_circuit_breaker=True):
        return self.fuzzy_match(payload)

    def fuzzy_match(self, payload):
        types_key = tuple(sorted(payload.get('entity_types') or ()))
        if types_key not in (('bond',), ('plan',), ('org',), ('institution',)):
            return {'matches': []}
        key = (payload['text'], types_key, payload.get('size'))
        # 历史券单会在每轮重新校验，不能让几百只同批证券与对话全文争用较小缓存位。
        # 命中数和键数分别设限，查询失败不缓存，缓存不跨批次。
        bond = types_key == ('bond',) and len(key[0]) <= 128
        with self._cache_lock:
            cache = self.bonds if bond else self.cache
            if key in cache:
                cache.move_to_end(key)
                return deepcopy(cache[key])
        result = _gateway_match(self, payload)
        if result is None:
            return {'matches': []}
        with self._cache_lock:
            cache = self.bonds if bond else self.cache
            if bond:
                if key in cache:
                    self.bond_hits -= len(cache[key].get('matches') or ())
                entry = {'matches': deepcopy(result['matches'])}
                cache[key] = entry
                cache.move_to_end(key)
                self.bond_hits += len(entry['matches'])
                while len(cache) > 2048 or (self.bond_hits > 4096 and len(cache) > 1):
                    _, expired = cache.popitem(last=False)
                    self.bond_hits = max(0, self.bond_hits - len(expired.get('matches') or ()))
            else:
                cache[key] = deepcopy(result)
                cache.move_to_end(key)
                if len(cache) > 512:
                    cache.popitem(last=False)
        return result


class MoneyWorkflowParser:
    """按案例和业务日隔离资金状态（支持跨会话线程并发、同会话严格串行）。解析、校验与投影均成功后才推进上下文。"""

    def __init__(self, client, workflow_id='', fuzzy_service=None, *, _owns_client=False, _owns_fuzzy_service=False):
        self.client = client
        self.workflow_id = workflow_id
        self.sessions = {}
        self.fuzzy_service = fuzzy_service
        self._owns_client = bool(_owns_client)
        self._owns_fuzzy_service = bool(_owns_fuzzy_service)
        self.day = datetime.now(timezone(timedelta(hours=8))).date().isoformat()
        self.price_memory = {}
        self.session_days = {}
        self.receipts = {}
        self._state_lock = threading.Lock()
        self._tls = threading.local()
        self._last_used_llm = None
        self._last_workflow_id = ''

    def close(self):
        if self._owns_client and callable(getattr(self.client, 'close', None)):
            try:
                self.client.close()
            except Exception:
                pass
        if self._owns_fuzzy_service and callable(getattr(self.fuzzy_service, 'close', None)):
            try:
                self.fuzzy_service.close()
            except Exception:
                pass

    @property
    def last_used_llm(self):
        return getattr(self._tls, 'last_used_llm', self._last_used_llm)

    @last_used_llm.setter
    def last_used_llm(self, value):
        self._tls.last_used_llm = value
        self._last_used_llm = value

    @property
    def last_workflow_id(self):
        return getattr(self._tls, 'last_workflow_id', self._last_workflow_id)

    @last_workflow_id.setter
    def last_workflow_id(self, value):
        self._tls.last_workflow_id = value
        self._last_workflow_id = value

    def __call__(self, payload):
        self.last_used_llm = None
        self.last_workflow_id = ''
        if isinstance(self.fuzzy_service, _MoneyLookup):
            self.fuzzy_service.unavailable = False
            self.fuzzy_service.match_warning = ''
        if not isinstance(payload.get('message_id'), str) or not payload['message_id'].strip():
            # 在读取历史和发起远端请求前拒收无幂等键的消息，保留本批上一轮状态。
            raise DifyRunError('MESSAGE_ID_REQUIRED')
        # 资金引擎需要完整时间。仅在请求副本补足批次日期，预览和导出不引入虚构时间。
        stamp = payload['message_time']
        if 'T' not in stamp:
            stamp = self.day + 'T' + (stamp or '00:00:00+08:00')
        msg = {**payload, 'message_time': stamp}
        validate_deal_condition_rule(msg.get('deal_condition_rule'))
        sid = msg['conversation_id']
        digest = compute_immutable_message_sha256(msg)
        with self._state_lock:
            receipt = self.receipts.get(sid, {}).get(msg['message_id'])
            buckets = {day: self.sessions[sid, day] for day in self.session_days.get(sid, ())}
        if receipt is not None:
            previous_digest, rows, run_id, used_llm, workflow_id = receipt
            if previous_digest != digest:
                raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
            self.last_used_llm, self.last_workflow_id = used_llm, workflow_id
            return deepcopy(rows), run_id
        # 同会话严格串行，深拷贝放在全局锁外，降低跨会话锁竞争
        states = {day: pair[0] for day, pair in buckets.items()}
        histories = {day: pair[1] for day, pair in buckets.items()}
        _, before_copy, history_copy = money_turn_input(msg, states, histories)
        before_copy = before_copy or {}
        authoritative = isinstance(DifyContextClient, type) and isinstance(self.client, DifyContextClient)
        if authoritative:
            master = workflow_candidates(self.fuzzy_service, MONEY_DOMAIN, msg, history_copy)
            result, evidence = self.client.parse(msg, state=before_copy, history=history_copy, master_data=master)
        else:
            result, evidence = self.client.parse(msg, state=before_copy, history=history_copy)
        ev = evidence if isinstance(evidence, dict) else {}

        def rejected(error, reason=''):
            error.run_id = workflow_error_id(ev.get('workflow_run_id'))
            error.workflow_id = workflow_error_id(ev.get('workflow_id'))
            error.result_reason = reason
            return error

        def invalid(reason):
            return rejected(ValueError('MONEY_WORKFLOW_RESULT_INVALID'), reason)

        if self.workflow_id and ev.get('workflow_id') != self.workflow_id:
            raise rejected(BatchError(409, '资金工作流版本已变化，本批已停止，请核对配置后重新导入。'))
        if not isinstance(result, dict):
            raise invalid('result_invalid')
        mid = result.get('message_id')
        if result.get('processing_status') == 'security_blocked':
            if mid not in (None, msg['message_id']):
                raise invalid('message_id_mismatch')
            raise rejected(DifyRunError('workflow_blocked'))
        if not mid:
            # 客户端会将 state_json 放回 result，不能把这个字段当作非空结果的凭据。
            raise invalid('result_empty' if not result or result.keys() == {'state'} else 'message_id_missing')
        if mid != msg['message_id']:
            raise invalid('message_id_mismatch')
        state = result.get('state')
        if not isinstance(state, dict):
            raise invalid('state_invalid')
        # 旧版非权威客户端允许省略会话号。正式工作流不能用请求会话号填补缺失的返回值。
        if authoritative and not state:
            raise invalid('state_empty')
        if authoritative or 'conversation_id' in state:
            if not state.get('conversation_id'):
                raise invalid('conversation_id_missing')
            if state['conversation_id'] != sid:
                raise invalid('conversation_id_mismatch')
        try:
            day = money_write_day(msg, before_copy, state)
        except ValueError as exc:
            raise invalid('state_invalid') from exc
        key = (sid, day)
        before_copy = deepcopy(states.get(day) or {})
        with self._state_lock:
            memory_ref = self.price_memory.get(key, {})
        memory_copy = deepcopy(memory_ref)
        if authoritative:
            # 已签发的资金工作流自行完成归属、成交及投影，宿主不能再用本地数据重判。
            try:
                validate_money_workflow_rows(result)
            except RuntimeError as exc:
                raise rejected(ValueError(str(exc) or 'MONEY_WORKFLOW_RESULT_INVALID')) from exc
            rows = result['money_rows']
        else:
            if not isinstance(self.client, _LocalDslClient) and not result.get('targets_reconciled'):
                result = reconcile_money_target(msg, before_copy, result)
            prior = dict(prev_deals=deepcopy(before_copy.get('deals') or []), prev_deal_seq=before_copy.get('deal_seq') or 0)
            deal_rule = str(msg.get('deal_condition_rule') or '').strip() or None
            if not result.get('deals_synced'):
                sync_repo_deals(result['state'], result, msg, deal_condition_rule=deal_rule, **prior)
            resolved = None
            if self.fuzzy_service is not None:
                result, resolved = enrich_repo_result_with_fuzzy_entities(
                    result, message=msg, fuzzy_service=self.fuzzy_service,
                    previous_collaterals=before_copy.get('collateral_records'),
                    deal_condition_rule=deal_rule, **prior)
            rows = project_money_rows(msg, result, es_resolved=resolved, fuzzy_service=self.fuzzy_service,
                                      price_memory=memory_copy)
        self.last_used_llm = ev.get('used_llm') if 'used_llm' in ev else workflow_used_model(result, ev)
        self.last_workflow_id = str(ev.get('workflow_id') or '')
        receipt = digest, deepcopy(rows), ev.get('workflow_run_id', ''), self.last_used_llm, self.last_workflow_id
        with self._state_lock:
            self.receipts.setdefault(sid, {})[msg['message_id']] = receipt
            if not rejected_reference(result):
                self.price_memory[key] = memory_copy
                self.session_days.setdefault(sid, set()).add(day)
                _, cur_hist = self.sessions.get(key, ({}, deque(maxlen=16)))
                hist_entry = {k: v for k, v in msg.items() if k not in ('identity_profile', 'preceding_private_messages')}
                cur_hist.append(hist_entry)
                self.sessions[key] = result['state'], cur_hist
        return rows, ev.get('workflow_run_id', '')

    def release_session(self, sid):
        with self._state_lock:
            for k in [k for k in self.sessions if k[0] == sid]:
                self.sessions.pop(k, None)
            for k in [k for k in self.price_memory if k[0] == sid]:
                self.price_memory.pop(k, None)
            self.session_days.pop(sid, None)
            self.receipts.pop(sid, None)


class _TesterBondLookup:
    """与同机测试台共用证券索引。仅传券码或名称，缓存限本批次（线程安全）。"""

    def __init__(self, gateway):
        self.gateway = gateway
        self.cache = OrderedDict()
        self._cache_lock = threading.Lock()
        self._tls = threading.local()
        self._unavailable = False
        self._match_warning = ''

    @property
    def unavailable(self):
        return getattr(self._tls, 'unavailable', self._unavailable)

    @unavailable.setter
    def unavailable(self, value):
        self._tls.unavailable = bool(value)
        self._unavailable = bool(value)

    @property
    def match_warning(self):
        return getattr(self._tls, 'match_warning', self._match_warning)

    @match_warning.setter
    def match_warning(self, value):
        self._tls.match_warning = str(value or '')
        self._match_warning = str(value or '')

    def fuzzy_match_cached(self, request, *, respect_circuit_breaker=True):
        return self.fuzzy_match(request)

    def fuzzy_match(self, request):
        text = request['text']
        types = tuple(request.get('entity_types') or ['bond'])
        # 对手机构槽位只查 org；旧调用方的 'institution' 是同义别名。
        if types == ('institution',):
            types = ('org',)
        if types not in (('bond',), ('plan',), ('org',)):
            return {'matches': []}
        key = (text, types, request.get('size', 100))
        with self._cache_lock:
            if key in self.cache:
                self.cache.move_to_end(key)
                return deepcopy(self.cache[key])
        answer = _gateway_match(self, {'text': text, 'entity_types': list(types), 'size': key[2]})
        if answer is None:
            return {'matches': []}
        result = {'matches': answer.get('matches', [])}
        with self._cache_lock:
            self.cache[key] = deepcopy(result)
            self.cache.move_to_end(key)
            if len(self.cache) > 2048:
                self.cache.popitem(last=False)
        return result


def _standalone_timeout(domain):
    key = 'DIFY_MONEY_TIMEOUT_SECONDS' if domain == MONEY_DOMAIN else 'DIFY_SPOT_BOND_TIMEOUT_SECONDS'
    try:
        timeout = int(os.environ.get(key) or 300)
    except ValueError:
        timeout = 0
    if timeout <= 0:
        raise BatchError(503, f'{key} 必须为正整数。')
    return timeout


def _probe_gateway_replay(gateway) -> bool:
    """测试后端若尚未同步 supports_replay（例如切换引擎或初次请求），先轻探一次 GET /v1/identity/config。"""
    if gateway is None:
        return False
    if getattr(gateway, 'supports_replay', False) is True:
        return True
    can_probe = callable(getattr(gateway, 'call', None)) and (
        getattr(gateway, 'private_test_backend', False) is True
        or isinstance(getattr(gateway, 'base_url', None), str)
    )
    if can_probe:
        try:
            call_fn = gateway.call
            if 'timeout' in inspect.signature(call_fn).parameters:
                call_fn('GET', '/v1/identity/config', timeout=3.0)
            else:
                call_fn('GET', '/v1/identity/config')
        except Exception:
            pass
    return getattr(gateway, 'supports_replay', False) is True


def _configured_standalone_fuzzy_service(domain):
    """独立 Dify 跑批主数据源：禁止在已配 ES_BASE_URL / db_direct / db_schedule / ES_SYNC_DIR 时静默回落示例 TXT。"""
    reader = business_es_override(os.environ, tester=True)
    if reader is not None:
        return reader, True
    es_url = (os.environ.get('ES_BASE_URL') or '').strip()
    source_mode = (os.environ.get('MASTER_DATA_SOURCE_MODE') or '').strip().lower()
    raw_sync_dir = (os.environ.get('ES_SYNC_DIR') or os.environ.get('SYNC_DATA_DIR') or '').strip()
    has_master_db = any(
        (os.environ.get(k) or '').strip()
        for k in ('MASTER_DB_HOST', 'MASTER_DB_SQLITE_PATH', 'MASTER_DB_DATABASE', 'MASTER_DB_SERVICE_NAME', 'MASTER_DB_SID')
    )
    if es_url or source_mode in ('db_direct', 'db_schedule') or has_master_db:
        from huaxia.master_db_source import MasterDataDbSource

        root = Path(__file__).resolve().parents[1]
        schema_p = root / 'deploy' / 'intranet' / 'runtime' / 'entity_index.json'
        es_index = (os.environ.get('ES_INDEX') or 'huaxia_entity_master').strip()
        es_api_key = (os.environ.get('ES_API_KEY') or '').strip() or None
        try:
            es_timeout = int(os.environ.get('ES_TIMEOUT_SECONDS') or '10')
        except ValueError:
            es_timeout = 10
        eff_source_mode = source_mode or ('db_direct' if has_master_db and not es_url else 'file_schedule')
        db_source = MasterDataDbSource.from_env() if eff_source_mode in ('db_direct', 'db_schedule') else None
        sync_dir = (
            (Path(raw_sync_dir) if Path(raw_sync_dir).is_absolute() else (root / raw_sync_dir))
            if raw_sync_dir and not es_url and eff_source_mode == 'file_schedule'
            else None
        )
        return EsFuzzyService(
            es_base_url=es_url or None,
            es_index=es_index,
            es_api_key=es_api_key,
            es_timeout=es_timeout,
            ca_file=(os.environ.get('HTTP_CA_FILE') or '').strip() or None,
            sync_dir=sync_dir,
            index_schema_path=schema_p if schema_p.is_file() else None,
            source_mode=eff_source_mode,
            db_source=db_source,
            preserve_existing=True,
            use_env_credentials=bool(es_url),
        ), True
    if raw_sync_dir:
        root = Path(__file__).resolve().parents[1]
        sync_dir = Path(raw_sync_dir) if Path(raw_sync_dir).is_absolute() else (root / raw_sync_dir)
        svc = EsFuzzyService(sync_dir=sync_dir, preserve_existing=True, use_env_credentials=False)
        try:
            if (svc.status_snapshot().get('total_documents') or 0) == 0 and sync_dir.is_dir():
                svc.sync_from_directory(push_remote=False)
        except Exception:
            svc.close()
            raise
        return svc, True
    svc = money_local_fuzzy_service() if domain == MONEY_DOMAIN else local_fuzzy_service()
    return svc, False


_FUZZY_GATEWAY_ERROR_REASONS = {
    'ES_TIMEOUT': 'ES 匹配超时',
    'ES_QUERY_FAILED': 'ES 接口报错',
    'ES_UNAVAILABLE': 'ES 不可用',
    'ES_BUSY': 'ES 繁忙',
    'RECEIVER_TIMEOUT': '接收端转发超时',
    'RECEIVER_UNAVAILABLE': '接收端连接失败',
    'RECEIVER_INVALID_RESPONSE': '接收端响应异常',
    'RECEIVER_ERROR': '接收端返回错误',
    'FUZZY_INTERNAL_ERROR': '匹配程序异常',
    'MASTER_REFRESH_TIMEOUT': '主数据刷新超时',
    'MASTER_REFRESH_FAILED': '主数据刷新失败',
}


def _safe_fuzzy_error_message(status, result) -> str:
    data = result if isinstance(result, dict) else {}
    reason = _FUZZY_GATEWAY_ERROR_REASONS.get(data.get('error')) if isinstance(data.get('error'), str) else None
    if not reason:
        reason = '匹配输入有误' if status == 422 else '模糊匹配服务不可用'
    rid = data.get('request_id')
    if isinstance(rid, str) and re.fullmatch(r'[A-Za-z0-9._:-]{1,128}', rid):
        reason += ' · 请求编号 ' + rid
    return reason


class GatewayFuzzyBatchParser:
    """经测试台网关调用 /v1/entities/fuzzy-match 的模糊匹配跑批执行器。"""

    def __init__(self, gateway, *, top_k=5, entity_types=None):
        self.gateway = gateway
        self.top_k, self.entity_types = validate_fuzzy_options(top_k, entity_types)

    def close(self):
        return None

    def __call__(self, text: str) -> dict:
        payload = {
            'text': str(text or ''),
            'size': self.top_k,
            'entity_types': list(self.entity_types),
        }
        try:
            status, result = self.gateway.call('POST', '/v1/entities/fuzzy-match', payload)
        except Exception as exc:
            status, result = fuzzy_error_response(exc, gateway=True)
        if status == 200 and isinstance(result, dict) and isinstance(result.get('matches'), list):
            matches = list(result['matches'])[:self.top_k]
            out = dict(result)
            out['matches'] = matches
            out['match_count'] = len(matches)
            return out
        raise RuntimeError(_safe_fuzzy_error_message(status, result))


class LocalFuzzyBatchParser:
    """直接调用本地/独立 EsFuzzyService 的模糊匹配跑批执行器。"""

    def __init__(self, fuzzy_service, *, top_k=5, entity_types=None, owns_service=False):
        self.fuzzy_service = fuzzy_service
        self.top_k, self.entity_types = validate_fuzzy_options(top_k, entity_types)
        self._owns_service = bool(owns_service)
        self._owns_fuzzy_service = bool(owns_service)

    def close(self):
        if self._owns_service and callable(getattr(self.fuzzy_service, 'close', None)):
            try:
                self.fuzzy_service.close()
            except Exception:
                pass

    def __call__(self, text: str) -> dict:
        if self.fuzzy_service is None:
            raise RuntimeError('模糊匹配服务不可用')
        payload = {
            'text': str(text or ''),
            'size': self.top_k,
            'entity_types': list(self.entity_types),
        }
        try:
            result = self.fuzzy_service.fuzzy_match_cached(payload, respect_circuit_breaker=True)
        except Exception as exc:
            status, err_body = fuzzy_error_response(exc)
            raise RuntimeError(_safe_fuzzy_error_message(status, err_body)) from None
        if not isinstance(result, dict) or not isinstance(result.get('matches'), list):
            raise RuntimeError('模糊匹配服务返回异常')
        matches = list(result['matches'])[:self.top_k]
        out = dict(result)
        out['matches'] = matches
        out['match_count'] = len(matches)
        return out


def configured_fuzzy_parser(*, tester_gateway=None, top_k=5, entity_types=None):
    k, types = validate_fuzzy_options(top_k, entity_types)
    if tester_gateway is not None:
        return GatewayFuzzyBatchParser(tester_gateway, top_k=k, entity_types=types)
    svc, owns = _configured_standalone_fuzzy_service('spot_bond')
    if svc is None or getattr(svc, 'business_disabled', False):
        if owns and svc is not None and callable(getattr(svc, 'close', None)):
            try:
                svc.close()
            except Exception:
                pass
        svc = money_local_fuzzy_service()
        owns = False
    if svc is None:
        raise BatchError(503, '当前没有可用的模糊匹配主数据服务，请先检查 ES 或主数据配置。')
    return LocalFuzzyBatchParser(svc, top_k=k, entity_types=types, owns_service=owns)


def configured_parser(*, tester_gateway=None, domain='spot_bond'):
    """部署在私有测试端时始终走与模拟及联网相同的接收器。独立开发工具兼容显式 HTTP 客户端。"""
    # 新版接收器会在读取测试配置时声明共享回放能力。旧版带独立地址的工具仅兼容旧表。
    if _probe_gateway_replay(tester_gateway):
        return ReceiverReplayParser(tester_gateway, domain)
    if getattr(tester_gateway, 'private_test_backend', False) is True and domain in (MONEY_DOMAIN, 'spot_bond'):
        url_key = 'MSG_TESTER_MONEY_BATCH_DIFY_URL' if domain == MONEY_DOMAIN else 'MSG_TESTER_BATCH_DIFY_URL'
        if not os.environ.get(url_key, '').strip():
            raise BatchError(
                503,
                '测试接收器内部通道（18185）未就绪或尚未配置已发布的 Dify 工作流，请检查 18181/18185 服务状态与工作流配置。',
            )
    if domain == MONEY_DOMAIN:
        mode = _batch_mode(domain)
        if mode != 'dify':
            raise BatchError(503, '资金跑批测试必须使用真实 Dify 工作流（已禁止本地 dsl 模式），请配置资金跑批 Dify 地址和密钥文件。')
        url = os.environ.get('MSG_TESTER_MONEY_BATCH_DIFY_URL', '').strip()
        key_file = os.environ.get('MSG_TESTER_MONEY_BATCH_KEY_FILE', '').strip()
        api_key = os.environ.get('MSG_TESTER_MONEY_BATCH_API_KEY', '').strip()
        workflow_id = os.environ.get('MSG_TESTER_MONEY_BATCH_WORKFLOW_ID', '').strip()
        if not url or (not api_key and (not key_file or not Path(key_file).is_file())):
            raise BatchError(503, '请配置资金跑批专用的 Dify 地址和密钥文件。')
        timeout = _standalone_timeout(domain)
        try:
            client = (
                DifyContextClient(url, api_key=api_key, timeout=timeout, require_run_id=True)
                if api_key
                else DifyContextClient(url, key_file, timeout=timeout, require_run_id=True)
            )
        except (OSError, ValueError):
            raise BatchError(503, '资金跑批密钥文件不可读或为空。') from None
        if tester_gateway:
            entities, owns_entities = _MoneyLookup(tester_gateway), True
        else:
            entities, owns_entities = _configured_standalone_fuzzy_service(domain)
        return MoneyWorkflowParser(client, workflow_id, entities, _owns_client=True, _owns_fuzzy_service=owns_entities)
    if domain != 'spot_bond':
        raise BatchError(400, '跑批类型无效。')

    def securities():
        if tester_gateway:
            return _TesterBondLookup(tester_gateway), False
        return _configured_standalone_fuzzy_service(domain)

    mode = _batch_mode()
    if mode != 'dify':
        raise BatchError(503, '现券跑批测试必须使用真实 Dify 工作流（已禁止本地 dsl 模式），请配置跑批 Dify 地址和密钥文件。')
    url = os.environ.get('MSG_TESTER_BATCH_DIFY_URL', '').strip()
    key_file = os.environ.get('MSG_TESTER_BATCH_KEY_FILE', '').strip()
    api_key = os.environ.get('MSG_TESTER_BATCH_API_KEY', '').strip()
    if not url or (not api_key and (not key_file or not Path(key_file).is_file())):
        raise BatchError(503, '未配置跑批专用的 Dify 地址和密钥文件，请检查测试服务配置。')
    timeout = _standalone_timeout(domain)
    try:
        client = (
            DifyContextClient(url, api_key=api_key, timeout=timeout, require_run_id=True)
            if api_key
            else DifyContextClient(url, key_file, timeout=timeout, require_run_id=True)
        )
    except (OSError, ValueError):
        raise BatchError(503, '现券跑批密钥文件不可读或为空。') from None
    entities, owns_entities = securities()
    return WorkflowParser(
        client,
        os.environ.get('MSG_TESTER_BATCH_WORKFLOW_ID', '').strip(),
        entities,
        _owns_client=True,
        _owns_fuzzy_service=owns_entities,
    )


def _fields(record):
    if not record:
        return {}
    result = {name: record.get(key) for key, name in _LABELS.items()}
    if 'deal_version' in record:
        result.update({name: record[key] for key, name in SPOT_DEAL_FIELDS.items() if key in record})
    if record.get('broker_name'):
        result['经纪商'] = record['broker_name']
    if record.get('risk'):
        result['风险标记'] = record['risk']
    return result


def _compare(item, gold, records, fuzzy_service=None, *, allow_local_parts=True):
    check = {k: item[k] for k in ('mid', 'tab', 'text', 'direction')}
    check['gold'] = gold
    review = {f'{item["mid"]}/{i}': g['reason'] for i, g in enumerate(gold, 1) if filled(g.get('reason'))}
    parts = local_parts(item, fuzzy_service) if allow_local_parts and records and any(g.get('intent') == '行情' for g in gold) else None
    # 行方口径另取包含上下文的整句业务快照，不使用拆段补测或逐档候选。
    scored = score_message(check, {'records': records}, parts=parts, review=review, include_bank=False)
    return [
        {
            'status': q['status'],
            'gold': _fields(q['gold']),
            'actual': {} if (q['actual'] or {}).get('split') else _fields(q['actual']),
            'used': _fields(q['used']),
            'bad': [_FIELDS[k] for k in q['bad']],
            'source': ('本地规则 · ' if (q['actual'] or {}).get('split') else '') + q['source'],
            'reason': q['reason'],
            **({'bank_feedback': q['gold']['bank_feedback']} if 'bank_feedback' in (q['gold'] or {}) else {}),
        }
        for q in scored
        if q['gold'] or q['actual']
    ]


def _plain(records, *, missing=False, fields=_fields):
    return [
        {
            'status': 'unparsed' if missing else 'raw',
            'gold': fields(record) if missing else {},
            'actual': {} if missing else fields(record),
            'used': {},
            'bad': [],
            'source': '',
            'reason': record.get('reason', ''),
            **({'bank_feedback': record['bank_feedback']} if missing and 'bank_feedback' in record else {}),
        }
        for record in records
    ]


def _mark(row, details, totals):
    statuses = Counter(x['status'] for x in details)
    passed, failed = statuses['passed'], statuses['failed']
    totals.update(graded=passed + failed, passed=passed, failed_details=failed, excluded=statuses['excluded'])
    if passed + failed:
        row['verdict'] = 'fail' if failed else 'pass'
        totals.update(graded_messages=1, passed_messages=int(not failed))
    else:
        # 已关联但未填业务字段仍属于已关联范围，不因没有计分项打乱执行顺序。
        row['verdict'] = 'excluded'


def _count_original(totals, gold, records, *, failed=False):
    """原消息口径单独统计。存疑仍比较，明确错标不影响同消息其余有效档。"""
    marked = []
    for entry in gold:
        reason = str(entry.get('reason') or '').strip()
        if reason.startswith(('明确错标', '标注错误', '确认错标', '已确认标注错误')):
            continue
        g = dict(entry)
        if g.get('intent') == '成交' and filled(g.get('own_qty')) and not filled(g.get('deal_qty')):
            g['deal_qty'] = g.pop('own_qty')
        marked.append(g)
    if gold and not marked:
        totals['original_excluded'] += 1
        return
    totals['original_counted'] += 1
    if not failed and (not marked or not any(
        pair['bad'] for pair in pair_details(marked, records)
    )):
        totals['original_passed'] += 1


def _bank_label(item):
    return item.get('bank_input') or any(
        'bank_feedback' in g or is_bank_feedback(g.get('reason')) for g in item['gold']
    )


def _check_bank_links(items, links, partial):
    """同名同文的后补标注还要核实所属会话，映射不唯一时保留上次核对结果。"""
    forward, reverse = {}, {}
    for item in items:
        label = links.get(item['mid'])
        if not label or not _bank_label(label):
            continue
        source, target = item['session'], label['session']
        if (item['mid'] in partial or item['direction'] != label['direction']
                or item['seq'] != label['seq']
                or (item['time'] and label['time'] and item['time'] != label['time'])
                or forward.setdefault(source, target) != target or reverse.setdefault(target, source) != source):
            raise BatchError(409, '行方反馈与原批次的会话、收发方向、序号或时间不符，或重复消息只标注了一部分。请核对后重试。')


def _review_spot(row, item, label, records, totals):
    failed = bool(row.get('error'))
    _count_original(totals, label['gold'], records, failed=failed)
    if not _bank_label(label):
        return
    # 显式启用行方列的空标注消息也计入行方分母，不向原逐档比较添加空档位。
    marks = label['gold'] or [{'bank_feedback': ''}]
    decision = adjudicate(marks, records, direction=item['direction'], failed=failed)
    row['bank_review'] = decision
    row['bank_input'] = bool(label.get('bank_input'))
    # 行方意见是历史裁决，实测只更新复跑结论；技术失败不参与恢复数或残留数。
    if failed:
        decision['replay'] = '解析失败'
    elif decision['status'] == 'failed':
        decision['replay'] = '已符合' if decision['recovered'] else '仍有差异'
        totals['bank_recovered' if decision['recovered'] else 'bank_remaining'] += 1
    else:
        decision['replay'] = '无指定项'
    totals.update(bank_counted=1, bank_passed=int(decision['status'] == 'passed'),
                  bank_failed=int(decision['status'] == 'failed'), bank_technical_failures=int(failed))


def _row(item, key, state='pending', *, domain='spot_bond'):
    row = {
        **{k: item[k] for k in ('sender', 'seq', 'time', 'text', 'sheet', 'row')},
        'receiver': item.get('receiver', ''),
        **{k: item[k] for k in (
            'group', 'reply_seq', 'reply_slot', 'sender_role', 'receiver_role', 'sender_org', 'receiver_org',
            'restored_session',
        ) if k in item},
        **({k: item.get(k, '') for k in (
            'terminal', 'our', 'peer', 'peer_type', 'peer_remark', 'peer_org', 'message_role', 'session', 'direction',
        )} if item.get('terminal') else {}),
        **({'our_org': item['our_org']} if item.get('terminal') and item.get('our_org') else {}),
        'key': key,
        'state': state,
        'verdict': 'unparsed' if state == 'missing' else '',
        'error': '',
        'seconds': None,
    }
    if domain == FUZZY_DOMAIN or 'gold_text' in item:
        row['gold_text'] = str(item.get('gold_text') or '')
        row['matched_text'] = ''
        row['match_count'] = 0
    return row


class BatchJob:
    """支持跨会话并行、同会话严格 FIFO 串行，以及逐行评分容错与可选同会话错误阻断。"""

    def __init__(
        self,
        mode,
        items,
        *,
        domain='spot_bond',
        halt_session_on_error=None,
        max_snapshot_bytes=None,
        trader='',
        identity_profile=None,
        deal_condition_rule=None,
        filename: str = '',
        fuzzy_top_k: int = 5,
        fuzzy_entity_types=None,
        allow_dify_fallback: bool = False,
    ):
        if domain == FUZZY_DOMAIN:
            fuzzy_top_k, fuzzy_entity_types = validate_fuzzy_options(fuzzy_top_k, fuzzy_entity_types)
        else:
            fuzzy_top_k = 5
            fuzzy_entity_types = list(ENABLED_ENTITY_TYPES)
        self.id = secrets.token_hex(16)
        self.phase, self.mode, self.error = 'ready', mode, ''
        self.domain = domain
        self.filename = str(filename or '').strip()
        self.fuzzy_top_k = fuzzy_top_k
        self.fuzzy_entity_types = list(fuzzy_entity_types)
        self.allow_dify_fallback = bool(allow_dify_fallback)
        self.degraded = False
        self.degraded_reason = ''
        self.degraded_at = ''
        self._fallback_lock = threading.Lock()
        self._fallback_parser = None
        self.created_seq = next(_JOB_SEQ)
        self.created_at = _now_beijing_str()
        self.started_at = ''
        self.finished_at = ''
        self._run_started_mono = None
        self._abort_event = threading.Event()
        self._stop_requested = False
        self.initial_mode = mode
        self.initial_items = deepcopy(items)
        self.trader = str(trader or '').strip()
        if domain == FUZZY_DOMAIN:
            self.identity_profile = None
        elif identity_profile is not None:
            self.identity_profile = deepcopy(identity_profile)
        elif any(k.startswith('OWN_') and str(v).strip() for k, v in os.environ.items()):
            self.identity_profile = build_identity_profile_from_env(os.environ, production_default_masks=True)
        else:
            self.identity_profile = None
        self.deal_condition_rule = validate_deal_condition_rule(
            deal_condition_rule if deal_condition_rule is not None else os.environ.get('REPO_DEAL_CONDITION_RULE')
        ) if domain == MONEY_DOMAIN else ''
        self.fields = money_detail if domain == MONEY_DOMAIN else _fields
        self.local_dsl = False
        self.engine = 'es_fuzzy' if domain == FUZZY_DOMAIN else 'dify'
        self.workflow_id = ''
        if halt_session_on_error is None:
            env_halt = os.environ.get('BATCH_HALT_SESSION_ON_ERROR', '').strip().lower()
            self.halt_session_on_error = env_halt in ('1', 'true', 'yes', 'on')
        else:
            self.halt_session_on_error = bool(halt_session_on_error)
        self.items = items
        self.rows = {item['mid']: _row(item, item['mid'], domain=self.domain) for item in items}
        self.details = {}
        self.turn_snapshots = OrderedDict()
        self.turn_evidence = {}
        self.deal_revisions = {}
        self.receipt_confirmations = {}
        self._turn_snapshots_bytes = 0
        self._turn_snapshots_max_bytes = (
            max(1, int(max_snapshot_bytes))
            if max_snapshot_bytes is not None
            else _DEFAULT_TURN_SNAPSHOTS_MAX_BYTES
        )
        self._money_detail_index = {}
        self.receiver_replay = False
        self.session_count = len({item['session'] for item in items})
        if domain == MONEY_DOMAIN and mode == 'gold':
            for item in items:
                pending = _plain(item['gold'], missing=True, fields=self.fields)
                for detail in pending:
                    detail['status'] = 'pending'
                self.details[item['mid']] = pending
        self.results = {}
        self.business = {}
        self.run_ids = {}
        self.workflow_ids = {}
        self.skipped = 0
        self.used_llm = {}
        self.fuzzy_service = None
        self.totals = Counter(matched=len(items) if mode == 'gold' else 0)
        self.finished = self.failed = 0
        self.duration = self.elapsed = 0.0
        self.version = self.reset_version = 1
        self.log = deque(maxlen=4096)
        self.lock = threading.RLock()
        self.finished_event = threading.Event()
        self.last_access = time.monotonic()
        self._row_budget = None

    def _update(self, key):
        self.version += 1
        self.log.append((self.version, key))

    def _grade(self, item, gold, records):
        if self.domain == MONEY_DOMAIN:
            return money_compare(gold, records)
        return _compare(item, gold, records, self.fuzzy_service, allow_local_parts=not self.receiver_replay)

    def _fuzzy_options_dict(self):
        return {
            'top_k': self.fuzzy_top_k,
            'entity_types': list(self.fuzzy_entity_types),
            'entity_type_labels': [ENTITY_TYPE_LABELS[t] for t in self.fuzzy_entity_types],
        }

    def _metrics(self, *, live_elapsed: bool = False):
        n = self.finished + self.failed
        m = self.totals
        elapsed_val = (
            max(self.elapsed, time.monotonic() - self._run_started_mono)
            if live_elapsed and self.phase in ('running', 'degraded_running') and self._run_started_mono is not None
            else self.elapsed
        )
        return {
            'total': len(self.items),
            'sessions': self.session_count,
            'completed': self.finished,
            'failed': self.failed,
            'skipped': self.skipped,
            'execution_failures': self.failed - self.skipped,
            'elapsed_ms': round(elapsed_val * 1000, 3),
            'average_ms': round(1000 * self.duration / (n - self.skipped), 3) if n > self.skipped else None,
            'accuracy': m['passed'] / m['graded'] if m['graded'] else None,
            'message_accuracy': m['passed_messages'] / m['graded_messages'] if m['graded_messages'] else None,
            'original_accuracy': m['original_passed'] / m['original_counted'] if m['original_counted'] else None,
            **({
                'bank_counted': m['bank_counted'],
                'bank_passed': m['bank_passed'],
                'bank_failed': m['bank_failed'],
                'bank_technical_failures': m['bank_technical_failures'],
                'bank_unparsed': m['bank_unparsed'],
                'bank_recovered': m['bank_recovered'],
                'bank_remaining': m['bank_remaining'],
                'bank_accuracy': m['bank_passed'] / m['bank_counted'] if m['bank_counted'] else None,
            } if m['bank_counted'] or m['bank_unparsed'] else {}),
            **{
                k: m[k]
                for k in (
                    'graded',
                    'passed',
                    'failed_details',
                    'graded_messages',
                    'passed_messages',
                    'matched',
                    'unlabeled',
                    'unparsed',
                    'excluded',
                    'original_counted',
                    'original_passed',
                    'original_excluded',
                )
            },
        }

    def _row_matches_filter(self, row, filter_name):
        if filter_name == 'all':
            return True
        if filter_name == 'failed':
            return row.get('state') == 'failed' or row.get('verdict') == 'fail'
        if filter_name == 'passed':
            return row.get('verdict') == 'pass' or (self.mode != 'gold' and row.get('state') == 'done')
        if filter_name == 'pending':
            return row.get('state') in ('pending', 'running')
        if filter_name == 'skipped':
            return row.get('state') == 'skipped_after_error'
        return False

    def snapshot(self, since=None, *, page=None, page_size=None, filter=None):
        paginated = page is not None or page_size is not None or filter is not None
        filter_norm = 'all'
        page_val = 1
        page_size_val = 100
        if paginated:
            filter_norm = 'all' if filter is None or str(filter).strip() == '' else str(filter).strip().lower()
            if filter_norm not in _BATCH_ROW_FILTERS:
                raise BatchError(400, '筛选参数无效，仅支持 all、failed、passed、pending、skipped。')
            if page is not None:
                if isinstance(page, bool) or not isinstance(page, int) or page < 1:
                    raise BatchError(400, '页码必须为正整数。')
                page_val = page
            if page_size is not None:
                if isinstance(page_size, bool) or not isinstance(page_size, int) or not 1 <= page_size <= 1000:
                    raise BatchError(400, '每页条数须在 1 到 1000 之间。')
                page_size_val = page_size
        with self.lock:
            self.last_access = time.monotonic()
            common_meta = {
                'filename': self.filename,
                'created_at': self.created_at,
                'started_at': self.started_at,
                'finished_at': self.finished_at,
                'degraded': self.degraded,
                'degraded_reason': self.degraded_reason,
                **({'degraded_at': self.degraded_at} if self.degraded_at else {}),
                **({'domain': self.domain} if self.domain in (MONEY_DOMAIN, FUZZY_DOMAIN) else {}),
                **({'fuzzy_options': self._fuzzy_options_dict()} if self.domain == FUZZY_DOMAIN else {}),
            }
            if paginated:
                filtered = [row for row in self.rows.values() if self._row_matches_filter(row, filter_norm)]
                total_filtered = len(filtered)
                total_pages = (total_filtered + page_size_val - 1) // page_size_val
                start = (page_val - 1) * page_size_val
                page_rows = [dict(row) for row in filtered[start:start + page_size_val]]
                return {
                    'id': self.id,
                    'phase': self.phase,
                    'mode': self.mode,
                    **common_meta,
                    'engine': self.engine,
                    **({'workflow_id': self.workflow_id} if self.workflow_id else {}),
                    'version': self.version,
                    'reset': True,
                    'rows': page_rows,
                    'pagination': {
                        'page': page_val,
                        'page_size': page_size_val,
                        'total_filtered': total_filtered,
                        'total_pages': total_pages,
                        'filter': filter_norm,
                    },
                    'metrics': self._metrics(),
                    'error': self.error,
                }
            reset = (
                since is None
                or not self.reset_version <= since <= self.version
                or since < self.version - len(self.log)
            )
            if not reset and since == self.version:
                keys = ()
            else:
                keys = self.rows if reset else dict.fromkeys(k for version, k in self.log if version > since and k)
            return {
                'id': self.id,
                'phase': self.phase,
                'mode': self.mode,
                **common_meta,
                'engine': self.engine,
                **({'workflow_id': self.workflow_id} if self.workflow_id else {}),
                'version': self.version,
                'reset': reset,
                'rows': [dict(self.rows[k]) for k in keys],
                'metrics': self._metrics(),
                'error': self.error,
            }

    def list_summary(self) -> dict:
        with self.lock:
            summary = {
                'id': self.id,
                'domain': self.domain,
                'task_type_label': TASK_TYPE_LABELS.get(self.domain, self.domain),
                'filename': self.filename,
                'mode': self.mode,
                'phase': self.phase,
                'degraded': self.degraded,
                'degraded_reason': self.degraded_reason,
                **({'degraded_at': self.degraded_at} if self.degraded_at else {}),
                'created_at': self.created_at,
                'started_at': self.started_at,
                'finished_at': self.finished_at,
                'created_seq': self.created_seq,
                'version': self.version,
                'error': self.error,
                'metrics': self._metrics(live_elapsed=True),
            }
            if self.domain == FUZZY_DOMAIN:
                summary['fuzzy_options'] = self._fuzzy_options_dict()
            return summary

    def stop(self) -> dict:
        with self.lock:
            self.last_access = time.monotonic()
            if self.phase in _TERMINAL_PHASES:
                return self.snapshot()
            if self.phase == 'ready':
                self.phase = 'stopped'
                self.finished_at = _now_beijing_str()
                self.error = '任务已手动停止。'
                self._stop_requested = True
                self._abort_event.set()
                self.finished_event.set()
                self._update(None)
                return self.snapshot()
            self._stop_requested = True
            self._abort_event.set()
            self._update(None)
            return self.snapshot()

    def reset_for_rerun(self):
        with self.lock:
            if self.phase in _ACTIVE_PHASES:
                raise BatchError(409, '任务正在执行中，请先停止后再重新执行。')
            self.mode = self.initial_mode
            self.items = deepcopy(self.initial_items)
            self.rows = {item['mid']: _row(item, item['mid'], domain=self.domain) for item in self.items}
            self.details = {}
            if self.domain == MONEY_DOMAIN and self.mode == 'gold':
                for item in self.items:
                    pending = _plain(item['gold'], missing=True, fields=self.fields)
                    for detail in pending:
                        detail['status'] = 'pending'
                    self.details[item['mid']] = pending
            self.results = {}
            self.business = {}
            self.run_ids = {}
            self.workflow_ids = {}
            self.used_llm = {}
            self.turn_snapshots = OrderedDict()
            self.turn_evidence = {}
            self._turn_snapshots_bytes = 0
            self.deal_revisions = {}
            self.receipt_confirmations = {}
            self._money_detail_index = {}
            self.session_count = len({item['session'] for item in self.items})
            self.totals = Counter(matched=len(self.items) if self.mode == 'gold' else 0)
            self.finished = 0
            self.failed = 0
            self.skipped = 0
            self.duration = 0.0
            self.elapsed = 0.0
            self._run_started_mono = None
            self.error = ''
            self.started_at = ''
            self.finished_at = ''
            self.workflow_id = ''
            self.degraded = False
            self.degraded_reason = ''
            self.degraded_at = ''
            self._fallback_parser = None
            self.local_dsl = False
            self.engine = 'es_fuzzy' if self.domain == FUZZY_DOMAIN else 'dify'
            self._stop_requested = False
            self._abort_event = threading.Event()
            self.finished_event = threading.Event()
            self.phase = 'ready'
            self.version += 1
            self.reset_version = self.version
            self.log.clear()
            self.last_access = time.monotonic()

    def mark_start_failed(self, exc):
        with self.lock:
            now_str = _now_beijing_str()
            self.phase = 'failed'
            self.error = str(exc)
            self.started_at = self.started_at or now_str
            self.finished_at = now_str
            self.last_access = time.monotonic()
            self.finished_event.set()
            self._update(None)

    def export_snapshot(self):
        """在短临界区内构造不可变导出快照，使 XLSX 压缩完全无锁进行。"""
        from types import SimpleNamespace
        with self.lock:
            self.last_access = time.monotonic()
            if self.phase != 'completed':
                raise BatchError(409, '本批尚未完成。')
            return SimpleNamespace(
                id=self.id,
                mode=self.mode,
                domain=self.domain,
                items=list(self.items),
                rows={k: dict(v) for k, v in self.rows.items()},
                details={k: list(v) for k, v in self.details.items()},
                version=self.version,
                workflow_id=self.workflow_id,
                run_ids=dict(self.run_ids),
                workflow_ids=dict(self.workflow_ids),
                deal_revisions=dict(self.deal_revisions),
                receipt_confirmations=dict(self.receipt_confirmations),
            )

    def detail(self, key):
        return self.detail_with_version(key)[0]

    def detail_with_version(self, key):
        with self.lock:
            self.last_access = time.monotonic()
            if key not in self.rows:
                raise BatchError(404, '找不到这条消息。')
            version = self.version
            data = self.turn_snapshots.get(key)
            evidence = dict(self.turn_evidence[key]) if key in self.turn_evidence else None
            result = {
                'row': dict(self.rows[key]),
                'details': self.details.get(key, []),
                'run_id': self.run_ids.get(key, ''),
                'used_llm': self.used_llm.get(key),
                'workflow_id': self.workflow_ids.get(
                    key, '' if self.receiver_replay or self.rows[key]['error'] else self.workflow_id,
                ),
                'error': self.rows[key]['error'],
            }
        if data:
            if self.domain == FUZZY_DOMAIN:
                result['es_result'] = json.loads(zlib.decompress(data))
            else:
                result['turn'] = json.loads(zlib.decompress(data))
                if self.domain == MONEY_DOMAIN:
                    result['inquiry_history'] = self._money_history(result['turn'])
        elif evidence is not None:
            result['turn_evicted'] = True
            result['turn_evidence'] = evidence
        return result, version

    def _store_fuzzy_snapshot(self, key, es_result, packed):
        self.turn_evidence[key] = {
            'domain': FUZZY_DOMAIN,
            'match_count': len(es_result.get('matches') or []),
            'top_k': self.fuzzy_top_k,
            'entity_types': list(self.fuzzy_entity_types),
        }
        old = self.turn_snapshots.pop(key, None)
        if old is not None:
            old_size = len(old) if isinstance(old, (bytes, bytearray, memoryview)) else len(str(old).encode('utf-8'))
            self._turn_snapshots_bytes = max(0, self._turn_snapshots_bytes - old_size)
        size = len(packed) if isinstance(packed, (bytes, bytearray, memoryview)) else len(str(packed).encode('utf-8'))
        if size <= self._turn_snapshots_max_bytes:
            while self.turn_snapshots and self._turn_snapshots_bytes + size > self._turn_snapshots_max_bytes:
                _, evicted = self.turn_snapshots.popitem(last=False)
                ev_size = len(evicted) if isinstance(evicted, (bytes, bytearray, memoryview)) else len(str(evicted).encode('utf-8'))
                self._turn_snapshots_bytes = max(0, self._turn_snapshots_bytes - ev_size)
            self.turn_snapshots[key] = packed
            self._turn_snapshots_bytes += size

    def _store_turn(self, key, turn, packed):
        """在提交这一轮的锁内登记明细引用，并按总字节预算淘汰最旧快照，防止超大跑批 OOM。"""
        msg_obj = turn.get('message') if isinstance(turn.get('message'), dict) else {}
        biz_rows = turn.get('business_rows')
        valid_biz_rows = isinstance(biz_rows, list) and all(isinstance(item, dict) for item in biz_rows)
        self.turn_evidence[key] = {
            'domain': turn.get('domain'),
            'session_id': turn.get('session_id'),
            'turn_no': turn.get('turn_no'),
            'workflow_id': turn.get('workflow_id'),
            'workflow_run_id': turn.get('workflow_run_id'),
            'execution_engine': turn.get('execution_engine'),
            'business_rows_valid': valid_biz_rows,
            'business_row_count': len(biz_rows) if valid_biz_rows else None,
            'message_id': msg_obj.get('message_id'),
            'conversation_id': msg_obj.get('conversation_id'),
            'source_sequence': msg_obj.get('source_sequence'),
            'message_direction': msg_obj.get('message_direction'),
            'our_trader_name': msg_obj.get('our_trader_name'),
            'counterparty_name': msg_obj.get('counterparty_name'),
            'message_time': msg_obj.get('message_time'),
            'raw_text_sha256': (
                hashlib.sha256(msg_obj['raw_text'].encode('utf-8')).hexdigest()
                if isinstance(msg_obj.get('raw_text'), str)
                else None
            ),
        }
        old = self.turn_snapshots.pop(key, None)
        if old is not None:
            old_size = len(old) if isinstance(old, (bytes, bytearray, memoryview)) else len(str(old).encode('utf-8'))
            self._turn_snapshots_bytes = max(0, self._turn_snapshots_bytes - old_size)
        size = len(packed) if isinstance(packed, (bytes, bytearray, memoryview)) else len(str(packed).encode('utf-8'))
        if size <= self._turn_snapshots_max_bytes:
            while self.turn_snapshots and self._turn_snapshots_bytes + size > self._turn_snapshots_max_bytes:
                _, evicted = self.turn_snapshots.popitem(last=False)
                ev_size = len(evicted) if isinstance(evicted, (bytes, bytearray, memoryview)) else len(str(evicted).encode('utf-8'))
                self._turn_snapshots_bytes = max(0, self._turn_snapshots_bytes - ev_size)
            self.turn_snapshots[key] = packed
            self._turn_snapshots_bytes += size
        if self.domain == 'spot_bond':
            analysis = (turn.get('engine_result') or {}).get('message_analysis') or {}
            changes = [v for v in analysis.get('deal_revisions') or []
                       if isinstance(v, dict) and v.get('status') == 'modified']
            if changes:
                self.deal_revisions[key] = deepcopy(changes)
            # 回执仅供核对，独立存放当前轮证据。快照淘汰后也不回查可能已改户的会话末态。
            confirmations = [v for v in analysis.get('receipt_confirmations') or ()
                             if isinstance(v, dict) and v.get('status') == 'confirmed'
                             and v.get('counts_as_deal') is False and (v.get('original_deal_id') or v.get('deal_id'))]
            if confirmations:
                self.receipt_confirmations[key] = deepcopy(confirmations)
            else:
                self.receipt_confirmations.pop(key, None)
            return
        if self.domain != MONEY_DOMAIN or turn.get('domain') != MONEY_DOMAIN:
            return
        view = turn.get('ui_view') or {}
        links = view.get('money_row_links') or ()
        if not links or len(links) != len(view.get('money_rows') or ()) or type(turn.get('turn_no')) is not int:
            return
        scope = turn.get('session_id'), turn.get('session_epoch')
        refs = set()
        for link in links:
            if not isinstance(link, dict):
                continue
            kind = 'inquiry_id' if link.get('inquiry_id') else 'quote_id'
            if isinstance(link.get(kind), str) and link[kind]:
                refs.add((kind, link[kind]))
        for ref in refs:
            insort(self._money_detail_index.setdefault((scope, ref), []), (turn['turn_no'], key))

    def _money_history(self, turn):
        """只回读当前可见询价的来源快照。明细选择和版本校验仍复用模拟对话的控件。"""
        view = turn.get('ui_view') or {}
        sources, refs = set(), set()
        for inquiry in view.get('money_inquiries') or ():
            sources.update(inquiry.get('source_message_ids') or ())
            sources.update((inquiry.get('created_message_id'), inquiry.get('updated_message_id')))
            refs.add(('inquiry_id', inquiry.get('inquiry_id')))
            refs.update(('quote_id', ref) for ref in (
                inquiry.get('quote_id'), inquiry.get('business_quote_id'), *(inquiry.get('related_quote_ids') or ()),
            ) if ref)
        sources.discard(view.get('message_id'))
        scope = turn.get('session_id'), turn.get('session_epoch')
        keys = {mid.removeprefix(self.id + '-') for mid in sources if isinstance(mid, str) and mid}
        linked = set()
        with self.lock:
            for ref in refs:
                records = self._money_detail_index.get((scope, ref), ())
                pos = bisect_left(records, (turn.get('turn_no') or 0,))
                if pos:
                    linked.add(records[pos - 1][1])
            snapshots = {k: self.turn_snapshots.get(k) for k in keys | linked}
        history = []
        for key, data in snapshots.items():
            if not data:
                continue
            prior = json.loads(zlib.decompress(data))
            if (prior.get('domain') != MONEY_DOMAIN or prior.get('session_id') != turn.get('session_id')
                    or prior.get('session_epoch') != turn.get('session_epoch')
                    or (key not in linked and (prior.get('ui_view') or {}).get('message_id') not in sources)
                    or not 0 < (prior.get('turn_no') or 0) < (turn.get('turn_no') or 0)):
                continue
            history.append({k: prior[k] for k in (
                'domain', 'session_id', 'session_epoch', 'turn_no', 'ui_view', 'business_rows',
                'parser', 'risk_flags', 'review_flags',
            ) if k in prior})
        return sorted(history, key=lambda t: t['turn_no'])

    def start(self, factory, serial):
        # get() 返回后任务可能已被其他上传淘汰。按预算锁、任务锁的固定顺序
        # 核对注册并预留 starting，耗时的解析器初始化留在锁外。
        budget = self._row_budget
        with (budget.lock if budget is not None else nullcontext()), self.lock:
            if budget is not None and not budget.contains_job_locked(self):
                raise BatchError(404, '本批已失效，请重新上传。')
            self.last_access = time.monotonic()
            if self.phase != 'ready':
                raise BatchError(409, '本批已开始，不能重复执行。')
            self.phase = 'starting'
        try:
            parser = factory()
        except Exception:
            with self.lock:
                if self._stop_requested:
                    self.phase = 'stopped'
                    self.finished_at = _now_beijing_str()
                    self.error = '任务已手动停止。'
                    self.finished_event.set()
                    self._update(None)
                else:
                    self.phase = 'ready'
            raise
        # 若并发执行信号量有空位则立即置为 running，否则先置为 queued，避免排队批次阻塞 BatchService.load。
        acquired_now = serial.acquire(blocking=False)
        aborted_before_start = False
        snap = None
        with self.lock:
            if self._stop_requested:
                self.phase = 'stopped'
                self.finished_at = _now_beijing_str()
                self.error = '任务已手动停止。'
                self.last_access = time.monotonic()
                self.finished_event.set()
                self._update(None)
                if acquired_now:
                    serial.release()
                aborted_before_start = True
                snap = self.snapshot()
            else:
                self.receiver_replay = isinstance(parser, ReceiverReplayParser)
                if self.receiver_replay:
                    self.halt_session_on_error = True
                self.fuzzy_service = getattr(parser, 'fuzzy_service', None)
                self.local_dsl = isinstance(getattr(parser, 'client', None), _LocalDslClient)
                self.engine = 'es_fuzzy' if self.domain == FUZZY_DOMAIN else ('dsl' if self.local_dsl else 'dify')
                self.workflow_id = str(getattr(parser, 'workflow_id', '') or '')
                self.phase = 'running' if acquired_now else 'queued'
                self.last_access = time.monotonic()
                self._update(None)
                try:
                    threading.Thread(
                        target=self._run,
                        args=(parser, serial, acquired_now),
                        name=self.domain + '-batch',
                        daemon=True,
                    ).start()
                except Exception:
                    self.phase = 'ready'
                    self._update(None)
                    if acquired_now:
                        serial.release()
                    raise
                return self.snapshot()
        if aborted_before_start:
            if callable(getattr(parser, 'close', None)):
                try:
                    parser.close()
                except Exception:
                    pass
            return snap

    def _run_one_fuzzy_item(self, parser, ordinal, item, start_t):
        if self._stop_requested or self._abort_event.is_set():
            return
        key = item['mid']
        with self.lock:
            if self._stop_requested or self._abort_event.is_set():
                return
            self.rows[key]['state'] = 'running'
            self._update(key)
        then = time.monotonic()
        error = ''
        matches: list[dict] = []
        es_result = None
        try:
            raw_res = parser(item['text'])
            if isinstance(raw_res, dict):
                raw_matches = raw_res.get('matches')
                if raw_matches is None:
                    raw_matches = []
                if not isinstance(raw_matches, list):
                    raise ValueError('模糊匹配返回格式无效')
                matches = list(raw_matches)[:self.fuzzy_top_k]
                es_result = dict(raw_res)
                es_result['matches'] = matches
                es_result['match_count'] = len(matches)
            elif isinstance(raw_res, list):
                matches = list(raw_res)[:self.fuzzy_top_k]
                es_result = {'text': item['text'], 'matches': matches, 'match_count': len(matches)}
            else:
                raise ValueError('模糊匹配返回格式无效')
        except Exception as exc:  # noqa: BLE001
            logging.getLogger(__name__).warning(
                '[BATCH] id=%s domain=%s row=%d fuzzy_exception=%s',
                self.id[:12], self.domain, ordinal, type(exc).__name__,
            )
            if isinstance(exc, (RuntimeError, BatchError)) and str(exc).strip():
                if isinstance(parser, (GatewayFuzzyBatchParser, LocalFuzzyBatchParser)) or isinstance(exc, BatchError):
                    error = str(exc).strip()
                else:
                    error = '模糊匹配执行失败'
            else:
                status, err_body = fuzzy_error_response(exc)
                error = _safe_fuzzy_error_message(status, err_body) if err_body.get('error') in _FUZZY_GATEWAY_ERROR_REASONS else '模糊匹配执行失败'
            matches = []
            es_result = None
        seconds = time.monotonic() - then
        matched_text = format_fuzzy_matches(matches)
        match_count = len(matches)
        gold_text = str(item.get('gold_text') or '')
        local_totals = Counter()
        row_patch = {
            'state': 'failed' if error else 'done',
            'seconds': seconds,
            'error': error,
            'matched_text': matched_text,
            'match_count': match_count,
        }
        if self.mode == 'gold':
            passed = (not error) and fuzzy_hit_matches_gold(matches, gold_text)
            verdict = 'pass' if passed else 'fail'
            row_patch['verdict'] = verdict
            local_totals.update(
                graded=1,
                passed=int(passed),
                failed_details=int(not passed),
                graded_messages=1,
                passed_messages=int(passed),
            )
            detail_status = 'passed' if passed else 'failed'
        else:
            detail_status = 'raw'
        details = [{
            'status': detail_status,
            'gold_text': gold_text,
            'matched_text': matched_text,
            'match_count': match_count,
            'matches': matches,
        }]
        packed = None
        if es_result is not None:
            packed = zlib.compress(json.dumps(es_result, ensure_ascii=False, separators=(',', ':')).encode('utf-8'), 1)
        with self.lock:
            row = self.rows[key]
            self.results[key] = matches
            self.details[key] = details
            if packed is not None:
                self._store_fuzzy_snapshot(key, es_result, packed)
            row.update(row_patch)
            self.failed += int(bool(error))
            self.finished += int(not error)
            self.duration += seconds
            self.elapsed = time.monotonic() - start_t
            self.totals.update(local_totals)
            self._update(key)

    def _run_fuzzy_items(self, parser, start):
        max_workers = max(1, min(8, int(os.environ.get('BATCH_MAX_WORKERS') or 4)))
        parallel_safe = (
            isinstance(parser, (GatewayFuzzyBatchParser, LocalFuzzyBatchParser))
            and len(self.items) > 1
            and max_workers > 1
        )
        if parallel_safe:
            with ThreadPoolExecutor(
                max_workers=min(max_workers, len(self.items)),
                thread_name_prefix='es_fuzzy-item',
            ) as pool:
                futures = [
                    pool.submit(self._run_one_fuzzy_item, parser, ordinal, item, start)
                    for ordinal, item in enumerate(self.items, 1)
                ]
                try:
                    for fut in futures:
                        fut.result()
                except BaseException:
                    self._abort_event.set()
                    raise
        else:
            for ordinal, item in enumerate(self.items, 1):
                if self._stop_requested or self._abort_event.is_set():
                    break
                self._run_one_fuzzy_item(parser, ordinal, item, start)

    def _is_dify_parser(self, parser) -> bool:
        if isinstance(parser, ReceiverReplayParser):
            return True
        if isinstance(parser, (WorkflowParser, MoneyWorkflowParser)):
            client = getattr(parser, 'client', None)
            if isinstance(client, _LocalDslClient):
                return False
            if isinstance(DifyContextClient, type) and isinstance(client, DifyContextClient):
                return True
            if getattr(parser, '_owns_client', False):
                return True
        return False

    def _classify_dify_fallback_error(self, exc, parser) -> tuple[bool, str]:
        """判断异常是否属于 Dify 不通/执行失败（应降级本地纯规则），而非跑批自身代码/数据库错误。"""
        if not self.allow_dify_fallback or self.domain == FUZZY_DOMAIN or not self._is_dify_parser(parser):
            return False, ''
        if isinstance(exc, MessageIdConflictError):
            return False, ''
        if isinstance(exc, DifyRunError):
            code_l = str(exc).strip().lower()
            if code_l in ('workflow_blocked', 'message_id_required'):
                return False, ''
            _, _, _, _, diag_tag = _classify_batch_exception(exc)
            return True, f'Dify 工作流执行异常{diag_tag}'
        if isinstance(exc, (TimeoutError, ConnectionError, http.client.HTTPException, urllib.error.URLError, OSError)):
            _, _, _, _, diag_tag = _classify_batch_exception(exc)
            return True, f'Dify 服务连接或响应异常{diag_tag}'
        if isinstance(exc, ValueError) and str(exc) in _BATCH_VALUE_CODES and str(exc) != 'workflow_blocked':
            _, _, _, _, diag_tag = _classify_batch_exception(exc)
            return True, f'Dify 工作流输出异常{diag_tag}'
        if isinstance(exc, BatchError):
            hint = str(exc)
            if exc.status in (429, 502, 503, 504) or (exc.status == 409 and '同一源编号' not in hint):
                return True, hint
        return False, ''

    def _ensure_fallback_session_warmed(self, fb_parser: LocalPureRuleBatchParser, sess_key: str, before_ordinal: int) -> None:
        prior_payloads: list[dict] = []
        for idx, it in enumerate(self.items, 1):
            if idx >= before_ordinal:
                break
            if it['session'] != sess_key:
                continue
            with self.lock:
                state = self.rows[it['mid']]['state']
            if state == 'done':
                prior_payloads.append(fb_parser.build_payload(self.id, it))
        fb_parser.warmup_session(sess_key, prior_payloads)

    def _activate_fallback_parser(
        self,
        primary_parser,
        reason: str,
        *,
        session_id: str | None = None,
        before_ordinal: int = 0,
    ) -> LocalPureRuleBatchParser:
        with self._fallback_lock:
            fb = self._fallback_parser
            if fb is None:
                fb = LocalPureRuleBatchParser(
                    self.domain,
                    identity_profile=self.identity_profile,
                    deal_condition_rule=self.deal_condition_rule,
                    gateway=getattr(primary_parser, 'gateway', None),
                    fuzzy_service=getattr(primary_parser, 'fuzzy_service', None),
                    started_day=getattr(self, 'started_day', ''),
                )
                self._fallback_parser = fb
                with self.lock:
                    self.degraded = True
                    self.degraded_reason = str(reason or 'Dify 执行异常，已切换本地纯规则降级执行')
                    self.degraded_at = _now_beijing_str()
                    self.local_dsl = True
                    self.engine = 'dsl_fallback'
                    self.workflow_id = 'local-pure-rules'
                    if self.phase == 'running':
                        self.phase = 'degraded_running'
                    self._update(None)
        if session_id:
            self._ensure_fallback_session_warmed(fb, session_id, before_ordinal)
        return fb

    def _run_one_item(self, parser, ordinal, item, start_t, abort_event, fatal_holder, broken_sessions):
        if abort_event.is_set() or self._stop_requested:
            return
        key = item['mid']
        sess_key = item['session']
        if sess_key in broken_sessions and self.halt_session_on_error:
            skip_err = '前序消息解析失败，同会话后续消息已跳过。'
            try:
                skip_details = (
                    self._grade(item, item['gold'], [])
                    if self.mode == 'gold' else _plain([], fields=self.fields)
                )
            except Exception as grade_exc:  # noqa: BLE001
                logging.getLogger(__name__).warning(
                    '[BATCH] id=%s domain=%s mid=%s skip_grade_exception=%s',
                    self.id[:12], self.domain, key, type(grade_exc).__name__)
                skip_details = _plain([], fields=self.fields)
            skip_biz = [] if self.domain == 'spot_bond' else None
            skip_totals = Counter()
            skip_row_patch = {'state': 'skipped_after_error', 'seconds': 0.0, 'error': skip_err}
            if self.mode == 'gold':
                try:
                    _mark(skip_row_patch, skip_details, skip_totals)
                    if self.domain == 'spot_bond':
                        _review_spot(skip_row_patch, item, item, skip_biz, skip_totals)
                except Exception as rev_exc:  # noqa: BLE001
                    logging.getLogger(__name__).warning(
                        '[BATCH] id=%s domain=%s mid=%s skip_review_exception=%s',
                        self.id[:12], self.domain, key, type(rev_exc).__name__)
            with self.lock:
                row = self.rows[key]
                self.results[key], self.run_ids[key] = [], ''
                self.details[key] = skip_details
                if self.domain == 'spot_bond':
                    self.business[key] = skip_biz
                row.update(skip_row_patch)
                self.totals.update(skip_totals)
                self.failed += 1
                self.skipped += 1
                self.elapsed = time.monotonic() - start_t
                self._update(key)
            return
        with self.lock:
            if abort_event.is_set() or self._stop_requested:
                return
            self.rows[key]['state'] = 'running'
            self._update(key)
        # 原文与标注分开构造，解析器只能接触白名单中的对话元数据。
        if item.get('terminal'):
            msg = playback_message(item)
            msg['message_id'] = self.id + '-' + key
            if not self.receiver_replay:
                msg.update(message(
                    msg['message_id'], self.id + '-' + sess_key, item['sender'], item['our'], item['peer'],
                    item['direction'], item['time'], item['text'], item['seq'],
                    org=item.get('our_org') or msg.get('our_institution', ''),
                    peer_type=item.get('peer_type', ''), peer_org=item.get('peer_org', ''),
                ))
        elif self.receiver_replay:
            msg = legacy_playback_message(item, self.started_day)
            msg.update(session_id=sess_key, message_id=self.id + '-' + key)
        else:
            sent = item['direction'] == 'sent'
            our_org = item.get('sender_org' if sent else 'receiver_org', '') or ''
            peer_org = item.get('receiver_org' if sent else 'sender_org', '') or ''
            msg = message(
                self.id + '-' + key, self.id + '-' + sess_key, item['sender'], item['our'], item['peer'],
                item['direction'], item['time'], item['text'], item['seq'],
                org=our_org, peer_org=peer_org,
            )
        if not self.receiver_replay:
            if self.identity_profile is not None:
                msg['identity_profile'] = deepcopy(self.identity_profile)
            if self.domain == MONEY_DOMAIN and self.deal_condition_rule:
                msg['deal_condition_rule'] = self.deal_condition_rule
        if self.domain == 'spot_bond' and item.get('preceding_private_messages'):
            msg['preceding_private_messages'] = item['preceding_private_messages']
        if self.domain == MONEY_DOMAIN and 'reply_mid' in item:
            msg['reply_to_message_id'] = self.id + '-' + item['reply_mid']
            if 'reply_slot' in item:
                msg['target_ordinal'] = item['reply_slot']
        then = time.monotonic()
        error = ''
        fatal = None
        rejected_workflow = ''
        is_blocked = False
        used_fallback = False
        fb_turn = None
        fb_active = self._fallback_parser
        if fb_active is not None:
            try:
                self._ensure_fallback_session_warmed(fb_active, sess_key, ordinal)
                fb_msg = fb_active.build_payload(self.id, item)
                records, rid = fb_active(fb_msg)
                used_fallback = True
                fb_turn = fb_active.turn
            except Exception as fb_exc:  # noqa: BLE001 - 本地纯规则程序/代码/数据库异常须终止并置为已出错
                logging.getLogger(__name__).error(
                    '[BATCH-FALLBACK] id=%s domain=%s row=%d local_rule_program_error=%s',
                    self.id[:12], self.domain, ordinal, type(fb_exc).__name__,
                )
                error = '本地纯规则降级执行发生程序异常，批次已终止。'
                fatal = fb_exc
                records, rid = [], ''
        else:
            try:
                if isinstance(parser, WorkflowParser) and item.get('prior_ticket'):
                    records, rid = parser(msg, prior_ticket=item['prior_ticket'])
                else:
                    records, rid = parser(msg)
            except Exception as exc:  # noqa: BLE001
                is_dify_err, fb_reason = self._classify_dify_fallback_error(exc, parser)
                if is_dify_err:
                    logging.getLogger(__name__).warning(
                        '[BATCH-FALLBACK] id=%s domain=%s row=%d dify_error=%s (%s) -> switching to local pure rules',
                        self.id[:12], self.domain, ordinal, type(exc).__name__, fb_reason,
                    )
                    try:
                        fb = self._activate_fallback_parser(
                            parser, fb_reason, session_id=sess_key, before_ordinal=ordinal,
                        )
                        fb_msg = fb.build_payload(self.id, item)
                        records, rid = fb(fb_msg)
                        used_fallback = True
                        fb_turn = fb.turn
                    except Exception as fb_exc:  # noqa: BLE001 - 降级初始化或纯规则程序出错必须置为已出错
                        logging.getLogger(__name__).error(
                            '[BATCH-FALLBACK] id=%s domain=%s row=%d fallback_program_error=%s',
                            self.id[:12], self.domain, ordinal, type(fb_exc).__name__,
                        )
                        error = '本地纯规则降级执行发生程序异常，批次已终止。'
                        fatal = fb_exc
                        records, rid = [], ''
                elif isinstance(exc, BatchError):
                    if self.domain != MONEY_DOMAIN and not self.receiver_replay:
                        with self.lock:
                            if fatal_holder[0] is None:
                                fatal_holder[0] = exc
                        abort_event.set()
                        return
                    # 资金跑批结算已发起消息的耗时和缺失标注，之后终止整个批次。
                    fatal, error = exc, str(exc)
                    rejected_workflow = workflow_error_id(getattr(exc, 'workflow_id', ''))
                    records, rid = [], workflow_error_id(getattr(exc, 'run_id', ''))
                elif isinstance(exc, (OSError, http.client.HTTPException, DifyRunError, ValueError, KeyError, TypeError)):
                    rejected_workflow = workflow_error_id(getattr(exc, 'workflow_id', ''))
                    http_status, dify_code, run_id, category, diag_tag = _classify_batch_exception(exc)
                    logging.getLogger(__name__).warning(
                        '[BATCH] id=%s domain=%s row=%d run_id=%s exception=%s http_status=%s dify_code=%s category=%s ms=%.1f',
                        self.id[:12], self.domain, ordinal, run_id, type(exc).__name__,
                        http_status or '-', dify_code or '-', category, (time.monotonic() - then) * 1000)
                    is_blocked = category == 'workflow_blocked'
                    if is_blocked:
                        error = f'本条触发安全拦截{diag_tag}，同会话后续消息继续执行。'
                    else:
                        error = (
                            f'本条解析失败{diag_tag}，同会话后续消息将跳过。'
                            if self.halt_session_on_error
                            else f'本条解析失败{diag_tag}，后续消息沿用上一条成功状态。'
                        )
                    records, rid = [], ('' if run_id == '-' else run_id)
                    if not is_blocked:
                        broken_sessions.add(sess_key)
                    if is_dify_quota_exhausted(exc):
                        error = _QUOTA_NOTICE
                        fatal = BatchError(429, error)
                else:
                    # 未预料的程序/代码/数据库异常（如 RuntimeError / sqlite3.Error / AttributeError）
                    # 立即标记批次程序出错并终止，避免误判为已完成。
                    logging.getLogger(__name__).error(
                        '[BATCH] id=%s domain=%s row=%d fatal_program_error=%s',
                        self.id[:12], self.domain, ordinal, type(exc).__name__,
                    )
                    error = '跑批任务发生程序异常，批次已终止。'
                    fatal = exc
                    records, rid = [], ''
        if fatal is not None:
            # 先通知其他会话停止取新消息，再做失败行的评分和展示。已在途的消息照常结算。
            with self.lock:
                if fatal_holder[0] is None:
                    fatal_holder[0] = fatal
            abort_event.set()
        seconds = time.monotonic() - then
        try:
            details = (
                self._grade(item, item['gold'], records)
                if self.mode == 'gold' else _plain(records, fields=self.fields)
            )
        except Exception as grade_exc:  # noqa: BLE001
            logging.getLogger(__name__).warning(
                '[BATCH] id=%s domain=%s row=%d grade_exception=%s',
                self.id[:12], self.domain, ordinal, type(grade_exc).__name__)
            details = _plain(records, fields=self.fields)
            if not error:
                error = '本条核对评分异常，已保留实测解析记录。'
        if used_fallback:
            used_llm = False
            wf_id = 'local-pure-rules'
            turn_obj = fb_turn
            actual_biz = records if self.domain == 'spot_bond' else None
        else:
            used_llm = getattr(parser, 'last_used_llm', None)
            wf_id = str(getattr(parser, 'last_workflow_id', '') or '')
            turn_obj = parser.turn if self.receiver_replay else None
            biz_rows = getattr(parser, 'last_business_rows', None) if self.domain == 'spot_bond' else None
            actual_biz = (records if self.receiver_replay else (biz_rows if biz_rows is not None else business_rows({'records': records}))) if self.domain == 'spot_bond' else None
        # 只在详情请求时展开该轮，不把整个批次的业务快照加入每次轮询。
        packed = None
        if turn_obj is not None:
            packed = zlib.compress(json.dumps(turn_obj, ensure_ascii=False, separators=(',', ':')).encode(), 1)
        match_unavail = bool(getattr(self.fuzzy_service, 'unavailable', False)) if not used_fallback else False
        match_warn = getattr(self.fuzzy_service, 'match_warning', '') if match_unavail else ''
        # 评分与行方复核在锁外执行，避免大消息评分阻塞其他并发会话与状态轮询
        row_patch: dict = {'state': 'failed' if error else 'done', 'seconds': seconds, 'error': error}
        if is_blocked:
            row_patch['security_blocked'] = True
        if used_fallback:
            row_patch['degraded'] = True
        local_totals = Counter()
        if self.mode == 'gold':
            try:
                _mark(row_patch, details, local_totals)
                if self.domain == 'spot_bond':
                    _review_spot(row_patch, item, item, actual_biz, local_totals)
            except Exception as rev_exc:  # noqa: BLE001
                logging.getLogger(__name__).warning(
                    '[BATCH] id=%s domain=%s row=%d review_exception=%s',
                    self.id[:12], self.domain, ordinal, type(rev_exc).__name__)
        with self.lock:
            row = self.rows[key]
            self.results[key], self.run_ids[key], self.details[key] = records, rid, details
            if packed and turn_obj is not None:
                self._store_turn(key, turn_obj, packed)
            if used_llm is not None:
                self.used_llm[key] = bool(used_llm)
                row['used_llm'] = bool(used_llm)
            if (rid and wf_id) or rejected_workflow or (used_fallback and wf_id):
                self.workflow_ids[key] = wf_id or rejected_workflow
            if wf_id and not self.workflow_id:
                self.workflow_id = wf_id
            if self.domain == 'spot_bond':
                self.business[key] = actual_biz
            row.update(row_patch)
            if match_unavail:
                row['warning'] = match_warn or '模糊匹配服务不可用，主数据未核实'
            self.failed += int(bool(error))
            self.finished += int(not error)
            self.duration += seconds
            self.elapsed = time.monotonic() - start_t
            self.totals.update(local_totals)
            self._update(key)

    def _run_session_items(self, parser, session_entries, start_t, abort_event, fatal_holder):
        broken_sessions: set[str] = set()
        sess_key = session_entries[0][1]['session'] if session_entries else ''
        try:
            for ordinal, item in session_entries:
                if abort_event.is_set() or self._stop_requested:
                    return
                self._run_one_item(parser, ordinal, item, start_t, abort_event, fatal_holder, broken_sessions)
        finally:
            if sess_key and hasattr(parser, 'release_session'):
                parser.release_session(self.id + '-' + sess_key)

    def _finish_stopped_locked(self, start):
        if start is not None:
            self.elapsed = time.monotonic() - start
        self.phase = 'stopped'
        self.finished_at = _now_beijing_str()
        self.error = '任务已手动停止，已完成的结果仍可查看。'
        self.last_access = time.monotonic()
        for key, row in self.rows.items():
            if row['state'] == 'running':
                row['state'] = 'pending'
                self._update(key)
        self._update(None)

    def _run(self, parser, serial, already_acquired=False):
        held = bool(already_acquired)
        start = None
        try:
            while not held:
                if self._stop_requested or self._abort_event.is_set():
                    break
                try:
                    if serial.acquire(timeout=0.05):
                        held = True
                except TypeError:
                    serial.acquire()
                    held = True
            if self._stop_requested:
                with self.lock:
                    self._finish_stopped_locked(start)
                return
            start = time.monotonic()
            with self.lock:
                if self._stop_requested:
                    self._finish_stopped_locked(start)
                    return
                self.started_at = _now_beijing_str()
                self._run_started_mono = start
                if self.phase != 'running':
                    self.phase = 'running'
                    self._update(None)
                self.last_access = time.monotonic()
            self.started_day = datetime.now(timezone(timedelta(hours=8))).date().isoformat()
            abort_event = self._abort_event
            fatal_holder: list[Exception | None] = [None]
            if self.domain == FUZZY_DOMAIN:
                self._run_fuzzy_items(parser, start)
            else:
                if self.receiver_replay:
                    try:
                        parser.begin(self.items)
                    except Exception as begin_exc:  # noqa: BLE001
                        is_dify_err, fb_reason = self._classify_dify_fallback_error(begin_exc, parser)
                        if not is_dify_err:
                            raise
                        logging.getLogger(__name__).warning(
                            '[BATCH-FALLBACK] id=%s domain=%s begin failed (%s) -> switching to local pure rules',
                            self.id[:12], self.domain, fb_reason,
                        )
                        self._activate_fallback_parser(parser, fb_reason)
                # 仅在使用真实 Dify HTTP 客户端且存在多个独立会话时启用跨会话并发；单会话或测试桩严格按原表顺序串行。
                session_groups: OrderedDict[str, list[tuple[int, dict]]] = OrderedDict()
                for ordinal, item in enumerate(self.items, 1):
                    session_groups.setdefault(item['session'], []).append((ordinal, item))
                max_workers = max(1, min(8, int(os.environ.get('BATCH_MAX_WORKERS') or 2)))
                raw_client = getattr(parser, 'client', None)
                is_real_dify = (
                    isinstance(DifyContextClient, type)
                    and isinstance(raw_client, DifyContextClient)
                    and not hasattr(raw_client, 'assert_called')
                )
                # 八列和无批注五列均已按全局时间排序，不能按会话整段抢先发起。
                chronological = bool(self.items and (self.items[0].get('terminal') or self.items[0].get('plain_five')))
                parallel_safe = (not chronological and len(session_groups) > 1 and max_workers > 1
                                 and (self.receiver_replay or
                                      (isinstance(parser, (WorkflowParser, MoneyWorkflowParser)) and is_real_dify)))
                if parallel_safe:
                    with ThreadPoolExecutor(max_workers=min(max_workers, len(session_groups)), thread_name_prefix=f'{self.domain}-sess') as pool:
                        futures = [
                            pool.submit(self._run_session_items, parser, entries, start, abort_event, fatal_holder)
                            for entries in session_groups.values()
                        ]
                        try:
                            for fut in futures:
                                fut.result()
                        except BaseException:
                            abort_event.set()
                            raise
                else:
                    broken_sessions: set[str] = set()
                    seen_sessions: set[str] = set()
                    try:
                        for ordinal, item in enumerate(self.items, 1):
                            if abort_event.is_set() or self._stop_requested:
                                break
                            seen_sessions.add(item['session'])
                            self._run_one_item(parser, ordinal, item, start, abort_event, fatal_holder, broken_sessions)
                    finally:
                        if hasattr(parser, 'release_session'):
                            for sk in seen_sessions:
                                parser.release_session(self.id + '-' + sk)
            if fatal_holder[0] is not None and not self._stop_requested:
                raise fatal_holder[0]
            with self.lock:
                if self._stop_requested:
                    self._finish_stopped_locked(start)
                else:
                    self.elapsed = time.monotonic() - start
                    self.phase = 'completed'
                    self.finished_at = _now_beijing_str()
                    self.last_access = time.monotonic()
                    self._update(None)
        except Exception as exc:  # noqa: BLE001 - 后台线程必须收口到终态，避免返回带语料的内部错误。
            logging.getLogger(__name__).error(
                '[BATCH] id=%s domain=%s completed=%d failed=%d exception=%s',
                self.id[:12], self.domain, self.finished, self.failed, type(exc).__name__)
            with self.lock:
                if self._stop_requested:
                    self._finish_stopped_locked(start)
                else:
                    if start is not None:
                        self.elapsed = time.monotonic() - start
                    self.phase = 'failed'
                    self.finished_at = _now_beijing_str()
                    self.last_access = time.monotonic()
                    self.error = str(exc) if isinstance(exc, BatchError) else '跑批任务发生程序异常，已完成的结果可以继续查看。'
                    for key, row in self.rows.items():
                        if row['state'] == 'running':
                            row.update(state='failed', error=self.error)
                            self.failed += 1
                            self._update(key)
                    self._update(None)
        finally:
            if self.receiver_replay:
                parser.close()
            elif callable(getattr(parser, 'close', None)):
                try:
                    parser.close()
                except Exception:
                    pass
            fb_to_close = self._fallback_parser
            if fb_to_close is not None:
                try:
                    fb_to_close.close()
                except Exception:
                    pass
            if getattr(parser, '_owns_fuzzy_service', False):
                with self.lock:
                    self.fuzzy_service = None
            if held:
                serial.release()
            self.finished_event.set()

    def attach(self, labels):
        with self.lock:
            self.last_access = time.monotonic()
            if self.phase != 'completed':
                raise BatchError(409, '请等待本批解析完成后再核对。')
            start_version = self.version
            items_snap = list(self.items)
            rows_snap = {k: dict(v) for k, v in self.rows.items()}
            results_snap = {k: self.results[k] for k in self.results}
            business_snap = {k: self.business[k] for k in self.business}
        # 关联与评分全部在锁外完成，避免大表补标阻塞状态轮询与其他请求
        if self.domain == FUZZY_DOMAIN:
            links, missing = associate_fuzzy(items_snap, labels)
            rows, details = {}, {}
            totals = Counter(matched=len(links), unparsed=len(missing), unlabeled=len(items_snap) - len(links))
            for item in items_snap:
                key = item['mid']
                if key in links:
                    label = links[key]
                    gold_text = str(label.get('gold_text') or '')
                    matches = results_snap.get(key, [])
                    row = dict(rows_snap[key])
                    row['gold_text'] = gold_text
                    passed = (not row.get('error')) and fuzzy_hit_matches_gold(matches, gold_text)
                    row['verdict'] = 'pass' if passed else 'fail'
                    rows[key] = row
                    details[key] = [{
                        'status': 'passed' if passed else 'failed',
                        'gold_text': gold_text,
                        'matched_text': row.get('matched_text', ''),
                        'match_count': row.get('match_count', len(matches)),
                        'matches': matches,
                    }]
                    totals.update(
                        graded=1,
                        passed=int(passed),
                        failed_details=int(not passed),
                        graded_messages=1,
                        passed_messages=int(passed),
                    )
            for item in items_snap:
                key = item['mid']
                if key not in links:
                    matches = results_snap.get(key, [])
                    row = dict(rows_snap[key])
                    row['gold_text'] = ''
                    row['verdict'] = 'unlabeled'
                    rows[key] = row
                    details[key] = [{
                        'status': 'raw',
                        'gold_text': '',
                        'matched_text': row.get('matched_text', ''),
                        'match_count': row.get('match_count', len(matches)),
                        'matches': matches,
                    }]
            for i, label in enumerate(missing):
                key = f'u{i + 1}'
                row = _row(label, key, 'missing', domain=FUZZY_DOMAIN)
                gold_text = str(label.get('gold_text') or '')
                row['gold_text'] = gold_text
                rows[key] = row
                details[key] = [{
                    'status': 'unparsed',
                    'gold_text': gold_text,
                    'matched_text': '',
                    'match_count': 0,
                    'matches': [],
                }]
        else:
            bank = self.domain == 'spot_bond' and any(_bank_label(label) for label in labels)
            terminal = bool(items_snap and items_snap[0].get('terminal'))
            if any(bool(label.get('terminal')) != terminal for label in labels):
                raise BatchError(400, '原始消息和补充标注必须使用同一版本的输入列。')
            partial = set() if terminal or self.domain == MONEY_DOMAIN or bank else None
            links, missing = associate(items_snap, labels, partial_repeats=partial)
            if bank:
                _check_bank_links(items_snap, links, partial)
            rows, details = {}, {}
            totals = Counter(matched=len(links), unparsed=len(missing), unlabeled=len(items_snap) - len(links))

            def clean_row(key):
                return {k: v for k, v in rows_snap[key].items() if k not in ('label_warning', 'bank_input', 'bank_review')}

            for item in items_snap:
                key = item['mid']
                if key in links:
                    rows[key] = clean_row(key)
                    if partial and key in partial:
                        rows[key]['label_warning'] = '同文重复且仅部分标注，按出现顺序关联，请核对'
                    details[key] = self._grade(item, links[key]['gold'], results_snap[key])
                    _mark(rows[key], details[key], totals)
                    if self.domain == 'spot_bond':
                        actual = business_snap[key] if business_snap.get(key) is not None else business_rows({'records': results_snap[key]})
                        _review_spot(rows[key], item, links[key], actual, totals)
            for item in items_snap:
                key = item['mid']
                if key not in links:
                    rows[key] = dict(clean_row(key), verdict='unlabeled')
                    details[key] = _plain(results_snap[key], fields=self.fields)
                    if self.domain == 'spot_bond':
                        _count_original(totals, [], results_snap[key], failed=bool(rows[key].get('error')))
            if terminal:
                # 是否已对照不影响业务顺序。仅标注中存在的消息始终追加在原消息之后。
                rows = {item['mid']: rows[item['mid']] for item in items_snap}
            for i, item in enumerate(missing):
                key = f'u{i + 1}'
                rows[key] = _row(item, key, 'missing', domain=self.domain)
                details[key] = _plain(item['gold'], missing=True, fields=self.fields)
                if self.domain == 'spot_bond' and _bank_label(item):
                    totals['bank_unparsed'] += 1
                    rows[key]['bank_input'] = bool(item.get('bank_input'))
                    rows[key]['bank_review'] = {
                        'status': 'unparsed', 'category': '未关联', 'bad': [], 'recovered': False,
                        'observed_bad': [], 'replay': '未关联',
                        'basis': '没有找到对应的原始消息，单列为未解析，不计入行方分母',
                    }
        budget = self._row_budget
        if budget is not None:
            with budget.lock:
                with self.lock:
                    if not budget.contains_job_locked(self):
                        raise BatchError(404, '本批已失效，请重新上传。')
                    if self.phase != 'completed' or self.version != start_version:
                        raise BatchError(409, '批次状态在核对期间发生变化，请重试。')
                    new_count = len(rows)
                    if new_count > budget.max_total_rows:
                        raise BatchError(
                            400,
                            f'核对后总行数（{new_count}）超过系统允许的总行数上限（{budget.max_total_rows}），请拆分标注文件后再核对。',
                        )
                    delta = new_count - len(self.rows)
                    if delta > 0:
                        budget.ensure_capacity_locked(delta, exclude_job=self)
                    self.rows, self.details, self.totals = rows, details, totals
                    self.mode = 'gold'
                    self.version += 1
                    self.reset_version = self.version
                    self.log.clear()
                    self.last_access = time.monotonic()
                    return self.snapshot()
        with self.lock:
            if self.phase != 'completed' or self.version != start_version:
                raise BatchError(409, '批次状态在核对期间发生变化，请重试。')
            self.rows, self.details, self.totals = rows, details, totals
            self.mode = 'gold'
            self.version += 1
            self.reset_version = self.version
            self.log.clear()
            self.last_access = time.monotonic()
            return self.snapshot()


class BatchRowBudget:
    """跨业务域共享的 Web 批次总行数预算与统一淘汰协调器。"""

    def __init__(self, max_total_rows: int | None = None):
        if max_total_rows is None:
            limit = max(1000, int(os.environ.get('BATCH_MAX_TOTAL_ROWS') or 100_000))
        else:
            limit = max(1, int(max_total_rows))
        self._max_total_rows = limit
        self.lock = threading.RLock()
        self._services: list[BatchService] = []

    @property
    def max_total_rows(self) -> int:
        return self._max_total_rows

    @max_total_rows.setter
    def max_total_rows(self, value: int) -> None:
        self._max_total_rows = max(1, int(value))

    def register(self, service: BatchService) -> None:
        with self.lock:
            if service not in self._services:
                self._services.append(service)

    def contains_job_locked(self, job: BatchJob) -> bool:
        return any(svc.jobs.get(job.id) is job for svc in self._services)

    def total_rows_locked(self) -> int:
        return sum(len(job.rows) for svc in self._services for job in svc.jobs.values())

    def pinned_rows_locked(self, *, exclude_job: BatchJob | None = None) -> int:
        return sum(
            len(job.rows)
            for svc in self._services
            for job in svc.jobs.values()
            if job is exclude_job or job.phase not in (*_TERMINAL_PHASES, 'ready')
        )

    def evict_expired_locked(self, *, exclude_job: BatchJob | None = None) -> None:
        now = time.monotonic()
        for svc in self._services:
            expired = [
                k for k, j in svc.jobs.items()
                if j is not exclude_job
                and j.phase in (*_TERMINAL_PHASES, 'ready')
                and (now - j.last_access) > svc.idle_ttl_seconds
            ]
            for k in expired:
                svc.jobs.pop(k, None)

    def _pick_evictable_locked(self, *, exclude_job: BatchJob | None = None):
        for phases in (_TERMINAL_PHASES, ('ready',)):
            best = None
            best_access = None
            for svc in self._services:
                for k, job in svc.jobs.items():
                    if job is exclude_job or job.phase not in phases:
                        continue
                    access = job.last_access
                    if best is None or access < best_access:
                        best = (svc, k)
                        best_access = access
            if best is not None:
                return best
        return None

    def list_tasks(self) -> list[dict]:
        with self.lock:
            self.evict_expired_locked()
            tasks = [
                job.list_summary()
                for svc in self._services
                for job in svc.jobs.values()
            ]
        tasks.sort(key=lambda item: item.get('created_seq', 0), reverse=True)
        return tasks

    def ensure_capacity_locked(self, incoming_rows: int, *, exclude_job: BatchJob | None = None) -> None:
        self.evict_expired_locked(exclude_job=exclude_job)
        if self.pinned_rows_locked(exclude_job=exclude_job) + incoming_rows > self._max_total_rows:
            raise BatchError(
                409,
                f'当前运行中或排队批次已占用过多行数，暂无法容纳新增 {incoming_rows} 行（总上限 {self._max_total_rows} 行），请等待现有批次完成后再试。',
            )
        while self.total_rows_locked() + incoming_rows > self._max_total_rows:
            victim = self._pick_evictable_locked(exclude_job=exclude_job)
            if victim is None:
                break
            victim_svc, victim_key = victim
            victim_svc.jobs.pop(victim_key, None)
        if self.total_rows_locked() + incoming_rows > self._max_total_rows:
            raise BatchError(
                409,
                f'当前运行中或排队批次已占用过多行数，暂无法容纳新增 {incoming_rows} 行（总上限 {self._max_total_rows} 行），请等待现有批次完成后再试。',
            )


class BatchService:
    def __init__(
        self,
        parser_factory=None,
        limit=32,
        *,
        domain='spot_bond',
        max_concurrent=None,
        halt_session_on_error=None,
        row_budget: BatchRowBudget | None = None,
        max_total_rows: int | None = None,
        replay_gateway=None,
        allow_dify_fallback: bool = True,
    ):
        self.domain = domain
        self.replay_gateway = replay_gateway
        self.allow_dify_fallback = bool(allow_dify_fallback)
        self._has_custom_factory = parser_factory is not None
        if parser_factory is not None:
            self.factory = parser_factory
        elif domain == FUZZY_DOMAIN:
            self.factory = lambda: configured_fuzzy_parser(tester_gateway=self.replay_gateway)
        else:
            self.factory = lambda: configured_parser(domain=domain)
        self.limit = limit
        self.halt_session_on_error = halt_session_on_error
        self.jobs = OrderedDict()
        self._row_budget = row_budget if row_budget is not None else BatchRowBudget(max_total_rows=max_total_rows)
        self.lock = self._row_budget.lock
        conc = max_concurrent if max_concurrent is not None else int(os.environ.get('BATCH_MAX_CONCURRENT_JOBS') or 2)
        self.serial = threading.Semaphore(max(1, conc))
        self.idle_ttl_seconds = max(60.0, float(os.environ.get('BATCH_IDLE_TTL_SECONDS') or 1800))
        self._row_budget.register(self)

    @property
    def max_total_rows(self) -> int:
        return self._row_budget.max_total_rows

    @max_total_rows.setter
    def max_total_rows(self, value: int) -> None:
        self._row_budget.max_total_rows = value

    def _evict_expired_locked(self):
        self._row_budget.evict_expired_locked()

    def _evict_for_capacity_locked(self, incoming_rows: int):
        if incoming_rows > self._row_budget.max_total_rows:
            raise BatchError(
                400,
                f'单批消息行数（{incoming_rows}）超过系统允许的总行数上限（{self._row_budget.max_total_rows}），请拆分后再导入。',
            )
        self._row_budget.evict_expired_locked()
        active_slots = sum(1 for j in self.jobs.values() if j.phase not in (*_TERMINAL_PHASES, 'ready'))
        if active_slots >= self.limit:
            raise BatchError(409, '现有测试批次都在执行，请稍后再试。')
        if self._row_budget.pinned_rows_locked() + incoming_rows > self._row_budget.max_total_rows:
            raise BatchError(
                409,
                f'当前运行中或排队批次已占用过多行数，暂无法容纳新增 {incoming_rows} 行（总上限 {self._row_budget.max_total_rows} 行），请等待现有批次完成后再试。',
            )
        while len(self.jobs) >= self.limit:
            # 优先淘汰本域已完成/已失败/已停止/未开始批次，仅当所有槽位均在真实运行或排队时才报 409。
            key = next((k for k, prior in self.jobs.items() if prior.phase in _TERMINAL_PHASES), None)
            if key is None:
                key = next((k for k, prior in self.jobs.items() if prior.phase == 'ready'), None)
            if key is None:
                raise BatchError(409, '现有测试批次都在执行，请稍后再试。')
            self.jobs.pop(key)
        self._row_budget.ensure_capacity_locked(incoming_rows)
        if len(self.jobs) >= self.limit:
            raise BatchError(409, '现有测试批次都在执行，请稍后再试。')

    def load(
        self,
        filename,
        data,
        mode='auto',
        trader='',
        *,
        identity_profile=None,
        deal_condition_rule=None,
        top_k=5,
        entity_types=None,
    ):
        if self.domain == FUZZY_DOMAIN:
            k, types = validate_fuzzy_options(top_k, entity_types)
            return self.register(
                *import_fuzzy_workbook(filename, data, mode=mode),
                filename=filename,
                fuzzy_top_k=k,
                fuzzy_entity_types=types,
            )
        return self.register(
            *import_workbook(
                filename, data, mode=mode, trader=trader, domain=self.domain, identity_profile=identity_profile,
            ),
            trader=trader,
            identity_profile=identity_profile,
            deal_condition_rule=deal_condition_rule,
            filename=filename,
        )

    def register(
        self,
        mode,
        items,
        *,
        trader='',
        identity_profile=None,
        deal_condition_rule=None,
        filename='',
        fuzzy_top_k=5,
        fuzzy_entity_types=None,
    ):
        job = BatchJob(
            mode,
            items,
            domain=self.domain,
            halt_session_on_error=self.halt_session_on_error,
            trader=trader,
            identity_profile=identity_profile,
            deal_condition_rule=deal_condition_rule,
            filename=filename,
            fuzzy_top_k=fuzzy_top_k,
            fuzzy_entity_types=fuzzy_entity_types,
            allow_dify_fallback=self.allow_dify_fallback,
        )
        job._row_budget = self._row_budget
        with self.lock:
            self._evict_for_capacity_locked(len(job.rows))
            self.jobs[job.id] = job
        return job.snapshot()

    def get(self, ident):
        with self.lock:
            self._evict_expired_locked()
            if ident not in self.jobs:
                raise BatchError(404, '本批已失效，请重新上传。')
            self.jobs.move_to_end(ident)
            job = self.jobs[ident]
            job.last_access = time.monotonic()
            if job._row_budget is None:
                job._row_budget = self._row_budget
            return job

    def _fuzzy_factory_for_job(self, job):
        if not self._has_custom_factory:
            return lambda: configured_fuzzy_parser(
                tester_gateway=self.replay_gateway,
                top_k=job.fuzzy_top_k,
                entity_types=job.fuzzy_entity_types,
            )
        factory = self.factory
        try:
            params = inspect.signature(factory).parameters
            has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
            kwargs = {}
            if has_var_kw or 'top_k' in params:
                kwargs['top_k'] = job.fuzzy_top_k
            if has_var_kw or 'entity_types' in params:
                kwargs['entity_types'] = list(job.fuzzy_entity_types)
            if kwargs:
                return lambda: factory(**kwargs)
        except (TypeError, ValueError):
            pass
        return factory

    def start(self, ident):
        job = self.get(ident)
        if self.domain == FUZZY_DOMAIN:
            return job.start(self._fuzzy_factory_for_job(job), self.serial)
        gateway = self.replay_gateway
        standalone_url_key = 'MSG_TESTER_MONEY_BATCH_DIFY_URL' if self.domain == MONEY_DOMAIN else 'MSG_TESTER_BATCH_DIFY_URL'
        has_standalone_dify = bool(os.environ.get(standalone_url_key, '').strip())
        if gateway is not None and (
            job.items[0].get('terminal')
            or _probe_gateway_replay(gateway)
            or (self.allow_dify_fallback and not has_standalone_dify)
        ):
            return job.start(lambda: ReceiverReplayParser(gateway, self.domain), self.serial)
        return job.start(self.factory, self.serial)

    def stop(self, ident):
        job = self.get(ident)
        return job.stop()

    def rerun(self, ident, *, capture_start_error=True):
        job = self.get(ident)
        job.reset_for_rerun()
        try:
            return self.start(ident)
        except BatchError as exc:
            if capture_start_error and exc.status != 409:
                job.mark_start_failed(exc)
                return job.snapshot()
            raise
