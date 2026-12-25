"""跑批错误定义、异常分类、脱敏与模糊匹配选项校验。"""

from __future__ import annotations

import http.client
import itertools
import os
import re
import unicodedata
from datetime import datetime, timedelta, timezone

from huaxia.context_client import DifyRunError
from huaxia.es_sync_fuzzy import (
    ENABLED_ENTITY_TYPES,
    normalize_requested_types,
)
from huaxia.fuzzy_errors import MatchInputError
from huaxia.tester_batch_io import (
    FUZZY_DOMAIN,
    HEADERS,
    KEYS,
)
from huaxia.tester_replay import WORKFLOW_RESULT_ERRORS, workflow_error_id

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
_QUOTA_NOTICE = '模型额度已耗尽，本批已停止，已完成的结果仍可查看。请在额度恢复后重新导入。'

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


class BatchError(Exception):
    """只把固定的业务提示返回给测试人员。"""

    def __init__(self, status, hint):
        super().__init__(hint)
        self.status = status


class BatchProgramError(RuntimeError):
    """非 Dify 致命程序/数据库异常：严禁触发纯规则降级，必须立即中止批次并标记为 failed。"""

    def __init__(self, hint: str, *, status: int = 500, code: str = '', run_id: str = '', workflow_id: str = ''):
        super().__init__(hint)
        self.status = status
        self.code = str(code or '')
        self.run_id = workflow_error_id(run_id)
        self.workflow_id = workflow_error_id(workflow_id)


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


_FUZZY_MARKET_SUFFIX_RE = re.compile(r'\.(?:ib|sh|sz|bj)$', re.I)


def fuzzy_hit_matches_gold(matches: list[dict], gold_text: str) -> bool:
    def _norm(s) -> str:
        return re.sub(r'\s+', ' ', unicodedata.normalize('NFKC', str(s or ''))).strip().casefold()

    def _variants(val: str, *, strip_market: bool = False) -> set[str]:
        if not val:
            return set()
        out = {val}
        compact = re.sub(r'\s+', '', val)
        if compact:
            out.add(compact)
        if strip_market:
            for item in tuple(out):
                bare = _FUZZY_MARKET_SUFFIX_RE.sub('', item).strip()
                if bare:
                    out.add(bare)
        return out

    clean_matches = [m for m in (matches or ()) if isinstance(m, dict)]
    g_norm = _norm(gold_text)
    if g_norm in _FUZZY_EMPTY_GOLD:
        return len(clean_matches) == 0

    candidates: set[str] = set()
    for m in clean_matches:
        for field in (
            'full_name', 'standard_name', 'short_name', 'code',
            'matched_value', 'text', 'primary_key', 'entity_id',
        ):
            val = _norm(m.get(field))
            if val:
                candidates.update(_variants(val, strip_market=(field in ('code', 'matched_value', 'text', 'primary_key'))))
                if field == 'code' and '.' in val:
                    bare = val.split('.', 1)[0].strip()
                    if bare:
                        candidates.update(_variants(bare))
        for list_field in ('aliases', 'codes'):
            items = m.get(list_field)
            if isinstance(items, (list, tuple)):
                for elem in items:
                    if isinstance(elem, str):
                        val = _norm(elem)
                        if val:
                            candidates.update(_variants(val, strip_market=(list_field == 'codes')))
                            if list_field == 'codes' and '.' in val:
                                bare = val.split('.', 1)[0].strip()
                                if bare:
                                    candidates.update(_variants(bare))

    if _variants(g_norm, strip_market=True) & candidates:
        return True
    for tok in re.split(r'[,，、;；|\r\n]+', str(gold_text or '')):
        t_norm = _norm(tok)
        if t_norm and (_variants(t_norm, strip_market=True) & candidates):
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


def _safe_fuzzy_error_message(status, result) -> str:
    data = result if isinstance(result, dict) else {}
    reason = _FUZZY_GATEWAY_ERROR_REASONS.get(data.get('error')) if isinstance(data.get('error'), str) else None
    if not reason:
        reason = '匹配输入有误' if status == 422 else '模糊匹配服务不可用'
    rid = data.get('request_id')
    if isinstance(rid, str) and re.fullmatch(r'[A-Za-z0-9._:-]{1,128}', rid):
        reason += ' · 请求编号 ' + rid
    return reason
