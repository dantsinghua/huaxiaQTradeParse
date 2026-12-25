"""私有测试端的批次生命周期。与模拟、联网共享当前工作流和只读主数据，独立保存历史。"""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass, field
import http.client
import logging
import os
import re
import secrets
import sqlite3
import threading
import time
import urllib.error

from huaxia.context_client import (
    DIFY_MAX_ATTEMPTS, DIFY_MODEL_OUTPUT_RETRIES, DIFY_QUOTA_EXHAUSTED, DifyRunError, _redact_secrets,
    is_dify_quota_exhausted,
)


# 两端只传这些固定诊断，禁止把工作流报文或异常正文回显给测试台。
WORKFLOW_RESULT_ERRORS = frozenset({
    'DIFY_RUN_ID_MISSING', 'DIFY_OUTPUTS_INVALID', 'DIFY_OUTPUTS_JSON_MISSING', 'DIFY_OUTPUTS_JSON_INVALID',
    'DIFY_OUTPUTS_OBJECT_REQUIRED', 'WORKFLOW_ARCHIVE_INVALID', 'WORKFLOW_IDENTITY_MISMATCH',
    'WORKFLOW_EVIDENCE_REQUIRED', 'DIFY_WORKFLOW_STATE_MISMATCH', 'DIFY_WORKFLOW_STATE_INCOMPLETE',
    'DIFY_BUSINESS_ROWS_REQUIRED', 'DIFY_BLOCKED_RESULT_INVALID',
    'MONEY_WORKFLOW_ROWS_INVALID', 'MONEY_ROW_LINKS_MISMATCH', 'MONEY_WORKFLOW_ROWS_BLOCKED',
    'MONEY_DEAL_PROOF_INVALID',
})

_SAFE_REPLAY_DIFY_CODES = frozenset({
    'unauthorized', 'invalid_api_key', 'access_denied', 'forbidden',
    'not_found', 'workflow_not_found', 'workflow_not_published', 'app_unavailable',
    'too_many_requests', 'rate_limit_exceeded', 'quota_exceeded', 'provider_quota_exceeded',
    'invalid_param', 'payload_too_large', 'not_workflow_app', 'internal_server_error',
    'dify_circuit_open', 'dify_circuit_half_open_busy', 'non_json_error',
    'structured_output_invalid',
})


def _identifier(value):
    text = str(value or '')
    return text if re.fullmatch(r'[a-zA-Z0-9._:-]{1,128}', text) else ''


def workflow_error_id(value):
    """错误详情和日志只保留格式合法且不含凭证片段的标识。"""
    text = _identifier(value)
    return text if _redact_secrets(text) == text else ''


def validate_tester_result(domain, message, result, proof):
    '''两域即使使用同一模型也有独立的状态契约。校验通过前不接续上一轮。'''
    schema = {'spot_bond': 'spot-bond-context-1.0', 'money_market': 'context-1.0'}[domain]
    state = result.get('state')
    if not _identifier(proof.get('workflow_id')) or not _identifier(proof.get('workflow_run_id')):
        raise RuntimeError('WORKFLOW_EVIDENCE_REQUIRED')
    if (not isinstance(state, dict) or result.get('schema_version') != schema
            or state.get('schema_version') != schema or result.get('message_id') != message['message_id']
            or state.get('conversation_id') != message['conversation_id']
            or state.get('source_account_id') != message['source_account_id']):
        raise RuntimeError('DIFY_WORKFLOW_STATE_MISMATCH')
    # 资金首轮拦截原样返回初始空态，未创建成交账本。接收器不会把该轮写入业务历史。
    blocked = result.get('processing_status') == 'security_blocked'
    required = ('quotes', 'inquiries') if blocked and domain == 'money_market' else ('quotes', 'inquiries', 'deals')
    if (type(state.get('version')) is not int or state['version'] < 0
            or not isinstance(state.get('business_date'), str) or not state['business_date']
            or not isinstance(state.get('sources'), dict) or not isinstance(state.get('seen_message_ids'), list)
            or any(not isinstance(state.get(key), list) or not all(isinstance(item, dict) for item in state[key])
                   for key in required)):
        raise RuntimeError('DIFY_WORKFLOW_STATE_INCOMPLETE')
    if not isinstance(result.get('business_rows'), list) or not all(
        isinstance(row, dict) for row in result['business_rows']
    ):
        raise RuntimeError('DIFY_BUSINESS_ROWS_REQUIRED')
    if blocked and any(result.get(k) for k in ('business_rows', 'deal_results', 'quote_results', 'current_results')):
        raise RuntimeError('DIFY_BLOCKED_RESULT_INVALID')
    if domain == 'money_market':
        from huaxia.repo_parser.money_rows import validate_money_workflow_rows
        validate_money_workflow_rows(result)


class ReplayChanged(RuntimeError):
    def __init__(self, run_id='', workflow_id=''):
        super().__init__('REPLAY_WORKFLOW_CHANGED')
        self.run_id = workflow_error_id(run_id)
        self.workflow_id = workflow_error_id(workflow_id)


@dataclass
class ReplayScope:
    domain: str
    revision: int
    identity: dict
    engine: object
    workflow_id: str = ''
    seen: set[tuple[str, str]] = field(default_factory=set)
    users: int = 0
    closed: bool = False
    touched: float = field(default_factory=time.monotonic)
    guard: threading.Lock = field(default_factory=threading.Lock)

    def check_config(self, owner, domain):
        """在读取客户端的同一配置锁内核对，其他域独立切换。"""
        if (domain != self.domain or owner.workflow_revision[domain] != self.revision
                or self.identity != owner._own_identity or not owner._dify_clients.get(domain)):
            raise ReplayChanged()

    def accept(self, proof):
        # 同一地址、同一应用原地重新发布时，只有本次调用返回后才能检测到新版本。
        wid, rid = _identifier(proof.get('workflow_id')), _identifier(proof.get('workflow_run_id'))
        with self.guard:
            if not wid or not rid or (self.workflow_id and self.workflow_id != wid):
                raise ReplayChanged(rid, wid)
            self.workflow_id = wid


_INPUTS = (
    'role', 'message_direction', 'source_sequence', 'session_id', 'message_id', 'our_party', 'counterparty', 'message_time',
    'raw_text', 'counterparty_type', 'counterparty_remark', 'counterparty_institution', 'our_institution',
    'reply_to_message_id', 'target_ordinal', 'sender_org', 'receiver_org', 'sender_party_role',
    'preceding_private_messages',
)


class ReplayRegistry:
    """只挂在环回测试端口。持锁区内禁止执行引擎调用、主数据请求或停机。"""

    def __init__(self, owner, factory, *, max_engines: int | None = None):
        self.owner = owner
        self.factory = factory
        if max_engines is None:
            raw_cap = os.environ.get('TESTER_REPLAY_MAX_ENGINES', '').strip()
            cap = int(raw_cap) if raw_cap else 16
        else:
            cap = int(max_engines)
        self.max_engines = max(1, cap)
        self.scopes: OrderedDict[str, ReplayScope] = OrderedDict()
        self.lock = threading.Lock()

    @staticmethod
    def _close_engines(scopes: list[ReplayScope]) -> None:
        log = logging.getLogger(__name__)
        for scope in scopes:
            try:
                scope.engine.close()
            except Exception as exc:  # noqa: BLE001
                log.warning('Replay engine close failed type=%s', type(exc).__name__)

    def _evict_locked(self, now: float, *, reserve_slot: bool = False) -> tuple[list[ReplayScope], bool]:
        to_close: list[ReplayScope] = []
        for key, scope in list(self.scopes.items()):
            if not scope.users and now - scope.touched > 1800:
                scope.closed = True
                to_close.append(self.scopes.pop(key))
        limit = self.max_engines - (1 if reserve_slot else 0)
        while len(self.scopes) > limit:
            victim_key = next((k for k, sc in self.scopes.items() if not sc.users), None)
            if victim_key is None:
                return to_close, False
            victim = self.scopes.pop(victim_key)
            victim.closed = True
            to_close.append(victim)
        return to_close, True

    def _start(self, domain):
        if domain not in ('spot_bond', 'money_market'):
            return 422, {'error': 'DOMAIN_INVALID'}
        with self.owner._config_lock:
            if not self.owner._dify_clients.get(domain) or not self.owner.llm_enabled:
                return 503, {'error': 'REPLAY_DIFY_REQUIRED'}
            revision = self.owner.workflow_revision[domain]
            identity = self.owner._own_identity_profile()
            timeout = self.owner._workflow_cfg[domain]['timeout']
        now = time.monotonic()
        with self.lock:
            to_close, has_room = self._evict_locked(now, reserve_slot=True)
        self._close_engines(to_close)
        if not has_room:
            return 429, {'error': 'REPLAY_CAPACITY_EXCEEDED'}
        scope = ReplayScope(domain, revision, identity, self.factory())
        scope.engine.replay_scope = scope
        ident = secrets.token_hex(16)
        with self.lock:
            to_close_after, has_room_after = self._evict_locked(time.monotonic(), reserve_slot=True)
            if has_room_after:
                self.scopes[ident] = scope
                self.scopes.move_to_end(ident)
            else:
                scope.closed = True
                to_close_after.append(scope)
        self._close_engines(to_close_after)
        if not has_room_after:
            return 429, {'error': 'REPLAY_CAPACITY_EXCEEDED'}
        # 私有 HTTP 等待范围要覆盖 Dify 客户端的所有可能尝试，避免状态已经提交而网页超时。
        wait_seconds = (DIFY_MAX_ATTEMPTS + DIFY_MODEL_OUTPUT_RETRIES) * timeout + 30
        return 200, {'handle': ident, 'timeout': timeout, 'wait_seconds': wait_seconds}

    def _release(self, ident, *, close):
        with self.lock:
            scope = self.scopes.get(ident)
            if not scope:
                return
            if close:
                scope.closed = True
            else:
                scope.users -= 1
                scope.touched = time.monotonic()
                if not scope.closed:
                    self.scopes.move_to_end(ident)
            if not scope.closed or scope.users:
                return
            self.scopes.pop(ident)
        self._close_engines([scope])

    def handle(self, data):
        if not isinstance(data, dict):
            return 422, {'error': 'REPLAY_INVALID'}
        action, ident = data.get('action'), str(data.get('handle') or '')
        if action == 'begin':
            return self._start(data.get('domain'))
        if action == 'close':
            self._release(ident, close=True)
            return 200, {'ok': True}
        msg = data.get('message')
        if (action != 'turn' or not isinstance(msg, dict)
                or any(not isinstance(msg.get(k), str) or not msg[k].strip() for k in ('session_id', 'message_id'))):
            return 422, {'error': 'REPLAY_INVALID'}
        key = msg['session_id'].strip(), msg['message_id'].strip()
        with self.lock:
            scope = self.scopes.get(ident)
            if not scope or scope.closed:
                return 409, {'error': 'REPLAY_CLOSED'}
            if key in scope.seen:
                # 请求超时不代表工作流未执行。保留首次受理，重投不会第二次归约。
                return 409, {'error': 'REPLAY_MESSAGE_DUPLICATE'}
            scope.seen.add(key)
            scope.users += 1
            scope.touched = time.monotonic()
            self.scopes.move_to_end(ident)
        try:
            payload = {k: msg[k] for k in _INPUTS if k in msg}
            turn = scope.engine.parse_message(dict(payload, domain=scope.domain))
            if not turn.get('workflow_run_id') or not turn.get('workflow_id'):
                return 409, {'error': 'REPLAY_DIFY_REQUIRED'}
            return 200, {'turn': turn}
        except ReplayChanged as exc:
            return 409, {'error': 'REPLAY_WORKFLOW_CHANGED', 'run_id': exc.run_id, 'workflow_id': exc.workflow_id}
        except (KeyError, TypeError, AttributeError, ZeroDivisionError, sqlite3.Error) as exc:
            run_id = workflow_error_id(getattr(exc, 'run_id', None))
            workflow_id = workflow_error_id(getattr(exc, 'workflow_id', None))
            safe_detail = _redact_secrets(str(exc))[:160]
            logging.getLogger(__name__).error(
                'Replay internal error domain=%s mid=%s type=%s run=%s wf=%s detail=%s',
                scope.domain, key[1], type(exc).__name__, run_id or '-', workflow_id or '-', safe_detail,
                exc_info=True,
            )
            return 500, {'error': 'REPLAY_INTERNAL_ERROR', 'run_id': run_id, 'workflow_id': workflow_id}
        except (DifyRunError, http.client.HTTPException, urllib.error.URLError, ConnectionError, TimeoutError, ValueError, OSError, RuntimeError) as exc:
            run_id = workflow_error_id(getattr(exc, 'run_id', None))
            workflow_id = workflow_error_id(getattr(exc, 'workflow_id', None))
            raw_status = getattr(exc, 'http_status', None)
            if raw_status is None:
                raw_status = getattr(exc, 'code', None)
            http_status = (
                raw_status
                if isinstance(raw_status, int) and not isinstance(raw_status, bool) and 400 <= raw_status <= 599
                else None
            )
            raw_code = str(getattr(exc, 'dify_code', '') or '').strip().lower()
            if not raw_code and isinstance(exc, DifyRunError) and str(exc).strip().lower() in _SAFE_REPLAY_DIFY_CODES:
                raw_code = str(exc).strip().lower()
            safe_dify_code = raw_code if raw_code in _SAFE_REPLAY_DIFY_CODES else ''
            exc_status = str(getattr(exc, 'status', '') or '').strip()
            safe_detail = _redact_secrets(str(exc))[:160]
            log = logging.getLogger(__name__)
            # 非白名单的普通 RuntimeError（非 DifyRunError 且无白名单工作流/HTTP/额度错误特征）归类为内部程序错误
            if (type(exc) is RuntimeError
                    and str(exc) not in WORKFLOW_RESULT_ERRORS
                    and str(exc) != 'TESTER_DIFY_REQUIRED'
                    and not is_dify_quota_exhausted(exc)
                    and http_status is None
                    and not safe_dify_code):
                log.error(
                    'Replay internal error domain=%s mid=%s type=%s run=%s wf=%s detail=%s',
                    scope.domain, key[1], type(exc).__name__, run_id or '-', workflow_id or '-', safe_detail,
                    exc_info=True,
                )
                return 500, {'error': 'REPLAY_INTERNAL_ERROR', 'run_id': run_id, 'workflow_id': workflow_id}
            log.warning(
                'Replay failed domain=%s mid=%s type=%s http_status=%s dify_code=%s status=%s run=%s wf=%s detail=%s',
                scope.domain, key[1], type(exc).__name__, http_status or '-', safe_dify_code or '-',
                exc_status or '-', run_id or '-', workflow_id or '-', safe_detail,
            )
            if is_dify_quota_exhausted(exc):
                return 429, {'error': DIFY_QUOTA_EXHAUSTED, 'run_id': run_id, 'workflow_id': workflow_id}
            failure = {'error': 'REPLAY_FAILED', 'run_id': run_id, 'workflow_id': workflow_id}
            if str(exc) in WORKFLOW_RESULT_ERRORS:
                failure['reason'] = str(exc)
                field = getattr(exc, 'output_field', '')
                if field in ('result_json', 'state_json'):
                    failure['output_field'] = field
            if http_status is not None:
                failure['http_status'] = http_status
            if safe_dify_code:
                failure['dify_code'] = safe_dify_code
            return 502, failure
        except Exception as exc:  # noqa: BLE001 - 非白名单内部异常统一返回 500 REPLAY_INTERNAL_ERROR
            run_id = workflow_error_id(getattr(exc, 'run_id', None))
            workflow_id = workflow_error_id(getattr(exc, 'workflow_id', None))
            safe_detail = _redact_secrets(str(exc))[:160]
            logging.getLogger(__name__).error(
                'Replay internal error domain=%s mid=%s type=%s run=%s wf=%s detail=%s',
                scope.domain, key[1], type(exc).__name__, run_id or '-', workflow_id or '-', safe_detail,
                exc_info=True,
            )
            return 500, {'error': 'REPLAY_INTERNAL_ERROR', 'run_id': run_id, 'workflow_id': workflow_id}
        finally:
            try:
                if data.get('last_message') is True:
                    scope.engine.release_replay_session(scope.domain, key[0])
            finally:
                self._release(ident, close=False)

    def close(self):
        with self.lock:
            keys = list(self.scopes)
        for ident in keys:
            self._release(ident, close=True)
