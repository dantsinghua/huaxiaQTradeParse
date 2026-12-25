"""Real Dify client. Original images are uploaded byte-for-byte."""
import hashlib
import http.client
import io
import json
import os
from pathlib import Path
import re
import socket
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

from huaxia.circuit_permit import CircuitPermit, CircuitPermits
from huaxia.fuzzy_http import ThreadResourceCache
from huaxia.workflow_wire import (
    pack_workflow_field,
    restore_workflow_object,
    restore_workflow_side_outputs,
    validate_money_deal_changes,
    validate_workflow_identity,
    workflow_state_input,
)

# M5: Dify sandbox start-up failures ("operation not permitted") and runs that end with
# data.status=failed are retried with bounded exponential backoff.
DIFY_MAX_ATTEMPTS = max(1, min(8, int(os.environ.get('HUAXIA_DIFY_MAX_ATTEMPTS') or 3)))
DIFY_RETRY_BASE_SECONDS = max(0.0, min(10.0, float(os.environ.get('HUAXIA_DIFY_RETRY_BASE_SECONDS') or 0.2)))
DIFY_RETRY_MAX_SECONDS = 8.0
DIFY_CB_FAILURES = max(2, int(os.environ.get('HUAXIA_DIFY_CB_FAILURES') or 5))
DIFY_CB_OPEN_SECONDS = max(1.0, float(os.environ.get('HUAXIA_DIFY_CB_OPEN_SECONDS') or 15.0))
# Dify 限流和内部错误也走同一套有限退避。其余 HTTP 拒绝不重试。
_TRANSIENT_HTTP_CODES = (408, 429, 500, 502, 503, 504)
DIFY_QUOTA_EXHAUSTED = 'DIFY_QUOTA_EXHAUSTED'
_HARD_QUOTA_CODE = re.compile(r'(?<!\w)(?:insufficient_quota|dify_quota_exhausted)(?!\w)', re.I)
_RATE_LIMIT = re.compile(
    r'rate[_ -]limit|too many requests|per[_ -]?(?:second|minute)|\b(?:rpm|tpm|qps)\b|每秒|每分钟', re.I,
)
_QUOTA_MESSAGE = re.compile(
    r'\b(?:quota (?:has been |is )?(?:exhausted|exceeded)|exceeded (?:your |the )?(?:current |monthly )?quota)\b',
    re.I,
)
_TRANSIENT_RUN_MARKERS = (
    'upstream connection failed',
    '500 internal server error',
    '502 bad gateway',
    '503 service unavailable',
    '504 gateway',
    'status code 429',
    'status code 500',
    'status code 502',
    'status code 503',
    'status code 504',
    'shim_busy',
    'timed out',
    'timeout',
    'response ended prematurely',
    'incompleteread',
    'incomplete read',
    'connection reset',
    'remote end closed',
    'operation not permitted',
    'workflow_not_succeeded',
)


def workflow_used_model(result, evidence):
    """工作流可在规则节点直接结束。优先使用明确的模型调用标记和 Dify 用量。"""
    invoked = (result.get('message_analysis') or {}).get('llm_invoked') if isinstance(result, dict) else None
    tokens = (evidence or {}).get('total_tokens')
    if invoked is True:
        return True
    if isinstance(tokens, int) and not isinstance(tokens, bool) and tokens >= 0:
        return tokens > 0
    # 旧服务缺少用量数据时保留原兼容行为，不把未知用量当作零。
    return invoked is not False


def _retry_delay(attempt):
    return min(DIFY_RETRY_MAX_SECONDS, DIFY_RETRY_BASE_SECONDS * (2 ** attempt))


def _business_error_code(text):
    """A bare upper-case business code or Dify sandbox traceback ending in a business error code is deterministic and not retried."""
    s = str(text or '').strip()
    if not s:
        return False
    if re.fullmatch(r'[A-Z][A-Z0-9_]{2,}', s):
        return True
    last_line = s.splitlines()[-1].strip()
    return bool(re.search(r'(?:^|(?:ValueError|ContextError|RuntimeError)\s*:\s*)[A-Z][A-Z0-9_]{2,}\s*$', last_line))


# A succeeded run whose LLM output was not valid JSON is re-run once (the workflow input is stateless).
DIFY_MODEL_OUTPUT_RETRIES = max(0, min(3, int(os.environ.get('HUAXIA_DIFY_MODEL_OUTPUT_RETRIES') or 1)))
_MODEL_OUTPUT_INVALID_CODES = ('JSONDecodeError', 'INVALID_JSON', 'MODEL_EVENT_OBJECT_REQUIRED', 'EVENTS_INVALID')
_MODEL_SCHEMA_DRIFT_MARKERS = (
    'structured output validation failed',
    'json schema validation',
    'failed to parse structured output',
)


def _slim_identity_profile_for_wire(profile):
    """仅发送与 DEFAULT_OWN_IDENTITY_PROFILE 不同的字段，工作流内 normalize_identity_profile 无损还原默认列表。"""
    if not isinstance(profile, dict):
        return profile
    from huaxia.identity import DEFAULT_OWN_IDENTITY_PROFILE
    diff = {}
    for k, v in profile.items():
        if k == 'schema_version':
            continue
        if k in DEFAULT_OWN_IDENTITY_PROFILE and DEFAULT_OWN_IDENTITY_PROFILE[k] == v:
            continue
        diff[k] = v
    return diff


def _model_output_invalid(outputs):
    try:
        result = restore_workflow_object(json.loads(outputs.get('result_json') or '{}'), 'result')
    except (TypeError, ValueError):
        return False
    return _model_issues_invalid(result)


def _model_issues_invalid(result):
    issues = result.get('issues') if isinstance(result, dict) else None
    return any(isinstance(i, dict) and i.get('code') in _MODEL_OUTPUT_INVALID_CODES for i in (issues or []))


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """禁止跟随 3xx 重定向，避免 Bearer API Key 被带到非预期主机。"""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, f'REDIRECT_BLOCKED: {msg}', headers, fp)


class DifyRunError(RuntimeError):
    def __init__(self, message, run_id=None, status=None):
        super().__init__(message)
        self.run_id = run_id
        self.status = status


class DifyOutputDecodeError(json.JSONDecodeError, DifyRunError):
    """工作流已执行成功，但内层 JSON 损坏。保留解码错误接口，不携带客户原文。"""

    def __init__(self, code, run_id, status):
        json.JSONDecodeError.__init__(self, code, '', 0)
        self.args = (code,)
        self.run_id = run_id
        self.status = status

    def __reduce__(self):
        return type(self), (self.msg, self.run_id, self.status), vars(self)


def _workflow_result(message, data, run_id, require_run_id):
    """只解析已成功运行的工作流。内层输出损坏不属于可重试的 HTTP 响应故障。"""
    def invalid(code, field='', error_type=DifyRunError):
        error = error_type(code, run_id=run_id, status='failed')
        error.workflow_id = data.get('workflow_id')
        error.output_field = field
        return error

    if require_run_id and not str(run_id or '').strip():
        run_id = None
        raise invalid('DIFY_RUN_ID_MISSING')
    outputs = data.get('outputs')
    if not isinstance(outputs, dict):
        raise invalid('DIFY_OUTPUTS_INVALID')

    def load(kind):
        field = kind + '_json'
        raw = outputs.get(field)
        if not isinstance(raw, str):
            raise invalid('DIFY_OUTPUTS_JSON_MISSING', field)
        try:
            value = json.loads(raw)
        except json.JSONDecodeError:
            raise invalid('DIFY_OUTPUTS_JSON_INVALID', field, DifyOutputDecodeError) from None
        except (ValueError, RecursionError):
            raise invalid('DIFY_OUTPUTS_JSON_INVALID', field) from None
        try:
            value = restore_workflow_object(value, kind)
        except ValueError:
            raise invalid('WORKFLOW_ARCHIVE_INVALID', field) from None
        if not isinstance(value, dict):
            raise invalid('DIFY_OUTPUTS_OBJECT_REQUIRED', field)
        return value

    result = load('result')
    state = load('state')
    try:
        validate_workflow_identity(message, result, state)
    except ValueError:
        raise invalid('WORKFLOW_IDENTITY_MISMATCH') from None
    if result.get('schema_version') == 'context-1.0' or 'money_rows' in result:
        try:
            validate_money_deal_changes(result, state, message.get('message_id'))
        except RuntimeError:
            raise invalid('MONEY_DEAL_PROOF_INVALID', 'result_json') from None
    result['state'] = state
    return result


class DifyCircuitOpenError(DifyRunError):
    """Dify 远端连续故障触发熔断，避免阻塞线程池和队列。"""

    def __init__(self, message='DIFY_CIRCUIT_OPEN'):
        super().__init__(message, run_id=None, status='circuit_open')


class DifyCircuitBreaker:
    """线程安全 Dify 传输层熔断器：连续 N 次远端传输/5xx 失败熔断 T 秒，半开单探针恢复。"""

    def __init__(self, failure_threshold: int = DIFY_CB_FAILURES, open_seconds: float = DIFY_CB_OPEN_SECONDS):
        self.failure_threshold = max(2, int(failure_threshold))
        self.open_seconds = max(1.0, float(open_seconds))
        self._lock = threading.Lock()
        self._permits = CircuitPermits()
        self._failures = 0
        self._opened_until = 0.0
        self._half_open_probe = False

    def before_call(self) -> bool:
        """允许放行时返回是否处于半开探针态；熔断中直接抛 DifyCircuitOpenError。"""
        return self._permits.remember(self.acquire_permit())

    def acquire_permit(self) -> CircuitPermit:
        with self._lock:
            if self._opened_until <= 0.0:
                return self._permits.issue()
            if time.monotonic() < self._opened_until:
                raise DifyCircuitOpenError('DIFY_CIRCUIT_OPEN')
            if self._half_open_probe:
                raise DifyCircuitOpenError('DIFY_CIRCUIT_HALF_OPEN_BUSY')
            self._half_open_probe = True
            return self._permits.issue(probe=True)

    def _reset_locked(self) -> None:
        self._permits.invalidate()
        self._failures = 0
        self._opened_until = 0.0
        self._half_open_probe = False

    def record_success(self, *, permit: CircuitPermit | None = None) -> None:
        with self._lock:
            if not self._permits.settle(permit, closed=self._opened_until <= 0.0):
                return
            if self._half_open_probe:
                self._reset_locked()
            else:
                self._failures = 0

    def release_probe(self, owned: bool = True, *, permit: CircuitPermit | None = None) -> None:
        """探针归属方异常早退、未记成功/失败时归还半开探针名额，防止熔断器永久锁死。

        ``owned=False`` 为空操作：非探针请求绝不能清掉其他线程正在进行的半开探针。
        """
        if not owned:
            return
        with self._lock:
            if self._half_open_probe and self._permits.settle(permit, closed=False, owned=True):
                self._half_open_probe = False

    def record_failure(self, *, is_transport_failure: bool, probe_owned: bool | None = None,
                       permit: CircuitPermit | None = None) -> None:
        """探针传输失败立即重开窗口，非传输失败仅释放本次探针。"""
        with self._lock:
            if not self._permits.settle(permit, closed=self._opened_until <= 0.0, owned=probe_owned):
                return
            if not is_transport_failure:
                self._half_open_probe = False
                return
            if not self._half_open_probe:
                self._failures += 1
            if self._half_open_probe or self._failures >= self.failure_threshold:
                self._permits.invalidate()
                self._opened_until = time.monotonic() + self.open_seconds
                self._half_open_probe = False

    def reset(self) -> None:
        with self._lock:
            self._reset_locked()

    def snapshot(self) -> dict:
        now = time.monotonic()
        with self._lock:
            remaining = max(0.0, self._opened_until - now) if self._opened_until > 0.0 else 0.0
            return {
                'state': 'open' if remaining > 0 else ('half_open' if self._half_open_probe else 'closed'),
                'consecutive_failures': self._failures,
                'remaining_open_seconds': round(remaining, 2),
            }


def _quota_refusal(*fields) -> bool:
    # 明确的供应商代码优先。分钟级调用限制不应被通用的额度提示误判为整批终止。
    text = ' '.join(str(field) for field in fields if field)
    if _HARD_QUOTA_CODE.search(text):
        return True
    if _RATE_LIMIT.search(text):
        return False
    return bool(_QUOTA_MESSAGE.search(text))


def is_dify_quota_exhausted(exc: Exception) -> bool:
    """仅认供应商明确拒绝。普通 429、请求频率限制和网络超时仍按原策略处理。"""
    if isinstance(exc, DifyRunError):
        return _quota_refusal(getattr(exc, 'dify_code', ''), str(exc))
    if isinstance(exc, urllib.error.HTTPError):
        if hasattr(exc, 'dify_quota_exhausted'):
            return bool(exc.dify_quota_exhausted)
        dify_code = getattr(exc, 'dify_code', '')
        dify_msg = getattr(exc, 'dify_message', '')
        if dify_code or dify_msg:
            return _quota_refusal(dify_code, dify_msg)
        return _quota_refusal(getattr(exc, 'reason', ''))
    return False


def _is_transient_transport_error(exc: Exception) -> bool:
    if is_dify_quota_exhausted(exc):
        return False
    if (
        isinstance(exc, urllib.error.HTTPError)
        and str(getattr(exc, 'dify_code', '') or '').lower() in (
            'workflow_not_published', 'workflow_not_found', 'payload_too_large',
            'invalid_param', 'not_workflow_app',
        )
    ):
        return False
    return (
        isinstance(exc, (TimeoutError, ssl.SSLError, json.JSONDecodeError))
        or (isinstance(exc, urllib.error.HTTPError) and exc.code in _TRANSIENT_HTTP_CODES)
        or (isinstance(exc, urllib.error.URLError) and not isinstance(exc, urllib.error.HTTPError))
        or isinstance(exc, (http.client.IncompleteRead, http.client.RemoteDisconnected, http.client.HTTPException, ConnectionError))
    )


_SECRET_TOKEN_RES = (
    re.compile(r'(?i)\bBearer\s+[A-Za-z0-9._~+/=\-]+'),
    re.compile(r'(?i)(?<![A-Za-z0-9])(?:app|sk)-[A-Za-z0-9_\-]{4,}'),
)
_REDACTED = '***'


def _redact_secrets(text, secrets=()) -> str:
    """脱敏日志/证据里的凭证：``Bearer …``、``app-…``、``sk-…`` 以及客户端自己的密钥（含被截断的密钥前缀）。"""
    out = str(text or '')
    if not out:
        return out
    for secret in secrets or ():
        secret = str(secret or '').strip()
        if len(secret) < 6:
            continue
        out = out.replace(secret, _REDACTED)
        # 响应体按字节截断时可能只剩密钥前缀：结尾若是密钥的 ≥6 字符前缀也一并脱敏
        for cut in range(min(len(secret) - 1, len(out)), 5, -1):
            if out.endswith(secret[:cut]):
                out = out[: len(out) - cut] + _REDACTED
                break
    for pat in _SECRET_TOKEN_RES:
        out = pat.sub(_REDACTED, out)
    return out


def _extract_dify_http_error(exc: urllib.error.HTTPError, secrets=()) -> tuple[str, str]:
    """安全提取 Dify HTTPError 的脱敏 code/message 并关闭响应句柄防 FD 泄漏。

    非 JSON / 非字典错误正文绝不回写原始内容，只映射为受控白名单分类，防止透传 HTML/内部正文或敏感信息。
    """
    code, msg = '', ''
    status = int(getattr(exc, 'code', 0) or 0)
    non_json_msg = f'HTTP {status} non-JSON response' if status else 'non-JSON error response'
    try:
        raw = exc.read(_MAX_DIFY_ERROR_DRAIN_BYTES)
        if raw:
            text = raw.decode('utf-8', 'replace').strip()
            if text:
                try:
                    body = json.loads(text)
                except (TypeError, ValueError):
                    return 'non_json_error', non_json_msg
                if not isinstance(body, dict):
                    return 'non_json_error', non_json_msg
                raw_code = body.get('code')
                raw_msg = body.get('message')
                # 限流分类只读错误字段；独立于以下面向日志的脱敏和长度限制。
                exc.dify_quota_exhausted = _quota_refusal(raw_code, raw_msg, body.get('error'))
                if raw_msg is None and 'error' in body:
                    err_val = body.get('error')
                    if isinstance(err_val, dict):
                        if raw_code is None:
                            raw_code = err_val.get('code')
                        raw_msg = err_val.get('message')
                    elif isinstance(err_val, str):
                        raw_msg = err_val
                if isinstance(raw_code, (str, int, float)) and not isinstance(raw_code, bool):
                    clean_code = re.sub(r'[\r\n\t]+', ' ', str(raw_code)).strip()
                    code = _redact_secrets(clean_code, secrets)[:64]
                if isinstance(raw_msg, str):
                    clean_msg = re.sub(r'[\r\n\t]+', ' ', raw_msg).strip()
                    msg = _redact_secrets(clean_msg, secrets)[:160]
                if (not code or code.lower() in ('internal_server_error', 'unknown')) and isinstance(raw_msg, str):
                    if re.search(r'(?i)\bworkflow\s+(?:is\s+)?not\s+published\b', raw_msg):
                        code = 'workflow_not_published'
                    elif re.search(r'(?i)\bworkflow\s+not\s+(?:found|initialized)\b', raw_msg):
                        code = 'workflow_not_found'
                    elif re.search(
                        r'(?i)\bmust\s+be\s+less\s+than\s+\d+\s+characters\b|\bexceeds?\s+max_length\b|\bmax_length\s+exceeded\b|\bpayload\s+too\s+large\b|\brequest\s+entity\s+too\s+large\b',
                        raw_msg,
                    ):
                        code = 'payload_too_large'
    except Exception:  # noqa: BLE001
        pass
    finally:
        try:
            exc.close()
        except Exception:  # noqa: BLE001
            pass
    return code, msg


_STALE_KEEPALIVE_ERRORS = (
    http.client.RemoteDisconnected,
    http.client.BadStatusLine,
    http.client.CannotSendRequest,
    http.client.ResponseNotReady,
    BrokenPipeError,
    ConnectionResetError,
    ConnectionAbortedError,
)
_MAX_DIFY_ERROR_DRAIN_BYTES = 65536


_DIFY_CALL_ERRORS = (
    urllib.error.HTTPError,
    TimeoutError,
    urllib.error.URLError,
    http.client.HTTPException,
    ConnectionError,
    ssl.SSLError,
    json.JSONDecodeError,
    DifyRunError,
)


def _is_transient_parse_error(exc: Exception) -> bool:
    # 已成功执行的不可解码输出计入协议失败，不能重放本轮交易。
    if isinstance(exc, DifyOutputDecodeError) or is_dify_quota_exhausted(exc):
        return False
    if _is_transient_transport_error(exc):
        return True
    if isinstance(exc, DifyRunError) and not isinstance(exc, DifyCircuitOpenError):
        msg = str(exc).lower()
        if any(marker in msg for marker in _TRANSIENT_RUN_MARKERS):
            return True
        if exc.status == 'failed' and not _business_error_code(str(exc)):
            return True
    return False


class DifyContextClient:
    def __init__(
        self,
        base_url,
        key_file=None,
        timeout=300,
        *,
        api_key=None,
        ca_file=None,
        require_run_id=True,
        circuit_breaker=True,
    ):
        self.base_url = str(base_url).rstrip('/')
        if api_key is not None:
            raw_key = str(api_key).strip()
        elif key_file is not None:
            raw_key = Path(key_file).read_text(encoding='utf-8-sig').strip()
        else:
            raw_key = ''
        raw_key = re.sub(r'^bearer(?:\s+|$)', '', raw_key, flags=re.IGNORECASE).strip()
        self.key = raw_key
        self.timeout = int(timeout)
        if not self.key:
            raise ValueError('DIFY_KEY_EMPTY')
        env_ca = (os.environ.get('HTTP_CA_FILE') or '').strip()
        self.ca_file = (str(ca_file).strip() if ca_file else '') or env_ca or None
        self.require_run_id = bool(require_run_id)
        self._local = threading.local()
        self._conns_lock = threading.Lock()
        self._live_conns: set[http.client.HTTPConnection] = set()
        self._ssl_lock = threading.Lock()
        self._ssl_ctx = None
        self._ssl_ca_used = None
        if isinstance(circuit_breaker, DifyCircuitBreaker):
            self._circuit_breaker = circuit_breaker
        elif circuit_breaker:
            self._circuit_breaker = DifyCircuitBreaker()
        else:
            self._circuit_breaker = None

    def _opener(self):
        local = getattr(self, '_local', None)
        if local is None:
            local = threading.local()
            self._local = local
        op = getattr(local, 'opener', None)
        if op is None:
            ca_file = getattr(self, 'ca_file', None) or (os.environ.get('HTTP_CA_FILE') or '').strip() or None
            ctx = ssl.create_default_context(cafile=ca_file)
            op = urllib.request.build_opener(
                urllib.request.ProxyHandler({}),
                _NoRedirectHandler(),
                urllib.request.HTTPSHandler(context=ctx),
            )
            local.opener = op
        return op

    def _get_ssl_context(self):
        ca_file = getattr(self, 'ca_file', None) or (os.environ.get('HTTP_CA_FILE') or '').strip() or None
        ssl_lock = getattr(self, '_ssl_lock', None)
        if ssl_lock is None:
            ssl_lock = threading.Lock()
            self._ssl_lock = ssl_lock
        with ssl_lock:
            ctx = getattr(self, '_ssl_ctx', None)
            if ctx is None or getattr(self, '_ssl_ca_used', None) != ca_file:
                ctx = ssl.create_default_context(cafile=ca_file)
                self._ssl_ctx = ctx
                self._ssl_ca_used = ca_file
            return ctx

    def _ensure_conn_tracking(self):
        local = getattr(self, '_local', None)
        if local is None:
            local = threading.local()
            self._local = local
        lock = getattr(self, '_conns_lock', None)
        if lock is None:
            lock = threading.Lock()
            self._conns_lock = lock
        live = getattr(self, '_live_conns', None)
        if live is None:
            live = set()
            self._live_conns = live
        cache = getattr(local, 'connections', None)
        if cache is None:
            cache = ThreadResourceCache(lock, live, 1)
            local.connections = cache
        return cache, lock, live

    def _discard_keepalive_conn(self, conn) -> None:
        if conn is None:
            return
        lock = getattr(self, '_conns_lock', None)
        live = getattr(self, '_live_conns', None)
        if lock is not None and live is not None:
            with lock:
                live.discard(conn)
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass

    def close(self) -> None:
        """关闭本客户端在各线程持有的全部 Keep-Alive TCP 连接。"""
        lock = getattr(self, '_conns_lock', None)
        live = getattr(self, '_live_conns', None)
        conns = []
        if lock is not None and live is not None:
            with lock:
                conns.extend(live)
                live.clear()
        cache = getattr(getattr(self, '_local', None), 'connections', None)
        if cache is not None:
            cache.clear()
        for c in conns:
            try:
                c.close()
            except Exception:  # noqa: BLE001
                pass

    def _use_keepalive_transport(self) -> bool:
        if '_opener' in self.__dict__:
            return False
        cls = type(self)
        if cls._opener is _DEFAULT_DIFY_OPENER:
            return True
        if cls.__name__ == 'LiveDify118Client' and getattr(cls._opener, '__qualname__', '') == 'LiveDify118Client._opener':
            return True
        return False

    def _request_keepalive(self, route, data, content_type='application/json'):
        full_url = self.base_url + route
        parsed = urllib.parse.urlsplit(full_url)
        scheme = parsed.scheme.lower()
        if scheme not in ('http', 'https') or not parsed.hostname:
            raise urllib.error.URLError(f'unsupported url scheme: {scheme}')
        secure = scheme == 'https'
        host = parsed.hostname
        port = parsed.port or (443 if secure else 80)
        target = (parsed.path or '/') + (f'?{parsed.query}' if parsed.query else '')
        context = self._get_ssl_context() if secure else None
        key = (scheme, host, port, context)
        method = 'POST' if data is not None else 'GET'
        headers = {
            'Authorization': 'Bearer ' + self.key,
            'Accept': 'application/json',
            'Connection': 'keep-alive',
        }
        if data is not None:
            headers['Content-Type'] = content_type

        cache, lock, live = self._ensure_conn_tracking()
        for attempt in range(2):
            conn = cache.get(key, take=True)
            if conn is not None and conn.sock is None:
                self._discard_keepalive_conn(conn)
                conn = None
            reused = conn is not None
            if conn is None:
                cache.clear()
                if secure:
                    conn = http.client.HTTPSConnection(host, port, timeout=self.timeout, context=context)
                else:
                    conn = http.client.HTTPConnection(host, port, timeout=self.timeout)
                with lock:
                    live.add(conn)

            try:
                conn.timeout = self.timeout
                if conn.sock is not None:
                    conn.sock.settimeout(self.timeout)
                conn.request(method, target, body=data, headers=headers)
                resp = conn.getresponse()
                status = resp.status
                reason = resp.reason
                resp_headers = resp.headers

                if 300 <= status < 400:
                    raw_err = resp.read(4096)
                    self._discard_keepalive_conn(conn)
                    raise urllib.error.HTTPError(
                        full_url,
                        status,
                        f'REDIRECT_BLOCKED: {reason}',
                        resp_headers,
                        io.BytesIO(raw_err),
                    )
                if status >= 400:
                    cl_raw = resp_headers.get('Content-Length')
                    try:
                        cl = int(cl_raw) if cl_raw is not None else None
                    except ValueError:
                        cl = None
                    if cl is not None and 0 <= cl <= _MAX_DIFY_ERROR_DRAIN_BYTES and not resp.will_close:
                        raw_err = resp.read()
                        close_after = resp.will_close
                    else:
                        raw_err = resp.read(4096)
                        close_after = True
                    if close_after or conn.sock is None:
                        self._discard_keepalive_conn(conn)
                    else:
                        cache.put(key, conn)
                    raise urllib.error.HTTPError(
                        full_url,
                        status,
                        reason,
                        resp_headers,
                        io.BytesIO(raw_err),
                    )

                raw = resp.read()
                if resp.will_close or conn.sock is None:
                    self._discard_keepalive_conn(conn)
                else:
                    cache.put(key, conn)
            except urllib.error.HTTPError:
                raise
            except _STALE_KEEPALIVE_ERRORS:
                self._discard_keepalive_conn(conn)
                if reused and attempt == 0:
                    continue
                raise
            except (TimeoutError, ssl.SSLError, ConnectionError, http.client.HTTPException):
                self._discard_keepalive_conn(conn)
                raise
            except OSError as exc:
                self._discard_keepalive_conn(conn)
                raise urllib.error.URLError(exc) from exc
            except BaseException:
                # 入池前的请求构造错误或调用取消也要注销，避免线程退出后只剩全局引用。
                self._discard_keepalive_conn(conn)
                raise
            else:
                return json.loads(raw.decode('utf-8'))

    def _request(self, route, data, content_type='application/json'):
        try:
            if self._use_keepalive_transport():
                return self._request_keepalive(route, data, content_type)
            headers = {'Authorization': 'Bearer ' + self.key, 'Accept': 'application/json'}
            if data is not None:
                headers['Content-Type'] = content_type
            request = urllib.request.Request(
                self.base_url + route,
                data=data,
                headers=headers,
                method='POST' if data is not None else 'GET',
            )
            with self._opener().open(request, timeout=self.timeout) as r:
                return json.load(r)
        except urllib.error.HTTPError as exc:
            dify_code, dify_msg = _extract_dify_http_error(exc, secrets=(getattr(self, 'key', ''),))
            exc.http_status = int(getattr(exc, 'code', 0) or 0)
            exc.dify_code = dify_code
            exc.dify_message = dify_msg
            raise

    def upload(self, path, *, _skip_cb=False):
        if isinstance(path, dict):
            raw = path['bytes']
            digest = hashlib.sha256(raw).hexdigest() if isinstance(raw, bytes) else None
            if not isinstance(raw, bytes) or digest != path['sha256']:
                raise ValueError('UPLOAD_IMAGE_IDENTITY_MISMATCH')
        else:
            raw = Path(path).read_bytes()
            digest = hashlib.sha256(raw).hexdigest()
        if raw.startswith(b'\x89PNG\r\n\x1a\n'):
            ext, mime = 'png', 'image/png'
        elif raw.startswith(b'\xff\xd8\xff'):
            ext, mime = 'jpg', 'image/jpeg'
        elif raw[:4] == b'RIFF' and raw[8:12] == b'WEBP':
            ext, mime = 'webp', 'image/webp'
        elif raw[:6] in (b'GIF87a', b'GIF89a'):
            ext, mime = 'gif', 'image/gif'
        else:
            raise ValueError('ORIGINAL_IMAGE_FORMAT_UNSUPPORTED')
        boundary = 'hx-' + uuid.uuid4().hex
        header = (
            f'--{boundary}\r\nContent-Disposition: form-data; name="user"\r\n\r\nhuaxia-native-context\r\n'
            f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="original.{ext}"\r\nContent-Type: {mime}\r\n\r\n'
        ).encode()
        body_bytes = header + raw + f'\r\n--{boundary}--\r\n'.encode()
        cb = None if _skip_cb else getattr(self, '_circuit_breaker', None)
        permit = cb.acquire_permit() if cb is not None else None
        response = None
        try:
            for attempt in range(DIFY_MAX_ATTEMPTS):
                try:
                    response = self._request('/files/upload', body_bytes, 'multipart/form-data; boundary=' + boundary)
                    if not isinstance(response, dict) or not response.get('id'):
                        raise DifyRunError('DIFY_UPLOAD_ID_MISSING', status='failed')
                    if cb is not None:
                        cb.record_success(permit=permit)
                    break
                except (
                    urllib.error.HTTPError,
                    TimeoutError,
                    urllib.error.URLError,
                    http.client.HTTPException,
                    ConnectionError,
                    ssl.SSLError,
                    json.JSONDecodeError,
                    DifyRunError,
                ) as exc:
                    transient = _is_transient_transport_error(exc)
                    if not transient or attempt >= DIFY_MAX_ATTEMPTS - 1:
                        if cb is not None:
                            cb.record_failure(is_transport_failure=transient, permit=permit)
                        try:
                            exc.upload_attempts = attempt + 1
                        except Exception:  # noqa: BLE001
                            pass
                        raise
                    time.sleep(_retry_delay(attempt))
        finally:
            if permit is not None and permit.probe and not permit.settled:
                cb.release_probe(permit=permit)
        return (
            {'type': 'image', 'transfer_method': 'local_file', 'upload_file_id': response['id']},
            {'sha256': digest, 'bytes': len(raw), 'resized': False},
        )

    def parse(self, message, state=None, history=None, image_paths=None, master_data=None):
        started = time.monotonic()
        cb = getattr(self, '_circuit_breaker', None)
        permit = cb.acquire_permit() if cb is not None else None
        try:
            files = []
            image_evidence = []
            attempts = []
            for path in image_paths or []:
                # 图片上传与工作流调用共用本次 parse 的熔断许可：上传失败同样计入闭合态失败数，
                # 半开探针上传失败则重开熔断窗口（而不是只归还探针）。
                try:
                    file_item, proof = self.upload(path, _skip_cb=True)
                except _DIFY_CALL_ERRORS as exc:
                    is_transport = _is_transient_transport_error(exc)
                    attempts.append({
                        'attempt': len(attempts) + 1,
                        'stage': 'upload',
                        'status': 'failed',
                        'error_type': type(exc).__name__,
                        'http_status': getattr(exc, 'code', None),
                        'dify_code': getattr(exc, 'dify_code', None),
                        'upload_attempts': getattr(exc, 'upload_attempts', None),
                        'transient': is_transport,
                    })
                    if cb is not None:
                        cb.record_failure(is_transport_failure=is_transport, permit=permit)
                    exc.attempts = list(attempts)
                    exc.elapsed_seconds = time.monotonic() - started
                    raise
                files.append(file_item)
                image_evidence.append(proof)
            # 兼容行内未升级的旧版 Dify Start 节点（message_json max_length=100000）：
            # 若仅因历史 preceding_private_messages 膨胀超 90,000 字符，优先按时间截断最旧条数保持明文 JSON；
            # 其余无 preceding_private_messages 的超长输入仍交由 pack_workflow_field (>900KB) 封包。
            msg_for_wire = message
            if (
                isinstance(message, dict)
                and isinstance(message.get('preceding_private_messages'), list)
                and message['preceding_private_messages']
            ):
                if len(json.dumps(message, ensure_ascii=False)) > 90_000:
                    prev_list = message['preceding_private_messages']
                    lo, hi, best_keep = 0, len(prev_list), 0
                    while lo <= hi:
                        mid = (lo + hi) // 2
                        cand = dict(message, preceding_private_messages=prev_list[-mid:] if mid else [])
                        if len(json.dumps(cand, ensure_ascii=False)) <= 90_000:
                            best_keep = mid
                            lo = mid + 1
                        else:
                            hi = mid - 1
                    msg_for_wire = dict(message, preceding_private_messages=prev_list[-best_keep:] if best_keep else [])
            if isinstance(msg_for_wire, dict) and isinstance(msg_for_wire.get('identity_profile'), dict):
                slim_id = _slim_identity_profile_for_wire(msg_for_wire['identity_profile'])
                if slim_id:
                    msg_for_wire = dict(msg_for_wire, identity_profile=slim_id)
                else:
                    msg_for_wire = {k: v for k, v in msg_for_wire.items() if k != 'identity_profile'}
            # 宿主专用 _repo_mq_ledger 绝不送入 Dify 工作流输入，避免扩大 state_json 与泄露内部账本。
            inputs = {
                'message_json': pack_workflow_field(msg_for_wire, 'message', limit=900_000),
                'state_json': workflow_state_input(state),
                'history_json': pack_workflow_field(history or [], 'history', limit=900_000),
                'images': files,
            }
            if master_data is not None:
                inputs['master_data_json'] = pack_workflow_field(master_data, 'master_data', limit=900_000)
            payload = json.dumps({'inputs': inputs, 'response_mode': 'blocking', 'user': 'huaxia-native-context'}, ensure_ascii=False).encode()
            model_retries = DIFY_MODEL_OUTPUT_RETRIES
            attempt = 0
            out = None
            result = None
            while True:
                try:
                    body = self._request('/workflows/run', payload)
                    if not isinstance(body, dict):
                        raise DifyRunError('DIFY_INVALID_RESPONSE_BODY', status='failed')
                    data = body.get('data') or {}
                    if not isinstance(data, dict) or data.get('status') != 'succeeded':
                        failed = data if isinstance(data, dict) else {}
                        reason = failed.get('error') or 'WORKFLOW_NOT_SUCCEEDED'
                        reason_l = str(reason).lower()
                        is_schema_drift = any(m in reason_l for m in _MODEL_SCHEMA_DRIFT_MARKERS)
                        if is_schema_drift and model_retries > 0:
                            model_retries -= 1
                            attempts.append({
                                'attempt': len(attempts) + 1,
                                'status': 'structured_output_invalid',
                                'workflow_run_id': body.get('workflow_run_id') or failed.get('id'),
                                'retried': True,
                            })
                            continue
                        is_quota = _quota_refusal(failed.get('code'), reason)
                        error = DifyRunError(
                            DIFY_QUOTA_EXHAUSTED if is_quota else reason,
                            body.get('workflow_run_id') or failed.get('id'),
                            status=failed.get('status') or 'failed',
                        )
                        error.workflow_id = failed.get('workflow_id')
                        if is_quota:
                            error.dify_code = DIFY_QUOTA_EXHAUSTED
                        elif is_schema_drift:
                            error.dify_code = 'structured_output_invalid'
                        elif failed.get('code') == 'rate_limit_exceeded':
                            error.dify_code = 'rate_limit_exceeded'
                        raise error
                    run_id = body.get('workflow_run_id') or data.get('id')
                    parsed_result = _workflow_result(message, data, run_id, getattr(self, 'require_run_id', False))
                    out = data['outputs']
                    # A run that succeeded but whose model output could not be parsed is re-run once (stateless input).
                    if model_retries > 0 and _model_issues_invalid(parsed_result):
                        model_retries -= 1
                        attempts.append({
                            'attempt': len(attempts) + 1,
                            'status': 'model_output_invalid',
                            'workflow_run_id': run_id,
                            'retried': True,
                        })
                        continue
                    result = parsed_result
                    attempts.append({'attempt': len(attempts) + 1, 'status': 'succeeded', 'workflow_run_id': run_id})
                    if cb is not None:
                        cb.record_success(permit=permit)
                    break
                except (
                    urllib.error.HTTPError,
                    DifyRunError,
                    TimeoutError,
                    urllib.error.URLError,
                    http.client.HTTPException,
                    ConnectionError,
                    ssl.SSLError,
                    json.JSONDecodeError,
                ) as exc:
                    transient = _is_transient_parse_error(exc)
                    is_transport = _is_transient_transport_error(exc) or (
                        isinstance(exc, DifyRunError)
                        and any(marker in str(exc).lower() for marker in _TRANSIENT_RUN_MARKERS)
                    )
                    attempts.append({
                        'attempt': len(attempts) + 1,
                        'status': 'failed',
                        'error_type': type(exc).__name__,
                        'http_status': getattr(exc, 'code', None),
                        'dify_code': getattr(exc, 'dify_code', None),
                        'workflow_run_id': getattr(exc, 'run_id', None),
                        'transient': transient,
                        'server_outcome': (
                            'unknown'
                            if isinstance(exc, (TimeoutError, urllib.error.URLError, http.client.HTTPException, ConnectionError, ssl.SSLError))
                            and not isinstance(exc, urllib.error.HTTPError)
                            else 'responded'
                        ),
                    })
                    if not transient or attempt >= DIFY_MAX_ATTEMPTS - 1:
                        if cb is not None:
                            cb.record_failure(is_transport_failure=is_transport, permit=permit)
                        exc.attempts = list(attempts)
                        exc.elapsed_seconds = time.monotonic() - started
                        raise
                    time.sleep(_retry_delay(attempt))
                    attempt += 1
        finally:
            if permit is not None and permit.probe and not permit.settled:
                cb.release_probe(permit=permit)
        # 透传工作流显式输出的裁剪 ES 请求、独立成交记录与旁路 message_analysis（无损解包归档并过滤截断哨兵）
        restore_workflow_side_outputs(result, out)
        evidence = {
            'workflow_run_id': body.get('workflow_run_id') or data.get('id'),
            'workflow_id': data.get('workflow_id'),
            'workflow_status': data['status'],
            'dify_elapsed_seconds': data.get('elapsed_time'),
            'elapsed_seconds': time.monotonic() - started,
            'created_at': data.get('created_at'),
            'finished_at': data.get('finished_at'),
            'images': image_evidence,
            'attempts': attempts,
        }
        if 'total_tokens' in data:
            evidence['total_tokens'] = data['total_tokens']
        evidence['used_llm'] = workflow_used_model(result, evidence)
        return result, evidence


_DEFAULT_DIFY_OPENER = DifyContextClient._opener
