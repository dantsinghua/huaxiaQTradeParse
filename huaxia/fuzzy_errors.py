"""模糊匹配错误在各自边界定性。只对外提供固定码和可追溯的请求编号。"""

from __future__ import annotations

import http.client
import json
import logging
from pathlib import Path
import urllib.error
import uuid


class MatchInputError(ValueError):
    """只有请求字段校验抛出此异常。"""


class MatchDeadline(TimeoutError):
    def __init__(self, reason='MATCH_DEADLINE'):
        self.reason = reason
        super().__init__('ELASTICSEARCH_MSEARCH_TIMEOUT')


class EsResponseError(RuntimeError):
    def __init__(self, reason: str, status=None):
        self.status = status if type(status) is int and 400 <= status <= 599 else None
        if self.status in (408, 504) and reason != 'ES_HTTP_TIMEOUT':
            reason = 'ES_SEARCH_TIMEOUT'
        elif self.status == 429:
            reason = 'ES_REJECTED'
        elif self.status == 503 and reason != 'ES_CIRCUIT_OPEN':
            reason = 'ES_SERVICE_UNAVAILABLE'
        self.reason = reason
        suffix = {'ES_SEARCH_TIMEOUT': 'TIMEOUT', 'ES_INVALID_RESPONSE': 'INVALID'}.get(reason, 'FAILED')
        super().__init__('ELASTICSEARCH_MSEARCH_' + suffix)


class MasterRefreshError(RuntimeError):
    """数据库直查模式在匹配前刷新主数据失败。"""


# 原因 -> HTTP、业务码、来源、是否值得手动重试。转发时也据此核对接收端响应。
_FAILURES = {
    'MATCH_DEADLINE': (504, 'ES_TIMEOUT', 'matcher', True),
    'ES_IO_TIMEOUT': (504, 'ES_TIMEOUT', 'es_transport', True),
    'ES_HTTP_TIMEOUT': (504, 'ES_TIMEOUT', 'elasticsearch', True),
    'ES_SEARCH_TIMEOUT': (504, 'ES_TIMEOUT', 'elasticsearch', True),
    'ES_REJECTED': (503, 'ES_BUSY', 'elasticsearch', True),
    'ES_SERVICE_UNAVAILABLE': (503, 'ES_UNAVAILABLE', 'elasticsearch', True),
    'ES_CIRCUIT_OPEN': (503, 'ES_UNAVAILABLE', 'matcher', True),
    'ES_CONNECTION_FAILED': (503, 'ES_UNAVAILABLE', 'es_transport', True),
    'ES_HTTP_ERROR': (502, 'ES_QUERY_FAILED', 'elasticsearch', False),
    'ES_ITEM_ERROR': (502, 'ES_QUERY_FAILED', 'elasticsearch', False),
    'ES_SHARD_FAILED': (502, 'ES_QUERY_FAILED', 'elasticsearch', False),
    'ES_BULK_ERROR': (502, 'ES_QUERY_FAILED', 'elasticsearch', False),
    'ES_INVALID_RESPONSE': (502, 'ES_QUERY_FAILED', 'elasticsearch', False),
    'MASTER_REFRESH_TIMEOUT': (504, 'MASTER_REFRESH_TIMEOUT', 'master_data', True),
    'MASTER_REFRESH_FAILED': (503, 'MASTER_REFRESH_FAILED', 'master_data', True),
    'INTERNAL_ERROR': (500, 'FUZZY_INTERNAL_ERROR', 'matcher', False),
    'RECEIVER_IO_TIMEOUT': (504, 'RECEIVER_TIMEOUT', 'receiver', True),
    'RECEIVER_CONNECTION_FAILED': (503, 'RECEIVER_UNAVAILABLE', 'receiver', True),
    'RECEIVER_INVALID_RESPONSE': (502, 'RECEIVER_INVALID_RESPONSE', 'receiver', False),
    'RECEIVER_HTTP_ERROR': (502, 'RECEIVER_ERROR', 'receiver', False),
    'TESTER_INTERNAL_ERROR': (500, 'FUZZY_INTERNAL_ERROR', 'tester', False),
}
_INPUT_ERRORS = {
    'MATCH_BODY_INVALID', 'MATCH_TEXT_INVALID', 'MATCH_TEXT_CONTROL_CHARS_INVALID',
    'MATCH_SIZE_INVALID', 'MATCH_TYPES_INVALID', 'MATCH_TYPE_INVALID', 'ENTITY_TYPE_NOT_ENABLED',
}


def _response(reason, rid, status=None):
    code, error, source, retryable = _FAILURES[reason]
    data = dict(error=error, source=source, reason=reason, retryable=retryable, request_id=rid)
    if type(status) is int and 400 <= status <= 599:
        data['upstream_status'] = status
    return code, data


def _input_error(error, rid):
    code = error if isinstance(error, str) and error in _INPUT_ERRORS else 'MATCH_BODY_INVALID'
    return 422, dict(error=code, source='input', reason='INVALID_INPUT', retryable=False, request_id=rid)


def fuzzy_error_response(exc: Exception, *, gateway=False, request_id='') -> tuple[int, dict]:
    """只在接收端转发或 ES 通信边界推断原生网络异常的来源。"""
    rid = request_id or uuid.uuid4().hex
    if isinstance(exc, MatchInputError):
        return _input_error(exc.args[0].split(':', 1)[0], rid)
    if isinstance(exc, (MatchDeadline, EsResponseError)):
        return _response(exc.reason, rid, getattr(exc, 'status', None))
    if isinstance(exc, MasterRefreshError):
        return _response('MASTER_REFRESH_TIMEOUT' if isinstance(exc.__cause__, TimeoutError)
                         else 'MASTER_REFRESH_FAILED', rid)
    if isinstance(exc, urllib.error.HTTPError):
        if gateway:
            reason = 'RECEIVER_IO_TIMEOUT' if exc.code in (408, 504) else 'RECEIVER_HTTP_ERROR'
        else:
            reason = {408: 'ES_HTTP_TIMEOUT', 504: 'ES_HTTP_TIMEOUT', 429: 'ES_REJECTED',
                      503: 'ES_SERVICE_UNAVAILABLE'}.get(exc.code, 'ES_HTTP_ERROR')
        return _response(reason, rid, exc.code)
    cause = exc.reason if isinstance(exc, urllib.error.URLError) else exc
    if isinstance(cause, TimeoutError):
        return _response('RECEIVER_IO_TIMEOUT' if gateway else 'ES_IO_TIMEOUT', rid)
    if isinstance(exc, (urllib.error.URLError, ConnectionError, http.client.HTTPException)):
        return _response('RECEIVER_CONNECTION_FAILED' if gateway else 'ES_CONNECTION_FAILED', rid)
    if gateway and isinstance(exc, (json.JSONDecodeError, UnicodeDecodeError)):
        return _response('RECEIVER_INVALID_RESPONSE', rid)
    return _response('TESTER_INTERNAL_ERROR' if gateway else 'INTERNAL_ERROR', rid)


def match_error_response(exc: Exception, request_id='') -> tuple[int, dict]:
    """处理完整匹配流程时只认已标明来源的异常，避免把本地异常误报成 ES 故障。"""
    if isinstance(exc, (MatchInputError, MatchDeadline, EsResponseError, MasterRefreshError)):
        return fuzzy_error_response(exc, request_id=request_id)
    return _response('INTERNAL_ERROR', request_id or uuid.uuid4().hex)


def receiver_fuzzy_response(code, body, rid):
    """仅转发匹配协议的字段，旧版接收端或代理的错误正文不得进入页面。"""
    if code == 200:
        if (isinstance(body, dict) and not body.get('error') and isinstance(body.get('matches'), list)
                and all(isinstance(row, dict) for row in body['matches'])):
            return code, body
        return _response('RECEIVER_INVALID_RESPONSE', rid)
    data = body if isinstance(body, dict) else {}
    if code == 422:
        return _input_error(data.get('error'), rid)
    reason = data.get('reason')
    if isinstance(reason, str) and reason in _FAILURES:
        result = _response(reason, rid, data.get('upstream_status'))
        if (code == result[0] and data.get('error') == result[1]['error']
                and data.get('source') == result[1]['source']):
            return result
    if code in (408, 504):
        return _response('RECEIVER_IO_TIMEOUT', rid, code)
    return _response('RECEIVER_HTTP_ERROR', rid, code)


def log_fuzzy_error(logger: logging.Logger, exc: Exception, data: dict) -> None:
    # 只记录类名与出错位置，不记录异常消息、正文、URL 或上游响应。
    cause = exc.__cause__ or exc
    tb = cause.__traceback__
    while tb and tb.tb_next:
        tb = tb.tb_next
    where = f'{Path(tb.tb_frame.f_code.co_filename).name}:{tb.tb_lineno}' if tb else '-'
    logger.log(logging.ERROR if data['error'] == 'FUZZY_INTERNAL_ERROR' else logging.WARNING,
               '[ES_FUZZY] request_id=%s source=%s error=%s reason=%s upstream_status=%s kind=%s at=%s',
               data['request_id'], data['source'], data['error'], data['reason'],
               data.get('upstream_status', '-'), type(cause).__name__, where)
