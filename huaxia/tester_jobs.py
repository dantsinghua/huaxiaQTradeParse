"""手工测试台的单条解析任务，复用接收端的会话 FIFO，不接管 IM 消息。"""
from __future__ import annotations

import hashlib
import http.client
import json
import logging
import os
import threading
import time
import urllib.error
from collections import Counter, OrderedDict
from contextlib import contextmanager
from dataclasses import dataclass, field

from huaxia.context_client import DIFY_QUOTA_EXHAUSTED, DifyRunError, is_dify_quota_exhausted
from huaxia.parser_router import PARSER_TO_DOMAIN, normalize_parser_target
from huaxia.tester_replay import WORKFLOW_RESULT_ERRORS

_DIFY_HTTP_ERROR_CODES = frozenset({
    'WORKFLOW_NOT_PUBLISHED', 'WORKFLOW_NOT_FOUND', 'PAYLOAD_TOO_LARGE',
    'INVALID_PARAM', 'NOT_WORKFLOW_APP', 'UNAUTHORIZED', 'INVALID_API_KEY', 'FORBIDDEN',
})


class SessionBusy(RuntimeError):
    """重置期间不能接收任务，活动任务完成前也不能重置。"""


class ParseStoreUnavailable(RuntimeError):
    """无法核实是否已保存时不允许重新执行。"""


def _storage_call(method, *args):
    try:
        return method(*args)
    except Exception as exc:
        # 数据库驱动的异常可能包含连接信息或原始报文，不能透传给测试台。
        raise ParseStoreUnavailable('PARSE_STATUS_UNAVAILABLE') from exc


_DEFAULT_WAIT_TIMEOUT_S = 900.0


def _wait_timeout_seconds() -> float:
    raw = os.environ.get('TESTER_JOB_WAIT_TIMEOUT_SECONDS')
    try:
        value = float(raw) if raw not in (None, '') else _DEFAULT_WAIT_TIMEOUT_S
    except (TypeError, ValueError):
        value = _DEFAULT_WAIT_TIMEOUT_S
    if value != value or value in (float('inf'), float('-inf')):
        value = _DEFAULT_WAIT_TIMEOUT_S
    return max(5.0, value)


@dataclass
class _Job:
    key: tuple[str, str, str]
    digest: str
    state: str = 'queued'
    stage: str = 'queue'
    since: float = field(default_factory=time.monotonic)
    timings: dict = field(default_factory=dict)
    code: int = 202
    turn: dict | None = None
    error: str = ''
    done: threading.Event = field(default_factory=threading.Event)

    def advance(self, stage: str) -> None:
        now = time.monotonic()
        ms = self.timings.get(self.stage, 0) + (now - self.since) * 1000
        self.timings[self.stage] = round(ms, 2)
        self.stage, self.since = stage, now

    def response(self, *, sync: bool = False) -> tuple[int, dict]:
        if sync and self.code == 200 and self.turn is not None:
            return 200, self.turn
        domain, sid, mid = self.key
        times = self.timings.copy()
        if not self.done.is_set():
            times[self.stage] = round(times.get(self.stage, 0) + (time.monotonic() - self.since) * 1000, 2)
        times['total'] = round(sum(times.values()), 2)
        out = {
            'domain': domain, 'session_id': sid, 'message_id': mid, 'status': self.state,
            'stage': self.stage, 'timings_ms': times,
        }
        if self.turn is not None:
            out['turn'] = self.turn
        if self.error:
            out['error'] = self.error
        return self.code, out


class TesterJobs:
    """按业务域、会话、消息编号区分。状态读取不等待解析中的会话锁。"""

    def __init__(self, hub) -> None:
        self.hub = hub
        self._lock = threading.Lock()
        self._local = threading.local()
        self._active: dict[tuple, _Job] = {}
        self._finished: OrderedDict[tuple, _Job] = OrderedDict()
        self._failed: OrderedDict[tuple, _Job] = OrderedDict()
        self._resetting: set[tuple] = set()
        self._reading: Counter = Counter()
        self._state_cv = threading.Condition(self._lock)

    @staticmethod
    def _key(domain, sid, mid) -> tuple[str, str, str]:
        if domain not in ('spot_bond', 'money_market'):
            raise ValueError('PARSE_DOMAIN_REQUIRED')
        for val, limit in ((sid, 180), (mid, 191)):
            if not isinstance(val, str) or not val.strip() or len(val.strip()) > limit:
                raise ValueError('PARSE_ID_REQUIRED')
        return domain, sid.strip(), mid.strip()

    def phase(self, stage: str) -> None:
        job = getattr(self._local, 'job', None)
        if job is not None:
            with self._lock:
                job.advance(stage)
                self._state_cv.notify_all()

    def wait_update(
        self,
        domain: str,
        session_id: str,
        message_id: str,
        last_stage: str | None = None,
        *,
        timeout: float = 0.5,
    ) -> tuple[int, dict]:
        """事件驱动等待解析任务阶段变化或完成，替代固定 100ms 忙轮询。"""
        key = self._key(domain, session_id, message_id)
        with self._lock:
            job = self._cached(key)
            if job is not None and not job.done.is_set() and job.stage == last_stage:
                self._state_cv.wait(timeout=max(0.01, float(timeout)))
        return self.status(domain, session_id, message_id)

    def for_storage(self, message: dict) -> dict:
        job = getattr(self._local, 'job', None)
        return {**message, '_tester_request_sha256': job.digest} if job is not None else message

    def _stored(self, key: tuple) -> _Job | None:
        if self.hub.db_store is None:
            return None
        stored = _storage_call(self.hub.db_store.load_tester_turn, *key)
        if stored is None:
            return None
        digest, turn = stored
        job = _Job(key, digest, state='succeeded', stage='done', code=200, turn=turn)
        job.done.set()
        return job

    @contextmanager
    def resetting(self, domain, sid):
        scope = (domain, sid)
        with self._lock:
            if scope in self._resetting or self._reading[scope] or any(k[:2] == scope for k in self._active):
                raise SessionBusy('SESSION_BUSY')
            self._resetting.add(scope)
        completed = False
        try:
            yield
            completed = True
        finally:
            with self._lock:
                self._resetting.remove(scope)
                if completed:
                    for cache in (self._finished, self._failed):
                        for key in list(cache):
                            if key[:2] == scope:
                                del cache[key]
            if completed:
                evict = getattr(getattr(self.hub, '_dispatcher', None), 'evict_session', None)
                if callable(evict):
                    try:
                        evict(f'tester::{domain}::{sid}')
                    except Exception:
                        pass

    def _cached(self, key):
        return self._active.get(key) or self._finished.get(key) or self._failed.get(key)

    @contextmanager
    def _lookup(self, key, *, retry_digest=None):
        """查询数据库时放开任务锁。仅同一会话在此次读取结束前不能重置。"""
        scope = key[:2]
        with self._lock:
            if scope in self._resetting:
                raise SessionBusy('SESSION_BUSY')
            self._reading[scope] += 1
            job = self._cached(key)
        try:
            # 事务失败的同内容重提必须先回查持久回执。结果未知、已提交、不同报文均不得重跑。
            retry = (job is not None and job.digest == retry_digest and job.state == 'failed'
                     and job.code == 500 and job.stage == 'database' and self.hub.db_store is not None)
            stored = self._stored(key) if job is None or job.state == 'unknown' or retry else None
            with self._lock:
                cached = self._cached(key)
                if retry and cached is job:
                    self._failed.pop(key, None)
                    cached = None
                if stored and cached and cached.state == 'unknown' and stored.digest == cached.digest:
                    cached = stored
                yield cached or stored
        finally:
            with self._lock:
                self._reading[scope] -= 1
                if not self._reading[scope]:
                    del self._reading[scope]

    def status(self, domain, session_id, message_id) -> tuple[int, dict]:
        key = self._key(domain, session_id, message_id)
        with self._lookup(key) as job:
            return job.response() if job is not None else (404, {'error': 'PARSE_TASK_NOT_FOUND'})

    def submit(self, body: dict, *, wait: bool = False) -> tuple[int, dict]:
        key = self._key(body.get('domain'), body.get('session_id'), body.get('message_id'))
        route = body.get('route_decision')
        if isinstance(route, dict) and route.get('domain', key[0]) != key[0]:
            return 409, {'error': 'PARSE_DOMAIN_CONFLICT'}
        if not isinstance(route, dict) or not route.get('domain'):
            target = body.get('target_parser') if body.get('target_parser') is not None else body.get('parser')
            parser_domain = PARSER_TO_DOMAIN.get(normalize_parser_target(target))
            if parser_domain and parser_domain != key[0]:
                return 409, {'error': 'PARSE_DOMAIN_CONFLICT'}
        # 入队前先解析等待上限：配置乱写时回落默认值，不能在任务已入队后才抛异常。
        wait_timeout = _wait_timeout_seconds() if wait else 0.0
        payload = {**body, 'session_id': key[1], 'message_id': key[2]}
        digest = hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        future = None
        with self._lookup(key, retry_digest=digest) as job:
            if job is not None and job.digest != digest:
                return 409, {'error': 'MESSAGE_ID_CONFLICT'}
            if job is None:
                if len(self._active) >= max(8, self.hub.max_workers * 8):
                    return 429, {'error': 'PARSE_QUEUE_FULL'}
                job = _Job(key, digest)
                self._active[key] = job
                try:
                    wrapper = {
                        '_tester_job': job,
                        'message_id': key[2],
                        'source_account_id': str(payload.get('source_account_id') or '').strip(),
                        'conversation_id': str(payload.get('conversation_id') or key[1]).strip(),
                        'body': payload,
                    }
                    future = self.hub._dispatcher.submit(
                        wrapper,
                        session_key=f'tester::{key[0]}::{key[1]}',
                    )
                except Exception:
                    del self._active[key]
                    raise
            if not wait:
                response = job.response()
        # 已结束的 Future 会在注册线程同步执行回调，须先退出持锁的 _lookup。
        if future is not None:
            future.add_done_callback(lambda _: self._dispatch_done(job))
        if not wait:
            return response
        if not job.done.wait(timeout=wait_timeout):
            with self._lock:
                if not job.done.is_set():
                    domain, sid, mid = job.key
                    return 504, {
                        'domain': domain, 'session_id': sid, 'message_id': mid,
                        'status': job.state, 'stage': job.stage, 'error': 'PARSE_WAIT_TIMEOUT',
                    }
        return job.response(sync=True)

    def _dispatch_done(self, job: _Job) -> None:
        """重投失败或队列取消时，任务没有进入 dispatch，也要唤醒等待和回查方。"""
        if job.done.is_set():
            return
        with self._lock:
            if self._active.get(job.key) is job:
                self._finish_locked(job, 'failed', 503, 'PARSE_DISPATCH_FAILED', None)

    def _finish_locked(self, job, state, code, error, turn) -> None:
        job.advance('done' if state == 'succeeded' else job.stage)
        job.state, job.code, job.error, job.turn = state, code, error, turn
        job.done.set()
        del self._active[job.key]
        cache = self._finished if state == 'succeeded' else self._failed
        cache[job.key] = job
        limit = 256 if state == 'succeeded' and self.hub.db_store is not None else self.hub._max_sessions
        while len(cache) > limit:
            cache.popitem(last=False)
        self._state_cv.notify_all()

    def dispatch(self, item: dict, _prev: str) -> tuple[dict, str]:
        job = item.get('_tester_job')
        if not isinstance(job, _Job):
            return self.hub.parse_message(item), '{}'
        with self._lock:
            job.state = 'running'
            job.advance('session')
        self._local.job = job
        state, code, error, turn = 'failed', 500, 'PARSE_FAILED', None
        try:
            turn = self.hub.parse_message(item['body'])
            state, code, error = 'succeeded', 200, ''
            if self.hub.db_store is not None:
                try:
                    _storage_call(self.hub.db_store.save_tester_reply, turn, job.digest)
                except ParseStoreUnavailable as exc:
                    # 业务轮次已提交，附加回执失败时也不允许再解析一次。
                    self.hub.logger.warning('[TESTER-PARSE] reply snapshot failed: %s', type(exc).__name__)
        except Exception as exc:
            if isinstance(exc, ValueError):
                code, error = 422, 'PARSE_INPUT_INVALID'
            if (is_dify_quota_exhausted(exc)
                    and not any(a.get('server_outcome') == 'unknown' for a in getattr(exc, 'attempts', ()))):
                state, code, error = 'failed', 429, DIFY_QUOTA_EXHAUSTED
            elif (isinstance(exc, DifyRunError) and getattr(exc, 'status', '') in ('failed', 'stopped', 'circuit_open')
                    and not any(a.get('server_outcome') == 'unknown' for a in getattr(exc, 'attempts', ()))):
                err_msg = str(exc).strip()
                state, code, error = 'failed', 502, (
                    err_msg if err_msg in WORKFLOW_RESULT_ERRORS
                    or err_msg in ('DIFY_CIRCUIT_OPEN', 'DIFY_CIRCUIT_HALF_OPEN_BUSY')
                    else 'DIFY_WORKFLOW_FAILED'
                )
            elif isinstance(exc, urllib.error.HTTPError) and (
                    str(getattr(exc, 'dify_code', '') or '').strip().upper() in _DIFY_HTTP_ERROR_CODES
                    or (400 <= exc.code < 500 and exc.code not in (408, 429))):
                dc = str(getattr(exc, 'dify_code', '') or '').strip().upper()
                state, code, error = 'failed', exc.code, (dc if dc in _DIFY_HTTP_ERROR_CODES else f'DIFY_HTTP_{exc.code}')
            elif isinstance(exc, RuntimeError) and (
                    str(exc).strip() == 'TESTER_DIFY_REQUIRED' or str(exc).strip() in WORKFLOW_RESULT_ERRORS):
                state, code, error = 'failed', 502, str(exc).strip()
            elif (isinstance(exc, (TimeoutError, ConnectionError, http.client.HTTPException, DifyRunError))
                    or (isinstance(exc, urllib.error.HTTPError) and exc.code in (408, 429, 500, 502, 503, 504))
                    or (isinstance(exc, urllib.error.URLError) and not isinstance(exc, urllib.error.HTTPError))):
                state, code, error = 'unknown', 504, 'PARSE_OUTCOME_UNKNOWN'
            if self.hub.db_store is not None and job.stage in ('database', 'mq', 'delivery'):
                # 业务事务先于下游提交。后续异常只影响回执，不应让页面重跑解析。
                try:
                    saved = self._stored(job.key)
                except ParseStoreUnavailable:
                    state, code, error = 'unknown', 504, 'PARSE_OUTCOME_UNKNOWN'
                else:
                    if saved is not None and saved.digest == job.digest:
                        state, code, error, turn = 'succeeded', 200, '', saved.turn
            self.hub.logger.warning('[TESTER-PARSE] stage=%s status=%s error=%s exception=%s',
                                    job.stage, state, error, type(exc).__name__)
            if state != 'succeeded':
                # 外层会话调度器负责把异常登记在 Future，下面的 finally 通知回查方。
                raise
        finally:
            del self._local.job
            with self._lock:
                self._finish_locked(job, state, code, error, turn)
            if getattr(self.hub, 'tester_sandbox', False):
                logging.getLogger('huaxia.msg_receiver').info(
                    '[TESTER-PARSE] task=%s domain=%s status=%s http=%d ms=%s',
                    hashlib.sha256(job.key[2].encode()).hexdigest()[:16], job.key[0],
                    state, code, json.dumps(job.timings, sort_keys=True, separators=(',', ':')),
                )
        return {}, '{}'
