"""专用联测通道。接收器负责认证，独立测试引擎消费，普通消息不经过这里。"""
from __future__ import annotations

import hashlib
import json
import logging
import os
from pathlib import Path
import sqlite3
import threading
import time

from huaxia.fuzzy_errors import log_fuzzy_error, match_error_response
from huaxia.im_protocol import build_dispatch_payload
from huaxia.media_store import parse_upload
from huaxia.parser_router import DOMAIN_TO_PARSER, RouteDecision
from huaxia.tester_live_inbox import LiveInbox, MODES
from huaxia.tester_live_protocol import (
    live_account_id, live_collector_id, normalize_live_message, prepare_live_media,
    verify_qtrade_webhook,
)


def configured_sources(env):
    """只接受显式列出的测试来源，拒绝通配或未配置专用身份的来源。"""
    collectors = frozenset(s.strip() for s in env.get('MSG_TESTER_LIVE_COLLECTORS', '').split(',') if s.strip())
    accounts = frozenset(s.strip() for s in env.get('MSG_TESTER_LIVE_ACCOUNTS', '').split(',') if s.strip())
    secrets = json.loads(env.get('MSG_TESTER_QTRADE_SECRETS_JSON', '').strip() or '{}')
    if (not isinstance(secrets, dict) or not secrets.keys() <= collectors
            or any(not isinstance(v, str) or not v.strip() for v in secrets.values())
            or any('*' in v or len(v) > 128 for v in collectors | accounts)):
        raise ValueError('INVALID_TESTER_SOURCE_CONFIG')
    return collectors, accounts, secrets


class LiveChannel:
    """所有入口共用一个持久化模式和变更游标。后台与浏览器的生命周期分离。"""

    def __init__(self, engine, inbox: LiveInbox, *, collectors, accounts=(), secrets=None):
        self.engine = engine
        self.inbox = inbox
        self.collectors = frozenset(collectors)
        self.accounts = frozenset(accounts)
        self.secrets = secrets or {}
        self.log = logging.getLogger('huaxia.msg_receiver')
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._threads = []

    def qtrade_source(self, headers, raw, path):
        return verify_qtrade_webhook(headers, raw, self.secrets, request_target=path)

    def belongs(self, authenticated, body):
        """只信认证所得身份。普通消息完全沿用原协议。"""
        if authenticated in self.collectors:
            claimed = live_collector_id(body)
            if claimed and claimed != authenticated:
                raise PermissionError('COLLECTOR_ID_MISMATCH')
            return True
        if isinstance(body, dict):
            # 禁止把身份不符的测试消息转入普通解析。
            for key in ('collector_id', 'source_id'):
                if str(body.get(key) or '').strip() in self.collectors:
                    raise PermissionError('COLLECTOR_ID_MISMATCH')
        return False

    def receive_file(self, cid, content_type, raw, qs, headers):
        upload = parse_upload(content_type, raw, qs, headers=headers)
        account = str(upload.get('self_id') or '').strip()
        if not account and len(self.accounts) == 1:
            account = next(iter(self.accounts))
        if not account or (self.accounts and account not in self.accounts):
            raise PermissionError('LIVE_ACCOUNT_FORBIDDEN')
        return self.inbox.media(self.engine.media_store, cid, account).save(upload)

    def receive(self, cid, body, *, parse=True):
        account = live_account_id(body)
        if self.accounts and account not in self.accounts:
            raise PermissionError('LIVE_ACCOUNT_FORBIDDEN')
        store = self.inbox.media(self.engine.media_store, cid, account)
        snapshot = getattr(self.engine, 'active_identity_snapshot', None) or getattr(self.engine, 'own_identity_snapshot', None)
        message = normalize_live_message(prepare_live_media(body, store), collector_id=cid, parse=parse,
                                         identity_profile=snapshot() if snapshot else None)
        if message.get('ignored'):
            return 200, {'accepted': True, **message}
        failed = []
        for i, att in enumerate(message['event']['attachments']):
            fid = att['file_id']
            if not store.available(fid):
                failed.append({'index': i, 'file_id': fid, 'type': att.get('type'),
                               'reason': 'FILE_NOT_UPLOADED'})
        code, ack = self.inbox.admit(message, missing=failed)
        self.log.info('[LIVE] admit id=%s mode=%s status=%s http=%d duplicate=%s missing=%d',
                      message['id'][:16], ack.get('domain'), ack.get('status') or ack.get('error'),
                      code, bool(ack.get('duplicate')), len(failed))
        if code == 200 and not ack.get('duplicate'):
            self._wake.set()
        return code, ack

    def start(self):
        for i in range(min(4, self.engine.max_workers)):
            thread = threading.Thread(target=self._loop, args=(i,), name=f'tester-live-{i}', daemon=True)
            self._threads.append(thread)
            thread.start()

    def close(self):
        self._stop.set()
        self._wake.set()
        for thread in self._threads:
            thread.join()
        self.engine.close()
        self.inbox.close()

    def _loop(self, index):
        next_check = 0.
        while not self._stop.is_set():
            task = None
            try:
                if not index and time.monotonic() >= next_check:
                    next_check = time.monotonic() + 3
                    for pending in self.inbox.pending_unknown():
                        try:
                            self._recover(pending)
                        except Exception as exc:
                            self.log.error('[LIVE] result check failed kind=%s', type(exc).__name__)
                task = self.inbox.claim()
                if task:
                    self._run(task)
                    continue
            except Exception as exc:
                self.log.error('[LIVE] worker failure kind=%s', type(exc).__name__)
                if task:
                    try:
                        self.inbox.finish(task['id'], 'unknown', error='PARSE_OUTCOME_UNKNOWN')
                    except sqlite3.Error:
                        self.log.error('[LIVE] failed to persist task state')
            self._wake.wait(0.25)
            self._wake.clear()

    def _recover(self, task, *, confirmed_revision=None):
        """查询有提交凭据的原回执。网络故障或进程退出不自动重投 Dify。"""
        if task['mode'] == 'es_fuzzy':
            # 独立查询没有外部业务副作用，进程中断也不自动重算历史。
            status, extra = 'failed', {'stage': 'es', 'error': 'SEARCH_INTERRUPTED'}
        else:
            code, data = self.engine.tester_jobs.status(task['mode'], task['internal_session'], task['id'])
            if code == 200:
                status = 'succeeded'
                extra = {'stage': 'done', 'turn': data['turn'], 'timings_ms': data.get('timings_ms')}
            elif data.get('status') == 'failed':
                status, extra = 'failed', {'stage': data.get('stage'), 'error': data.get('error')}
            elif confirmed_revision is not None and (code == 404 or
                    (code == 504 and data.get('status') == 'unknown')):
                # 仅回执不存在、或原执行线程已终结但远端状态未知时才允许核对。
                status, extra = 'failed', {'stage': 'reviewed', 'error': 'NO_RESULT_AFTER_REVIEW'}
            else:
                return None
        if self.inbox.finish(task['id'], status, expected_revision=confirmed_revision, **extra):
            return status
        return None

    def resolve(self, body):
        if (not isinstance(body, dict) or body.get('confirmed') is not True
                or not isinstance(body.get('id'), str) or type(body.get('seq')) is not int
                or not 0 < body['seq'] < 2**63):
            return 422, {'error': 'LIVE_REVIEW_INVALID'}
        if body.get('stream_id') != self.inbox.stream:
            return 409, {'error': 'MODE_CHANGED', 'state': self.inbox.state()}
        task = self.inbox.unknown(body['id'], body['seq'])
        if task:
            try:
                status = self._recover(task, confirmed_revision=body['seq'])
            except Exception:
                return 503, {'error': 'LIVE_CHECK_FAILED'}
            if status:
                self.log.info('[LIVE] original task reviewed id=%s status=%s', task['id'], status)
                self._wake.set()
                return 200, {'status': status, 'state': self.inbox.state()}
        return 409, {'error': 'LIVE_NOT_RESOLVABLE', 'state': self.inbox.state()}

    def _run(self, task):
        mode, mid, sid = task['mode'], task['id'], task['internal_session']
        started = time.monotonic()

        def finish(status, **result):
            self.inbox.finish(mid, status, **result)
            self.log.info('[LIVE] finish id=%s mode=%s version=%s status=%s stage=%s error=%s ms=%.1f',
                          mid[:16], mode, task['version'], status, result.get('stage'), result.get('error') or '-',
                          (time.monotonic() - started) * 1000)

        if mode == 'es_fuzzy':
            self.inbox.progress(mid, 'es')
            if not task['raw_text'].strip():
                finish('skipped', error='NO_SEARCHABLE_TEXT', stage='es')
                return
            try:
                es = self.engine.es_service
                payload_fm = {'text': task['raw_text'], 'size': 10}
                if callable(getattr(es, 'fuzzy_match_cached', None)):
                    result = es.fuzzy_match_cached(payload_fm, respect_circuit_breaker=True)
                else:
                    result = es.fuzzy_match(payload_fm)
            except Exception as exc:
                _, detail = match_error_response(exc)
                log_fuzzy_error(self.log, exc, detail)
                finish('failed', error=detail['error'], stage='es', fuzzy_error=detail)
                return
            finish('succeeded', es_result=result, stage='done')
            return
        decision = RouteDecision(target_parser=DOMAIN_TO_PARSER[mode], domain=mode,
                                 matched_layer='L1_EXPLICIT', collector_id=task['collector_id'],
                                 reason=f"联测手动模式 v{task['version']}").to_dict()
        payload = build_dispatch_payload({**task['event'], 'session_id': sid}, mode, route_decision=decision)
        payload['source_account_id'] = task['account_id']
        for key in ('counterparty_id', 'counterparty_institution', 'counterparty_type',
                    'counterparty_remark', 'sender_name', 'identity_profile', 'preceding_private_messages',
                    'source_sequence'):
            if key in task['event']:
                payload[key] = task['event'][key]
        jobs = self.engine.tester_jobs
        code, result = jobs.submit(payload)
        stage = None
        while code == 202:
            if result.get('stage') and result['stage'] != stage:
                stage = result['stage']
                self.inbox.progress(mid, stage)
            if self._stop.is_set():
                return
            if hasattr(jobs, 'wait_update'):
                code, result = jobs.wait_update(mode, sid, mid, last_stage=stage, timeout=0.5)
            else:
                if self._stop.wait(0.1):
                    return
                code, result = jobs.status(mode, sid, mid)
        status = 'succeeded' if code == 200 else ('unknown' if code == 504 else 'failed')
        finish(status, error=result.get('error', ''), turn=result.get('turn'),
               stage=result.get('stage', ''), timings_ms=result.get('timings_ms'))


def tester_paths(env, root: Path):
    def resolve(value):
        return (root / value).resolve()
    data = resolve(env.get('MSG_RECEIVER_DATA_DIR') or 'outputs/msg_receiver_runtime')
    directory = resolve(env.get('MSG_TESTER_DATA_DIR') or data.with_name(data.name + '-tester'))
    occupied = [data]
    for k in ('MSG_RECEIVER_MEDIA_DIR', 'SQLITE_DB_PATH', 'MSG_RECEIVER_DB_PATH', 'MSG_RECEIVER_LOG_DIR'):
        value = env.get(k)
        if value and value != ':memory:':
            occupied.append(resolve(value))
    if any(d.is_relative_to(directory) or directory.is_relative_to(d) for d in occupied):
        raise ValueError('TESTER_DATA_MUST_BE_SEPARATE')
    return directory


def check_scope(root, ordinary, *, env=None):
    env = os.environ if env is None else env
    collectors, accounts, secrets = configured_sources(env)
    if (env.get('MSG_TESTER_LIVE_INITIAL_MODE') or 'money_market') not in MODES:
        raise ValueError('INVALID_TESTER_INITIAL_MODE')
    cfg = ordinary.parser_router.config_snapshot()
    known = set(cfg['configured_collector_keys']) | set(cfg['configured_collector_secrets']) | set(secrets)
    if not collectors <= known:
        raise ValueError('TESTER_COLLECTOR_CREDENTIALS_REQUIRED')
    scope = json.dumps([sorted(collectors), sorted(accounts)], ensure_ascii=False, separators=(',', ':'))
    shard = hashlib.sha256(scope.encode()).hexdigest()
    location = root / 'live' / shard
    # 名单变化不可静默开启另一条空通道，避免重传被当作新消息。
    if any(p.parent != location for p in (root / 'live').glob('*/registration.sqlite3')):
        raise ValueError('TESTER_SCOPE_CHANGED')
    return collectors, accounts, secrets, scope, location


def make_channel(local, make_engine, root, ordinary, *, env=None):
    collectors, accounts, secrets, scope, location = check_scope(root, ordinary, env=env)
    if not collectors:
        return None
    env = os.environ if env is None else env
    location.mkdir(parents=True, exist_ok=True)
    engine = make_engine(location, local)
    try:
        inbox = LiveInbox(location / 'registration.sqlite3', scope, reorder_ms=ordinary.im_reorder_window_ms,
                          label=f'联测通道 · {len(collectors)} 个采集源',
                          initial_mode=env.get('MSG_TESTER_LIVE_INITIAL_MODE') or 'money_market')
    except BaseException:
        engine.close()
        raise
    return LiveChannel(engine, inbox, collectors=collectors, accounts=accounts, secrets=secrets)



def tester_settings(path, parse_value):
    """只读测试实例自己的配置。不得借用生产库、消息总线和下游地址。"""
    values = {}
    if path.is_file():
        for line in path.read_text(encoding='utf-8-sig').splitlines():
            if not line.strip() or line.lstrip().startswith('#') or '=' not in line:
                continue
            key, value = line.split('=', 1)
            key = key.strip().removeprefix('export ').strip()
            if key.startswith(('DIFY_', 'ES_', 'BUSINESS_ES_', 'MASTER_DB_', 'OWN_')) or key in (
                'LLM_ENABLED', 'ENGINE_MODE', 'MASTER_DATA_SOURCE_MODE', 'HTTP_CA_FILE',
                'REPO_DEAL_CONDITION_RULE',
            ):
                values[key] = parse_value(value)
    return values


def exclusive_directory(directory):
    """一个测试目录一次只能由一个进程认领，进程退出时 SQLite 自动释放文件锁。"""
    directory.mkdir(parents=True, exist_ok=True)
    guard = sqlite3.connect(str(directory / 'instance.sqlite3'), timeout=0, isolation_level=None)
    try:
        guard.execute('BEGIN EXCLUSIVE')
    except BaseException:
        guard.close()
        raise RuntimeError('TESTER_DIRECTORY_IN_USE') from None
    return guard
