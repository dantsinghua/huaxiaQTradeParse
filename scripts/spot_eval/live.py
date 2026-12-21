"""仅执行本地 Dify 验证。每会话串行，保留真实运行号、总耗时和断点。不启动接收或投递服务。"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import re
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlparse

from huaxia.context_client import _model_output_invalid
from huaxia.es_sync_fuzzy import business_es_override
from huaxia.terminal_messages import previous_private_by_id
from huaxia.workflow_candidates import workflow_candidates
from huaxia.workflow_wire import loads_workflow_object, validate_workflow_identity, workflow_state_input

from . import report_failure
from .project import local_fuzzy_service


def encode(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(',', ':'), allow_nan=False)


def compact_id(v):
    return hashlib.sha256(encode(v).encode()).hexdigest()


def category(error):
    s = str(error).lower()
    # 请求号、运行号和错误堆栈中的长数字不代表 HTTP 响应状态。
    statuses = set(re.findall(r'(?<![a-z0-9])(401|403|429|502|503|504)(?![a-z0-9])', s))
    if any(
        k in s
        for k in (
            'insufficient_quota',
            'quota exceeded',
            'plan quota',
            'quota has',
            'quota limit',
            'quotaexhausted',
            'quota_exhausted',
            'plan exhausted',
            'allocationquota',
            '余额不足',
            '配额已',
            '额度已',
            '套餐已',
            '额度不足',
            'exceeded your current quota',
            'quotaexceeded',
        )
    ):
        return 'quota'
    if '429' in statuses or any(
        k in s for k in ('rate limit', 'rate_limit', 'rate-limit', 'throttling', '限流', 'too many requests')
    ):
        return 'throttle'
    if 'shim_busy' in s:
        return 'busy'
    if statuses.intersection({'401', '403'}) or any(k in s for k in ('invalid api', 'unauthorized', 'forbidden')):
        return 'auth'
    if any(
        k in s
        for k in (
            'length',
            'too large',
            'too long',
            'max chars',
            'string size',
            'limit of',
            'must be less than',
            'maximum context',
        )
    ):
        return 'size'
    if statuses.intersection({'502', '503', '504'}) or any(
        k in s
        for k in (
            'bad gateway',
            'retry',
            'timeout',
            'time out',
            'timed out',
            'temporarily',
            'connection',
            'sandbox',
            'incomplete',
            'operation not permitted',
            'upstream',
            'internal server',
        )
    ):
        return 'transient'
    return 'run_error'


class RunStore:
    def __init__(self, out, source_hash):
        out.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.db = sqlite3.connect(out / 'runs.sqlite', timeout=60, check_same_thread=False)
        self.mu = threading.Lock()
        try:
            self._init_schema(source_hash)
        except BaseException:
            # 初始化失败（input_changed、库损坏、磁盘满…）不得泄漏 sqlite 句柄与 WAL 锁
            try:
                self.db.close()
            except Exception:
                pass
            raise

    def _init_schema(self, source_hash):
        self.db.executescript("""
        pragma journal_mode=wal;
        create table if not exists manifest(key text primary key, value text);
        create table if not exists trace(n integer primary key, mid text, workflow text, run text, model text, ok int, category text, seconds real, tokens int, info text);
        create table if not exists ok(mid text primary key, sid text, seq int, digest text, run text, workflow text, model text,
           seconds real, tokens int, steps int, result text, state text);
        create unique index if not exists unique_run on ok(run);
        """)
        self.db.execute("insert or ignore into manifest values ('messages',?)", (source_hash,))
        if self.db.execute("select value from manifest where key='messages'").fetchone()[0] != source_hash:
            raise ValueError('input_changed')
        self.db.commit()
        self.done = self.db.execute('select count(*) from ok').fetchone()[0]
        self.call = 0

    def close(self):
        with self.mu:
            try:
                self.db.close()
            except Exception:
                pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    def resume(self, sid, ms):
        with self.mu:
            results = self.db.execute('select seq,mid,digest from ok where sid=? order by seq', (sid,)).fetchall()
            for i, (seq, mid, digest) in enumerate(results):
                if i != seq or ms[i]['message_id'] != mid or digest != compact_id(ms[i]):
                    raise ValueError('resume_order')
            state = self.db.execute('select state from ok where sid=? order by seq desc limit 1', (sid,)).fetchone()
            return len(results), loads_workflow_object(state[0], 'state') if state else {}

    def record(self, mid, workflow, run, model, why, seconds, tokens, info='', success=None):
        with self.mu:
            self.db.execute(
                'insert into trace(mid,workflow,run,model,ok,category,seconds,tokens,info) values(?,?,?,?,?,?,?,?,?)',
                (mid, workflow, run, model, int(success is not None), why, seconds, tokens, str(info)[:2000]),
            )
            if success:
                sid, seq, msg, steps, res, state = success
                self.db.execute(
                    'insert into ok values(?,?,?,?,?,?,?,?,?,?,?,?)',
                    (
                        mid,
                        sid,
                        seq,
                        compact_id(msg),
                        run,
                        workflow,
                        model,
                        seconds,
                        tokens,
                        steps,
                        encode(res),
                        encode(state),
                    ),
                )
                self.done += 1
                self.call += int(tokens > 0)
            self.db.commit()
            if not success or self.done == 1 or self.done % 50 == 0:
                print('progress', self.done, 'token_runs_since_start', self.call, why, flush=True)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def run(args):
    os.umask(0o077)
    u = urlparse(args.url)
    if (
        u.scheme != 'http'
        or u.hostname not in ('127.0.0.1', 'localhost')
        or u.path.rstrip('/') != '/v1'
        or u.username
        or u.query
        or u.fragment
    ):
        raise ValueError('require_local_dify')
    raw = args.input.read_bytes()
    groups = defaultdict(list)
    seen = set()
    ordered = []
    for line in raw.splitlines():
        row = json.loads(line)
        if set(row) & {'gold', 'reference_test_text', 'qa_note', 'raw_cell_text'}:
            raise ValueError('gold_leak')
        if (not row['message_id'] or row['message_id'] in seen or not isinstance(row['raw_text'], str)
                or (not row['raw_text'] and not getattr(args, 'preserve_empty', False))):
            raise ValueError('invalid_message')
        seen.add(row['message_id'])
        groups[row['session_id']].append(row)
        ordered.append(row)
    references = previous_private_by_id(ordered)
    reader = business_es_override(os.environ, tester=True)
    securities = reader if reader is not None else local_fuzzy_service()
    key = args.key_file.read_text(encoding='utf-8').strip()
    try:
        with RunStore(args.output, hashlib.sha256(raw).hexdigest()) as store:
            return _run_with_store(args, store, groups, seen, references, securities, key)
    finally:
        if reader is not None:
            reader.close()


def _run_with_store(args, store, groups, seen, references, securities, key):
    if store.db.execute('select 1 from ok where workflow<>? or workflow is null limit 1', (args.workflow,)).fetchone():
        raise ValueError('resume_workflow_changed')
    blocked = threading.Event()
    workers = 1 if args.model == 'shim' else args.workers

    def session(item):
        sid, ms = item
        pos, state = store.resume(sid, ms)
        op = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
        for seq in range(pos, len(ms)):
            if blocked.is_set():
                return
            msg = ms[seq]
            mid = msg['message_id']
            request_msg = dict(msg)
            if mid in references:
                request_msg['preceding_private_messages'] = references[mid]
            history = ms[max(0, seq - 16) : seq]
            master = workflow_candidates(securities, 'spot_bond', request_msg, history)
            payload = {
                'inputs': {
                    'message_json': encode(request_msg),
                    'state_json': workflow_state_input(state),
                    'history_json': encode(history),
                    'master_data_json': encode(master or []),
                    'images': [],
                },
                'response_mode': 'blocking',
                'user': 'huaxia-spot-evaluation',
            }
            request = urllib.request.Request(
                args.url.rstrip('/') + '/workflows/run',
                data=encode(payload).encode(),
                headers={'Authorization': 'Bearer ' + key, 'Content-Type': 'application/json'},
            )
            for attempt in range(6):
                if blocked.is_set():
                    return
                tt = time.monotonic()
                rid = ''
                tok = 0
                why = ''
                info = ''
                wf = args.workflow
                try:
                    with op.open(request, timeout=args.timeout) as resp:
                        body = json.load(resp)
                    data = body['data']
                    rid = body.get('workflow_run_id') or data.get('id') or ''
                    wf = data.get('workflow_id') or ''
                    tok = int(data.get('total_tokens') or 0)
                    if wf != args.workflow:
                        why = 'workflow_changed'
                    elif data.get('status') != 'succeeded':
                        info = data.get('error', '')
                        why = category(info)
                    else:
                        result = loads_workflow_object(data['outputs']['result_json'], 'result')
                        if result.get('message_id') != mid or not re.fullmatch(r'[a-z0-9-]{36}', rid):
                            why = 'identity'
                        elif attempt == 0 and _model_output_invalid(data['outputs']):
                            why = 'model_format'
                        else:
                            after = loads_workflow_object(data['outputs']['state_json'], 'state')
                            validate_workflow_identity(msg, result, after)
                            if result.get('processing_status') == 'security_blocked':
                                after = state
                            if (
                                after
                                and after.get('conversation_id', msg['conversation_id']) != msg['conversation_id']
                            ):
                                why = 'conversation_changed'
                            else:
                                store.record(
                                    mid,
                                    wf,
                                    rid,
                                    args.model,
                                    'ok',
                                    time.monotonic() - tt,
                                    tok,
                                    success=(sid, seq, msg, data.get('total_steps'), result, after),
                                )
                                state = after
                                break
                except urllib.error.HTTPError as e:
                    info = str(e.code) + ' ' + e.read(1800).decode('utf8', 'replace')
                    why = category(info)
                except (TimeoutError, ConnectionError, http.client.HTTPException, urllib.error.URLError) as e:
                    why = 'transient'
                    info = type(e).__name__
                except (KeyError, ValueError, TypeError, AttributeError) as e:
                    why = 'response'
                    info = type(e).__name__
                store.record(mid, wf, rid, args.model, why, time.monotonic() - tt, tok, info)
                if why in ('quota', 'auth', 'identity', 'workflow_changed', 'conversation_changed') or (
                    why == 'throttle' and attempt >= 2
                ):
                    blocked.set()
                    return
                if attempt >= 5 or (why == 'size' and attempt >= 1):
                    return
                blocked.wait(min(40, 2**attempt * (3 if why == 'throttle' else 1)))

    print('start', len(seen), len(groups), 'resuming', store.done, 'concurrency', workers, flush=True)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(session, sorted(groups.items(), key=lambda i: -len(i[1]))))
    print(
        'finish',
        store.done,
        len(seen),
        'failed attempts',
        dict(store.db.execute('select category,count(*) from trace where ok=0 group by category')),
        flush=True,
    )
    return 0 if store.done == len(seen) else 2


if __name__ == '__main__':
    sys.excepthook = report_failure
    p = argparse.ArgumentParser()
    p.add_argument('input', type=Path)
    p.add_argument('output', type=Path)
    p.add_argument('--url', default='http://127.0.0.1:18094/v1')
    p.add_argument('--workflow', required=True)
    p.add_argument('--key-file', type=Path, required=True)
    p.add_argument('--model', choices=('tokenplan', 'shim'), default='tokenplan')
    p.add_argument('--workers', type=int, default=5)
    p.add_argument('--timeout', type=int, default=210)
    p.add_argument('--preserve-empty', action='store_true', help='保留原始集内有唯一消息编号的空正文，原样请求工作流')
    sys.exit(run(p.parse_args()))
