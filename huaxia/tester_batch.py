"""现券批次仅调用解析工作流，不接入接收、交易投递或实时会话。"""

from __future__ import annotations

import http.client
import os
import secrets
import threading
import time
from collections import Counter, OrderedDict, deque
from copy import deepcopy
from pathlib import Path

from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.context_client import DifyContextClient, DifyRunError
from huaxia.spot_reference import add_reference_risk, prepare_reference
from huaxia.tester_batch_io import HEADERS, KEYS, associate, import_workbook
from scripts.spot_eval.fields import filled, message, quote_parts
from scripts.spot_eval.project import (
    bond_match,
    convert,
    inquiry_ids,
    local_fuzzy_service,
)
from scripts.spot_eval.scoring import score_message

_LABELS = dict(zip(KEYS[4:], HEADERS[4:], strict=True))
_FIELDS = {**_LABELS, 'code': '证券代码或简称'}


class BatchError(Exception):
    """只把固定的业务提示返回给测试人员。"""

    def __init__(self, status, hint):
        super().__init__(hint)
        self.status = status


class WorkflowParser:
    """每个批次独立持有状态。请求失败时不推进会话，也不复制标注到请求中。"""

    def __init__(self, client, workflow_id='', fuzzy_service=None):
        self.client = client
        self.workflow_id = workflow_id
        self.sessions = {}
        self.fuzzy_service = fuzzy_service

    def __call__(self, payload, *, prior_ticket=None):
        sid = payload['conversation_id']
        if sid not in self.sessions:
            self.sessions[sid] = ({}, deque(maxlen=16), SpotBusinessSheetBuilder(fuzzy_service=self.fuzzy_service))
        state, history, builder = self.sessions[sid]
        before, risk = prepare_reference(payload, state, self.fuzzy_service, history, prior_ticket=prior_ticket)
        result, evidence = self.client.parse(payload, state=deepcopy(before), history=list(history))
        if self.workflow_id and evidence.get('workflow_id') != self.workflow_id:
            raise BatchError(409, '解析工作流版本已变化，本批已停止，请核对配置后重新导入。')
        after = result.pop('state')
        if result.get('message_id') != payload['message_id'] or after.get('conversation_id', sid) != sid:
            raise ValueError('workflow_identity')
        if result.get('processing_status') == 'security_blocked':
            raise ValueError('workflow_blocked')
        add_reference_risk(result, risk)
        records = _project(builder, payload, result, after)
        history.append(payload)
        self.sessions[sid] = after, history, builder
        return records, evidence.get('workflow_run_id', '')


def _project(builder, payload, result, after):
    sid = payload['conversation_id']
    ids = inquiry_ids(result, after, sid)
    tails = {
        q['quote_id']
        for q in result.get('quote_results') or []
        if q.get('quote_id') and (q.get('fields') or {}).get('has_trailing_phrase')
    }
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
    builder.coverage_rows.clear()
    builder.legacy_rows.clear()
    return records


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
    quotes = [x for x in head['records'] if x['intent'] == '行情']
    if len(quotes) != 1 or not any(bond_match(quotes[0], x) for x in tail['records']):
        return None
    return result


class _LocalDslClient:
    """按工作流客户端约定执行包内现券文本节点。本地执行没有 Dify 运行号。"""

    def __init__(self):
        from huaxia.msg_receiver_service import get_or_compile_dsl_executor

        try:
            self.executor = get_or_compile_dsl_executor('dify/huaxia-spot-bond-context.yml', domain='spot_bond')
        except (OSError, ValueError, SyntaxError, ImportError):
            raise BatchError(503, '本地现券工作流加载失败，请检查离线包中的 dify/huaxia-spot-bond-context.yml。') from None

    def parse(self, payload, *, state, history):
        result, _ = self.executor.execute_spot_bond(payload, state, history)
        return result, {}


def _batch_mode():
    return os.environ.get('MSG_TESTER_BATCH_MODE', '').strip().lower() or 'dify'


class _TesterBondLookup:
    """与同机测试台共用证券索引。仅传券码或名称，缓存限本批次。"""

    def __init__(self, gateway):
        self.gateway = gateway
        self.cache = OrderedDict()

    def fuzzy_match(self, request):
        text = request['text']
        if text in self.cache:
            self.cache.move_to_end(text)
            return self.cache[text]
        status, answer = self.gateway.call(
            'POST', '/v1/entities/fuzzy-match', {'text': text, 'entity_types': ['bond'], 'size': 100}
        )
        if status != 200:
            return {'matches': []}
        result = {'matches': answer.get('matches', [])}
        self.cache[text] = result
        if len(self.cache) > 128:
            self.cache.popitem(last=False)
        return result


def configured_parser(*, tester_gateway=None):
    def securities():
        return _TesterBondLookup(tester_gateway) if tester_gateway else local_fuzzy_service()

    mode = _batch_mode()
    if mode == 'dsl':
        return WorkflowParser(_LocalDslClient(), fuzzy_service=securities())
    if mode != 'dify':
        raise BatchError(503, 'MSG_TESTER_BATCH_MODE 仅支持 dify 或 dsl，请检查测试服务配置。')
    url = os.environ.get('MSG_TESTER_BATCH_DIFY_URL', '').strip()
    key_file = os.environ.get('MSG_TESTER_BATCH_KEY_FILE', '').strip()
    if not url or not key_file or not Path(key_file).is_file():
        raise BatchError(503, '未配置跑批专用的 Dify 地址和密钥文件，请检查测试服务配置。')
    client = DifyContextClient(url, key_file, timeout=210)
    return WorkflowParser(client, os.environ.get('MSG_TESTER_BATCH_WORKFLOW_ID', ''), securities())


def _fields(record):
    if not record:
        return {}
    result = {name: record.get(key) for key, name in _LABELS.items()}
    if record.get('broker_name'):
        result['经纪商'] = record['broker_name']
    if record.get('risk'):
        result['风险标记'] = record['risk']
    return result


def _compare(item, gold, records, fuzzy_service=None):
    check = {k: item[k] for k in ('mid', 'tab', 'text', 'direction')}
    check['gold'] = gold
    review = {f'{item["mid"]}/{i}': g['reason'] for i, g in enumerate(gold, 1) if filled(g.get('reason'))}
    parts = local_parts(item, fuzzy_service) if records and any(g.get('intent') == '行情' for g in gold) else None
    scored = score_message(check, {'records': records}, parts=parts, review=review)
    return [
        {
            'status': q['status'],
            'gold': _fields(q['gold']),
            'actual': {} if (q['actual'] or {}).get('split') else _fields(q['actual']),
            'used': _fields(q['used']),
            'bad': [_FIELDS[k] for k in q['bad']],
            'source': ('本地规则 · ' if (q['actual'] or {}).get('split') else '') + q['source'],
            'reason': q['reason'],
        }
        for q in scored
        if q['gold'] or q['actual']
    ]


def _plain(records, *, missing=False):
    return [
        {
            'status': 'unparsed' if missing else 'raw',
            'gold': _fields(record) if missing else {},
            'actual': {} if missing else _fields(record),
            'used': {},
            'bad': [],
            'source': '',
            'reason': record.get('reason', ''),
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


def _row(item, key, state='pending'):
    return {
        **{k: item[k] for k in ('sender', 'seq', 'time', 'text', 'sheet', 'row')},
        'key': key,
        'state': state,
        'verdict': 'unparsed' if state == 'missing' else '',
        'error': '',
        'seconds': None,
    }


class BatchJob:
    """一个串行写入者。预览、状态轮询和后补核对使用稳定的消息键。"""

    def __init__(self, mode, items):
        self.id = secrets.token_hex(16)
        self.phase, self.mode, self.error = 'ready', mode, ''
        self.local_dsl = _batch_mode() == 'dsl'
        self.items = items
        self.rows = {item['mid']: _row(item, item['mid']) for item in items}
        self.details = {}
        self.results = {}
        self.run_ids = {}
        self.fuzzy_service = None
        self.totals = Counter(matched=len(items) if mode == 'gold' else 0)
        self.finished = self.failed = 0
        self.duration = self.elapsed = 0.0
        self.version = self.reset_version = 1
        self.log = deque(maxlen=4096)
        self.lock = threading.RLock()
        self.finished_event = threading.Event()

    def _update(self, key):
        self.version += 1
        self.log.append((self.version, key))

    def _metrics(self):
        n = self.finished + self.failed
        m = self.totals
        return {
            'total': len(self.items),
            'completed': self.finished,
            'failed': self.failed,
            'elapsed_ms': round(self.elapsed * 1000, 3),
            'average_ms': round(1000 * self.duration / n, 3) if n else None,
            'accuracy': m['passed'] / m['graded'] if m['graded'] else None,
            'message_accuracy': m['passed_messages'] / m['graded_messages'] if m['graded_messages'] else None,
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
                )
            },
        }

    def snapshot(self, since=None):
        with self.lock:
            reset = (
                since is None
                or not self.reset_version <= since <= self.version
                or since < self.version - len(self.log)
            )
            keys = self.rows if reset else dict.fromkeys(k for version, k in self.log if version > since and k)
            return {
                'id': self.id,
                'phase': self.phase,
                'mode': self.mode,
                **({'engine': 'dsl'} if self.local_dsl else {}),
                'version': self.version,
                'reset': reset,
                'rows': [dict(self.rows[k]) for k in keys],
                'metrics': self._metrics(),
                'error': self.error,
            }

    def detail(self, key):
        with self.lock:
            if key not in self.rows:
                raise BatchError(404, '找不到这条消息。')
            return {
                'row': dict(self.rows[key]),
                'details': self.details.get(key, []),
                'run_id': self.run_ids.get(key, ''),
                'error': self.rows[key]['error'],
            }

    def start(self, factory, serial):
        with self.lock:
            if self.phase != 'ready':
                raise BatchError(409, '本批已开始，不能重复执行。')
            parser = factory()
            self.fuzzy_service = getattr(parser, 'fuzzy_service', None)
            # 预览按配置提示，启动后将实际执行方式保留到补标和恢复批次时。
            self.local_dsl = isinstance(parser, WorkflowParser) and isinstance(parser.client, _LocalDslClient)
            self.phase = 'running'
            self._update(None)
            threading.Thread(target=self._run, args=(parser, serial), name='spot-test-batch', daemon=True).start()
            return self.snapshot()

    def _run(self, parser, serial):
        try:
            with serial:
                start = time.monotonic()
                for item in self.items:
                    key = item['mid']
                    with self.lock:
                        self.rows[key]['state'] = 'running'
                        self._update(key)
                    # 原文与标注分开构造，解析器只能接触白名单中的对话元数据。
                    msg = message(
                        self.id + '-' + key,
                        self.id + '-' + item['session'],
                        item['sender'],
                        item['our'],
                        item['peer'],
                        item['direction'],
                        item['time'],
                        item['text'],
                        item['seq'],
                    )
                    then = time.monotonic()
                    error = ''
                    try:
                        if isinstance(parser, WorkflowParser) and item.get('prior_ticket'):
                            records, rid = parser(msg, prior_ticket=item['prior_ticket'])
                        else:
                            records, rid = parser(msg)
                    except (OSError, http.client.HTTPException, DifyRunError, ValueError, KeyError, TypeError):
                        error = '本条解析失败，后续消息沿用上一条成功状态。'
                        records, rid = [], ''
                    seconds = time.monotonic() - then
                    details = (
                        _compare(item, item['gold'], records, self.fuzzy_service)
                        if self.mode == 'gold' else _plain(records)
                    )
                    with self.lock:
                        row = self.rows[key]
                        self.results[key], self.run_ids[key], self.details[key] = records, rid, details
                        row.update(state='failed' if error else 'done', seconds=seconds, error=error)
                        self.failed += int(bool(error))
                        self.finished += int(not error)
                        self.duration += seconds
                        self.elapsed = time.monotonic() - start
                        if self.mode == 'gold':
                            _mark(row, details, self.totals)
                        self._update(key)
            with self.lock:
                self.phase = 'completed'
                self._update(None)
        except Exception as exc:  # noqa: BLE001 - 后台线程必须收口到终态，避免返回带语料的内部错误。
            with self.lock:
                self.phase = 'failed'
                self.error = str(exc) if isinstance(exc, BatchError) else '批次执行中断，已完成的结果可以继续查看。'
                for key, row in self.rows.items():
                    if row['state'] == 'running':
                        row.update(state='failed', error=self.error)
                        self.failed += 1
                        self._update(key)
                self._update(None)
        finally:
            self.finished_event.set()

    def attach(self, labels):
        with self.lock:
            if self.phase != 'completed':
                raise BatchError(409, '请等待本批解析完成后再核对。')
            links, missing = associate(self.items, labels)
            # 先完整构造，后替换。失败时旧视图和原实测保持不变。
            rows, details = {}, {}
            totals = Counter(matched=len(links), unparsed=len(missing), unlabeled=len(self.items) - len(links))
            for item in self.items:
                key = item['mid']
                if key in links:
                    rows[key] = dict(self.rows[key])
                    details[key] = _compare(item, links[key]['gold'], self.results[key], self.fuzzy_service)
                    _mark(rows[key], details[key], totals)
            for item in self.items:
                key = item['mid']
                if key not in links:
                    rows[key] = dict(self.rows[key], verdict='unlabeled')
                    details[key] = _plain(self.results[key])
            for i, item in enumerate(missing):
                key = f'u{i + 1}'
                rows[key] = _row(item, key, 'missing')
                details[key] = _plain(item['gold'], missing=True)
            self.rows, self.details, self.totals = rows, details, totals
            self.mode = 'gold'
            self.version += 1
            self.reset_version = self.version
            self.log.clear()
            return self.snapshot()


class BatchService:
    def __init__(self, parser_factory=configured_parser, limit=8):
        self.factory = parser_factory
        self.limit = limit
        self.jobs = OrderedDict()
        self.lock = threading.Lock()
        self.serial = threading.Lock()

    def load(self, filename, data, mode='auto', trader=''):
        job = BatchJob(*import_workbook(filename, data, mode=mode, trader=trader))
        with self.lock:
            while len(self.jobs) >= self.limit:
                key = next((k for k, prior in self.jobs.items() if prior.phase != 'running'), None)
                if key is None:
                    raise BatchError(409, '现有测试批次都在执行，请稍后再试。')
                self.jobs.pop(key)
            self.jobs[job.id] = job
        return job.snapshot()

    def get(self, ident):
        with self.lock:
            if ident not in self.jobs:
                raise BatchError(404, '本批已失效，请重新上传。')
            self.jobs.move_to_end(ident)
            return self.jobs[ident]

    def start(self, ident):
        return self.get(ident).start(self.factory, self.serial)
