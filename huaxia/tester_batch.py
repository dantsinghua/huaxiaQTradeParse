"""现券、资金各自持有独立批次。只运行解析和只读匹配，不接入交易投递或实时会话。"""

from __future__ import annotations

import http.client
import logging
import os
import re
import secrets
import threading
import time
from collections import Counter, OrderedDict, deque
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path

from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.context_client import DifyContextClient, DifyRunError, workflow_used_model
from huaxia.context_engine import _scope_date
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.fuzzy_errors import fuzzy_error_response
from huaxia.money_fields import MONEY_DOMAIN, money_detail
from huaxia.money_scoring import money_compare
from huaxia.repo_parser.fuzzy_enrichment import enrich_repo_result_with_fuzzy_entities
from huaxia.repo_parser.money_rows import project_money_rows
from huaxia.repo_parser.rules import sync_repo_deals
from huaxia.repo_parser.targets import reconcile_money_target
from huaxia.spot_reference import add_reference_risk, prepare_reference
from huaxia.tester_batch_io import HEADERS, KEYS, associate, import_workbook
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
_FIELDS = {**_LABELS, 'code': '证券代码或简称'}


class BatchError(Exception):
    """只把固定的业务提示返回给测试人员。"""

    def __init__(self, status, hint):
        super().__init__(hint)
        self.status = status


class WorkflowParser:
    """每个批次独立持有状态（支持跨会话线程并发、同会话严格串行）。请求失败时不推进会话，也不复制标注到请求中。"""

    def __init__(self, client, workflow_id='', fuzzy_service=None):
        self.client = client
        self.workflow_id = workflow_id
        self.sessions = {}
        self.fuzzy_service = fuzzy_service
        self._state_lock = threading.Lock()
        self._tls = threading.local()
        self._last_business_rows = None
        self._last_used_llm = None
        self._last_workflow_id = ''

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
        before, risk = prepare_reference(payload, state_copy, self.fuzzy_service, history_list, prior_ticket=prior_ticket)
        result, evidence = self.client.parse(payload, state=deepcopy(before), history=history_list)
        ev = evidence if isinstance(evidence, dict) else {}
        if self.workflow_id and ev.get('workflow_id') != self.workflow_id:
            raise BatchError(409, '解析工作流版本已变化，本批已停止，请核对配置后重新导入。')
        after = result.pop('state')
        if result.get('message_id') != payload['message_id'] or after.get('conversation_id', sid) != sid:
            raise ValueError('workflow_identity')
        if result.get('processing_status') == 'security_blocked':
            raise ValueError('workflow_blocked')
        add_reference_risk(result, risk)
        records = _project(builder, payload, result, after)
        context = projection_context(payload, result, after, inquiry_ids(result, after, sid))
        self.last_business_rows = business_rows({'records': records, **context})
        self.last_used_llm = ev.get('used_llm') if 'used_llm' in ev else workflow_used_model(result, ev)
        self.last_workflow_id = str(ev.get('workflow_id') or '')
        with self._state_lock:
            history.append(payload)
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


def _batch_mode(domain='spot_bond'):
    common = os.environ.get('MSG_TESTER_BATCH_MODE', '').strip().lower() or 'dify'
    if domain == MONEY_DOMAIN:
        return os.environ.get('MSG_TESTER_MONEY_BATCH_MODE', '').strip().lower() or common
    return common


def _gateway_match(lookup, payload):
    """仅查询失败时保留本条首个故障。正常零命中仍可缓存，不影响解析状态。"""
    try:
        status, result = lookup.gateway.call('POST', '/v1/entities/fuzzy-match', payload)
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

    def __init__(self, client, workflow_id='', fuzzy_service=None):
        self.client = client
        self.workflow_id = workflow_id
        self.sessions = {}
        self.fuzzy_service = fuzzy_service
        self.day = datetime.now(timezone(timedelta(hours=8))).date().isoformat()
        self.price_memory = {}
        self.message_days = {}
        self._state_lock = threading.Lock()
        self._tls = threading.local()
        self._last_used_llm = None
        self._last_workflow_id = ''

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
        # 资金引擎需要完整时间。仅在请求副本补足批次日期，预览和导出不引入虚构时间。
        stamp = payload['message_time']
        if 'T' not in stamp:
            stamp = self.day + 'T' + (stamp or '00:00:00+08:00')
        msg = {**payload, 'message_time': stamp}
        sid = msg['conversation_id']
        with self._state_lock:
            day = self.message_days.get((sid, msg.get('reply_to_message_id')), _scope_date(msg))
            key = (sid, day)
            before, history = self.sessions.get(key, ({}, deque(maxlen=16)))
            memory_ref = self.price_memory.get(key, {})
        # 同会话严格串行，深拷贝放在全局锁外，降低跨会话锁竞争
        before_copy = deepcopy(before)
        history_copy = deepcopy(list(history))
        memory_copy = deepcopy(memory_ref)
        result, evidence = self.client.parse(msg, state=before_copy, history=history_copy)
        ev = evidence if isinstance(evidence, dict) else {}
        if self.workflow_id and ev.get('workflow_id') != self.workflow_id:
            raise BatchError(409, '资金工作流版本已变化，本批已停止，请核对配置后重新导入。')
        if (not isinstance(result, dict) or result.get('message_id') != msg['message_id']
                or not isinstance(result.get('state'), dict)
                or result['state'].get('conversation_id', sid) != sid
                or result.get('processing_status') == 'security_blocked'):
            raise ValueError('MONEY_WORKFLOW_RESULT_INVALID')
        if not isinstance(self.client, _LocalDslClient) and not result.get('targets_reconciled'):
            result = reconcile_money_target(msg, before_copy, result)
        prior = dict(prev_deals=deepcopy(before_copy.get('deals') or []), prev_deal_seq=before_copy.get('deal_seq') or 0)
        if not result.get('deals_synced'):
            sync_repo_deals(result['state'], result, msg, **prior)
        resolved = None
        if self.fuzzy_service is not None:
            result, resolved = enrich_repo_result_with_fuzzy_entities(
                result, message=msg, fuzzy_service=self.fuzzy_service,
                previous_collaterals=before_copy.get('collateral_records'), **prior)
        rows = project_money_rows(msg, result, es_resolved=resolved, fuzzy_service=self.fuzzy_service,
                                  price_memory=memory_copy)
        self.last_used_llm = ev.get('used_llm') if 'used_llm' in ev else workflow_used_model(result, ev)
        self.last_workflow_id = str(ev.get('workflow_id') or '')
        with self._state_lock:
            self.price_memory[key] = memory_copy
            self.message_days[sid, msg['message_id']] = day
            _, cur_hist = self.sessions.get(key, ({}, deque(maxlen=16)))
            cur_hist.append(msg)
            self.sessions[key] = result['state'], cur_hist
        return rows, ev.get('workflow_run_id', '')

    def release_session(self, sid):
        with self._state_lock:
            for k in [k for k in self.sessions if k[0] == sid]:
                self.sessions.pop(k, None)
            for k in [k for k in self.price_memory if k[0] == sid]:
                self.price_memory.pop(k, None)
            for k in [k for k in self.message_days if k[0] == sid]:
                self.message_days.pop(k, None)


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
        with self._cache_lock:
            if text in self.cache:
                self.cache.move_to_end(text)
                return self.cache[text]
        answer = _gateway_match(self, {'text': text, 'entity_types': ['bond'], 'size': 100})
        if answer is None:
            return {'matches': []}
        result = {'matches': answer.get('matches', [])}
        with self._cache_lock:
            self.cache[text] = result
            if len(self.cache) > 2048:
                self.cache.popitem(last=False)
        return result


def configured_parser(*, tester_gateway=None, domain='spot_bond'):
    """跑批测试统一要求真实 Dify 工作流（禁用本地 DSL 降级，保障与模拟/联网评测口径完全一致）。"""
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
        try:
            client = (
                DifyContextClient(url, api_key=api_key, timeout=210, require_run_id=True)
                if api_key
                else DifyContextClient(url, key_file, timeout=210, require_run_id=True)
            )
        except (OSError, ValueError):
            raise BatchError(503, '资金跑批密钥文件不可读或为空。') from None
        entities = _MoneyLookup(tester_gateway) if tester_gateway else local_fuzzy_service()
        return MoneyWorkflowParser(client, workflow_id, entities)
    if domain != 'spot_bond':
        raise BatchError(400, '跑批类型无效。')

    def securities():
        return _TesterBondLookup(tester_gateway) if tester_gateway else local_fuzzy_service()

    mode = _batch_mode()
    if mode != 'dify':
        raise BatchError(503, '现券跑批测试必须使用真实 Dify 工作流（已禁止本地 dsl 模式），请配置跑批 Dify 地址和密钥文件。')
    url = os.environ.get('MSG_TESTER_BATCH_DIFY_URL', '').strip()
    key_file = os.environ.get('MSG_TESTER_BATCH_KEY_FILE', '').strip()
    api_key = os.environ.get('MSG_TESTER_BATCH_API_KEY', '').strip()
    if not url or (not api_key and (not key_file or not Path(key_file).is_file())):
        raise BatchError(503, '未配置跑批专用的 Dify 地址和密钥文件，请检查测试服务配置。')
    try:
        client = (
            DifyContextClient(url, api_key=api_key, timeout=210, require_run_id=True)
            if api_key
            else DifyContextClient(url, key_file, timeout=210, require_run_id=True)
        )
    except (OSError, ValueError):
        raise BatchError(503, '现券跑批密钥文件不可读或为空。') from None
    return WorkflowParser(client, os.environ.get('MSG_TESTER_BATCH_WORKFLOW_ID', '').strip(), securities())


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


def _row(item, key, state='pending'):
    return {
        **{k: item[k] for k in ('sender', 'seq', 'time', 'text', 'sheet', 'row')},
        'receiver': item.get('receiver', ''),
        **{k: item[k] for k in (
            'group', 'reply_seq', 'reply_slot', 'sender_role', 'receiver_role', 'sender_org', 'receiver_org',
        ) if k in item},
        'key': key,
        'state': state,
        'verdict': 'unparsed' if state == 'missing' else '',
        'error': '',
        'seconds': None,
    }


class BatchJob:
    """支持跨会话并行、同会话严格 FIFO 串行，以及逐行评分容错与可选同会话错误阻断。"""

    def __init__(self, mode, items, *, domain='spot_bond', halt_session_on_error=None):
        self.id = secrets.token_hex(16)
        self.phase, self.mode, self.error = 'ready', mode, ''
        self.domain = domain
        self.fields = money_detail if domain == MONEY_DOMAIN else _fields
        self.local_dsl = False
        self.engine = 'dify'
        self.workflow_id = ''
        if halt_session_on_error is None:
            env_halt = os.environ.get('BATCH_HALT_SESSION_ON_ERROR', '').strip().lower()
            self.halt_session_on_error = env_halt in ('1', 'true', 'yes', 'on')
        else:
            self.halt_session_on_error = bool(halt_session_on_error)
        self.items = items
        self.rows = {item['mid']: _row(item, item['mid']) for item in items}
        self.details = {}
        if domain == MONEY_DOMAIN and mode == 'gold':
            for item in items:
                pending = _plain(item['gold'], missing=True, fields=self.fields)
                for detail in pending:
                    detail['status'] = 'pending'
                self.details[item['mid']] = pending
        self.results = {}
        self.business = {}
        self.run_ids = {}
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

    def _update(self, key):
        self.version += 1
        self.log.append((self.version, key))

    def _grade(self, item, gold, records):
        if self.domain == MONEY_DOMAIN:
            return money_compare(gold, records)
        return _compare(item, gold, records, self.fuzzy_service)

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

    def snapshot(self, since=None):
        with self.lock:
            self.last_access = time.monotonic()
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
                **({'domain': self.domain} if self.domain == MONEY_DOMAIN else {}),
                'engine': self.engine,
                **({'workflow_id': self.workflow_id} if self.workflow_id else {}),
                'version': self.version,
                'reset': reset,
                'rows': [dict(self.rows[k]) for k in keys],
                'metrics': self._metrics(),
                'error': self.error,
            }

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
            )

    def detail(self, key):
        with self.lock:
            self.last_access = time.monotonic()
            if key not in self.rows:
                raise BatchError(404, '找不到这条消息。')
            return {
                'row': dict(self.rows[key]),
                'details': self.details.get(key, []),
                'run_id': self.run_ids.get(key, ''),
                'used_llm': self.used_llm.get(key),
                'workflow_id': self.workflow_id,
                'error': self.rows[key]['error'],
            }

    def start(self, factory, serial):
        with self.lock:
            self.last_access = time.monotonic()
            if self.phase != 'ready':
                raise BatchError(409, '本批已开始，不能重复执行。')
            self.phase = 'starting'
        try:
            parser = factory()
        except Exception:
            with self.lock:
                self.phase = 'ready'
            raise
        # 若并发执行信号量有空位则立即置为 running，否则先置为 queued，避免排队批次阻塞 BatchService.load。
        acquired_now = serial.acquire(blocking=False)
        with self.lock:
            self.fuzzy_service = getattr(parser, 'fuzzy_service', None)
            self.local_dsl = isinstance(getattr(parser, 'client', None), _LocalDslClient)
            self.engine = 'dsl' if self.local_dsl else 'dify'
            self.workflow_id = str(getattr(parser, 'workflow_id', '') or '')
            self.phase = 'running' if acquired_now else 'queued'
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

    def _run_one_item(self, parser, ordinal, item, start_t, abort_event, fatal_holder, broken_sessions):
        if abort_event.is_set():
            return
        key = item['mid']
        sess_key = item['session']
        if sess_key in broken_sessions and self.halt_session_on_error:
            skip_err = '前序消息解析失败，同会话后续消息已跳过。'
            skip_details = (
                self._grade(item, item['gold'], [])
                if self.mode == 'gold' else _plain([], fields=self.fields)
            )
            skip_biz = business_rows({'records': []}) if self.domain == 'spot_bond' else None
            skip_totals = Counter()
            skip_row_patch = {'state': 'skipped_after_error', 'seconds': 0.0, 'error': skip_err}
            if self.mode == 'gold':
                _mark(skip_row_patch, skip_details, skip_totals)
                if self.domain == 'spot_bond':
                    _review_spot(skip_row_patch, item, item, skip_biz, skip_totals)
            with self.lock:
                row = self.rows[key]
                self.results[key], self.run_ids[key] = [], ''
                self.details[key] = skip_details
                if self.domain == 'spot_bond':
                    self.business[key] = skip_biz
                row.update(skip_row_patch)
                self.totals.update(skip_totals)
                self.failed += 1
                self.elapsed = time.monotonic() - start_t
                self._update(key)
            return
        with self.lock:
            self.rows[key]['state'] = 'running'
            self._update(key)
        # 原文与标注分开构造，解析器只能接触白名单中的对话元数据。
        msg = message(
            self.id + '-' + key,
            self.id + '-' + sess_key,
            item['sender'],
            item['our'],
            item['peer'],
            item['direction'],
            item['time'],
            item['text'],
            item['seq'],
        )
        if self.domain == MONEY_DOMAIN and 'reply_mid' in item:
            msg['reply_to_message_id'] = self.id + '-' + item['reply_mid']
            if 'reply_slot' in item:
                msg['target_ordinal'] = item['reply_slot']
        then = time.monotonic()
        error = ''
        fatal = None
        try:
            if isinstance(parser, WorkflowParser) and item.get('prior_ticket'):
                records, rid = parser(msg, prior_ticket=item['prior_ticket'])
            else:
                records, rid = parser(msg)
        except BatchError as exc:
            if self.domain != MONEY_DOMAIN:
                with self.lock:
                    if fatal_holder[0] is None:
                        fatal_holder[0] = exc
                abort_event.set()
                return
            # 资金跑批结算已发起消息的耗时和缺失标注，之后终止整个批次。
            fatal, error = exc, str(exc)
            records, rid = [], ''
        except (OSError, http.client.HTTPException, DifyRunError, ValueError, KeyError, TypeError) as exc:
            http_status = getattr(exc, 'http_status', None) or getattr(exc, 'code', None)
            dify_code = re.sub(r'[\r\n]+', ' ', str(getattr(exc, 'dify_code', '') or '')).strip()[:64]
            dify_msg = re.sub(r'[\r\n]+', ' ', str(getattr(exc, 'dify_message', '') or '')).strip()[:160]
            logging.getLogger(__name__).warning(
                '[BATCH] id=%s domain=%s row=%d exception=%s http_status=%s dify_code=%s detail=%s ms=%.1f',
                self.id[:12], self.domain, ordinal, type(exc).__name__,
                http_status or '-', dify_code or '-', dify_msg or '-', (time.monotonic() - then) * 1000)
            diag_tag = ''
            if http_status:
                diag_tag = f'（HTTP {http_status}{(" " + dify_code) if dify_code else ""}）'
            elif isinstance(exc, DifyRunError):
                diag_tag = f'（Dify {dify_code or "workflow_failed"}）'
            elif isinstance(exc, TimeoutError):
                diag_tag = '（请求超时）'
            elif isinstance(exc, ValueError) and str(exc) in (
                'workflow_blocked', 'workflow_identity', 'MONEY_WORKFLOW_RESULT_INVALID'
            ):
                diag_tag = f'（{exc}）'
            error = (
                f'本条解析失败{diag_tag}，同会话后续消息将跳过。'
                if self.halt_session_on_error
                else f'本条解析失败{diag_tag}，后续消息沿用上一条成功状态。'
            )
            records, rid = [], ''
            broken_sessions.add(sess_key)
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
        used_llm = getattr(parser, 'last_used_llm', None)
        wf_id = str(getattr(parser, 'last_workflow_id', '') or '')
        biz_rows = getattr(parser, 'last_business_rows', None) if self.domain == 'spot_bond' else None
        actual_biz = (biz_rows or business_rows({'records': records})) if self.domain == 'spot_bond' else None
        match_unavail = bool(getattr(self.fuzzy_service, 'unavailable', False))
        match_warn = getattr(self.fuzzy_service, 'match_warning', '') if match_unavail else ''
        # 评分与行方复核在锁外执行，避免大消息评分阻塞其他并发会话与状态轮询
        row_patch: dict = {'state': 'failed' if error else 'done', 'seconds': seconds, 'error': error}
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
            if used_llm is not None:
                self.used_llm[key] = bool(used_llm)
                row['used_llm'] = bool(used_llm)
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
        if fatal is not None:
            with self.lock:
                if fatal_holder[0] is None:
                    fatal_holder[0] = fatal
            abort_event.set()

    def _run_session_items(self, parser, session_entries, start_t, abort_event, fatal_holder):
        broken_sessions: set[str] = set()
        sess_key = session_entries[0][1]['session'] if session_entries else ''
        try:
            for ordinal, item in session_entries:
                if abort_event.is_set():
                    return
                self._run_one_item(parser, ordinal, item, start_t, abort_event, fatal_holder, broken_sessions)
        finally:
            if sess_key and hasattr(parser, 'release_session'):
                parser.release_session(self.id + '-' + sess_key)

    def _run(self, parser, serial, already_acquired=False):
        held = bool(already_acquired)
        try:
            if not held:
                serial.acquire()
                held = True
            with self.lock:
                if self.phase != 'running':
                    self.phase = 'running'
                    self._update(None)
            start = time.monotonic()
            # 仅在使用真实 Dify HTTP 客户端且存在多个独立会话时启用跨会话并发；单会话或测试桩严格按原表顺序串行。
            session_groups: OrderedDict[str, list[tuple[int, dict]]] = OrderedDict()
            for ordinal, item in enumerate(self.items, 1):
                session_groups.setdefault(item['session'], []).append((ordinal, item))
            abort_event = threading.Event()
            fatal_holder: list[Exception | None] = [None]
            max_workers = max(1, min(8, int(os.environ.get('BATCH_MAX_WORKERS') or 4)))
            raw_client = getattr(parser, 'client', None)
            is_real_dify = (
                isinstance(DifyContextClient, type)
                and isinstance(raw_client, DifyContextClient)
                and not hasattr(raw_client, 'assert_called')
            )
            parallel_safe = isinstance(parser, (WorkflowParser, MoneyWorkflowParser)) and is_real_dify and len(session_groups) > 1 and max_workers > 1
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
                        if abort_event.is_set():
                            break
                        seen_sessions.add(item['session'])
                        self._run_one_item(parser, ordinal, item, start, abort_event, fatal_holder, broken_sessions)
                finally:
                    if hasattr(parser, 'release_session'):
                        for sk in seen_sessions:
                            parser.release_session(self.id + '-' + sk)
            if fatal_holder[0] is not None:
                raise fatal_holder[0]
            with self.lock:
                self.phase = 'completed'
                self._update(None)
        except Exception as exc:  # noqa: BLE001 - 后台线程必须收口到终态，避免返回带语料的内部错误。
            logging.getLogger(__name__).error(
                '[BATCH] id=%s domain=%s completed=%d failed=%d exception=%s',
                self.id[:12], self.domain, self.finished, self.failed, type(exc).__name__)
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
        bank = self.domain == 'spot_bond' and any(_bank_label(label) for label in labels)
        partial = set() if self.domain == MONEY_DOMAIN or bank else None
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
                    actual = business_snap.get(key) or business_rows({'records': results_snap[key]})
                    _review_spot(rows[key], item, links[key], actual, totals)
        for item in items_snap:
            key = item['mid']
            if key not in links:
                rows[key] = dict(clean_row(key), verdict='unlabeled')
                details[key] = _plain(results_snap[key], fields=self.fields)
                if self.domain == 'spot_bond':
                    _count_original(totals, [], results_snap[key], failed=bool(rows[key].get('error')))
        for i, item in enumerate(missing):
            key = f'u{i + 1}'
            rows[key] = _row(item, key, 'missing')
            details[key] = _plain(item['gold'], missing=True, fields=self.fields)
            if self.domain == 'spot_bond' and _bank_label(item):
                totals['bank_unparsed'] += 1
                rows[key]['bank_input'] = bool(item.get('bank_input'))
                rows[key]['bank_review'] = {
                    'status': 'unparsed', 'category': '未关联', 'bad': [], 'recovered': False,
                    'observed_bad': [], 'replay': '未关联',
                    'basis': '没有找到对应的原始消息，单列为未解析，不计入行方分母',
                }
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


class BatchService:
    def __init__(self, parser_factory=None, limit=8, *, domain='spot_bond', max_concurrent=None, halt_session_on_error=None):
        self.domain = domain
        self.factory = parser_factory or (lambda: configured_parser(domain=domain))
        self.limit = limit
        self.halt_session_on_error = halt_session_on_error
        self.jobs = OrderedDict()
        self.lock = threading.Lock()
        conc = max_concurrent if max_concurrent is not None else int(os.environ.get('BATCH_MAX_CONCURRENT_JOBS') or 2)
        self.serial = threading.Semaphore(max(1, conc))
        self.idle_ttl_seconds = max(60.0, float(os.environ.get('BATCH_IDLE_TTL_SECONDS') or 1800))
        self.max_total_rows = max(1000, int(os.environ.get('BATCH_MAX_TOTAL_ROWS') or 100_000))

    def _evict_expired_locked(self):
        now = time.monotonic()
        expired = [
            k for k, j in self.jobs.items()
            if j.phase in ('completed', 'failed', 'ready') and (now - j.last_access) > self.idle_ttl_seconds
        ]
        for k in expired:
            self.jobs.pop(k, None)

    def _evict_for_capacity_locked(self, incoming_rows: int):
        self._evict_expired_locked()
        while len(self.jobs) >= self.limit or (
            self.jobs and (sum(len(j.rows) for j in self.jobs.values()) + incoming_rows) > self.max_total_rows
        ):
            # 优先淘汰已完成/已失败/未开始批次，仅当所有槽位均在真实运行或排队时才报 409。
            key = next((k for k, prior in self.jobs.items() if prior.phase in ('completed', 'failed')), None)
            if key is None:
                key = next((k for k, prior in self.jobs.items() if prior.phase == 'ready'), None)
            if key is None:
                if len(self.jobs) >= self.limit:
                    raise BatchError(409, '现有测试批次都在执行，请稍后再试。')
                break
            self.jobs.pop(key)

    def load(self, filename, data, mode='auto', trader=''):
        job = BatchJob(
            *import_workbook(filename, data, mode=mode, trader=trader, domain=self.domain),
            domain=self.domain,
            halt_session_on_error=self.halt_session_on_error,
        )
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
            self.jobs[ident].last_access = time.monotonic()
            return self.jobs[ident]

    def start(self, ident):
        return self.get(ident).start(self.factory, self.serial)
