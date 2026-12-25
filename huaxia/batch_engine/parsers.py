"""跑批主数据检索器、工作流解析器与解析器工厂。"""

from __future__ import annotations

import http.client
import inspect
import logging
import os
import threading
from collections import OrderedDict, deque
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path

from huaxia.batch_engine._facade import REPO_ROOT, facade_attr
from huaxia.batch_engine.errors import (
    BatchError,
    BatchProgramError,
    _FUZZY_GATEWAY_ERROR_REASONS,
    _QUOTA_NOTICE,
    _SAFE_DIFY_CODES,
    _safe_fuzzy_error_message,
    validate_fuzzy_options,
)
from huaxia.batch_engine.records import _project, _workflow_records
from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.context_client import (
    DIFY_QUOTA_EXHAUSTED,
    DifyContextClient,
    DifyRunError,
    workflow_used_model,
)
from huaxia.context_engine import validate_deal_condition_rule
from huaxia.conversation_storage import money_turn_input, money_write_day, rejected_reference
from huaxia.es_sync_fuzzy import (
    EsFuzzyService,
    business_es_override,
    discover_sync_txt_files,
    validate_es_sync_dir,
)
from huaxia.fuzzy_errors import fuzzy_error_response
from huaxia.money_fields import MONEY_DOMAIN
from huaxia.persistence import MessageIdConflictError, compute_immutable_message_sha256
from huaxia.repo_parser.fuzzy_enrichment import enrich_repo_result_with_fuzzy_entities
from huaxia.repo_parser.money_rows import project_money_rows, validate_money_workflow_rows
from huaxia.repo_parser.rules import sync_repo_deals
from huaxia.repo_parser.targets import reconcile_money_target
from huaxia.spot_reference import add_reference_risk, prepare_reference
from huaxia.terminal_messages import legacy_playback_message, playback_message
from huaxia.tester_replay import WORKFLOW_RESULT_ERRORS, workflow_error_id
from huaxia.workflow_candidates import workflow_candidates
from scripts.spot_eval.original import business_rows, projection_context
from scripts.spot_eval.project import inquiry_ids, local_fuzzy_service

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
        es_cls = facade_attr('EsFuzzyService', EsFuzzyService)
        service = es_cls(preserve_existing=True, use_env_credentials=False)
        service.sync_files_payload(files, push_remote=False)
    except (OSError, ValueError):
        logging.getLogger('huaxia.tester_batch').warning('[BATCH] money local master data load failed', exc_info=True)
        return None
    return service if any(service.counts_by_type().values()) else None


def money_local_fuzzy_service(root=None):
    """资金独立降级：一次性加载机构/债券/资管计划/产品四类本地示例，进程内单例复用（只读检索）。"""
    repo = (REPO_ROOT if root is None else Path(root)).resolve()
    key = str(repo)
    with _MONEY_LOCAL_LOCK:
        if key not in _MONEY_LOCAL_CACHE:
            _MONEY_LOCAL_CACHE[key] = _load_money_local_service(repo)
        return _MONEY_LOCAL_CACHE[key]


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
        if status == 500 or (isinstance(out, dict) and out.get('error') == 'REPLAY_INTERNAL_ERROR'):
            raise BatchProgramError(
                '接收器回放初始化发生内部程序异常，本批已终止。',
                status=500,
                code=str((out or {}).get('error') or 'REPLAY_INTERNAL_ERROR'),
            )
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
                logging.getLogger('huaxia.tester_batch').warning('Replay cleanup deferred to receiver expiry')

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
            if code == 500 or (isinstance(response, dict) and response.get('error') == 'REPLAY_INTERNAL_ERROR'):
                raise BatchProgramError(
                    '接收器回放发生内部程序或数据库异常，本批已终止。',
                    status=500,
                    code=str((response or {}).get('error') or 'REPLAY_INTERNAL_ERROR'),
                    run_id=(response or {}).get('run_id') or '',
                    workflow_id=(response or {}).get('workflow_id') or '',
                )
            reason = response.get('reason')
            if not isinstance(reason, str) or reason not in WORKFLOW_RESULT_ERRORS:
                reason = 'workflow_failed'
            exc = DifyRunError(reason, run_id=response.get('run_id'))
            exc.output_field = response.get('output_field')
            exc.workflow_id = response.get('workflow_id') or ''
            raw_http = response.get('http_status')
            if isinstance(raw_http, int) and not isinstance(raw_http, bool) and 400 <= raw_http <= 599:
                exc.http_status = raw_http
            raw_dc = response.get('dify_code')
            if isinstance(raw_dc, str) and raw_dc.strip().lower() in _SAFE_DIFY_CODES:
                exc.dify_code = raw_dc.strip().lower()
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
        wf_records_fn = facade_attr('_workflow_records', _workflow_records)
        records = wf_records_fn(turn)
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
        dify_cls = facade_attr('DifyContextClient', DifyContextClient)
        if isinstance(dify_cls, type) and isinstance(self.client, dify_cls):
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
        project_fn = facade_attr('_project', _project)
        records = project_fn(builder, payload, result, after)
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
                    money_local_fn = facade_attr('money_local_fuzzy_service', money_local_fuzzy_service)
                    spot_local_fn = facade_attr('local_fuzzy_service', local_fuzzy_service)
                    self._local_service = money_local_fn() or spot_local_fn()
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
        from huaxia.integrations import SourceAuthRegistry
        from huaxia.msg_receiver_service import SessionEngineHub
        from huaxia.parser_router import ParserMasterRouter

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
            kafka_bootstrap_servers='',
            max_sessions=50_000,
            max_turns_per_session=8,
            max_workers=1,
            spot_engine_driver='dsl',
            repo_engine_driver='dsl',
            source_auth=SourceAuthRegistry(),
            parser_router=ParserMasterRouter(),
            start_background_workers=False,
            tester_sandbox=True,
            replay_mode=True,
        )
        try:
            if identity_profile:
                prof = dict(deepcopy(identity_profile))
                prof['persist_env'] = False
                self.hub.update_own_identity(prof)
            if domain == MONEY_DOMAIN and self.deal_condition_rule:
                self.hub.deal_condition_rule = self.deal_condition_rule
        except BaseException:
            try:
                self.hub.close()
            except Exception:
                pass
            if self._owns_es and callable(getattr(self.fuzzy_service, 'close', None)):
                try:
                    self.fuzzy_service.close()
                except Exception:
                    pass
            raise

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

    def is_session_warmed(self, session_id: str) -> bool:
        with self._warmup_lock:
            return session_id in self._warmed_sessions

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
        wf_records_fn = facade_attr('_workflow_records', _workflow_records)
        records = wf_records_fn(turn)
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
    import re
    try:
        status, result = lookup.gateway.call('POST', '/v1/entities/fuzzy-match', {**payload, 'business_lookup': True})
    except Exception as exc:
        status, result = fuzzy_error_response(exc, gateway=True)
    if status == 200 and isinstance(result, dict) and isinstance(result.get('matches'), list):
        return result
    if not lookup.unavailable:
        lookup.unavailable = True
        data = result if isinstance(result, dict) else {}
        reason = _FUZZY_GATEWAY_ERROR_REASONS.get(data.get('error')) if isinstance(data.get('error'), str) else None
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
        gateway_match_fn = facade_attr('_gateway_match', _gateway_match)
        result = gateway_match_fn(self, payload)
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
        dify_cls = facade_attr('DifyContextClient', DifyContextClient)
        authoritative = isinstance(dify_cls, type) and isinstance(self.client, dify_cls)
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
                sync_fn = facade_attr('sync_repo_deals', sync_repo_deals)
                sync_fn(result['state'], result, msg, deal_condition_rule=deal_rule, **prior)
            resolved = None
            if self.fuzzy_service is not None:
                enrich_fn = facade_attr('enrich_repo_result_with_fuzzy_entities', enrich_repo_result_with_fuzzy_entities)
                result, resolved = enrich_fn(
                    result, message=msg, fuzzy_service=self.fuzzy_service,
                    previous_collaterals=before_copy.get('collateral_records'),
                    deal_condition_rule=deal_rule, **prior)
            project_money_fn = facade_attr('project_money_rows', project_money_rows)
            rows = project_money_fn(msg, result, es_resolved=resolved, fuzzy_service=self.fuzzy_service,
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
        gateway_match_fn = facade_attr('_gateway_match', _gateway_match)
        answer = gateway_match_fn(self, {'text': text, 'entity_types': list(types), 'size': key[2]})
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
    es_cls = facade_attr('EsFuzzyService', EsFuzzyService)
    if es_url or source_mode in ('db_direct', 'db_schedule') or has_master_db:
        from huaxia.master_db_source import MasterDataDbSource

        root = REPO_ROOT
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
        return es_cls(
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
        root = REPO_ROOT
        sync_dir = Path(raw_sync_dir) if Path(raw_sync_dir).is_absolute() else (root / raw_sync_dir)
        svc = es_cls(sync_dir=sync_dir, preserve_existing=True, use_env_credentials=False)
        try:
            if (svc.status_snapshot().get('total_documents') or 0) == 0 and sync_dir.is_dir():
                svc.sync_from_directory(push_remote=False)
        except Exception:
            svc.close()
            raise
        return svc, True
    money_local_fn = facade_attr('money_local_fuzzy_service', money_local_fuzzy_service)
    spot_local_fn = facade_attr('local_fuzzy_service', local_fuzzy_service)
    svc = money_local_fn() if domain == MONEY_DOMAIN else spot_local_fn()
    return svc, False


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
    standalone_fn = facade_attr('_configured_standalone_fuzzy_service', _configured_standalone_fuzzy_service)
    svc, owns = standalone_fn('spot_bond')
    if svc is None or getattr(svc, 'business_disabled', False):
        if owns and svc is not None and callable(getattr(svc, 'close', None)):
            try:
                svc.close()
            except Exception:
                pass
        money_local_fn = facade_attr('money_local_fuzzy_service', money_local_fuzzy_service)
        svc = money_local_fn()
        owns = False
    if svc is None:
        raise BatchError(503, '当前没有可用的模糊匹配主数据服务，请先检查 ES 或主数据配置。')
    return LocalFuzzyBatchParser(svc, top_k=k, entity_types=types, owns_service=owns)


def configured_parser(*, tester_gateway=None, domain='spot_bond'):
    """部署在私有测试端时始终走与模拟及联网相同的接收器。独立开发工具兼容显式 HTTP 客户端。"""
    # 新版接收器会在读取测试配置时声明共享回放能力。旧版带独立地址的工具仅兼容旧表。
    probe_fn = facade_attr('_probe_gateway_replay', _probe_gateway_replay)
    if probe_fn(tester_gateway):
        return ReceiverReplayParser(tester_gateway, domain)
    if getattr(tester_gateway, 'private_test_backend', False) is True and domain in (MONEY_DOMAIN, 'spot_bond'):
        url_key = 'MSG_TESTER_MONEY_BATCH_DIFY_URL' if domain == MONEY_DOMAIN else 'MSG_TESTER_BATCH_DIFY_URL'
        if not os.environ.get(url_key, '').strip():
            raise BatchError(
                503,
                '测试接收器内部通道（18185）未就绪或尚未配置已发布的 Dify 工作流，请检查 18181/18185 服务状态与工作流配置。',
            )
    dify_cls = facade_attr('DifyContextClient', DifyContextClient)
    standalone_fn = facade_attr('_configured_standalone_fuzzy_service', _configured_standalone_fuzzy_service)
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
                dify_cls(url, api_key=api_key, timeout=timeout, require_run_id=True)
                if api_key
                else dify_cls(url, key_file, timeout=timeout, require_run_id=True)
            )
        except (OSError, ValueError):
            raise BatchError(503, '资金跑批密钥文件不可读或为空。') from None
        if tester_gateway:
            entities, owns_entities = _MoneyLookup(tester_gateway), True
        else:
            entities, owns_entities = standalone_fn(domain)
        return MoneyWorkflowParser(client, workflow_id, entities, _owns_client=True, _owns_fuzzy_service=owns_entities)
    if domain != 'spot_bond':
        raise BatchError(400, '跑批类型无效。')

    def securities():
        if tester_gateway:
            return _TesterBondLookup(tester_gateway), False
        return standalone_fn(domain)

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
            dify_cls(url, api_key=api_key, timeout=timeout, require_run_id=True)
            if api_key
            else dify_cls(url, key_file, timeout=timeout, require_run_id=True)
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
