"""SessionEngineHub 核心初始化、ES/Pipeline 管理、会话生命周期与入站消息归一化。"""

from __future__ import annotations

from collections import OrderedDict
from contextlib import contextmanager, nullcontext
import copy
import inspect
import logging
import os
from pathlib import Path
import threading
from typing import TYPE_CHECKING
import uuid

from huaxia.bond_parser import BondPipeline, format_epoch_ms
from huaxia.bond_parser.extractors import parse_message_datetime
from huaxia.es_sync_fuzzy import EsFuzzyService, business_es_override, validate_outbound_http_url
from huaxia.identity import (
    DEFAULT_OWN_IDENTITY_PROFILE,
    build_identity_profile_from_env,
    normalize_identity_profile,
    resolve_sender_party,
)
from huaxia.integrations import BackgroundIntegrationCoordinator, SourceAuthRegistry
from huaxia.media_store import MediaStore
from huaxia.mq_publisher import MqQueuePublisher
from huaxia.msg_receiver._facade import ROOT, facade_attr
from huaxia.msg_receiver.common import (
    _env_int,
    _normalize_mode,
    _parse_bool_flag,
    _resolve_entity_index_schema_path,
    cst_now_iso,
    utc_now_iso,
)
from huaxia.msg_receiver.downstream import ThreeRouteDownstreamPusher
from huaxia.msg_receiver.dsl_runtime import DifyDslNodeExecutor, LiveDify118Client
from huaxia.msg_receiver.hub_admin import SessionHubAdminMixin
from huaxia.msg_receiver.hub_dify import SessionHubDifyMixin
from huaxia.parser_router import (
    DOMAIN_TO_PARSER,
    ParserMasterRouter,
    RouteDecision,
    normalize_parser_target,
)
from huaxia.persistence import UnifiedRelationalStore
from huaxia.repo_parser import RepoPipeline
from huaxia.session_dispatcher import SessionParallelDispatcher, build_session_pair_id
from huaxia.terminal_messages import private_context_rows, terminal_session_id, terminal_timestamp
from huaxia.tester_jobs import TesterJobs
from huaxia.ws_hub import MqWebSocketStreamHub

if TYPE_CHECKING:
    from huaxia.msg_receiver.hub import SessionEngineHub


class SessionHubCoreMixin:
    """会话级多引擎调度中心核心初始化与会话表生命周期管理。"""

    def __init__(
        self,
        *,
        engine_mode: str = 'auto',
        spot_mode: str | None = None,
        spot_dify_url: str | None = None,
        spot_dify_key: str | None = None,
        spot_workflow_name: str | None = None,
        spot_dsl_path: str | Path | None = None,
        spot_timeout: int = 300,
        money_mode: str | None = None,
        money_dify_url: str | None = None,
        money_dify_key: str | None = None,
        money_workflow_name: str | None = None,
        money_dsl_path: str | Path | None = None,
        money_timeout: int = 300,
        ca_file: str | None = None,
        env_file_path: Path | None = None,
        max_workers: int = 8,
        max_sessions: int = 2000,
        max_turns_per_session: int = 200,
        max_qidian_cache: int = 50000,
        pusher: ThreeRouteDownstreamPusher | None = None,
        es_service: EsFuzzyService | None = None,
        db_store: UnifiedRelationalStore | None = None,
        mq_publisher: MqQueuePublisher | None = None,
        ws_hub: MqWebSocketStreamHub | None = None,
        kafka_bootstrap_servers: str | None = None,
        source_auth: SourceAuthRegistry | None = None,
        qidian_ingest_mode: str = 'sync',
        upstream_webhook_secret: str | None = None,
        start_background_workers: bool = False,
        journal_path: Path | None = None,
        logger: logging.Logger | None = None,
        media_store: MediaStore | None = None,
        llm_enabled: bool | None = None,
        im_atomic_file_check: bool | None = None,
        spot_engine_driver: str | None = None,
        spot_parser_driver=None,
        repo_engine_driver: str | None = None,
        repo_parser_driver=None,
        parser_router: ParserMasterRouter | None = None,
        tester_sandbox: bool = False,
        workflow_source: SessionEngineHub | None = None,
        tester_settings_snapshot: dict | None = None,
        production_identity_defaults: bool = False,
        replay_mode: bool = False,
    ) -> None:
        self.tester_sandbox = tester_sandbox
        self.workflow_source = workflow_source
        self.workflow_revision = {'spot_bond': 0, 'money_market': 0}
        self.replay_scope = None
        self._replay_mode = bool(replay_mode)
        self._managed_tester = tester_sandbox and tester_settings_snapshot is not None
        self._require_tester_dify = bool(tester_sandbox and (
            bool(workflow_source and workflow_source.require_tester_dify)
            or (tester_settings_snapshot is not None and (
                engine_mode == 'dify' or spot_mode == 'dify' or money_mode == 'dify'
                or (engine_mode == 'auto' and (
                    (spot_dify_url and spot_dify_key) or (money_dify_url and money_dify_key)
                ))
            ))
        ))
        self.logger = logger or logging.getLogger('huaxia.msg_receiver')
        self.max_workers = max(1, int(max_workers))
        self._max_sessions = max(16, int(max_sessions))
        self._max_turns_per_session = max(8, int(max_turns_per_session))
        self._max_qidian_cache = max(64, int(max_qidian_cache))
        self.db_store = db_store
        self.source_auth = source_auth or SourceAuthRegistry.from_env()
        self.parser_router = parser_router or ParserMasterRouter.from_env(source_auth=self.source_auth)
        norm_qmode = str(qidian_ingest_mode or 'sync').strip().lower()
        self.qidian_ingest_mode = 'async' if norm_qmode == 'async' else 'sync'
        self.upstream_webhook_secret = (upstream_webhook_secret or '').strip() or None
        self.pusher = pusher or facade_attr('ThreeRouteDownstreamPusher', ThreeRouteDownstreamPusher)(logger=self.logger)
        if self.db_store is not None and self.pusher.db_store is None:
            self.pusher.db_store = self.db_store
        default_samples = ROOT / 'datasets' / 'es_sync_samples'
        self.es_service = es_service or facade_attr('EsFuzzyService', EsFuzzyService)(
            sync_dir=default_samples if default_samples.is_dir() else None,
            index_schema_path=_resolve_entity_index_schema_path(),
        )
        if workflow_source is not None:
            self._business_es_settings, self._business_es_tester = None, False
            self._business_es = workflow_source._business_es
        else:
            self._business_es_settings, self._business_es_tester = self._business_es_source(
                tester_sandbox, tester_settings_snapshot, explicit_es_service=es_service is not None,
            )
            self._business_es = (
                business_es_override(self._business_es_settings, tester=self._business_es_tester)
                if self._business_es_settings is not None else None
            )
        eff_kafka = (
            kafka_bootstrap_servers
            if kafka_bootstrap_servers is not None
            else os.environ.get('KAFKA_BOOTSTRAP_SERVERS', '')
        ).strip()
        self.ws_hub = ws_hub or MqWebSocketStreamHub(
            kafka_bootstrap_servers=eff_kafka,
            auto_start_consumer=bool(eff_kafka),
            logger=self.logger,
        )
        self.mq_publisher = mq_publisher or MqQueuePublisher(
            db_store=self.db_store,
            spool_path=(journal_path.parent / 'mq_outbox.jsonl') if journal_path is not None else None,
            kafka_bootstrap_servers=eff_kafka,
            ws_hub=self.ws_hub,
        )
        if self.db_store is not None and getattr(self.mq_publisher, 'db_store', None) is None:
            self.mq_publisher.db_store = self.db_store
        if getattr(self.mq_publisher, 'ws_hub', None) is None and hasattr(self.mq_publisher, 'ws_hub'):
            self.mq_publisher.ws_hub = self.ws_hub
        if self._replay_mode:
            # 隔离回放引擎只经共享工作流执行，不建 BondPipeline/RepoPipeline（防止泄漏 hx-review-0 后台线程）。
            self.bond_pipeline = None
            self.repo_pipeline = None
        else:
            self.bond_pipeline = self._init_domain_pipeline(BondPipeline, self.business_es_service)
            self.repo_pipeline = self._init_domain_pipeline(RepoPipeline, self.business_es_service)
        self._llm_policy: dict[str, str] = {
            k: 'assist' if True else 'off'
            for k in ('residual_slots', 'speech_act', 'quote_residual', 'vision', 'review')
        }
        self.journal_path = journal_path
        if media_store is None:
            raw_media = (os.environ.get('MSG_RECEIVER_MEDIA_DIR') or '').strip()
            if raw_media:
                media_root = Path(raw_media) if Path(raw_media).is_absolute() else (ROOT / raw_media)
            elif journal_path is not None:
                media_root = Path(journal_path).parent / 'media'
            else:
                media_root = ROOT / 'outputs' / 'msg_receiver_runtime' / 'media'
            media_store = MediaStore(
                media_root,
                max_bytes=_env_int('IM_FILE_MAX_BYTES', 100 * 1024 * 1024, 1, 150 * 1024 * 1024),
                db_store=db_store,
            )
        self.media_store = media_store
        # 外部 IM 单条消息：重排窗口（毫秒）、缺省业务域与附件原子退回校验开关
        self.im_reorder_window_ms = _env_int('IM_REORDER_WINDOW_MS', 1500, 0, 60_000)
        dflt_dom = (os.environ.get('IM_DEFAULT_DOMAIN') or 'spot_bond').strip().lower()
        self.im_default_domain = dflt_dom if dflt_dom in ('spot_bond', 'money_market') else 'spot_bond'
        self.im_atomic_file_check = (
            _parse_bool_flag(os.environ.get('IM_ATOMIC_FILE_CHECK'), True)
            if im_atomic_file_check is None
            else bool(im_atomic_file_check)
        )
        self._llm_enabled_explicit = llm_enabled is not None or ('LLM_ENABLED' in os.environ)
        self.llm_enabled = (
            _parse_bool_flag(os.environ.get('LLM_ENABLED'), True)
            if llm_enabled is None
            else bool(llm_enabled)
        )
        self.env_file_path = env_file_path
        self.ca_file = (ca_file or '').strip() or None
        self._journal_lock = threading.Lock()
        self._config_lock = threading.RLock()
        self._business_es_refs: dict[int, int] = {}
        self._business_es_retired: dict[int, object] = {}
        self._tls = threading.local()
        self._production_identity_defaults = bool(production_identity_defaults)
        settings = (tester_settings_snapshot or {}) if tester_sandbox else os.environ
        self._own_identity = build_identity_profile_from_env(settings, production_default_masks=production_identity_defaults)
        self.deal_condition_rule = (settings.get('REPO_DEAL_CONDITION_RULE') or '').strip()

        clean_spot_url = validate_outbound_http_url(spot_dify_url, allow_empty=True).rstrip('/')
        clean_money_url = validate_outbound_http_url(money_dify_url, allow_empty=True).rstrip('/')

        raw_spot_drv = (
            spot_engine_driver
            if spot_engine_driver is not None
            else (os.environ.get('SPOT_ENGINE_DRIVER') or 'auto')
        ).strip().lower()
        if raw_spot_drv not in ('auto', 'msg_parser', 'bond_parser', 'dsl', 'dify_legacy'):
            raise ValueError(f'INVALID_SPOT_ENGINE_DRIVER:{raw_spot_drv}')
        if raw_spot_drv == 'dify_legacy' and not (clean_spot_url and (spot_dify_key or '').strip()):
            raise ValueError('DIFY_LEGACY_REQUIRES_URL_AND_KEY:spot_bond')
        self.spot_engine_driver = raw_spot_drv
        self.spot_parser_driver = spot_parser_driver
        if self.spot_engine_driver in ('msg_parser', 'bond_parser') and self.spot_parser_driver is None:
            from huaxia.bond_parser import build_bond_parser_driver
            self.spot_parser_driver = build_bond_parser_driver(fuzzy_service=self.business_es_service)

        raw_repo_drv = (
            repo_engine_driver
            if repo_engine_driver is not None
            else (os.environ.get('REPO_ENGINE_DRIVER') or 'auto')
        ).strip().lower()
        if raw_repo_drv not in ('auto', 'repo_parser', 'dsl', 'dify_legacy'):
            raise ValueError(f'INVALID_REPO_ENGINE_DRIVER:{raw_repo_drv}')
        if raw_repo_drv == 'dify_legacy' and not (clean_money_url and (money_dify_key or '').strip()):
            raise ValueError('DIFY_LEGACY_REQUIRES_URL_AND_KEY:money_market')
        self.repo_engine_driver = raw_repo_drv
        self.repo_parser_driver = repo_parser_driver
        if self.repo_engine_driver == 'repo_parser' and self.repo_parser_driver is None:
            from huaxia.repo_parser import build_repo_parser_driver
            self.repo_parser_driver = build_repo_parser_driver(fuzzy_service=self.business_es_service)
        if not self.llm_enabled:
            self._llm_policy = {k: 'off' for k in self._llm_policy}

        self.engine_mode = _normalize_mode(engine_mode, 'auto')
        self._workflow_cfg = {
            'spot_bond': {
                'mode': _normalize_mode(spot_mode, self.engine_mode) if spot_mode else self.engine_mode,
                'base_url': clean_spot_url,
                'api_key': (spot_dify_key or '').strip(),
                'workflow_name': (spot_workflow_name or '华夏现券多券上下文识别').strip(),
                'dsl_path': str(spot_dsl_path or 'dify/huaxia-spot-bond-context.yml'),
                'timeout': int(spot_timeout or 300),
            },
            'money_market': {
                'mode': _normalize_mode(money_mode, self.engine_mode) if money_mode else self.engine_mode,
                'base_url': clean_money_url,
                'api_key': (money_dify_key or '').strip(),
                'workflow_name': (money_workflow_name or '华夏资金上下文识别').strip(),
                'dsl_path': str(money_dsl_path or 'dify/huaxia-context.yml'),
                'timeout': int(money_timeout or 300),
            },
        }
        self._dify_clients: dict[str, LiveDify118Client | None] = {'spot_bond': None, 'money_market': None}
        self._dsl_executors: dict[str, DifyDslNodeExecutor] = {}
        self._rebuild_workflow_runtimes()

        self._registry_lock = threading.Lock()
        self._sessions: OrderedDict[tuple[str, str], dict] = OrderedDict()
        self._qidian_lock = threading.Lock()
        self._qidian_batches: OrderedDict[tuple[str, str], str] = OrderedDict()
        self._qidian_messages: OrderedDict[str, str] = OrderedDict()
        self._qidian_inflight_batches: dict[tuple[str, str], tuple[str, threading.Event]] = {}
        self._qidian_inflight_messages: dict[str, tuple[str, threading.Event]] = {}
        self._qidian_status: OrderedDict[str, dict] = OrderedDict()
        self._im_session_barriers: dict[tuple[str, str], dict[str, tuple[int, int]]] = {}
        self._im_inline_held: dict[tuple[str, str], list[tuple[int, int, str, str, dict, dict | None]]] = {}
        self._im_inline_draining: set[tuple[str, str]] = set()
        self._im_inline_cond = threading.Condition(self._qidian_lock)
        # 兼容无序号的同步采集端。按消息键引用计数加锁（PERF-P1-5），跨进程以持久回执为准。
        self._sync_key_locks_guard = threading.Lock()
        self._sync_key_locks: dict[str, list] = {}
        self._sync_receipts: OrderedDict[str, dict] = OrderedDict()
        self._repo_raw_msg_lock = threading.Lock()
        self._repo_raw_msg_cond = threading.Condition(self._repo_raw_msg_lock)
        self._repo_raw_msg_inflight: set[tuple[str, str]] = set()
        self._repo_raw_msg_emitted: OrderedDict[tuple[str, str], bool] = OrderedDict()
        self._metrics_lock = threading.Lock()
        self._quota_pause_lock = threading.Lock()
        self._quota_paused_until: float = 0.0
        self._quota_pause_seconds: float = max(1.0, float(os.environ.get('DIFY_QUOTA_PAUSE_SECONDS') or 60.0))
        self._active_sessions = 0
        self._peak_parallel_sessions = 0
        self._total_parsed = 0
        self.tester_jobs = TesterJobs(self)
        self._dispatcher = SessionParallelDispatcher(
            self.tester_jobs.dispatch,
            max_workers=self.max_workers,
        )
        parse_workers = _env_int('ASYNC_PARSE_WORKERS', max(4, self.max_workers), 1, 64)
        deliver_workers = _env_int('ASYNC_DELIVER_WORKERS', max(4, self.max_workers), 1, 64)
        self._bg_coordinator = BackgroundIntegrationCoordinator(
            claim_and_parse_one=self._bg_claim_and_parse_one,
            claim_and_deliver_one=self._bg_claim_and_deliver_one,
            parse_workers=parse_workers,
            deliver_workers=deliver_workers,
            poll_interval_sec=float(os.environ.get('INTEGRATION_POLL_SECONDS') or '0.5'),
            logger=self.logger,
        )
        self.pusher.on_retry_queued = self._bg_coordinator.deliver_wakeup.notify_all
        if not tester_sandbox:
            self._restore_persisted_runtime_configs()
        elif workflow_source is None and self.db_store is not None:
            # 测试台仅恢复本地维护的身份，绝不恢复业务推送、路由或生产数据源。
            saved_identity = self.db_store.load_config('own_identity')
            if isinstance(saved_identity, dict):
                self._own_identity = normalize_identity_profile(saved_identity)
        if self.db_store is not None and start_background_workers:
            self._bg_coordinator.start()
        # MQ outbox 后台自动补投（MQ_OUTBOX_RETRY_INTERVAL_S，默认 5 秒，0 关闭）
        if start_background_workers and hasattr(self.mq_publisher, 'start_background_drain_from_env'):
            self.mq_publisher.start_background_drain_from_env(logger=self.logger)

    @property
    def business_es_service(self):
        # 解析、回放和联网共享业务只读源。手工模糊匹配和后台同步仍使用管理入口自己的服务。
        if self.workflow_source is not None and self.es_service is self.workflow_source.es_service:
            # 测试台子引擎跟随共享源的运行时切换（如管理台切到 db_direct）。
            return self.workflow_source.business_es_service
        return self._business_es if self._business_es is not None else self.es_service

    @staticmethod
    def _business_es_source(tester_sandbox, snapshot, *, explicit_es_service):
        """返回业务只读源的配置来源与是否按测试口径（无配置时不含样本）。

        - 非测试：读进程环境，按生产口径。
        - 测试且有快照：只读快照。
        - 测试但无快照：显式 `BUSINESS_ES_*` 环境优先；调用方未注入服务时不得回落到含样本的本地索引。
        """
        if not tester_sandbox:
            return os.environ, False
        if snapshot is not None:
            return snapshot, True
        explicit_env = any(str(os.environ.get(k) or '').strip() for k in ('BUSINESS_ES_MODE', 'BUSINESS_ES_BASE_URL'))
        if explicit_env or not explicit_es_service:
            return os.environ, True
        return None, True

    @contextmanager
    def borrow_business_es(self):
        """P1-B10: 借用业务只读 ES 服务并维护引用计数，避免 refresh_business_es 提前关闭并发在途 socket。"""
        src = (
            self.workflow_source
            if (self.workflow_source is not None and self.es_service is self.workflow_source.es_service)
            else self
        )
        rid: int | None = None
        with src._config_lock:
            service = self.business_es_service
            if src._business_es is not None and service is src._business_es:
                rid = id(service)
                src._business_es_refs[rid] = src._business_es_refs.get(rid, 0) + 1
        try:
            yield service
        finally:
            to_close = None
            if rid is not None:
                with src._config_lock:
                    rem = src._business_es_refs.get(rid, 1) - 1
                    if rem <= 0:
                        src._business_es_refs.pop(rid, None)
                        to_close = src._business_es_retired.pop(rid, None)
                    else:
                        src._business_es_refs[rid] = rem
            if to_close is not None:
                try:
                    to_close.close()
                except Exception:
                    self.logger.warning('[ES] deferred close of retired business reader failed')

    def refresh_business_es(self):
        """管理台切换主数据来源后重算业务只读源。未显式指定 BUSINESS_ES_* 时跟随管理入口当前来源模式。"""
        if self.workflow_source is not None:
            return self.workflow_source.refresh_business_es()
        base = self._business_es_settings
        if base is None:
            return self.business_es_service
        settings = dict(base)
        if any(str(settings.get(k) or '').strip() for k in ('BUSINESS_ES_MODE', 'BUSINESS_ES_BASE_URL')):
            # 显式指定的业务源不随管理入口切换。
            return self.business_es_service
        settings['MASTER_DATA_SOURCE_MODE'] = getattr(self.es_service, 'source_mode', '') or ''
        new_reader = business_es_override(settings, tester=self._business_es_tester)
        cur_reader = self._business_es
        if (new_reader is not None and cur_reader is not None
                and getattr(new_reader, 'business_disabled', False) and getattr(cur_reader, 'business_disabled', False)):
            return self.business_es_service
        to_close_now = None
        with self._config_lock:
            old_reader, self._business_es = self._business_es, new_reader
            current = self.business_es_service
            if old_reader is not new_reader:
                prev = old_reader if old_reader is not None else self.es_service
                for attr_name in ('bond_pipeline', 'repo_pipeline', 'spot_parser_driver', 'repo_parser_driver'):
                    target = getattr(self, attr_name, None)
                    if target is not None and getattr(target, 'fuzzy_service', None) is prev:
                        try:
                            target.fuzzy_service = current
                        except Exception:
                            pass
                if old_reader is not None:
                    oid = id(old_reader)
                    if self._business_es_refs.get(oid, 0) > 0:
                        self._business_es_retired[oid] = old_reader
                    else:
                        to_close_now = old_reader
        if to_close_now is not None:
            try:
                to_close_now.close()
            except Exception:
                self.logger.warning('[ES] closing previous business reader failed')
        return current

    @staticmethod
    def _init_domain_pipeline(cls, fuzzy_service: EsFuzzyService):
        try:
            params = inspect.signature(cls.__init__).parameters
            if 'fuzzy_service' in params or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()):
                pipe = cls(fuzzy_service=fuzzy_service)
            else:
                pipe = cls()
        except Exception:
            pipe = cls()
        if not hasattr(pipe, 'fuzzy_service') or getattr(pipe, 'fuzzy_service', None) is None:
            try:
                pipe.fuzzy_service = fuzzy_service
            except Exception:
                pass
        return pipe

    def get_llm_policy(self) -> dict:
        for target in (getattr(self, 'spot_parser_driver', None), getattr(self, 'bond_pipeline', None)):
            if target is None:
                continue
            for mname in ('get_llm_policy', 'get_policy'):
                fn = getattr(target, mname, None)
                if callable(fn):
                    return fn()
        with self._config_lock:
            return {'llm_enabled': self.llm_enabled, 'flows': dict(self._llm_policy)}

    def set_llm_policy(self, policy: dict | str, *, actor: str = '', reason: str = '') -> dict:
        for target in (getattr(self, 'spot_parser_driver', None), getattr(self, 'bond_pipeline', None)):
            if target is None:
                continue
            for mname in ('set_llm_policy', 'set_policy'):
                fn = getattr(target, mname, None)
                if callable(fn):
                    try:
                        return fn(policy, actor=actor, reason=reason)
                    except TypeError:
                        return fn(policy)
        with self._config_lock:
            if isinstance(policy, str):
                mode = policy.strip().lower()
                for k in self._llm_policy:
                    self._llm_policy[k] = mode
            elif isinstance(policy, dict):
                src = policy.get('flows') if isinstance(policy.get('flows'), dict) else policy
                for k, v in src.items():
                    if k in self._llm_policy and isinstance(v, str):
                        self._llm_policy[k] = v.strip().lower()
            return {'llm_enabled': self.llm_enabled, 'flows': dict(self._llm_policy)}

    def close(self) -> None:
        if getattr(self, 'test_replays', None) is not None:
            self.test_replays.close()
        if hasattr(getattr(self, 'mq_publisher', None), 'stop_background_drain'):
            self.mq_publisher.stop_background_drain()
        self._bg_coordinator.stop()
        self._dispatcher.close()
        for attr_name in ('spot_parser_driver', 'repo_parser_driver', 'bond_pipeline', 'repo_pipeline'):
            drv_obj = getattr(self, attr_name, None)
            if drv_obj is not None and hasattr(drv_obj, 'close'):
                try:
                    drv_obj.close()
                except Exception:
                    pass
        if getattr(self, 'ws_hub', None) is not None:
            self.ws_hub.stop()
        if getattr(self, 'mq_publisher', None) is not None and hasattr(self.mq_publisher, 'close'):
            self.mq_publisher.close()
        if self.workflow_source is None:
            retired_readers = []
            with self._config_lock:
                cur_biz = self._business_es
                self._business_es = None
                retired_readers = list(self._business_es_retired.values())
                self._business_es_retired.clear()
            if cur_biz is not None:
                try:
                    cur_biz.close()
                except Exception:
                    pass
            for rr in retired_readers:
                try:
                    rr.close()
                except Exception:
                    pass
        if self.db_store is not None:
            self.db_store.close()

    def _restore_persisted_runtime_configs(self) -> None:
        if self.db_store is None:
            return
        try:
            saved_ds = self.db_store.load_config('downstream_endpoints')
            if isinstance(saved_ds, dict):
                # 仅在当前进程未显式通过构造参数指定下游 URL 时从数据库恢复
                if not any(self.pusher.urls.values()) and self.pusher.money_result_url is None:
                    self.pusher.update_endpoints(
                        inquiry_url=saved_ds.get('inquiry'),
                        deal_url=saved_ds.get('deal'),
                        batch_quote_url=saved_ds.get('batch_quote'),
                        money_result_url=saved_ds.get('money_result'),
                    )
            saved_rt = self.db_store.load_config('source_routing')
            if isinstance(saved_rt, dict):
                self.source_auth.update_routing(
                    source_domains=saved_rt.get('source_domains'),
                    account_domains=saved_rt.get('account_domains'),
                    default_domain=saved_rt.get('default_domain'),
                )
                self.parser_router.update_config(
                    {
                        'source_domains': saved_rt.get('source_domains'),
                        'account_domains': saved_rt.get('account_domains'),
                    }
                )
            saved_rc = self.db_store.load_config('router_config')
            if isinstance(saved_rc, dict):
                self.parser_router.update_config(saved_rc, source_auth=self.source_auth)
            if not self._llm_enabled_explicit:
                saved_wf = self.db_store.load_config('workflows_meta')
                if isinstance(saved_wf, dict) and 'llm_enabled' in saved_wf:
                    self.llm_enabled = _parse_bool_flag(saved_wf.get('llm_enabled'), self.llm_enabled)
                    self._rebuild_workflow_runtimes(sync_drivers=True)
            saved_mdm = self.db_store.load_config('master_data_fuzzy_config')
            if isinstance(saved_mdm, dict):
                es_upd_params = inspect.signature(self.es_service.update_config).parameters
                if 'source_mode' in es_upd_params:
                    saved_source = saved_mdm.get('master_db')
                    if isinstance(saved_source, dict):
                        saved_source = {k: v for k, v in saved_source.items() if k != 'password'}
                    try:
                        self.es_service.update_config(
                            source_mode=saved_mdm.get('source_mode'), master_db=saved_source,
                        )
                        if saved_mdm.get('source_mode') is not None:
                            self.refresh_business_es()
                    except ValueError:
                        self.logger.warning('[DB] master data configuration rejected, retaining startup settings')
            saved_id = self.db_store.load_config('own_identity')
            if isinstance(saved_id, dict):
                with self._config_lock:
                    if self._production_identity_defaults and 'enable_test_mask_aliases' not in saved_id:
                        saved_id = {**saved_id, 'enable_test_mask_aliases': False}
                    self._own_identity = normalize_identity_profile(saved_id)
        except Exception:
            self.logger.exception('[DB] failed to restore persisted runtime configs')

    @property
    def _last_dispatched_files(self) -> list[dict]:
        return list(getattr(self._tls, 'last_dispatched_files', ()) or ())

    @_last_dispatched_files.setter
    def _last_dispatched_files(self, value: list[dict] | None) -> None:
        self._tls.last_dispatched_files = list(value or ())

    @staticmethod
    def _put_lru(od: OrderedDict, key, value, max_size: int) -> None:
        od[key] = value
        od.move_to_end(key)
        while len(od) > max_size:
            od.popitem(last=False)

    @staticmethod
    def _make_session_summary(sess: dict) -> dict:
        return {
            'domain': sess['domain'],
            'session_id': sess['session_id'],
            'our_party': sess['our_party'],
            'counterparty': sess['counterparty'],
            'turn_count': len(sess.get('turns') or ()),
            'created_at': sess['created_at'],
            'updated_at': sess['updated_at'],
        }

    @staticmethod
    def _make_session_detail(sess: dict) -> dict:
        return {
            'domain': sess['domain'],
            'session_id': sess['session_id'],
            'our_party': sess['our_party'],
            'counterparty': sess['counterparty'],
            'turn_count': len(sess.get('turns') or ()),
            'created_at': sess['created_at'],
            'updated_at': sess['updated_at'],
            'turns': copy.deepcopy(sess.get('turns') or []),
        }

    def _evict_idle_sessions_locked(self) -> list[tuple[str, str]]:
        """仅在持有 self._registry_lock 时调用：只淘汰 active_refs == 0 的最旧空闲会话，绝不淘汰在途/争用会话。"""
        if len(self._sessions) <= self._max_sessions:
            return []
        excess = len(self._sessions) - self._max_sessions
        to_remove: list[tuple[str, str]] = []
        for k, entry in self._sessions.items():
            if len(to_remove) >= excess:
                break
            if int(entry.get('active_refs', 0)) <= 0:
                to_remove.append(k)
        for k in to_remove:
            self._sessions.pop(k, None)
        return to_remove

    def _release_session_ref(self, sess: dict) -> None:
        evicted_keys: list[tuple[str, str]] = []
        with self._registry_lock:
            sess['active_refs'] = max(0, int(sess.get('active_refs', 0)) - 1)
            if len(self._sessions) > self._max_sessions:
                evicted_keys = self._evict_idle_sessions_locked()
        for ev_dom, ev_sid in evicted_keys:
            self._evict_dispatcher_session(ev_dom, ev_sid)

    @contextmanager
    def _hold_session_ref(
        self,
        domain: str,
        session_id: str,
        our_party: str = '我方',
        counterparty: str = '对手方',
    ):
        sess = self._get_or_create_session(
            domain,
            session_id,
            our_party=our_party,
            counterparty=counterparty,
            acquire_ref=True,
        )
        try:
            yield sess
        finally:
            self._release_session_ref(sess)

    @contextmanager
    def _hold_existing_session_ref(self, domain: str, session_id: str):
        with self._registry_lock:
            sess = self._sessions.get((domain, session_id))
            if sess is not None:
                sess['active_refs'] = int(sess.get('active_refs', 0)) + 1
        try:
            yield sess
        finally:
            if sess is not None:
                self._release_session_ref(sess)

    def _get_or_create_session(
        self,
        domain: str,
        session_id: str,
        our_party: str = '我方',
        counterparty: str = '对手方',
        *,
        acquire_ref: bool = False,
    ) -> dict:
        key = (domain, session_id)
        with self._registry_lock:
            sess = self._sessions.get(key)
            if sess is not None:
                self._sessions.move_to_end(key)
                if acquire_ref:
                    sess['active_refs'] = int(sess.get('active_refs', 0)) + 1
                return sess
        loaded_from_db = None
        if self.db_store is not None:
            loaded_from_db = self.db_store.load_session(domain, session_id, max_turns=self._max_turns_per_session)
        with self._registry_lock:
            sess = self._sessions.get(key)
            if sess is not None:
                self._sessions.move_to_end(key)
                if acquire_ref:
                    sess['active_refs'] = int(sess.get('active_refs', 0)) + 1
                return sess
            if loaded_from_db is not None:
                sess = {
                    **loaded_from_db,
                    'lock': threading.Lock(),
                    'active_refs': 1 if acquire_ref else 0,
                }
            else:
                sess = {
                    'domain': domain,
                    'session_id': session_id,
                    'our_party': our_party or '我方',
                    'counterparty': counterparty or '对手方',
                    'lock': threading.Lock(),
                    'active_refs': 1 if acquire_ref else 0,
                    'session_epoch': '',
                    'state': None,
                    'history': [],
                    'states_by_date': OrderedDict(),
                    'histories_by_date': OrderedDict(),
                    'turns': [],
                    'total_turns': 0,
                    'created_at': utc_now_iso(),
                    'updated_at': utc_now_iso(),
                }
            sess['_summary_snapshot'] = self._make_session_summary(sess)
            sess['_detail_snapshot'] = self._make_session_detail(sess)
            self._sessions[key] = sess
            evicted_keys = self._evict_idle_sessions_locked()
        # 会话 LRU 淘汰后同步释放调度器里该会话的锁表与审计明细（执行中/排队中的会话由调度器自行拒绝）。
        for ev_dom, ev_sid in evicted_keys:
            self._evict_dispatcher_session(ev_dom, ev_sid)
        return sess

    def _evict_dispatcher_session(self, domain: str, session_id: str) -> bool:
        dispatcher = getattr(self, '_dispatcher', None)
        evict = getattr(dispatcher, 'evict_session', None)
        if not callable(evict):
            return False
        evicted = False
        for key in (f'{domain}::{session_id}', f'tester::{domain}::{session_id}'):
            try:
                if evict(key):
                    evicted = True
            except Exception:  # noqa: BLE001 - 清理失败不能影响主流程
                pass
        return evicted

    def _lookup_sticky_session_domain(
        self, candidate_session_ids: list[str], *, im_order: tuple[int, int] | None = None,
        im_reply_id: str | None = None,
    ) -> str | None:
        """查询给定候选 session_id 在内存或数据库中已有的活跃会话域（优先有活跃询价的会话，其次最近更新会话）。"""
        hits: list[tuple[int, str, str]] = []
        if im_order is not None and self.db_store is not None:
            for sid in candidate_session_ids:
                queued_domain = self.db_store.lookup_im_domain(sid, im_order, im_reply_id)
                if queued_domain:
                    return queued_domain
        with self._registry_lock:
            for sid in candidate_session_ids:
                for dom in ('spot_bond', 'money_market'):
                    sess = self._sessions.get((dom, sid))
                    if sess is not None and int(sess.get('total_turns') or 0) > 0:
                        st = sess.get('state') if isinstance(sess.get('state'), dict) else {}
                        has_open = int(any(
                            isinstance(i, dict) and i.get('status') not in ('cancelled', 'filled', 'expired')
                            for i in (st.get('inquiries') or [])
                        ))
                        hits.append((has_open, str(sess.get('updated_at') or ''), dom))
        if not hits and self.db_store is not None:
            peek_active = getattr(self.db_store, 'peek_session_sticky_active', None)
            peek_meta = getattr(self.db_store, 'peek_session_sticky_meta', None)
            if callable(peek_active):
                raw_hits: list[tuple[int, str, str]] = []
                for sid in candidate_session_ids:
                    for dom in ('spot_bond', 'money_market'):
                        try:
                            active_flag = peek_active(dom, sid)
                        except Exception:
                            active_flag = None
                        if active_flag is not None:
                            raw_hits.append((1 if active_flag else 0, sid, dom))
                if len(raw_hits) > 1 and callable(peek_meta):
                    max_open = max(h[0] for h in raw_hits)
                    top_hits = [h for h in raw_hits if h[0] == max_open]
                    if len(top_hits) > 1:
                        for has_open, sid, dom in top_hits:
                            upd_ts = ''
                            try:
                                meta = peek_meta(dom, sid)
                                if isinstance(meta, dict):
                                    upd_ts = str(meta.get('updated_at') or '')
                            except Exception:
                                upd_ts = ''
                            hits.append((has_open, upd_ts, dom))
                    else:
                        hits.append((top_hits[0][0], '', top_hits[0][2]))
                else:
                    for has_open, _sid, dom in raw_hits:
                        hits.append((has_open, '', dom))
            else:
                for sid in candidate_session_ids:
                    for dom in ('spot_bond', 'money_market'):
                        try:
                            loaded = self.db_store.load_session(dom, sid, max_turns=1)
                        except Exception:
                            loaded = None
                        if loaded is not None and int(loaded.get('total_turns') or 0) > 0:
                            st = loaded.get('state') if isinstance(loaded.get('state'), dict) else {}
                            has_open = int(any(
                                isinstance(i, dict) and i.get('status') not in ('cancelled', 'filled', 'expired')
                                for i in (st.get('inquiries') or [])
                            ))
                            hits.append((has_open, str(loaded.get('updated_at') or ''), dom))
        if not hits:
            return None
        hits.sort(key=lambda x: (x[0], x[1]), reverse=True)
        return hits[0][2]

    def decide_parser_route(
        self,
        *,
        explicit_parser: str | None = None,
        explicit_domain: str | None = None,
        collector_id: str | None = None,
        source_id: str | None = None,
        account_id: str | None = None,
        our_party: str | None = None,
        session_id: str | None = None,
        conversation_id: str | None = None,
        group_id: str | None = None,
        group_name: str | None = None,
        peer_id: str | None = None,
        peer_name: str | None = None,
        raw_text: str | None = None,
        fallback_domain: str | None = None,
        im_order: tuple[int, int] | None = None,
        im_reply_id: str | None = None,
    ) -> RouteDecision:
        """总控路由入口：同步结合席位静态路由表（含 DB `hx_collector_sources`）、会话粘性与内容分类器裁决 bond_parser / repo_parser。"""
        sa_snap = self.source_auth.routing_snapshot()
        src_doms = sa_snap.get('source_domains') or {}
        acc_doms = sa_snap.get('account_domains') or {}
        if src_doms or acc_doms:
            with self.parser_router._lock:
                for k, v in src_doms.items():
                    if k not in self.parser_router._collector_routes:
                        nt = normalize_parser_target(v)
                        if nt:
                            self.parser_router._collector_routes[k] = nt
                for k, v in acc_doms.items():
                    if k not in self.parser_router._account_routes:
                        nt = normalize_parser_target(v)
                        if nt:
                            self.parser_router._account_routes[k] = nt

        if self.db_store is not None and not explicit_parser and not (explicit_domain and str(explicit_domain).strip().lower() != 'auto'):
            for s_cand in (collector_id, source_id):
                if s_cand:
                    db_dom = self.db_store.get_collector_source_domain(str(s_cand))
                    if db_dom in ('spot_bond', 'money_market'):
                        return RouteDecision(
                            target_parser=DOMAIN_TO_PARSER[db_dom],
                            domain=db_dom,
                            matched_layer='L2_COLLECTOR',
                            reason=f'采集端 {s_cand} 命中数据库席位路由配置 -> {DOMAIN_TO_PARSER[db_dom]}',
                            collector_id=str(collector_id or source_id or 'direct'),
                            confidence=1.0,
                        )
        return self.parser_router.decide(
            explicit_parser=explicit_parser,
            explicit_domain=explicit_domain,
            collector_id=collector_id,
            source_id=source_id,
            account_id=account_id,
            our_party=our_party,
            session_id=session_id,
            conversation_id=conversation_id,
            group_id=group_id,
            group_name=group_name,
            peer_id=peer_id,
            peer_name=peer_name,
            raw_text=raw_text,
            fallback_domain=fallback_domain,
            session_lookup_fn=lambda ids: self._lookup_sticky_session_domain(
                ids, im_order=im_order, im_reply_id=im_reply_id,
            ),
        )

    def normalize_inbound_message(self, payload: dict) -> tuple[str, str, dict]:
        raw_dom_in = str(payload.get('domain') or '').strip().lower()
        raw_tp_in = payload.get('target_parser') if payload.get('target_parser') is not None else payload.get('parser')
        raw_cid_in = str(payload.get('collector_id') or payload.get('source_id') or '').strip() or None
        raw_txt_preview = str(payload.get('raw_text') if payload.get('raw_text') is not None else (payload.get('content') or '')).strip()
        raw_sid_preview = str(payload.get('session_id') or '').strip()
        raw_conv_preview = str(payload.get('conversation_id') or '').strip()
        raw_our_preview = str(payload.get('our_party') or payload.get('source_account_id') or '').strip() or None
        raw_peer_preview = str(payload.get('counterparty') or payload.get('counterparty_name') or '').strip() or None

        pre_decision = payload.get('route_decision') if isinstance(payload.get('route_decision'), dict) else None
        if raw_dom_in and raw_dom_in not in ('spot_bond', 'money_market', 'auto'):
            raise ValueError(f'UNSUPPORTED_DOMAIN:{raw_dom_in}')
        if raw_tp_in is not None and normalize_parser_target(raw_tp_in, allow_auto=True) is None:
            raise ValueError(f'UNSUPPORTED_PARSER_TARGET:{raw_tp_in}')

        if pre_decision and pre_decision.get('domain') in ('spot_bond', 'money_market'):
            domain = pre_decision['domain']
            if raw_dom_in in ('spot_bond', 'money_market') and raw_dom_in != domain:
                raise ValueError('PARSE_DOMAIN_CONFLICT')
        elif raw_dom_in == 'auto' or raw_tp_in is not None or (not raw_dom_in and raw_cid_in is not None):
            dec = self.decide_parser_route(
                explicit_parser=str(raw_tp_in) if raw_tp_in is not None else None,
                explicit_domain=raw_dom_in or None,
                collector_id=raw_cid_in,
                source_id=raw_cid_in,
                account_id=raw_our_preview,
                our_party=raw_our_preview,
                session_id=raw_sid_preview or raw_conv_preview or (build_session_pair_id(raw_our_preview, raw_peer_preview) if (raw_our_preview and raw_peer_preview) else None),
                conversation_id=raw_conv_preview or raw_sid_preview or None,
                peer_name=raw_peer_preview,
                raw_text=raw_txt_preview,
                fallback_domain='spot_bond',
            )
            domain = dec.domain
            pre_decision = dec.to_dict()
        else:
            domain = raw_dom_in or 'spot_bond'
            pre_decision = RouteDecision(
                target_parser=DOMAIN_TO_PARSER[domain],
                domain=domain,
                matched_layer='L1_EXPLICIT' if raw_dom_in else 'L7_DEFAULT',
                reason=f'请求指定 domain={domain} -> {DOMAIN_TO_PARSER[domain]}' if raw_dom_in else f'默认直连接口兜底 -> {DOMAIN_TO_PARSER[domain]}',
                collector_id=raw_cid_in or 'direct',
                confidence=1.0,
            ).to_dict()
        default_our = '华夏资金交易员' if domain == 'money_market' else '我方交易员'
        default_peer = '对手方资金台' if domain == 'money_market' else '对手方经纪商'
        trader = payload.get('our_trader_name')
        our_party = str(payload.get('our_party') or trader or payload.get('source_account_id') or default_our).strip() or default_our
        counterparty = str(payload.get('counterparty') or payload.get('counterparty_name') or default_peer).strip() or default_peer
        raw_sid = str(payload.get('session_id') or '').strip()
        raw_cid = str(payload.get('conversation_id') or '').strip()
        session_id = raw_sid or raw_cid
        if not session_id and self is not None and self.tester_sandbox:
            session_id = terminal_session_id(
                our_party, counterparty, str(payload.get('counterparty_institution') or '').strip(),
                str(payload.get('counterparty_type') or '').strip(),
            )
        if not session_id:
            session_id = build_session_pair_id(our_party, counterparty)
        conversation_id = raw_cid or session_id

        # P1-B3: 服务端实例一律强制使用服务端维护的本方身份快照，忽略不可信入站 payload['identity_profile']
        if self is not None:
            own_id = self.active_identity_snapshot()
        elif payload.get('identity_profile') is not None:
            own_id = SessionHubAdminMixin._for_workflow(normalize_identity_profile(payload.get('identity_profile')))
        else:
            own_id = DEFAULT_OWN_IDENTITY_PROFILE
        # 明示了方向时先严苛校验枚举（拒绝空串及矛盾组合），再使用交易员与机构配置确定身份。
        explicit_dirs: dict[str, str] = {}
        for key in ('role', 'message_role', 'message_direction'):
            if key not in payload or payload[key] is None:
                continue
            value = payload[key]
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f'MESSAGE_DIRECTION_INVALID:{str(value).strip()}')
            resolved_k, _ = resolve_sender_party(
                raw_role=value, our_party=our_party, counterparty=counterparty, profile=own_id,
            )
            if resolved_k == 'unknown':
                raise ValueError(f'MESSAGE_DIRECTION_INVALID:{value.strip()}')
            explicit_dirs[key] = resolved_k
        if len(set(explicit_dirs.values())) > 1:
            raise ValueError('MESSAGE_DIRECTION_INVALID:CONFLICT')

        raw_role = str(
            payload.get('role')
            or payload.get('message_role')
            or payload.get('message_direction')
            or ''
        ).strip()
        explicit_party_role = str(payload.get('sender_party_role') or '').strip()
        im_sub_in = payload.get('im') if isinstance(payload.get('im'), dict) else {}
        eff_self_id = payload.get('self_id') or im_sub_in.get('self_id')
        eff_role_hint = (
            explicit_party_role
            if explicit_party_role.lower() in ('broker', '中介', '经纪', '经纪商', '货币中介')
            else (raw_role or explicit_party_role)
        )
        resolved_dir, resolved_party_role = resolve_sender_party(
            sender_id=payload.get('sender_id'),
            sender_name=payload.get('sender_name'),
            sender_org=payload.get('sender_org'),
            self_id=eff_self_id,
            raw_role=eff_role_hint,
            our_party=our_party,
            counterparty=counterparty,
            profile=own_id,
        )
        if resolved_dir == 'unknown':
            if raw_role:
                raise ValueError(f'MESSAGE_DIRECTION_INVALID:{raw_role}')
            direction = 'sent'
            sender_party_role = 'own_trader'
        else:
            direction = resolved_dir
            sender_party_role = (
                resolved_party_role
                if resolved_party_role != 'unknown'
                else ('own_trader' if direction == 'sent' else 'counterparty')
            )

        raw_ctype = str(payload.get('content_type') or 'text').strip().lower()
        if raw_ctype not in ('text', 'image', 'mixed', 'file'):
            raise ValueError(f'MESSAGE_CONTENT_TYPE_INVALID:{raw_ctype}')
        orig_imgs = payload.get('original_images') if isinstance(payload.get('original_images'), list) else []
        raw_text = str(payload.get('raw_text') if payload.get('raw_text') is not None else (payload.get('content') or ''))
        # 原始消息不做首尾裁剪。仅对全空白文本执行缺失校验。
        if not raw_text.strip():
            raw_text = ''
        if orig_imgs and raw_ctype == 'text':
            raw_ctype = 'mixed' if raw_text else 'image'
        if not raw_text and raw_ctype not in ('image', 'mixed', 'file'):
            raise ValueError('MESSAGE_CONTENT_EMPTY')

        if isinstance(payload.get('images_present'), bool):
            imgs_present = payload['images_present']
        elif orig_imgs:
            imgs_present = all(isinstance(im, dict) and im.get('status') == 'available' for im in orig_imgs)
        else:
            imgs_present = False

        mid = str(payload.get('message_id') or f'{domain}-{uuid.uuid4().hex[:12]}').strip()
        raw_send_ts = payload.get('sendTime')
        if raw_send_ts is None:
            raw_send_ts = payload.get('send_time')
        if raw_send_ts is None:
            raw_send_ts = payload.get('time')
        if payload.get('message_time'):
            msg_time = str(payload['message_time']).strip()
        elif raw_send_ts is not None and str(raw_send_ts).strip() != '':
            dt_send = parse_message_datetime(raw_send_ts)
            msg_time = dt_send.isoformat(timespec='milliseconds')
        else:
            msg_time = cst_now_iso()
        if self is not None and self.tester_sandbox:
            # 手填带时区的空格分隔时间和导入的 ISO 时间必须使用相同的北京时间交易日。
            try:
                msg_time = terminal_timestamp(msg_time)
            except (ValueError, OverflowError):
                raise ValueError('MESSAGE_TIME_INVALID') from None
        send_time_ms = format_epoch_ms(raw_send_ts if (raw_send_ts is not None and not payload.get('message_time')) else msg_time)
        conv_type = str(payload.get('conversation_type') or 'single')
        explicit_sender_name = str(payload.get('sender_name') or '').strip()
        if explicit_sender_name and (conv_type == 'group' or sender_party_role in ('own_bot', 'own_colleague', 'broker')):
            sender_name = explicit_sender_name
        else:
            sender_name = our_party if direction == 'sent' else counterparty
        supplied_sender_id = str(payload.get('sender_id') or '').strip()
        sender_id = supplied_sender_id or sender_name

        msg = {
            'message_id': mid,
            'source_account_id': our_party,
            'conversation_id': conversation_id,
            'conversation_type': conv_type,
            'sender_id': sender_id,
            'sender_name': sender_name,
            'sender_party_role': sender_party_role,
            'our_trader_name': our_party,
            'counterparty_name': counterparty,
            'message_direction': direction,
            'message_time': msg_time,
            'send_time_ms': send_time_ms,
            'content_type': raw_ctype,
            'raw_text': raw_text,
            'source_text_complete': True,
        }
        if domain == 'money_market' and conv_type in ('single', 'private') and not supplied_sender_id:
            msg['sender_id_is_display_name'] = True
        if own_id != DEFAULT_OWN_IDENTITY_PROFILE:
            msg['identity_profile'] = own_id
        if domain == 'spot_bond' and conv_type == 'single' and payload.get('preceding_private_messages'):
            context = private_context_rows(payload['preceding_private_messages'])
            if context:
                msg['preceding_private_messages'] = context
        for key in ('source_account_id', 'counterparty_id', 'counterparty_institution', 'counterparty_type',
                    'counterparty_remark', 'our_institution', 'sender_org', 'receiver_org'):
            value = payload.get(key)
            if isinstance(value, (str, int)) and not isinstance(value, bool) and str(value).strip():
                msg[key] = str(value).strip()
        if domain == 'money_market':
            rule = SessionHubDifyMixin._money_deal_rule(self, payload)
            if rule:
                msg['deal_condition_rule'] = rule
        if imgs_present or raw_ctype in ('image', 'mixed') or 'images_present' in payload:
            msg['images_present'] = bool(imgs_present)
        if payload.get('ocr_output'):
            msg['ocr_output'] = str(payload['ocr_output'])
        if payload.get('reply_to_message_id') or payload.get('replyToMessageId'):
            msg['reply_to_message_id'] = str(payload.get('reply_to_message_id') or payload.get('replyToMessageId')).strip()
        if payload.get('reply_reference') is not None:
            msg['reply_reference'] = payload['reply_reference']
        if domain == 'money_market':
            if 'withdrawn_message_id' in payload:
                from huaxia.message_scope import _SCOPE_WITHDRAWN
                withdrawn = payload['withdrawn_message_id']
                if not isinstance(withdrawn, str) or not withdrawn.strip():
                    raise ValueError('MONEY_REFERENCE_INVALID')
                if _SCOPE_WITHDRAWN.match(msg['raw_text']):
                    msg['withdrawn_message_id'] = withdrawn.strip()
            for name in ('target_quote_id', 'reference_conversation_id', 'reference_source_account_id',
                         'reference_counterparty_id',
                         'target_record_id', 'collateral_record_id'):
                if name in payload:
                    if not isinstance(payload[name], str) or not payload[name].strip():
                        raise ValueError('MONEY_REFERENCE_INVALID')
                    msg[name] = payload[name].strip()
            if (msg.get('target_record_id') and msg.get('collateral_record_id')
                    and msg['target_record_id'] != msg['collateral_record_id']):
                raise ValueError('MONEY_REFERENCE_INVALID')
            if 'list_revision' in payload:
                if type(payload['list_revision']) is not int or payload['list_revision'] < 1:
                    raise ValueError('MONEY_REFERENCE_INVALID')
                msg['list_revision'] = payload['list_revision']
            if 'target_ordinal' in payload:
                if type(payload['target_ordinal']) is not int or payload['target_ordinal'] < 1:
                    raise ValueError('MONEY_TARGET_ORDINAL_INVALID')
                msg['target_ordinal'] = payload['target_ordinal']
        snap = payload.get('reply_snapshot')
        if snap is not None:
            if not isinstance(snap, dict):
                raise ValueError('REPLY_SNAPSHOT_INVALID')
            snap_text = snap.get('raw_text', '')
            if not isinstance(snap_text, str) or len(snap_text) > 16000:
                raise ValueError('REPLY_SNAPSHOT_TEXT_INVALID')
            snap_type = snap.get('content_type') or 'text'
            if snap_type not in ('text', 'image', 'mixed'):
                raise ValueError('REPLY_SNAPSHOT_TYPE_INVALID')
            snap_dir = snap.get('message_direction') or ''
            if snap_dir not in ('', 'sent', 'received'):
                raise ValueError('REPLY_SNAPSHOT_DIRECTION_INVALID')
            msg['reply_snapshot'] = {
                'message_id': str(snap.get('message_id') or '').strip(),
                'raw_text': snap_text,
                'content_type': snap_type,
                'message_direction': snap_dir,
                'message_time': str(snap.get('message_time') or ''),
            }
            for key in ('source_account_id', 'conversation_id', 'sender_id', 'counterparty_id'):
                if snap.get(key) is not None:
                    msg['reply_snapshot'][key] = str(snap[key]).strip()
            for key in ('text', 'source_raw_text', 'status', 'target_quote_id'):
                value = snap.get(key)
                if value is None:
                    continue
                if not isinstance(value, str) or len(value) > 16000:
                    raise ValueError('REPLY_SNAPSHOT_INVALID')
                msg['reply_snapshot'][key] = value.strip().lower() if key == 'status' else value
            if snap.get('target_ordinal') is not None:
                if type(snap['target_ordinal']) is not int or snap['target_ordinal'] < 1:
                    raise ValueError('REPLY_SNAPSHOT_INVALID')
                msg['reply_snapshot']['target_ordinal'] = snap['target_ordinal']
        vision = payload.get('vision')
        if vision is not None:
            if vision not in ('on', 'off', 'auto'):
                raise ValueError('VISION_MODE_INVALID')
            msg['vision'] = vision
        if isinstance(payload.get('source_sequence'), int) and not isinstance(payload.get('source_sequence'), bool):
            msg['source_sequence'] = payload['source_sequence']
        if isinstance(payload.get('source_text_complete'), bool):
            msg['source_text_complete'] = payload['source_text_complete']
        if isinstance(payload.get('attachments'), list):
            msg['attachments'] = [
                {
                    k: a.get(k)
                    for k in ('type', 'file_id', 'sha256', 'name', 'mime', 'size', 'status', 'verified')
                    if a.get(k) is not None
                }
                for a in payload['attachments'] if isinstance(a, dict)
            ]
        if isinstance(payload.get('im'), dict):
            msg['im'] = dict(payload['im'])
            if domain == 'spot_bond' and msg['im'].get('self_id') and msg['im'].get('peer_id'):
                msg['source_account_id'] = str(msg['im']['self_id'])
                msg['counterparty_id'] = str(msg['im']['peer_id'])
        # 离线标准化没有会话可绑定，沿用上方原生 IM 标识。实际接收须在批次合并前校验所有别名。
        if self is not None and conv_type != 'group':
            for field, alias in (('source_account_id', 'self_id'), ('counterparty_id', 'peer_id')):
                ids = {
                    str(value).strip() for value in (payload.get(field), payload.get(alias), im_sub_in.get(alias))
                    if isinstance(value, (str, int)) and not isinstance(value, bool) and str(value).strip()
                }
                if len(ids) > 1:
                    raise ValueError('SESSION_IDENTITY_CONFLICT')
                if ids:
                    msg[field] = ids.pop()
        if raw_cid_in:
            msg['collector_id'] = raw_cid_in
        if pre_decision is not None:
            msg['route_decision'] = pre_decision
        return domain, session_id, msg

    def list_sessions(self, *, domain: str | None = None, limit: int | None = None, offset: int = 0) -> list[dict]:
        eff_limit = self._max_sessions if limit is None else max(1, min(int(limit), 1000))
        if self.db_store is not None:
            return self.db_store.list_sessions(domain=domain, limit=eff_limit, offset=offset)
        with self._registry_lock:
            snaps = [
                s.get('_summary_snapshot') or self._make_session_summary(s)
                for s in self._sessions.values()
                if not domain or s['domain'] == domain
            ]
        out = [dict(sn) for sn in snaps]
        out.sort(key=lambda x: x['updated_at'], reverse=True)
        off = max(0, int(offset))
        return out[off : off + eff_limit]

    def get_session_detail(self, domain: str, session_id: str) -> dict | None:
        with self._hold_existing_session_ref(domain, session_id) as sess:
            if sess is not None:
                # P1-13: 非阻塞获取会话锁；若会话正在执行长耗时 Dify 调用，直接返回最新已提交快照（或回查 DB）不阻塞读接口
                if sess['lock'].acquire(blocking=False):
                    try:
                        return self._make_session_detail(sess)
                    finally:
                        sess['lock'].release()
                with self._registry_lock:
                    snap = sess.get('_detail_snapshot')
                if isinstance(snap, dict):
                    return copy.deepcopy(snap)
        if self.db_store is not None:
            loaded = self.db_store.load_session(domain, session_id, max_turns=self._max_turns_per_session)
            if loaded is not None:
                return {
                    'domain': loaded['domain'],
                    'session_id': loaded['session_id'],
                    'our_party': loaded['our_party'],
                    'counterparty': loaded['counterparty'],
                    'turn_count': len(loaded['turns']),
                    'created_at': loaded['created_at'],
                    'updated_at': loaded['updated_at'],
                    'turns': copy.deepcopy(loaded['turns']),
                }
        return None

    def reset_session(self, domain: str, session_id: str, *, purge: bool = False) -> bool:
        with self.tester_jobs.resetting(domain, session_id):
            reset = self._reset_session(domain, session_id, purge=purge)
            # 重置期间该会话没有活动测试任务；调度器只在空闲且无排队时才真正淘汰。
            self._evict_dispatcher_session(domain, session_id)
            return reset

    def _reset_session(self, domain: str, session_id: str, *, purge: bool = False) -> bool:
        new_epoch = uuid.uuid4().hex[:8]
        with self._hold_existing_session_ref(domain, session_id) as sess:
            # 先确认持久化重置；写库失败时不得丢掉原有会话和回查记录。
            with sess['lock'] if sess is not None else nullcontext():
                existed_db = False
                if self.db_store is not None:
                    existed_db = self.db_store.reset_session(domain, session_id, new_epoch, purge=purge)
                if sess is not None:
                    sess['state'] = None
                    sess['history'] = []
                    sess['states_by_date'].clear()
                    sess['histories_by_date'].clear()
                    sess.pop('money_prices_by_date', None)
                    sess.pop('_image_inputs', None)
                    sess.pop('im_last_order', None)
                    sess['turns'] = []
                    sess['total_turns'] = 0
                    sess['session_epoch'] = new_epoch if self.db_store is None or existed_db else ''
                    sess['updated_at'] = utc_now_iso()
                    summary_snap = self._make_session_summary(sess)
                    detail_snap = self._make_session_detail(sess)
                    with self._registry_lock:
                        sess['_summary_snapshot'] = summary_snap
                        sess['_detail_snapshot'] = detail_snap
                        # PERF-P0-1: 仅当无其他等待/在途引用（active_refs <= 1）时才从注册表删除；
                        # 若另有线程正排队等待 sess['lock']，保留同锁实例就地清空，严禁拆锁破坏串行化。
                        if purge and self._sessions.get((domain, session_id)) is sess and int(sess.get('active_refs', 0)) <= 1:
                            del self._sessions[(domain, session_id)]
        with self._qidian_lock:
            self._im_session_barriers.pop((domain, session_id), None)
            dropped_held = self._im_inline_held.pop((domain, session_id), None) or []
            for h_item in dropped_held:
                if len(h_item) >= 6 and isinstance(h_item[5], dict):
                    h_item[5]['done'] = True
            self._im_inline_cond.notify_all()
        with self._repo_raw_msg_lock:
            stale_keys = [k for k in self._repo_raw_msg_emitted if k[0] == session_id]
            for sk in stale_keys:
                self._repo_raw_msg_emitted.pop(sk, None)
        return sess is not None or existed_db
