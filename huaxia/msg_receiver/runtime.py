"""msg_receiver 环境变量装配、测试台沙箱运行时与 CLI 主入口。"""

from __future__ import annotations

import argparse
from contextlib import ExitStack, contextmanager
import inspect
import json
import logging
import os
from pathlib import Path
import signal
import threading

from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.integrations import SourceAuthRegistry
from huaxia.master_db_source import MasterDataDbSource
from huaxia.media_store import MediaStore
from huaxia.msg_receiver._facade import ROOT, facade_attr
from huaxia.msg_receiver.common import (
    _parse_bool_flag,
    _parse_env_value,
    _resolve_entity_index_schema_path,
    load_env_file,
    setup_receiver_logger,
)
from huaxia.msg_receiver.downstream import ThreeRouteDownstreamPusher
from huaxia.msg_receiver.dsl_runtime import _INITIAL_ENV_DSL_DIRS, _is_forbidden_sensitive_path
from huaxia.msg_receiver.http_routes import make_receiver_handler
from huaxia.msg_receiver.http_server import MsgReceiverHTTPServer
from huaxia.msg_receiver.hub import SessionEngineHub
from huaxia.parser_router import ParserMasterRouter
from huaxia.persistence import UnifiedRelationalStore, build_relational_store_from_env
from huaxia.tester_live_runtime import check_scope, exclusive_directory, make_channel, tester_paths, tester_settings


def build_hub_from_env(logger: logging.Logger, env_file_path: Path | None = None, *, start_background_tasks: bool = True) -> SessionEngineHub:
    for env_dsl_key in ('DIFY_SPOT_BOND_DSL_PATH', 'DIFY_MONEY_DSL_PATH'):
        raw_env_dsl = (os.environ.get(env_dsl_key) or '').strip()
        if raw_env_dsl and not any(ch in raw_env_dsl for ch in ('\x00', '\r', '\n')):
            p_dsl = Path(raw_env_dsl)
            res_dsl = (p_dsl if p_dsl.is_absolute() else (ROOT / p_dsl)).resolve()
            if not _is_forbidden_sensitive_path(p_dsl, res_dsl, raw_is_abs=p_dsl.is_absolute()):
                _INITIAL_ENV_DSL_DIRS.add(res_dsl.parent)
    raw_data_dir = os.environ.get('MSG_RECEIVER_DATA_DIR', str(ROOT / 'outputs' / 'msg_receiver_runtime'))
    data_dir = Path(raw_data_dir) if Path(raw_data_dir).is_absolute() else (ROOT / raw_data_dir)
    db_store = build_relational_store_from_env(default_data_dir=data_dir)
    if db_store is not None:
        try:
            db_store.check_schema()
        except Exception:
            db_store.close()
            raise
    source_auth = SourceAuthRegistry.from_env()
    pusher = facade_attr('ThreeRouteDownstreamPusher', ThreeRouteDownstreamPusher)(
        inquiry_url=os.environ.get('DOWNSTREAM_INQUIRY_URL'),
        deal_url=os.environ.get('DOWNSTREAM_DEAL_URL'),
        batch_quote_url=os.environ.get('DOWNSTREAM_BATCH_QUOTE_URL'),
        money_result_url=os.environ.get('DOWNSTREAM_MONEY_URL'),
        api_key=os.environ.get('DOWNSTREAM_API_KEY', 'huaxia-downstream-token'),
        signing_secret=os.environ.get('DOWNSTREAM_SIGNING_SECRET'),
        timeout=int(os.environ.get('DOWNSTREAM_TIMEOUT_SECONDS', '10')),
        max_attempts=int(os.environ.get('OUTBOX_MAX_ATTEMPTS', '8')),
        retry_base_ms=int(os.environ.get('OUTBOX_RETRY_BASE_MS', '1500')),
        ca_file=os.environ.get('HTTP_CA_FILE'),
        db_store=db_store,
        logger=logger,
    )
    raw_es_sync = (os.environ.get('ES_SYNC_DIR') or os.environ.get('SYNC_DATA_DIR') or '').strip()
    if raw_es_sync:
        es_sync_dir = Path(raw_es_sync) if Path(raw_es_sync).is_absolute() else (ROOT / raw_es_sync)
    else:
        es_sync_dir = ROOT / 'datasets' / 'es_sync_samples'
    es_require_ok = (os.environ.get('ES_SYNC_REQUIRE_OK') or '').strip().lower() in ('1', 'true', 'yes')
    es_sync_schedule = (os.environ.get('ES_SYNC_SCHEDULE') or '').strip()
    es_preserve_raw = os.environ.get('ES_PRESERVE_EXISTING')
    es_preserve_existing = _parse_bool_flag(es_preserve_raw, True) if es_preserve_raw is not None else True
    es_kwargs: dict = {
        'es_base_url': os.environ.get('ES_BASE_URL'),
        'es_index': os.environ.get('ES_INDEX', 'huaxia_entity_master'),
        'es_api_key': os.environ.get('ES_API_KEY'),
        'es_timeout': int(os.environ.get('ES_TIMEOUT_SECONDS', '10')),
        'sync_dir': es_sync_dir,
        'sync_schedule': es_sync_schedule,
        'require_ok_file': es_require_ok,
        'auto_start_scheduler': start_background_tasks,
        'storage_path': data_dir / 'es_local_index.json',
        'ca_file': os.environ.get('HTTP_CA_FILE'),
        'index_schema_path': _resolve_entity_index_schema_path(),
    }
    es_cls = facade_attr('EsFuzzyService', EsFuzzyService)
    es_init_params = inspect.signature(es_cls.__init__).parameters
    if 'preserve_existing' in es_init_params:
        es_kwargs['preserve_existing'] = es_preserve_existing
    if 'source_mode' in es_init_params:
        es_kwargs['source_mode'] = os.environ.get('MASTER_DATA_SOURCE_MODE', 'file_schedule')
    if 'db_source' in es_init_params:
        es_kwargs['db_source'] = MasterDataDbSource.from_env()
    es_srv = es_cls(**es_kwargs)
    global_mode = os.environ.get('ENGINE_MODE', 'auto').strip().lower()
    return facade_attr('SessionEngineHub', SessionEngineHub)(
        production_identity_defaults=True,
        engine_mode=global_mode,
        spot_mode=os.environ.get('DIFY_SPOT_BOND_MODE') or global_mode,
        spot_dify_url=os.environ.get('DIFY_SPOT_BOND_BASE_URL'),
        spot_dify_key=os.environ.get('DIFY_SPOT_BOND_API_KEY'),
        spot_workflow_name=os.environ.get('DIFY_SPOT_BOND_WORKFLOW_NAME', '华夏现券多券上下文识别'),
        spot_dsl_path=os.environ.get('DIFY_SPOT_BOND_DSL_PATH', 'dify/huaxia-spot-bond-context.yml'),
        spot_timeout=int(os.environ.get('DIFY_SPOT_BOND_TIMEOUT_SECONDS', '300')),
        money_mode=os.environ.get('DIFY_MONEY_MODE') or global_mode,
        money_dify_url=os.environ.get('DIFY_MONEY_BASE_URL') or os.environ.get('DIFY_BASE_URL'),
        money_dify_key=os.environ.get('DIFY_MONEY_API_KEY') or os.environ.get('DIFY_API_KEY'),
        money_workflow_name=os.environ.get('DIFY_MONEY_WORKFLOW_NAME', '华夏资金上下文识别'),
        money_dsl_path=os.environ.get('DIFY_MONEY_DSL_PATH', 'dify/huaxia-context.yml'),
        money_timeout=int(os.environ.get('DIFY_MONEY_TIMEOUT_SECONDS', '300')),
        ca_file=os.environ.get('HTTP_CA_FILE'),
        env_file_path=env_file_path,
        max_workers=int(os.environ.get('PARSE_WORKERS', '8')),
        pusher=pusher,
        es_service=es_srv,
        db_store=db_store,
        kafka_bootstrap_servers=os.environ.get('KAFKA_BOOTSTRAP_SERVERS', ''),
        source_auth=source_auth,
        qidian_ingest_mode=os.environ.get('QIDIAN_INGEST_MODE', 'sync'),
        upstream_webhook_secret=os.environ.get('UPSTREAM_WEBHOOK_SECRET'),
        start_background_workers=start_background_tasks,
        journal_path=data_dir / 'sessions_journal.jsonl',
        logger=logger,
        llm_enabled=_parse_bool_flag(os.environ.get('LLM_ENABLED'), True),
        im_atomic_file_check=_parse_bool_flag(os.environ.get('IM_ATOMIC_FILE_CHECK'), True),
    )


def _build_test_engine(directory: Path, cfg_path: Path, cfg: dict,
                       local: SessionEngineHub | None = None) -> SessionEngineHub:
    """本地与联网各自拥有会话、媒体、线程池和输出。仅共享测试工作流和测试实体库。"""
    directory.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger('huaxia.tester.sandbox')
    # 测试消息正文不进入接收器业务日志。
    logger.setLevel(logging.WARNING)
    if local is None:
        sync_dir = Path(cfg.get('ES_SYNC_DIR') or ROOT / 'datasets' / 'es_sync_samples')
        service = facade_attr('EsFuzzyService', EsFuzzyService)(
            es_base_url=cfg.get('ES_BASE_URL'), es_api_key=cfg.get('ES_API_KEY'),
            es_index=cfg.get('ES_INDEX') or 'huaxia_tester_entities',
            es_timeout=int(cfg.get('ES_TIMEOUT_SECONDS', '10')),
            sync_dir=sync_dir if sync_dir.is_absolute() else ROOT / sync_dir,
            sync_schedule=cfg.get('ES_SYNC_SCHEDULE'), auto_start_scheduler=True,
            require_ok_file=_parse_bool_flag(cfg.get('ES_SYNC_REQUIRE_OK'), False),
            storage_path=directory / 'es_local_index.json', ca_file=cfg.get('HTTP_CA_FILE'),
            source_mode=cfg.get('MASTER_DATA_SOURCE_MODE') or 'file_schedule',
            db_source=MasterDataDbSource.from_env(cfg), use_env_credentials=False,
            preserve_existing=True, index_schema_path=_resolve_entity_index_schema_path(),
        )
    else:
        service = local.es_service
    store = facade_attr('UnifiedRelationalStore', UnifiedRelationalStore).from_sqlite(directory / 'huaxia_parse.sqlite3')
    try:
        return facade_attr('SessionEngineHub', SessionEngineHub)(
            tester_sandbox=True, workflow_source=local, env_file_path=cfg_path, tester_settings_snapshot=cfg,
            engine_mode=cfg.get('ENGINE_MODE') or 'auto', llm_enabled=_parse_bool_flag(cfg.get('LLM_ENABLED'), True),
            spot_mode=cfg.get('DIFY_SPOT_BOND_MODE'), money_mode=cfg.get('DIFY_MONEY_MODE'),
            spot_engine_driver='auto', repo_engine_driver='auto',
            spot_dify_url=cfg.get('DIFY_SPOT_BOND_BASE_URL'), spot_dify_key=cfg.get('DIFY_SPOT_BOND_API_KEY'),
            money_dify_url=cfg.get('DIFY_MONEY_BASE_URL'), money_dify_key=cfg.get('DIFY_MONEY_API_KEY'),
            spot_workflow_name=cfg.get('DIFY_SPOT_BOND_WORKFLOW_NAME'),
            money_workflow_name=cfg.get('DIFY_MONEY_WORKFLOW_NAME'),
            spot_dsl_path=cfg.get('DIFY_SPOT_BOND_DSL_PATH'), money_dsl_path=cfg.get('DIFY_MONEY_DSL_PATH'),
            spot_timeout=int(cfg.get('DIFY_SPOT_BOND_TIMEOUT_SECONDS', '300')),
            money_timeout=int(cfg.get('DIFY_MONEY_TIMEOUT_SECONDS', '300')),
            logger=logger, db_store=store, max_workers=4, es_service=service, im_atomic_file_check=True,
            media_store=MediaStore(directory / 'media', db_store=store),
            ca_file=cfg.get('HTTP_CA_FILE'), kafka_bootstrap_servers='',
            source_auth=SourceAuthRegistry(), parser_router=ParserMasterRouter(),
        )
    except BaseException:
        store.close()
        if local is None:
            service.stop_auto_sync_scheduler()
        raise


def _tester_config(hub, public_port):
    """预检和实际启动使用相同校验。此处不能认领队列或初始化测试库。"""
    port = int(os.environ.get('MSG_TESTER_INTERNAL_PORT') or 0)
    key = (os.environ.get('MSG_TESTER_INTERNAL_KEY') or '').strip()
    if not port:
        if any(os.getenv(k, '').strip() for k in ('MSG_TESTER_LIVE_COLLECTORS', 'MSG_TESTER_QTRADE_SECRETS_JSON')):
            raise ValueError('MSG_TESTER_INTERNAL_PORT_REQUIRED')
        return None
    if not 1 <= port <= 65535 or not key or port == public_port:
        raise ValueError('TESTER_INTERNAL_PORT_AND_KEY_REQUIRED')
    root = tester_paths(os.environ, ROOT)
    check_scope(root, hub)
    return root, port, key


@contextmanager
def tester_runtime(hub, options):
    """仅在部署显式启用时启动内部测试能力。禁止将启用失败的测试流量转回普通路径。"""
    if not options:
        yield None
        return
    root, port, key = options
    with ExitStack() as cleanup:
        cleanup.callback(exclusive_directory(root).close)
        cfg_path = root / 'tester.env'
        cfg = tester_settings(cfg_path, _parse_env_value)
        build_engine_fn = facade_attr('_build_test_engine', _build_test_engine)
        local = build_engine_fn(root / 'local', cfg_path, cfg)
        cleanup.callback(local.close)
        cleanup.callback(local.es_service.stop_auto_sync_scheduler)
        live = make_channel(local, lambda path, src: build_engine_fn(path, cfg_path, cfg, src), root, hub)
        if live:
            cleanup.callback(live.close)
        private = facade_attr('MsgReceiverHTTPServer', MsgReceiverHTTPServer)(('127.0.0.1', port),
                                       facade_attr('make_receiver_handler', make_receiver_handler)(local, key, live=live, tester_private=True))
        cleanup.callback(private.server_close)
        listener = threading.Thread(target=private.serve_forever, name='tester-loopback', daemon=True)
        listener.start()
        cleanup.callback(private.shutdown)
        if live:
            live.start()
        hub.logger.info('[LIFECYCLE] tester loopback ready port=%d live=%s', port, bool(live))
        yield live


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='华夏理财（现券+资金）独立纯后端消息接收与实时 Dify/DSL 解析服务')
    ap.add_argument('--env-file', default=os.environ.get('MSG_RECEIVER_ENV_FILE', 'msg_receiver.env'))
    ap.add_argument('--host', default=None)
    ap.add_argument('--port', type=int, default=None)
    ap.add_argument('--log-dir', default=None)
    ap.add_argument('--check-config', action='store_true', help='仅校验配置并输出 JSON 状态后退出')
    args = ap.parse_args(argv)

    resolved_env = facade_attr('load_env_file', load_env_file)(Path(args.env_file))
    host = args.host or os.environ.get('MSG_RECEIVER_HOST', '127.0.0.1')
    port = args.port if args.port is not None else int(os.environ.get('MSG_RECEIVER_PORT', '18181'))
    raw_log_dir = args.log_dir or os.environ.get('MSG_RECEIVER_LOG_DIR', str(ROOT / 'outputs' / 'msg_receiver_runtime' / 'logs'))
    log_dir = Path(raw_log_dir) if Path(raw_log_dir).is_absolute() else (ROOT / raw_log_dir)
    api_token = (os.environ.get('MSG_RECEIVER_API_KEY') or '').strip() or None

    logger = facade_attr('setup_receiver_logger', setup_receiver_logger)(log_dir)
    hub = facade_attr('build_hub_from_env', build_hub_from_env)(logger, env_file_path=resolved_env, start_background_tasks=not args.check_config)
    try:
        options = facade_attr('_tester_config', _tester_config)(hub, port)
        if args.check_config:
            print(json.dumps({'event': 'check-config', 'status': 'ok', 'health': hub.health_snapshot(),
                              'tester_internal_port': options[1] if options else None}, ensure_ascii=False))
            return 0
        with facade_attr('tester_runtime', tester_runtime)(hub, options) as live:
            return facade_attr('_serve', _serve)(hub, host, port, api_token, live)
    finally:
        hub.es_service.stop_auto_sync_scheduler()
        hub.close()
        logger.info('[LIFECYCLE] msg_receiver stopped cleanly')


def _serve(hub, host, port, api_token, live):
    logger = hub.logger
    server = facade_attr('MsgReceiverHTTPServer', MsgReceiverHTTPServer)((host, port), facade_attr('make_receiver_handler', make_receiver_handler)(hub, api_token=api_token, live=live))
    stopping = threading.Event()

    def _on_signal(signum, _frame):
        logger.info('[LIFECYCLE] shutdown signal=%s received', signum)
        stopping.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, _on_signal)

    actual_host, actual_port = server.server_address
    logger.info(
        '[LIFECYCLE] msg_receiver started on http://%s:%d | mode=%s | spot=%s | money=%s | workers=%d | spot_endpoints=%s',
        actual_host,
        actual_port,
        hub.engine_mode,
        hub.health_snapshot()['spot_active_driver'],
        hub.health_snapshot()['money_active_driver'],
        hub.max_workers,
        hub.pusher.urls,
    )
    try:
        server.serve_forever(poll_interval=0.5)
    finally:
        server.server_close()
    return 0
