#!/usr/bin/env python3
"""华夏理财（现券 + 资金）前后端手工验证对话与逐条实时解析工作台服务 (msg_tester_web)。

架构契约：
1. 本服务负责可视化工作台、终端八列消息导入、旧模板兼容、
   分场景原始演示语料下发（不含任何预置解析结果），以及现券三路下游接口本地回调观测。
2. 页面期间的所有单条/逐条演示/导入消息解析请求，100% 实时通过 HTTP 调用独立后台服务 `msg_receiver`，
   由 `msg_receiver` 实时请求远端 Dify 1.18 工作流或实时编译执行 Dify 1.18 YAML DSL 节点（零预置 Mock 数据）。
3. 支持通过 `msg_tester_web.env` 与页面「⚙️ 工作流配置」灵活配置连接地址、默认步进延时及不同 Dify 工作流。
"""
from __future__ import annotations

import argparse
from collections import deque
from contextvars import ContextVar
import csv
import http.client
import http.server
import inspect
import io
import json
import logging
import os
from pathlib import Path
import re
import signal
import socket
import socketserver
import ssl
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
import zipfile
import zlib

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia.corpus_io import (
    MAX_XLSX_UNCOMPRESSED_BYTES,
    TEMPLATE_SAMPLE_ROWS,
    XLSX_NS,
    build_preset_catalog,
    build_presets,
    build_template_csv_bytes,
    build_template_xlsx_bytes,
    decode_uploaded_messages,
    parse_four_column_text,
    parse_four_column_xlsx,
    read_es_sample_bytes,
    rows_to_batch_messages as _rows_to_batch_messages,
)
from huaxia.fuzzy_errors import fuzzy_error_response, log_fuzzy_error, receiver_fuzzy_response
from huaxia.fuzzy_http import SearchBudget, SearchHandler, SearchRedirectHandler
from huaxia.msg_receiver_service import load_env_file
from huaxia.bond_identity import bond_lookup_key
from huaxia.money_fields import MONEY_DOMAIN, money_view_rows
from huaxia.repo_parser.money_rows import project_money_rows
from huaxia.tester_batch import (
    BatchError,
    BatchRowBudget,
    BatchService,
    configured_fuzzy_parser,
    configured_parser,
    validate_fuzzy_options,
)
from huaxia.tester_ui_assets import render_batch_page
from huaxia.tester_batch_export import export_batch
from huaxia.tester_batch_io import FUZZY_DOMAIN
from huaxia.tester_batch_io import MAX_BYTES as BATCH_MAX_BYTES
from huaxia.tester_batch_io import _MAX_RECORD_TEXT_CHARS as BATCH_MAX_RECORD_TEXT_CHARS
from huaxia.tester_batch_io import fuzzy_template_bytes, import_fuzzy_workbook, import_workbook, template_bytes
from huaxia.terminal_messages import cap_session_id, terminal_session_id
from huaxia.ws_hub import (
    SimpleWebSocketClient,
    compute_ws_accept,
    ws_encode_frame,
    ws_encode_text,
    ws_read_frame,
)

LIVE_JS_PATH = Path(__file__).with_name('tester_live.js')
MONEY_JS_PATH = Path(__file__).with_name('tester_money.js')
UI_HTML_PATH = Path(__file__).with_name('tester_ui.html')
BATCH_UI_PATH = Path(__file__).with_name('tester_batch_ui.html')
_REQUEST_ID = ContextVar('tester_request_id', default='')
_LOG = logging.getLogger('huaxia.tester.web')


def _resolve_tester_cors_origin(origin_hdr: str | None) -> str | None:
    """仅当请求 Origin 命中环境变量 MSG_TESTER_CORS_ORIGINS（逗号分隔精确白名单）时回显 Origin。"""
    origin = (origin_hdr or '').strip()
    if not origin or any(ch in origin for ch in ('\r', '\n', '\x00')):
        return None
    raw_allowed = (os.environ.get('MSG_TESTER_CORS_ORIGINS') or '').strip()
    if not raw_allowed:
        return None
    whitelist = {
        item.strip().rstrip('/')
        for item in raw_allowed.split(',')
        if item.strip() and item.strip() != '*'
    }
    if origin.rstrip('/') in whitelist:
        return origin
    return None


def _operation(path):
    """日志只含路由类别。会话号、文件名、查询参数和用户上传内容不能进入访问日志。"""
    path = path.partition('?')[0]
    if path.startswith('/api/sessions/') and path != '/api/sessions/reset':
        return 'sessions/history'
    if path == '/api/batch/tasks':
        return 'batch/tasks'
    if path.startswith('/api/batch/'):
        if path.startswith('/api/batch/money/'):
            domain = 'money'
        elif path.startswith(('/api/batch/fuzzy/', '/api/batch/es/')):
            domain = 'fuzzy'
        else:
            domain = 'spot'
        action = path.rsplit('/', 1)[-1]
        if action not in ('import', 'template.xlsx', 'labels', 'start', 'stop', 'rerun', 'export.xlsx'):
            action = 'detail' if '/rows/' in path else 'status'
        return f'batch/{domain}/{action}'
    if path.startswith('/api/mq/messages/'):
        return 'mq/retry'
    if path.startswith('/api/') and re.fullmatch(r'[a-z/-]{1,60}(?:[.](?:xlsx|csv))?', path[5:]):
        return path[5:]
    return 'page' if path in ('/', '/index.html', '/batch', '/batch/') else 'asset'


def restore_money_display(turn):
    """旧快照仅在网页响应中补齐展示列，不请求工作流、主数据或修改历史存储。"""
    if not isinstance(turn, dict) or turn.get('domain') != MONEY_DOMAIN:
        return
    view = turn.get('ui_view')
    if not isinstance(view, dict) or 'money_row_links' in view:
        return
    msg = {**view, **(turn.get('message') or {})}
    result = turn.get('engine_result') or {}
    lookup = {}
    for group in view.get('money_collaterals') or []:
        for bond in group.get('bond_items') or []:
            entity = bond.get('es_entity')
            if not isinstance(entity, dict):
                continue
            code, market = bond.get('bond_code') or '', bond.get('market') or ''
            name = bond.get('bond_name_raw') or ''
            for key in (bond_lookup_key(code, market, name), code, name):
                if key:
                    # 同名多标的不得从别行移用实体。
                    if key in lookup and lookup[key] != entity:
                        lookup[key] = None
                    else:
                        lookup[key] = entity
    es = {**(result.get('es_entity_recognitions') or {}), 'bond_lookup': lookup}
    links = []
    records = project_money_rows(msg, result, es_resolved=es, business_rows=turn.get('business_rows'), row_links=links)
    rows = money_view_rows(msg, records, turn.get('turn_no') or msg.get('step_no', ''))
    if 'money_rows' not in view:
        view['money_rows'] = rows
    # 旧快照可能缺少历史上下文。只有可证实一一对应的行才能补关联，不替换已经落库的显示值。
    if rows == view['money_rows']:
        view['money_row_links'] = links


class MockDownstreamStore:
    """本地测试服务内置的【现券专属】三路下游回调接收观测存储（真实接收来自 msg_receiver 的 HTTP POST）。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.by_route: dict[str, deque[dict]] = {
            'inquiry': deque(maxlen=300),
            'deal': deque(maxlen=300),
            'batch_quote': deque(maxlen=300),
        }

    def record(self, route: str, payload: dict) -> dict:
        did = payload.get('delivery_id') or ''
        with self._lock:
            self.by_route.setdefault(route, deque(maxlen=300)).appendleft(payload)
        return {'accepted': True, 'delivery_id': did, 'route': route}

    def observe_dry_run(self, response: dict) -> None:
        """展示本地测试的投递草稿，多次回查同一回执只统计一次。"""
        turn = response.get('turn') or response
        if turn.get('domain') != 'spot_bond':
            return
        with self._lock:
            for item in turn.get('downstream_deliveries') or ():
                if item.get('status') != 'recorded_dry_run':
                    continue
                bucket = self.by_route.get(item.get('route'))
                payload = item.get('payload') or {}
                did = payload.get('delivery_id')
                if bucket is not None and did and all(p.get('delivery_id') != did for p in bucket):
                    bucket.appendleft(payload)

    def snapshot(self) -> dict:
        with self._lock:
            return {
                'counts': {k: len(v) for k, v in self.by_route.items()},
                'by_route': {k: list(v)[:30] for k, v in self.by_route.items()},
            }


class ReceiverGatewayClient:
    """严格通过 HTTP 调用独立后台 msg_receiver 服务的轻量客户端。"""

    def __init__(self, base_url: str, api_key: str | None = None, timeout: int = 900,
                 ca_file: str | None = None) -> None:
        self.base_url = base_url.rstrip('/')
        self.supports_replay = False
        self.private_test_backend = False
        self.legacy_batch_tool = False
        self.api_key = (api_key or '').strip() or None
        self.timeout = int(timeout)
        # 与 /api/mq/ws 转发一致：内网自签 HTTPS 读取 HTTP_CA_FILE，其余 HTTP API 同样校验该 CA。
        self.ca_file = (ca_file if ca_file is not None else os.environ.get('HTTP_CA_FILE') or '').strip() or None
        self.ssl_context = None
        if self.ca_file or self.base_url.lower().startswith('https://'):
            try:
                self.ssl_context = ssl.create_default_context(cafile=self.ca_file)
            except (OSError, ssl.SSLError) as exc:
                _LOG.error('[TESTER] HTTP_CA_FILE unreadable, fallback to system CA: %s', type(exc).__name__)
                self.ssl_context = ssl.create_default_context()
        self._opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), SearchHandler(self.ssl_context), SearchRedirectHandler()
        )

    def call(self, method: str, path: str, body: dict | None = None, *, timeout: float | None = None) -> tuple[int, dict]:
        headers = {'Accept': 'application/json'}
        if _REQUEST_ID.get():
            headers['X-Request-ID'] = _REQUEST_ID.get()
        data = None
        if self.api_key:
            headers['Authorization'] = f'Bearer {self.api_key}'
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode('utf-8')
            headers['Content-Type'] = 'application/json; charset=utf-8'
        req = urllib.request.Request(self.base_url + path, data=data, headers=headers, method=method)
        if path not in ('/v1/entities/fuzzy-match', '/v1/es/fuzzy-match'):
            return self._call_json(req, timeout=timeout)
        rid = uuid.uuid4().hex
        req.add_header('X-Request-ID', rid)
        eff_timeout = self.timeout if timeout is None else timeout
        budget = SearchBudget(eff_timeout, pool='gateway')
        req.search_budget = budget
        try:
            code, result = self._call_json(req, timeout=eff_timeout)
            budget.remaining()
            return receiver_fuzzy_response(code, result, rid)
        except Exception as exc:
            error = TimeoutError() if time.monotonic() >= budget.deadline else exc
            code, result = fuzzy_error_response(error, gateway=True, request_id=rid)
            log_fuzzy_error(logging.getLogger(__name__), exc, result)
            return code, result
        finally:
            budget.close()

    def _call_json(self, req, timeout: float | None = None):
        eff_timeout = self.timeout if timeout is None else timeout
        try:
            with self._opener.open(req, timeout=eff_timeout) as resp:
                headers = getattr(resp, 'headers', None)
                replay_hdr = headers.get('X-Huaxia-Tester-Replay') if headers is not None else None
                if replay_hdr is not None:
                    self.supports_replay = replay_hdr == '1'
                elif req.get_method() == 'GET' and urllib.parse.urlsplit(req.full_url).path.endswith('/v1/identity/config'):
                    self.supports_replay = False
                return resp.status, json.loads(resp.read().decode('utf-8'))
        except urllib.error.HTTPError as he:
            try:
                raw = he.read().decode('utf-8', errors='replace')
            finally:
                try:
                    he.close()
                except Exception:
                    pass
            try:
                return he.code, json.loads(raw)
            except Exception:
                return he.code, {'error': raw or f'HTTP_{he.code}'}

    def call_raw(self, method: str, path: str, raw_bytes: bytes, content_type: str = 'application/octet-stream') -> tuple[int, dict]:
        headers = {'Accept': 'application/json', 'Content-Type': content_type}
        if _REQUEST_ID.get():
            headers['X-Request-ID'] = _REQUEST_ID.get()
        if self.api_key:
            headers['Authorization'] = f'Bearer {self.api_key}'
        req = urllib.request.Request(self.base_url + path, data=raw_bytes, headers=headers, method=method)
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                return resp.status, json.loads(resp.read().decode('utf-8'))
        except urllib.error.HTTPError as he:
            try:
                raw = he.read().decode('utf-8', errors='replace')
            finally:
                try:
                    he.close()
                except Exception:
                    pass
            try:
                return he.code, json.loads(raw)
            except Exception:
                return he.code, {'error': raw or f'HTTP_{he.code}'}


    def ws_url(self, path_and_query: str) -> str:
        parsed = urllib.parse.urlsplit(self.base_url)
        ws_scheme = 'wss' if parsed.scheme == 'https' else 'ws'
        return f'{ws_scheme}://{parsed.netloc}{path_and_query}'


_OVERLOAD_503_BODY = (
    b'HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\n'
    b'Connection: close\r\nContent-Length: 31\r\n\r\n{"error":"SERVER_OVERLOADED"}\r\n'
)


class TesterWebHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    # 这里只约束浏览器连接空闲读写。长工作流的出站等待由 ReceiverGatewayClient 另行配置。
    request_timeout = 60
    overload_timeout = 0.15
    max_concurrent = 64
    max_ws = 32

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._conn_sem = threading.Semaphore(max(8, int(os.environ.get('MSG_TESTER_MAX_CONCURRENT') or self.max_concurrent)))
        # 升级后的 /api/mq/ws 长连接单独计数，不占用普通 API 的并发名额。
        self._ws_sem = threading.Semaphore(max(1, int(os.environ.get('MSG_TESTER_MAX_WS') or self.max_ws)))
        # 过载快速拒绝辅助线程配额，避免慢客户端阻塞 accept 主循环或触发无限建线程。
        self._reject_sem = threading.Semaphore(8)
        self._slot_tls = threading.local()

    def _reject_overloaded(self, request) -> None:
        try:
            request.settimeout(self.overload_timeout)
            request.sendall(_OVERLOAD_503_BODY)
        except OSError:
            pass
        finally:
            try:
                self.shutdown_request(request)
            finally:
                self._reject_sem.release()

    def process_request(self, request, client_address):
        if not self._conn_sem.acquire(blocking=False):
            if self._reject_sem.acquire(blocking=False):
                try:
                    t = threading.Thread(target=self._reject_overloaded, args=(request,), daemon=True)
                    t.start()
                    return
                except Exception:
                    self._reject_sem.release()
            try:
                request.settimeout(0.05)
                request.sendall(_OVERLOAD_503_BODY)
            except OSError:
                pass
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except Exception:
            self._conn_sem.release()
            raise

    def transfer_to_ws(self) -> bool:
        """当前请求线程把普通连接名额换成 WS 名额；WS 名额已满时返回 False（仍持有普通名额）。"""
        if getattr(self._slot_tls, 'ws', False):
            return True
        if not self._ws_sem.acquire(blocking=False):
            return False
        self._slot_tls.ws = True
        self._conn_sem.release()
        return True

    def process_request_thread(self, request, client_address):
        self._slot_tls.ws = False
        try:
            super().process_request_thread(request, client_address)
        finally:
            if getattr(self._slot_tls, 'ws', False):
                self._slot_tls.ws = False
                self._ws_sem.release()
            else:
                self._conn_sem.release()

    def server_activate(self):
        super().server_activate()
        self.refresh_embedded_mock()

    def refresh_embedded_mock(self):
        # 仅供调用方显式装配的同进程纯内存回调，不发配置请求，不写持久化实例。
        target = getattr(self.RequestHandlerClass, 'embedded_target', None)
        if not target:
            return
        from huaxia.msg_receiver_service import MsgReceiverHTTPServer
        pusher = MsgReceiverHTTPServer.embedded_pushers.get(target)
        if self.server_address[0] == '127.0.0.1' and pusher is not None:
            base = f'http://127.0.0.1:{self.server_port}/mock-downstream/v1'
            urls = {k: base + '/' + k.replace('_', '-') for k in ('inquiry', 'deal', 'batch_quote')}
            if not any(pusher.all_endpoints().values()):
                pusher.update_endpoints(**{k + '_url': v for k, v in urls.items()})
                self._attached_mock = (pusher, urls)

    def server_close(self):
        attached = getattr(self, '_attached_mock', None)
        if attached:
            pusher, urls = attached
            pusher.update_endpoints(**{k + '_url': '' for k, v in urls.items() if pusher.urls.get(k) == v})
            self._attached_mock = None
        super().server_close()

    def finish_request(self, request, client_address) -> None:
        request.settimeout(self.request_timeout)
        super().finish_request(request, client_address)


def _session_history_path(path: str) -> str | None:
    """只转发会话明细、按游标翻页两个既有路由。"""
    try:
        parts = [urllib.parse.unquote(p, errors='strict') for p in path[len('/api/sessions/'):].split('/')]
    except UnicodeError:
        return None
    if len(parts) not in (2, 5) or parts[0] not in ('spot_bond', 'money_market'):
        return None
    if not parts[1] or parts[1] in ('.', '..') or re.search(r'[/\\%?#\x00-\x1f\x7f]', parts[1]):
        return None
    if len(parts) == 5 and (parts[2] != 'before' or not re.fullmatch(r'[1-9][0-9]{0,14}', parts[3])
                            or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', parts[4])):
        return None
    return '/v1/sessions/' + '/'.join(urllib.parse.quote(p, safe='') for p in parts)


def make_tester_handler(
    gateway: ReceiverGatewayClient,
    mock_ds: MockDownstreamStore,
    presets: dict[str, tuple[str, list[dict]]],
    *,
    preset_catalog: list[dict] | None = None,
    web_config: dict | None = None,
    batch_service: BatchService | None = None,
    money_batch_service: BatchService | None = None,
    fuzzy_batch_service: BatchService | None = None,
):
    def _real_budget(svc):
        budget = getattr(svc, '_row_budget', None)
        return budget if isinstance(budget, BatchRowBudget) else None

    shared_budget = (
        _real_budget(batch_service)
        or _real_budget(money_batch_service)
        or _real_budget(fuzzy_batch_service)
        or BatchRowBudget()
    )
    spot_batches = batch_service if batch_service is not None else BatchService(row_budget=shared_budget)
    money_batches = (
        money_batch_service
        if money_batch_service is not None
        else BatchService(domain=MONEY_DOMAIN, row_budget=shared_budget)
    )
    fuzzy_batches = (
        fuzzy_batch_service
        if fuzzy_batch_service is not None
        else BatchService(domain=FUZZY_DOMAIN, row_budget=shared_budget, replay_gateway=gateway)
    )

    def _list_all_tasks() -> list[dict]:
        seen_budgets: set[int] = set()
        seen_ids: set[str] = set()
        tasks: list[dict] = []
        for svc in (spot_batches, money_batches, fuzzy_batches):
            budget = _real_budget(svc)
            if budget is not None:
                if id(budget) not in seen_budgets:
                    seen_budgets.add(id(budget))
                    for item in budget.list_tasks():
                        tid = item.get('id')
                        if tid and tid not in seen_ids:
                            seen_ids.add(tid)
                            tasks.append(item)
            elif isinstance(svc, BatchService):
                with svc.lock:
                    svc._evict_expired_locked()
                    for job in svc.jobs.values():
                        summary = job.list_summary()
                        tid = summary.get('id')
                        if tid and tid not in seen_ids:
                            seen_ids.add(tid)
                            tasks.append(summary)
        tasks.sort(key=lambda item: item.get('created_seq', 0), reverse=True)
        return tasks
    export_sem = threading.Semaphore(2)
    catalog = preset_catalog if preset_catalog is not None else build_preset_catalog()
    ui_cfg = dict(web_config or {})
    ui_cfg.setdefault('default_domain', 'spot_bond')
    ui_cfg.setdefault('demo_step_delay_ms', 2000)
    ui_cfg.setdefault('env_file', '')
    # 旧版环境文件即使保留 true，启动和轮询也不能改写下游。
    ui_cfg['auto_bind_spot_downstream'] = False
    control_ips = frozenset(v.strip() for v in os.getenv(
        'MSG_TESTER_LIVE_CONTROL_IPS', '127.0.0.1,::1').split(',') if v.strip())
    viewer_ips = frozenset(v.strip() for v in os.getenv(
        'MSG_TESTER_LIVE_VIEW_IPS', '').split(',') if v.strip())
    trace_polling = os.getenv('MSG_TESTER_TRACE_POLLING') == '1'

    def _fetch_own_identity() -> dict | None:
        """获取测试台当前身份。私有端无法取得时明确拒绝导入，旧独立工具允许无身份端点。"""
        private = getattr(gateway, 'private_test_backend', False) is True
        if not private and not isinstance(getattr(gateway, 'base_url', None), str):
            return None
        try:
            if 'timeout' in inspect.signature(gateway.call).parameters:
                budget = min(6.0, float(getattr(gateway, 'timeout', 3.0) or 3.0))
                timeout = min(3.0, budget)
                deadline = time.monotonic() + budget
                try:
                    code, data = gateway.call('GET', '/v1/identity/config', timeout=timeout)
                except (TimeoutError, ConnectionResetError, urllib.error.URLError) as exc:
                    # 此时尚未创建批次。仅私有测试端一次短暂断连可重读身份，不能重传文件或使用旧身份。
                    cause = exc.reason if isinstance(exc, urllib.error.URLError) else exc
                    remaining = deadline - time.monotonic()
                    if (not private or budget <= timeout or remaining <= 0
                            or not isinstance(cause, (TimeoutError, ConnectionResetError))):
                        raise
                    _LOG.warning('[TESTER] retrying identity read after %s', type(cause).__name__)
                    code, data = gateway.call('GET', '/v1/identity/config', timeout=min(timeout, remaining))
            else:
                code, data = gateway.call('GET', '/v1/identity/config')
        except Exception as exc:
            if private:
                raise BatchError(503, '无法读取测试台本方身份，本次导入未开始。') from exc
            return None
        if code != 200 or not isinstance(data, dict):
            if private:
                raise BatchError(503, '无法读取测试台本方身份，本次导入未开始。')
            return None
        prof = data.get('identity_profile') or data.get('profile') or data.get('own_identity') or data
        if private:
            if (not isinstance(prof, dict) or not isinstance(prof.get('canonical_name'), str)
                    or not prof['canonical_name'].strip() or not isinstance(prof.get('own_traders'), list)
                    or not isinstance(prof.get('org_aliases'), list)):
                raise BatchError(503, '身份配置响应不完整，本次导入未开始。')
        elif not isinstance(prof, dict) or not any(
            k in prof for k in ('canonical_name', 'org_aliases', 'own_traders', 'own_trader_uins', 'schema_version')
        ):
            return None
        return prof

    class Handler(http.server.BaseHTTPRequestHandler):
        server_version = 'HuaxiaMsgTesterWeb/1.18'
        sys_version = ''

        def log_message(self, fmt, *args):
            return

        def handle_one_request(self):
            token = _REQUEST_ID.set(uuid.uuid4().hex)
            self._started = time.monotonic()
            self._responded = False
            try:
                super().handle_one_request()
            except Exception as exc:  # noqa: BLE001 - 统一化未捕获异常，不回传源文本。
                self.close_connection = True
                if self._responded and isinstance(exc, (BrokenPipeError, ConnectionResetError, ConnectionAbortedError)):
                    return
                _LOG.error('[TESTER] request_id=%s operation=%s exception=%s', _REQUEST_ID.get(),
                           _operation(getattr(self, 'path', '')), type(exc).__name__)
                if not self._responded and hasattr(self, 'headers'):
                    if isinstance(exc, (OSError, http.client.HTTPException)):
                        self._send_json(503, {'error': 'RECEIVER_UNAVAILABLE'})
                    else:
                        self._send_json(500, {'error': 'TESTER_INTERNAL_ERROR'})
            finally:
                _REQUEST_ID.reset(token)

        def log_request(self, code='-', size='-'):
            self._responded = True
            operation = _operation(getattr(self, 'path', ''))
            level = logging.WARNING if isinstance(code, int) and code >= 400 else logging.INFO
            if not trace_polling and level == logging.INFO and operation in ('live/events', 'health', 'asset'):
                level = logging.DEBUG
            _LOG.log(level, '[TESTER] request_id=%s method=%s operation=%s status=%s ms=%.1f',
                     _REQUEST_ID.get(), self.command, operation, code, (time.monotonic()-self._started)*1000)

        def _write_cors_headers(self) -> None:
            allowed = _resolve_tester_cors_origin(self.headers.get('Origin'))
            if not allowed:
                return
            self.send_header('Access-Control-Allow-Origin', allowed)
            self.send_header('Vary', 'Origin')
            self.send_header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS')
            self.send_header(
                'Access-Control-Allow-Headers',
                'Content-Type, Authorization, X-API-Key, X-Tester-Live, X-Request-ID',
            )
            self.send_header('Access-Control-Expose-Headers', 'X-Batch-Version, X-Request-ID')
            self.send_header('Access-Control-Max-Age', '600')

        def do_OPTIONS(self):
            self.send_response(204)
            self.send_header('Content-Length', '0')
            self.send_header('X-Request-ID', _REQUEST_ID.get())
            self._write_cors_headers()
            self.end_headers()

        def _send_bytes(self, code: int, content_type: str, data: bytes, extra_headers: dict | None = None) -> None:
            self.send_response(code)
            self.send_header('Content-Type', content_type)
            self.send_header('Content-Length', str(len(data)))
            self.send_header('X-Request-ID', _REQUEST_ID.get())
            self._write_cors_headers()
            if content_type.startswith(('text/html', 'application/javascript')) and 'Cache-Control' not in (extra_headers or {}):
                self.send_header('Cache-Control', 'no-cache')
            if extra_headers:
                for hk, hv in extra_headers.items():
                    self.send_header(hk, hv)
            try:
                self.end_headers()
                self.wfile.write(data)
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                # 浏览器切页后不能再次写入错误回包，原来已记录的 HTTP 状态仍有效。
                self.close_connection = True
                _LOG.debug('[TESTER] request_id=%s client_disconnected', _REQUEST_ID.get())

        def _send_json(self, code: int, obj: dict, extra_headers: dict | None = None) -> None:
            self._send_bytes(
                code,
                'application/json; charset=utf-8',
                json.dumps(obj, ensure_ascii=False).encode('utf-8'),
                extra_headers,
            )

        def _live(self, path: str, qs: dict, raw: bytes | None = None):
            """只转发固定的联测查询与模式操作。私有密钥只在服务端使用。"""
            ip = self.client_address[0]
            writer = ip in control_ips
            if not writer and ip not in viewer_ips:
                return self._send_json(403, {'error': 'LIVE_VIEW_FORBIDDEN'})
            private_path = '/v1/tester' + path[len('/api'):]
            body = None
            if raw is not None:
                origin = self.headers.get('Origin')
                host = self.headers.get('Host', '')
                if (not writer or self.headers.get('X-Tester-Live') != '1'
                        or self.headers.get_content_type() != 'application/json'
                        or (origin and origin not in ('http://' + host, 'https://' + host))):
                    return self._send_json(403, {'error': 'LIVE_CONTROL_FORBIDDEN'})
                try:
                    body = json.loads(raw.decode('utf-8'))
                    if not isinstance(body, dict):
                        raise ValueError()
                except ValueError:
                    return self._send_json(422, {'error': 'MODE_REQUEST_INVALID'})
            elif path.endswith('/events'):
                private_path += '?' + urllib.parse.urlencode({
                    k: vs[0] for k, vs in qs.items() if k in ('after', 'limit', 'stream_id')})
            try:
                code, result = gateway.call('POST' if body is not None else 'GET', private_path, body)
                if not isinstance(result, dict):
                    raise ValueError()
            except (OSError, ValueError, http.client.HTTPException):
                return self._send_json(503, {'error': 'LIVE_BACKEND_UNAVAILABLE'})
            if code == 404:
                return self._send_json(503, {'enabled': False, 'error': 'LIVE_NOT_CONFIGURED'})
            state = result.get('state', result)
            if isinstance(state, dict) and 'can_switch' in state:
                state['can_switch'] = writer and bool(state['can_switch'])
            for event in result.get('events') or []:
                restore_money_display(event.get('turn'))
            return self._send_json(code, result, {'Cache-Control': 'no-store'})

        def _content_length(self) -> int:
            raw_len = (self.headers.get('Content-Length') or '').strip()
            if not raw_len:
                if 'chunked' in (self.headers.get('Transfer-Encoding') or '').lower():
                    self.close_connection = True
                    raise BatchError(411, 'LENGTH_REQUIRED')
                return 0
            if not raw_len.isascii() or not raw_len.isdigit():
                self.close_connection = True
                raise BatchError(400, 'INVALID_CONTENT_LENGTH')
            return int(raw_len)

        def _read_bytes(self, max_bytes: int = 160 * 1024 * 1024) -> bytes:
            length = self._content_length()
            if length > max_bytes:
                self.close_connection = True
                raise BatchError(413, 'PAYLOAD_TOO_LARGE')
            if length == 0:
                return b''
            return self.rfile.read(length)

        def _batch(self, path, qs):
            domain = 'spot_bond'

            def param(name, default=''):
                values = qs.get(name, [default])
                if len(values) != 1:
                    raise BatchError(400, '每次只允许上传一份工作簿。')
                return values[0]

            def headers(version=None):
                out = {'Cache-Control': 'no-store'}
                if version is not None:
                    out['X-Batch-Version'] = str(version)
                return out

            def workbook(data, name, version=None):
                return self._send_bytes(
                    200, 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet', data,
                    {'Content-Disposition': f'attachment; filename="{name}.xlsx"', **headers(version)},
                )

            def reply(code, data, version=None):
                return self._send_bytes(code, 'application/json; charset=utf-8',
                                        json.dumps(data, ensure_ascii=False, allow_nan=False).encode(),
                                        headers(version))

            try:
                is_get = self.command == 'GET'
                if path == '/api/batch/tasks':
                    if not is_get:
                        raise BatchError(405, '此操作不适用于本批次。')
                    return reply(200, {'tasks': _list_all_tasks()})
                money = path.startswith('/api/batch/money/')
                fuzzy = path.startswith(('/api/batch/fuzzy/', '/api/batch/es/'))
                if money:
                    domain = MONEY_DOMAIN
                    batches = money_batches
                    prefix = 'money'
                    path = '/api/batch/' + path[len('/api/batch/money/'):]
                elif fuzzy:
                    domain = FUZZY_DOMAIN
                    batches = fuzzy_batches
                    prefix = 'fuzzy'
                    if path.startswith('/api/batch/fuzzy/'):
                        path = '/api/batch/' + path[len('/api/batch/fuzzy/'):]
                    else:
                        path = '/api/batch/' + path[len('/api/batch/es/'):]
                else:
                    domain = 'spot_bond'
                    batches = spot_batches
                    prefix = 'spot'
                    if path.startswith('/api/batch/spot/'):
                        path = '/api/batch/' + path[len('/api/batch/spot/'):]
                if is_get and path == '/api/batch/template.xlsx':
                    mode = param('mode', 'raw')
                    if mode not in ('raw', 'gold'):
                        raise BatchError(400, '请选择原始或带标注模板。')
                    if domain == FUZZY_DOMAIN:
                        return workbook(fuzzy_template_bytes(mode), 'fuzzy-' + mode)
                    layout = param('layout', 'legacy')
                    if layout not in ('terminal', 'legacy'):
                        raise BatchError(400, '未知的模板版本。')
                    # 显式下载旧五列时与存量表头一致。未声明布局的旧接口保持原有列名。
                    options = {'legacy_time_header': '发送时间'} if mode == 'raw' and param('layout') == 'legacy' else {}
                    return workbook(template_bytes(mode, domain=domain, layout=layout, **options), prefix + '-' + mode)
                if not is_get and (path == '/api/batch/import' or path.endswith('/labels')):
                    if self.headers.get_content_type() != 'application/octet-stream':
                        raise BatchError(400, '请一次上传一个 Excel 文件。')
                    length = self._content_length()
                    if length > BATCH_MAX_BYTES:
                        # 在现有请求上限内流式丢弃超限内容，避免上传端只收到管道断开，拿不到 413 提示。
                        if length <= 160 * 1024 * 1024:
                            remaining = length
                            while remaining:
                                chunk = self.rfile.read(min(65536, remaining))
                                if not chunk:
                                    break
                                remaining -= len(chunk)
                        self.close_connection = True
                        raise BatchError(413, '单个 Excel 文件不能超过 16 MiB。')
                    name = param('filename')
                    raw = self._read_bytes(max_bytes=BATCH_MAX_BYTES)
                    try:
                        if domain == FUZZY_DOMAIN:
                            if path == '/api/batch/import':
                                mode = param('mode', 'auto')
                                top_k_raw = param('top_k') or param('size') or '5'
                                entity_types_vals = qs.get('entity_types')
                                top_k, entity_types = validate_fuzzy_options(top_k_raw, entity_types_vals)
                                if getattr(batches.load, '__func__', None) is BatchService.load:
                                    obj = batches.register(
                                        *import_fuzzy_workbook(name, raw, mode),
                                        filename=name,
                                        fuzzy_top_k=top_k,
                                        fuzzy_entity_types=entity_types,
                                    )
                                else:
                                    load_params = inspect.signature(batches.load).parameters
                                    if 'top_k' in load_params or 'entity_types' in load_params:
                                        obj = batches.load(name, raw, mode, '', top_k=top_k, entity_types=entity_types)
                                    else:
                                        obj = batches.load(name, raw, mode, '')
                            else:
                                match = re.fullmatch(r'/api/batch/([0-9a-f]{32})/labels', path)
                                if not match:
                                    raise BatchError(404, '找不到批次，请重新上传。')
                                job = batches.get(match[1])
                                _, labels = import_fuzzy_workbook(name, raw, 'gold')
                                obj = job.attach(labels)
                        else:
                            own_identity = _fetch_own_identity()
                            options = {'domain': domain}
                            if own_identity is not None:
                                options['identity_profile'] = own_identity
                            if path == '/api/batch/import':
                                mode, trader = param('mode', 'auto'), param('trader')
                                if getattr(batches.load, '__func__', None) is BatchService.load:
                                    obj = batches.register(
                                        *import_workbook(name, raw, mode, trader, **options),
                                        trader=trader,
                                        identity_profile=own_identity,
                                        filename=name,
                                    )
                                else:
                                    obj = batches.load(name, raw, mode, trader)
                            else:
                                match = re.fullmatch(r'/api/batch/([0-9a-f]{32})/labels', path)
                                if not match:
                                    raise BatchError(404, '找不到批次，请重新上传。')
                                job = batches.get(match[1])
                                trader = param('trader') or getattr(job, 'trader', '') or ''
                                _, labels = import_workbook(name, raw, 'gold', trader, **options)
                                obj = job.attach(labels)
                    except ValueError as exc:
                        raise BatchError(400, str(exc)) from None
                    if path == '/api/batch/import' and param('auto_start') == '1':
                        try:
                            obj = batches.start(obj['id'])
                        except BatchError as exc:
                            job = batches.get(obj['id'])
                            job.mark_start_failed(exc)
                            obj = job.snapshot()
                    return reply(200, obj)
                match = re.fullmatch(
                    r'/api/batch/([0-9a-f]{32})(?:/(start|stop|rerun|export[.]xlsx|rows/([A-Za-z0-9_-]+)))?',
                    path,
                )
                if not match:
                    raise BatchError(404, '找不到批次，请重新上传。')
                ident, action, key = match.groups()
                job = batches.get(ident)
                if is_get and not action:
                    version = param('since')
                    page_raw = param('page')
                    page_size_raw = param('page_size')
                    filter_raw = param('filter')
                    page = int(page_raw) if page_raw else None
                    page_size = int(page_size_raw) if page_size_raw else None
                    row_filter = filter_raw if filter_raw else None
                    return reply(
                        200,
                        job.snapshot(
                            int(version) if version else None,
                            page=page,
                            page_size=page_size,
                            filter=row_filter,
                        ),
                    )
                if is_get and key:
                    detail, version = job.detail_with_version(key)
                    return reply(200, detail, version)
                if is_get and action == 'export.xlsx':
                    export_fmt = param('format').strip().lower()
                    if export_fmt and export_fmt not in ('raw', 'gold'):
                        raise BatchError(400, '导出格式无效，仅支持 raw 或 gold。')
                    if export_fmt == 'gold' and job.mode != 'gold':
                        raise BatchError(400, '当前批次无标注数据，无法导出准确率结果。')
                    if not export_sem.acquire(blocking=False):
                        raise BatchError(429, '当前导出任务较多，请稍后再试。')
                    spooled = tempfile.SpooledTemporaryFile(max_size=4 * 1024 * 1024)
                    try:
                        # 名额只覆盖 CPU 密集的快照与压缩，文件建好即释放，不跨慢速网络传输。
                        try:
                            snap = job.export_snapshot()
                            if export_fmt == 'gold' and snap.mode != 'gold':
                                raise BatchError(400, '当前批次无标注数据，无法导出准确率结果。')
                            version = snap.version
                            if export_fmt:
                                export_batch(snap, sink=spooled, export_mode=export_fmt)
                            else:
                                export_batch(snap, sink=spooled)
                        finally:
                            export_sem.release()
                        spooled.seek(0, os.SEEK_END)
                        size = spooled.tell()
                        spooled.seek(0)
                        self.send_response(200)
                        self.send_header('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')
                        self.send_header('Content-Disposition', f'attachment; filename="{prefix}-batch-{job.id[:8]}.xlsx"')
                        self.send_header('Content-Length', str(size))
                        self.send_header('Cache-Control', 'no-store')
                        self.send_header('X-Batch-Version', str(version))
                        self.send_header('X-Request-ID', _REQUEST_ID.get())
                        self._write_cors_headers()
                        # 响应头一旦发出就不能再写 JSON 错误，否则会混入 .xlsx 二进制流。
                        try:
                            self.end_headers()
                            while chunk := spooled.read(65536):
                                self.wfile.write(chunk)
                        except Exception as exc:  # noqa: BLE001 - 含 TimeoutError / 对端断开
                            self.close_connection = True
                            _LOG.warning('[BATCH] request_id=%s domain=%s operation=%s write_aborted=%s',
                                         _REQUEST_ID.get(), domain, _operation(self.path), type(exc).__name__)
                        return
                    finally:
                        spooled.close()
                if not is_get and action == 'start':
                    return reply(200, batches.start(ident))
                if not is_get and action == 'stop':
                    return reply(200, batches.stop(ident))
                if not is_get and action == 'rerun':
                    return reply(200, batches.rerun(ident))
                raise BatchError(405, '此操作不适用于本批次。')
            except BatchError as exc:
                return reply(exc.status, {'error': str(exc)})
            except (ValueError, TypeError):
                return reply(400, {'error': '参数或工作簿内容无效。'})
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                return
            except Exception as exc:
                _LOG.error('[BATCH] request_id=%s domain=%s operation=%s exception=%s',
                           _REQUEST_ID.get(), domain, _operation(self.path), type(exc).__name__)
                return reply(500, {'error': '跑批服务异常，请重新获取任务状态。'})

        def do_GET(self):
            parsed = urllib.parse.urlsplit(self.path)
            path = parsed.path
            qs = urllib.parse.parse_qs(parsed.query)

            if path in ('/', '/index.html'):
                return self._send_bytes(200, 'text/html; charset=utf-8', UI_HTML_PATH.read_bytes())
            if path in ('/batch', '/batch/'):
                page = render_batch_page(BATCH_UI_PATH.read_bytes(), UI_HTML_PATH.read_bytes())
                return self._send_bytes(200, 'text/html; charset=utf-8', page, {'Cache-Control': 'no-store'})
            if path.startswith('/api/batch/'):
                return self._batch(path, qs)
            if path == '/api/template.xlsx':
                return self._send_bytes(
                    200,
                    'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                    build_template_xlsx_bytes(layout=qs.get('layout', ['legacy'])[0]),
                    {'Content-Disposition': 'attachment; filename="huaxia_chat_import_template.xlsx"'},
                )
            if path == '/api/template.csv':
                return self._send_bytes(
                    200,
                    'text/csv; charset=utf-8',
                    build_template_csv_bytes(layout=qs.get('layout', ['legacy'])[0]),
                    {'Content-Disposition': 'attachment; filename="huaxia_chat_import_template.csv"'},
                )
            if path == '/tester_live.js':
                return self._send_bytes(200, 'application/javascript; charset=utf-8', LIVE_JS_PATH.read_bytes())
            if path == '/tester_money.js':
                return self._send_bytes(200, 'application/javascript; charset=utf-8', MONEY_JS_PATH.read_bytes())
            if path in ('/api/live/state', '/api/live/events'):
                return self._live(path, qs)
            if path == '/api/meta':
                return self._send_json(200, {
                    'status': 'ok',
                    'service': 'msg_tester_web',
                    'receiver_url': gateway.base_url,
                    'tester_config': ui_cfg,
                })
            if path == '/api/presets':
                dom_filter = ((qs.get('domain') or [''])[0]).strip().lower()
                items = [p for p in catalog if not dom_filter or p['domain'] == dom_filter]
                return self._send_json(200, {'presets': items})
            if path == '/api/messages/parse/status':
                query = urllib.parse.urlencode({
                    k: (qs.get(k) or [''])[0] for k in ('domain', 'session_id', 'message_id')
                })
                try:
                    code, result = gateway.call('GET', '/v1/messages/parse/status?' + query)
                except (OSError, ValueError, http.client.HTTPException):
                    code, result = 503, {'status': 'unknown', 'error': 'PARSE_STATUS_UNAVAILABLE'}
                if code == 200:
                    restore_money_display(result.get('turn') or result)
                    mock_ds.observe_dry_run(result)
                return self._send_bytes(code, 'application/json; charset=utf-8',
                                        json.dumps(result, ensure_ascii=False).encode(), {'Cache-Control': 'no-store'})
            if path == '/api/workflows/config':
                try:
                    code, wf_cfg = gateway.call('GET', '/v1/workflows/config')
                except (OSError, http.client.HTTPException):
                    code, wf_cfg = 503, {'error': 'RECEIVER_UNAVAILABLE'}
                return self._send_json(code, {
                    'tester_web_config': {
                        'receiver_url': gateway.base_url,
                        **ui_cfg,
                    },
                    'receiver_workflows': wf_cfg,
                })
            if path == '/api/health':
                if getattr(self, 'embedded_target', None) and isinstance(self.server, TesterWebHTTPServer):
                    self.server.refresh_embedded_mock()
                ds_snap = mock_ds.snapshot()
                try:
                    code, rec_health = gateway.call('GET', '/healthz')
                except (OSError, http.client.HTTPException):
                    code, rec_health = 503, {'status': 'offline', 'error': 'RECEIVER_UNAVAILABLE'}
                return self._send_json(200, {
                    'tester_web': 'ok',
                    'receiver_url': gateway.base_url,
                    'receiver_http': code,
                    'receiver': rec_health,
                    'tester_config': ui_cfg,
                    'mock_downstream_counts': ds_snap['counts'],
                })
            if path == '/api/mq/ws':
                return self._relay_mq_websocket(parsed.query)
            if path == '/api/mq/messages':
                q_suffix = f'?{parsed.query}' if parsed.query else ''
                try:
                    code, res = gateway.call('GET', f'/v1/mq/messages{q_suffix}')
                except (OSError, http.client.HTTPException):
                    code, res = 503, {'error': 'RECEIVER_UNAVAILABLE'}
                return self._send_json(code, res)
            if path == '/api/mock-downstream/records':
                return self._send_json(200, mock_ds.snapshot())
            if path == '/api/es/status':
                preview = urllib.parse.quote(str((qs.get('preview') or ['12'])[0]), safe='')
                try:
                    code, res = gateway.call('GET', f'/v1/entities/es-status?preview={preview}')
                except (OSError, http.client.HTTPException):
                    code, res = 503, {'error': 'RECEIVER_UNAVAILABLE'}
                return self._send_json(code, res)
            if path == '/api/entities/by-pk':
                q_suffix = f'?{parsed.query}' if parsed.query else ''
                try:
                    code, res = gateway.call('GET', f'/v1/entities/by-pk{q_suffix}')
                except (OSError, http.client.HTTPException):
                    code, res = 503, {'error': 'RECEIVER_UNAVAILABLE'}
                return self._send_json(code, res)
            if path.startswith('/api/es/sample/'):
                kind = path[len('/api/es/sample/'):].strip().lower()
                sample = read_es_sample_bytes(kind)
                if sample is not None:
                    fname, data = sample
                    return self._send_bytes(
                        200,
                        'text/plain; charset=utf-8',
                        data,
                        {'Content-Disposition': f'attachment; filename="{fname}"'},
                    )
                return self._send_json(404, {'error': 'SAMPLE_NOT_FOUND'})
            if path == '/api/mq/outbox':
                q_str = ('?' + parsed.query) if parsed.query else ''
                code, res = gateway.call('GET', '/v1/mq/outbox' + q_str)
                return self._send_json(code, res)
            if path == '/api/collectors':
                code, res = gateway.call('GET', '/v1/collectors')
                return self._send_json(code, res)
            if path == '/api/router/config':
                code, res = gateway.call('GET', '/v1/router/config')
                return self._send_json(code, res)
            if path in ('/api/identity/config', '/api/config/own-identity'):
                try:
                    code, res = gateway.call('GET', '/v1/identity/config')
                except (OSError, ValueError, http.client.HTTPException):
                    code, res = 503, {'error': 'RECEIVER_UNAVAILABLE'}
                return self._send_json(code, res, {'Cache-Control': 'no-store'})
            if path.startswith('/api/sessions/'):
                destination = _session_history_path(path)
                if destination is None:
                    return self._send_json(422, {'error': 'INVALID_SESSION_PATH'})
                try:
                    code, res = gateway.call('GET', destination)
                except (OSError, ValueError, http.client.HTTPException):
                    code, res = 503, {'error': 'RECEIVER_UNAVAILABLE'}
                if code == 404 and res.get('error') == 'SESSION_NOT_FOUND':
                    # 测试台以空列表展示尚未写过的会话。其余 404 仍是后端路由错误。
                    return self._send_json(200, {'turns': [], 'exists': False})
                if code == 200:
                    for turn in res.get('turns') or []:
                        restore_money_display(turn)
                return self._send_json(code, res)
            return self._send_json(404, {'error': 'NOT_FOUND'})

        def do_POST(self):
            parsed = urllib.parse.urlsplit(self.path)
            path = parsed.path
            qs = urllib.parse.parse_qs(parsed.query)
            if path.startswith('/api/batch/'):
                return self._batch(path, qs)
            if path == '/api/es/sync-upload':
                max_body = 160 * 1024 * 1024
            elif path in ('/api/parse-import-file', '/api/import-file'):
                max_body = BATCH_MAX_BYTES
            elif path in ('/api/messages/parse', '/api/collectors/messages', '/api/parse-import-text', '/api/import-text'):
                max_body = 32 * 1024 * 1024
            else:
                max_body = 4 * 1024 * 1024
            try:
                raw = self._read_bytes(max_bytes=max_body)
            except BatchError as exc:
                return self._send_json(exc.status, {'error': str(exc)})
            if path in ('/api/live/mode', '/api/live/resolve'):
                return self._live(path, qs, raw)
            retry_mq = path.startswith('/api/mq/messages/') and path.endswith('/retry')
            if self.client_address[0] not in control_ips and (retry_mq or path in (
                '/api/workflows/config', '/api/workflows/probe', '/api/router/config',
                '/api/identity/config', '/api/config/own-identity',
                '/api/es/sync', '/api/es/sync-upload', '/api/es/config', '/api/es/db-probe',
                '/api/entities/db-probe', '/api/sessions/reset', '/api/collectors/messages', '/api/mq/drain',
                # 兼容批量入口会以管理令牌转发 reset_before=True 重置后端会话，与 /api/sessions/reset 同级管控。
                '/api/import-text', '/api/import-file', '/api/presets/run',
            )):
                return self._send_json(403, {'error': 'TESTER_CONFIG_FORBIDDEN'})

            if path not in ('/api/es/sync-upload', '/api/parse-import-file', '/api/import-file'):
                try:
                    body = json.loads(raw.decode('utf-8')) if raw else {}
                except (ValueError, UnicodeError):
                    return self._send_json(422, {'error': 'INVALID_JSON'})
                if not isinstance(body, dict):
                    return self._send_json(422, {'error': 'JSON_OBJECT_REQUIRED'})
                if path in ('/api/parse-import-text', '/api/import-text') and not isinstance(body.get('text'), str):
                    return self._send_json(422, {'error': 'IMPORT_TEXT_REQUIRED'})

            # 【现券专属】三路下游接口真实 HTTP 接收回调端点（供独立 msg_receiver 推送调用）
            if path in ('/mock-downstream/v1/inquiry', '/mock-downstream/v1/deal', '/mock-downstream/v1/batch-quote'):
                route = path.rsplit('/', 1)[-1].replace('-', '_')
                ack = mock_ds.record(route, body)
                return self._send_json(200, ack)

            try:
                if path == '/api/terminal/session-id':
                    if isinstance(body.get('session_id'), str) and body['session_id'].strip():
                        return self._send_json(200, {'session_id': cap_session_id(body['session_id'])})
                    parts = body.get('parties')
                    if (not isinstance(parts, list) or len(parts) != 4
                            or not all(isinstance(v, str) for v in parts)
                            or not all(v.strip() for v in parts[:2])):
                        return self._send_json(422, {'error': 'PARTIES_INVALID'})
                    sid = terminal_session_id(*(v.strip() for v in parts))
                    return self._send_json(200, {'session_id': sid})
                if path == '/api/messages/parse':
                    route = '/v1/messages/parse' + ('?async=1' if qs.get('async') == ['1'] else '')
                    try:
                        code, res = gateway.call('POST', route, body)
                    except (OSError, ValueError, http.client.HTTPException):
                        code, res = 504, {'status': 'unknown', 'error': 'RECEIVER_OUTCOME_UNKNOWN'}
                    if code == 200:
                        restore_money_display(res.get('turn') or res)
                        mock_ds.observe_dry_run(res)
                    return self._send_json(code, res)

                if path == '/api/sessions/reset':
                    code, res = gateway.call('POST', '/v1/sessions/reset', body)
                    return self._send_json(code, res)

                if path == '/api/workflows/config':
                    delay = body.get('demo_step_delay_ms')
                    if delay is not None and (type(delay) is not int or not 0 <= delay <= 10000):
                        return self._send_json(422, {'error': 'DEMO_STEP_DELAY_INVALID'})
                    code, res = gateway.call('POST', '/v1/workflows/config', body)
                    if code == 200 and delay is not None:
                        ui_cfg['demo_step_delay_ms'] = delay
                    return self._send_json(code, {'tester_web_config': ui_cfg, 'receiver_workflows': res})

                if path == '/api/workflows/probe':
                    code, res = gateway.call('POST', '/v1/workflows/probe', body)
                    return self._send_json(code, res)

                if path == '/api/router/config':
                    code, res = gateway.call('POST', '/v1/router/config', body)
                    return self._send_json(code, res)

                if path in ('/api/identity/config', '/api/config/own-identity'):
                    try:
                        code, res = gateway.call('POST', '/v1/identity/config', body)
                    except (OSError, ValueError, http.client.HTTPException):
                        code, res = 503, {'error': 'RECEIVER_UNAVAILABLE'}
                    return self._send_json(code, res)

                if path == '/api/router/decide':
                    code, res = gateway.call('POST', '/v1/router/decide', body)
                    return self._send_json(code, res)

                if path == '/api/collectors/messages':
                    code, res = gateway.call('POST', '/v1/collectors/messages', body)
                    return self._send_json(code, res)

                if path in ('/api/es/fuzzy-match', '/api/entities/fuzzy-match'):
                    try:
                        code, res = gateway.call('POST', '/v1/entities/fuzzy-match', body)
                    except Exception as exc:
                        code, res = fuzzy_error_response(exc, gateway=True)
                        log_fuzzy_error(logging.getLogger(__name__), exc, res)
                    rid = res.get('request_id') if code >= 400 and isinstance(res, dict) else None
                    headers = {'X-Request-ID': rid} if isinstance(rid, str) and re.fullmatch(r'[a-f0-9]{32}', rid) else None
                    return self._send_json(code, res, headers)

                if path == '/api/mq/drain':
                    code, res = gateway.call('POST', '/v1/mq/drain', body)
                    return self._send_json(code, res)

                if retry_mq:
                    mq_id = urllib.parse.quote(path[len('/api/mq/messages/'):-len('/retry')].strip('/'), safe='')
                    code, res = gateway.call('POST', f'/v1/mq/messages/{mq_id}/retry', {})
                    return self._send_json(code, res)

                if path == '/api/es/sync':
                    code, res = gateway.call('POST', '/v1/entities/es-sync', body)
                    return self._send_json(code, res)

                if path in ('/api/es/db-probe', '/api/entities/db-probe'):
                    code, res = gateway.call('POST', '/v1/entities/db-probe', body)
                    return self._send_json(code, res)

                if path == '/api/es/sync-upload':
                    fname = urllib.parse.quote((qs.get('filename') or ['upload.zip'])[0], safe='')
                    rep = urllib.parse.quote((qs.get('replace_type') or ['1'])[0], safe='')
                    extra_q = ''
                    if 'ok_present' in qs:
                        ok_p = urllib.parse.quote((qs.get('ok_present') or ['0'])[0], safe='')
                        extra_q += f'&ok_present={ok_p}'
                    if 'push_remote' in qs:
                        push_p = urllib.parse.quote((qs.get('push_remote') or ['1'])[0], safe='')
                        extra_q += f'&push_remote={push_p}'
                    code, res = gateway.call_raw('POST', f'/v1/entities/es-sync-upload?filename={fname}&replace_type={rep}{extra_q}', raw)
                    return self._send_json(code, res)

                if path == '/api/es/config':
                    code, res = gateway.call('POST', '/v1/entities/es-config', body)
                    return self._send_json(code, res)

                # 先完成整表校验。模拟页用当前业务域解码，再按会话逐条调用 Dify。
                if path == '/api/parse-import-text':
                    msgs = self._import_messages(None, body['text'], body.get('domain') or 'spot_bond')
                    return self._send_json(200, {'messages': msgs, 'count': len(msgs)})

                if path == '/api/parse-import-file':
                    fname = (qs.get('filename') or [''])[0]
                    msgs = self._import_messages(fname, raw, (qs.get('domain') or ['spot_bond'])[0])
                    return self._send_json(200, {'messages': msgs, 'count': len(msgs)})

                # 保留兼容后端批量顺序解析接口
                if path == '/api/import-text':
                    msgs = self._import_messages(None, body['text'], body.get('domain') or 'spot_bond')
                    code, res = gateway.call('POST', '/v1/sessions/batch-parse', {
                        'domain': body.get('domain') or 'spot_bond',
                        'reset_before': bool(body.get('reset_before', True)),
                        'messages': msgs,
                    })
                    return self._send_json(code, res)

                if path == '/api/import-file':
                    fname = (qs.get('filename') or [''])[0]
                    dom = (qs.get('domain') or ['spot_bond'])[0]
                    reset_before = ((qs.get('reset') or ['1'])[0]) == '1'
                    msgs = self._import_messages(fname, raw, dom)
                    code, res = gateway.call('POST', '/v1/sessions/batch-parse', {
                        'domain': dom,
                        'reset_before': reset_before,
                        'messages': msgs,
                    })
                    return self._send_json(code, res)

                if path == '/api/presets/run':
                    pid = body.get('preset_id') or ''
                    if pid not in presets:
                        return self._send_json(404, {'error': f'UNKNOWN_PRESET:{pid}'})
                    dom, msgs = presets[pid]
                    code, res = gateway.call('POST', '/v1/sessions/batch-parse', {
                        'domain': dom,
                        'reset_before': True,
                        'messages': msgs,
                    })
                    return self._send_json(code, {'domain': dom, 'preset_id': pid, 'batch': res})

            except BatchError as exc:
                return self._send_json(exc.status, {'error': str(exc)})
            except ValueError as ve:
                return self._send_json(422, {'error': str(ve)})

            return self._send_json(404, {'error': 'NOT_FOUND'})

        def _import_messages(self, name, raw, domain='spot_bond'):
            try:
                options = dict(domain=domain, identity_profile=_fetch_own_identity)
                msgs = (parse_four_column_text(raw, **options) if name is None
                        else decode_uploaded_messages(name, raw, **options))
            except (zipfile.BadZipFile, ET.ParseError, KeyError, zlib.error, EOFError, csv.Error) as exc:
                _LOG.warning('[TESTER] request_id=%s operation=import exception=%s',
                             _REQUEST_ID.get(), type(exc).__name__)
                raise BatchError(400, '工作簿损坏或格式不正确，请重新导出 Excel 文件。') from None
            except ValueError as exc:
                # 文件结构与容量错误和跑批上传保持一致。可读文件中的业务校验仍返回 422。
                if str(exc).startswith(('XLSX_', 'CSV_')):
                    raise BatchError(400, str(exc)) from None
                raise
            for msg in msgs:
                if len(str(msg.get('raw_text') or '')) > BATCH_MAX_RECORD_TEXT_CHARS:
                    raise BatchError(400, 'RECORD_TEXT_TOO_LARGE')
            return msgs

        def _relay_mq_websocket(self, raw_query: str) -> None:
            """将浏览器 `/api/mq/ws` 升级为 RFC 6455 WebSocket 并实时双向桥接至独立后端 `msg_receiver` `/v1/mq/ws`。"""
            sec_key = self.headers.get('Sec-WebSocket-Key')
            upgrade_hdr = (self.headers.get('Upgrade') or '').lower()
            if not sec_key or 'websocket' not in upgrade_hdr:
                return self._send_json(426, {'error': 'WEBSOCKET_UPGRADE_REQUIRED'})

            upstream_path = '/v1/mq/ws' + (f'?{raw_query}' if raw_query else '')
            ws_headers = {'Authorization': f'Bearer {gateway.api_key}'} if gateway.api_key else {}
            transfer = getattr(self.server, 'transfer_to_ws', None)
            if callable(transfer) and not transfer():
                return self._send_json(503, {'error': 'WS_CONNECTIONS_EXHAUSTED'})
            try:
                upstream = SimpleWebSocketClient(gateway.ws_url(upstream_path), headers=ws_headers, timeout_s=8.0)
            except (OSError, ValueError, http.client.HTTPException) as exc:
                _LOG.warning('[TESTER] request_id=%s operation=mq/ws exception=%s',
                             _REQUEST_ID.get(), type(exc).__name__)
                return self._send_json(503, {'error': 'UPSTREAM_WS_UNAVAILABLE'})

            client_sock = self.connection
            done_evt = threading.Event()
            write_lock = threading.Lock()
            bt = None
            # upstream 创建后立刻进入 try/finally，任何异常（含 101 回包失败）都会关闭上游连接。
            try:
                accept_val = compute_ws_accept(sec_key)
                resp = (
                    'HTTP/1.1 101 Switching Protocols\r\n'
                    'Upgrade: websocket\r\n'
                    'Connection: Upgrade\r\n'
                    f'Sec-WebSocket-Accept: {accept_val}\r\n'
                    '\r\n'
                )
                self.close_connection = True
                client_sock.sendall(resp.encode('ascii'))

                def _send_to_browser(frame: bytes) -> bool:
                    try:
                        with write_lock:
                            client_sock.sendall(frame)
                        return True
                    except OSError:
                        return False

                def _browser_to_upstream() -> None:
                    frame_buf = bytearray()
                    try:
                        client_sock.settimeout(60.0)
                        while not done_evt.is_set():
                            try:
                                opcode, data = ws_read_frame(client_sock, buffer=frame_buf)
                            except TimeoutError:
                                if not _send_to_browser(ws_encode_frame(b'hb', opcode=0x9)):
                                    break
                                continue
                            if opcode == 0x8:
                                _send_to_browser(ws_encode_frame(b'', opcode=0x8))
                                break
                            if opcode == 0x9:
                                _send_to_browser(ws_encode_frame(data[:125], opcode=0xA))
                                continue
                            if opcode == 0x1 and data:
                                try:
                                    upstream.send_json(json.loads(data.decode('utf-8')))
                                except Exception:
                                    break
                    except (OSError, ConnectionError, ValueError):
                        pass
                    finally:
                        done_evt.set()
                        upstream.close()

                bt = threading.Thread(target=_browser_to_upstream, daemon=True)
                bt.start()
                while not done_evt.is_set():
                    try:
                        msg_obj = upstream.recv_json(timeout_s=1.0)
                    except TimeoutError:
                        continue
                    except (OSError, ConnectionError, ValueError):
                        break
                    if not _send_to_browser(ws_encode_text(json.dumps(msg_obj, ensure_ascii=False))):
                        break
            finally:
                done_evt.set()
                upstream.close()
                try:
                    client_sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                if bt is not None:
                    bt.join(timeout=2.0)

    if web_config and web_config.get('auto_bind_spot_downstream') is True:
        url = urllib.parse.urlsplit(gateway.base_url)
        if url.scheme == 'http' and url.hostname == '127.0.0.1' and not url.path:
            Handler.embedded_target = url.port
    return Handler


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='华夏理财（现券+资金）手工验证页面测试服务 (msg_tester_web)')
    ap.add_argument('--env-file', default=os.environ.get('MSG_TESTER_ENV_FILE', 'msg_tester_web.env'))
    ap.add_argument('--host', default=None)
    ap.add_argument('--port', type=int, default=None)
    ap.add_argument('--receiver-url', default=None)
    ap.add_argument('--receiver-api-key', default=None)
    ap.add_argument('--no-auto-bind-downstream', action='store_true', help='旧版兼容参数。当前测试台不会自动改写下游地址')
    ap.add_argument('--check-config', action='store_true', help='仅校验配置并输出 JSON 后退出')
    args = ap.parse_args(argv)

    resolved_env = load_env_file(Path(args.env_file))
    host = args.host or os.environ.get('MSG_TESTER_HOST', '127.0.0.1')
    port = args.port if args.port is not None else int(os.environ.get('MSG_TESTER_PORT', '18182'))
    receiver_url = args.receiver_url or os.environ.get('MSG_RECEIVER_URL', 'http://127.0.0.1:18181')
    receiver_api_key = args.receiver_api_key if args.receiver_api_key is not None else os.environ.get('MSG_RECEIVER_API_KEY', '')
    private_port = int(os.environ.get('MSG_TESTER_INTERNAL_PORT') or 0)
    if private_port and args.receiver_url is None:
        # 两个离线包同机部署，测试密钥只给固定的本机测试端口。
        receiver_url = f'http://127.0.0.1:{private_port}'
        receiver_api_key = args.receiver_api_key or os.environ.get('MSG_TESTER_INTERNAL_KEY', '')
        if not 1 <= private_port <= 65535 or private_port == port or not receiver_api_key.strip():
            raise ValueError('TESTER_INTERNAL_PORT_AND_KEY_REQUIRED')
    timeout_sec = int(os.environ.get('MSG_RECEIVER_TIMEOUT_SECONDS', '900'))
    default_domain = os.environ.get('DEFAULT_DOMAIN', 'spot_bond').strip().lower()
    if default_domain not in ('spot_bond', 'money_market'):
        default_domain = 'spot_bond'
    step_delay_ms = int(os.environ.get('DEMO_STEP_DELAY_MS', '2000'))
    web_cfg = {
        'env_file': str(resolved_env) if resolved_env else '',
        'default_domain': default_domain,
        'demo_step_delay_ms': step_delay_ms,
        'auto_bind_spot_downstream': False,
    }
    if args.check_config:
        print(json.dumps({'event': 'check-config', 'status': 'ok', 'host': host, 'port': port, 'receiver_url': receiver_url, 'config': web_cfg}, ensure_ascii=False))
        return 0

    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s.%(msecs)03d [%(levelname)s] %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S',
    )
    gateway = ReceiverGatewayClient(receiver_url, api_key=receiver_api_key, timeout=timeout_sec)
    mock_ds = MockDownstreamStore()
    catalog = build_preset_catalog()
    presets = {item['preset_id']: (item['domain'], item['messages']) for item in catalog}

    # 只有上方明确选择的同机私有测试端口可以为跑批提供证券补全。
    tester_gateway = gateway if private_port and args.receiver_url is None else None
    gateway.private_test_backend = tester_gateway is not None
    # 显式启用旧独立工具的测试环境可以回读旧批，不给终端八列提供第二套配置。
    gateway.legacy_batch_tool = os.getenv('ENGINE_MODE', '').strip().lower() == 'dsl'
    row_budget = BatchRowBudget()
    spot_replay_gw = (
        tester_gateway
        if tester_gateway is not None
        else (None if os.environ.get('MSG_TESTER_BATCH_DIFY_URL', '').strip() else gateway)
    )
    money_replay_gw = (
        tester_gateway
        if tester_gateway is not None
        else (None if os.environ.get('MSG_TESTER_MONEY_BATCH_DIFY_URL', '').strip() else gateway)
    )
    batches = BatchService(
        lambda: configured_parser(tester_gateway=tester_gateway), row_budget=row_budget,
        replay_gateway=spot_replay_gw,
    )
    money_batches = BatchService(
        lambda: configured_parser(tester_gateway=tester_gateway, domain=MONEY_DOMAIN),
        domain=MONEY_DOMAIN,
        row_budget=row_budget, replay_gateway=money_replay_gw,
    )
    fuzzy_batches = BatchService(
        domain=FUZZY_DOMAIN,
        row_budget=row_budget,
        replay_gateway=gateway,
    )
    server = TesterWebHTTPServer(
        (host, port),
        make_tester_handler(gateway, mock_ds, presets, preset_catalog=catalog, web_config=web_cfg,
                            batch_service=batches, money_batch_service=money_batches,
                            fuzzy_batch_service=fuzzy_batches),
    )
    actual_host, actual_port = server.server_address
    def _on_signal(signum, _frame):
        logging.info('[LIFECYCLE] msg_tester_web stopping (signal=%s)', signum)
        threading.Thread(target=server.shutdown, daemon=True).start()

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, _on_signal)

    logging.info(
        '[LIFECYCLE] msg_tester_web started on http://%s:%d -> calling backend msg_receiver at %s',
        actual_host,
        actual_port,
        gateway.base_url,
    )
    try:
        server.serve_forever(poll_interval=0.5)
    finally:
        server.server_close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
