#!/usr/bin/env python3
"""华夏理财（现券 + 资金）前后端手工验证对话与逐条实时解析工作台服务 (msg_tester_web)。

架构契约：
1. 本服务仅负责前端 2026 Aurora Glass 可视化工作台、4列语料模板（消息角色、我方、对方、消息内容）生成与解析、
   分场景原始演示语料下发（不含任何预置解析结果），以及现券三路下游接口本地回调观测。
2. 页面期间的所有单条/逐条演示/导入消息解析请求，100% 实时通过 HTTP 调用独立后台服务 `msg_receiver`，
   由 `msg_receiver` 实时请求远端 Dify 1.18 工作流或实时编译执行 Dify 1.18 YAML DSL 节点（零预置 Mock 数据）。
3. 支持通过 `msg_tester_web.env` 与页面「⚙️ 工作流配置」灵活配置连接地址、默认步进延时及不同 Dify 工作流。
"""
from __future__ import annotations

import argparse
from collections import deque
import csv
import http.client
import http.server
import io
import json
import logging
import os
from pathlib import Path
import re
import signal
import socketserver
import sys
import tempfile
import threading
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
import zipfile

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
from huaxia.msg_receiver_service import load_env_file
from huaxia.tester_batch import BatchError, BatchService
from huaxia.tester_batch_export import export_batch
from huaxia.tester_batch_io import MAX_BYTES as BATCH_MAX_BYTES
from huaxia.tester_batch_io import import_workbook, template_bytes
from huaxia.ws_hub import (
    SimpleWebSocketClient,
    compute_ws_accept,
    ws_encode_frame,
    ws_encode_text,
    ws_read_frame,
)

UI_HTML_PATH = Path(__file__).with_name('tester_ui.html')
BATCH_UI_PATH = Path(__file__).with_name('tester_batch_ui.html')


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

    def snapshot(self) -> dict:
        with self._lock:
            return {
                'counts': {k: len(v) for k, v in self.by_route.items()},
                'by_route': {k: list(v)[:30] for k, v in self.by_route.items()},
            }


class ReceiverGatewayClient:
    """严格通过 HTTP 调用独立后台 msg_receiver 服务的轻量客户端。"""

    def __init__(self, base_url: str, api_key: str | None = None, timeout: int = 120) -> None:
        self.base_url = base_url.rstrip('/')
        self.api_key = (api_key or '').strip() or None
        self.timeout = int(timeout)
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def call(self, method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
        headers = {'Accept': 'application/json'}
        data = None
        if self.api_key:
            headers['Authorization'] = f'Bearer {self.api_key}'
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode('utf-8')
            headers['Content-Type'] = 'application/json; charset=utf-8'
        req = urllib.request.Request(self.base_url + path, data=data, headers=headers, method=method)
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                return resp.status, json.loads(resp.read().decode('utf-8'))
        except urllib.error.HTTPError as he:
            raw = he.read().decode('utf-8', errors='replace')
            try:
                return he.code, json.loads(raw)
            except Exception:
                return he.code, {'error': raw or f'HTTP_{he.code}'}

    def call_raw(self, method: str, path: str, raw_bytes: bytes, content_type: str = 'application/octet-stream') -> tuple[int, dict]:
        headers = {'Accept': 'application/json', 'Content-Type': content_type}
        if self.api_key:
            headers['Authorization'] = f'Bearer {self.api_key}'
        req = urllib.request.Request(self.base_url + path, data=raw_bytes, headers=headers, method=method)
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                return resp.status, json.loads(resp.read().decode('utf-8'))
        except urllib.error.HTTPError as he:
            raw = he.read().decode('utf-8', errors='replace')
            try:
                return he.code, json.loads(raw)
            except Exception:
                return he.code, {'error': raw or f'HTTP_{he.code}'}


    def ws_url(self, path_and_query: str) -> str:
        parsed = urllib.parse.urlsplit(self.base_url)
        ws_scheme = 'wss' if parsed.scheme == 'https' else 'ws'
        return f'{ws_scheme}://{parsed.netloc}{path_and_query}'


class TesterWebHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_timeout = 60

    def finish_request(self, request, client_address) -> None:
        request.settimeout(self.request_timeout)
        super().finish_request(request, client_address)


def make_tester_handler(
    gateway: ReceiverGatewayClient,
    mock_ds: MockDownstreamStore,
    presets: dict[str, tuple[str, list[dict]]],
    *,
    preset_catalog: list[dict] | None = None,
    web_config: dict | None = None,
    batch_service: BatchService | None = None,
):
    batches = batch_service if batch_service is not None else BatchService()
    catalog = preset_catalog if preset_catalog is not None else build_preset_catalog()
    ui_cfg = dict(web_config or {})
    ui_cfg.setdefault('default_domain', 'spot_bond')
    ui_cfg.setdefault('demo_step_delay_ms', 2000)
    ui_cfg.setdefault('env_file', '')
    ui_cfg.setdefault('auto_bind_spot_downstream', True)

    class Handler(http.server.BaseHTTPRequestHandler):
        server_version = 'HuaxiaMsgTesterWeb/1.18'
        sys_version = ''

        def log_message(self, fmt, *args):
            return

        def _send_bytes(self, code: int, content_type: str, data: bytes, extra_headers: dict | None = None) -> None:
            self.send_response(code)
            self.send_header('Content-Type', content_type)
            self.send_header('Content-Length', str(len(data)))
            if extra_headers:
                for hk, hv in extra_headers.items():
                    self.send_header(hk, hv)
            self.end_headers()
            self.wfile.write(data)

        def _send_json(self, code: int, obj: dict) -> None:
            self._send_bytes(
                code,
                'application/json; charset=utf-8',
                json.dumps(obj, ensure_ascii=False).encode('utf-8'),
            )

        def _read_bytes(self) -> bytes:
            try:
                length = int(self.headers.get('Content-Length') or '0')
            except ValueError:
                return b''
            if length <= 0 or length > 160 * 1024 * 1024:
                return b''
            return self.rfile.read(length)

        def _batch(self, path, qs):
            def param(name, default=''):
                values = qs.get(name, [default])
                if len(values) != 1:
                    raise BatchError(400, '每次只允许上传一份工作簿。')
                return values[0]

            def workbook(data, name):
                return self._send_bytes(
                    200, 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet', data,
                    {'Content-Disposition': f'attachment; filename="{name}.xlsx"', 'Cache-Control': 'no-store'},
                )

            def reply(code, data):
                return self._send_bytes(code, 'application/json; charset=utf-8',
                                        json.dumps(data, ensure_ascii=False, allow_nan=False).encode(),
                                        {'Cache-Control': 'no-store'})

            try:
                is_get = self.command == 'GET'
                if is_get and path == '/api/batch/template.xlsx':
                    mode = param('mode', 'raw')
                    if mode not in ('raw', 'gold'):
                        raise BatchError(400, '请选择原始或带标注模板。')
                    return workbook(template_bytes(mode), 'spot-' + mode)
                if not is_get and (path == '/api/batch/import' or path.endswith('/labels')):
                    if self.headers.get_content_type() != 'application/octet-stream':
                        raise BatchError(400, '请一次上传一个 Excel 文件。')
                    length = int(self.headers.get('Content-Length') or 0)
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
                    raw = self._read_bytes()
                    try:
                        if path == '/api/batch/import':
                            obj = batches.load(name, raw, param('mode', 'auto'), param('trader'))
                        else:
                            match = re.fullmatch(r'/api/batch/([0-9a-f]{32})/labels', path)
                            if not match:
                                raise BatchError(404, '找不到批次，请重新上传。')
                            job = batches.get(match[1])
                            _, labels = import_workbook(name, raw, 'gold')
                            obj = job.attach(labels)
                    except ValueError as exc:
                        raise BatchError(400, str(exc)) from None
                    return reply(200, obj)
                match = re.fullmatch(r'/api/batch/([0-9a-f]{32})(?:/(start|export[.]xlsx|rows/([A-Za-z0-9_-]+)))?', path)
                if not match:
                    raise BatchError(404, '找不到批次，请重新上传。')
                ident, action, key = match.groups()
                job = batches.get(ident)
                if is_get and not action:
                    version = param('since')
                    return reply(200, job.snapshot(int(version) if version else None))
                if is_get and key:
                    return reply(200, job.detail(key))
                if is_get and action == 'export.xlsx':
                    with job.lock:
                        if job.phase != 'completed':
                            raise BatchError(409, '本批尚未完成。')
                        data = export_batch(job)
                    return workbook(data, 'spot-batch-' + job.id[:8])
                if not is_get and action == 'start':
                    return reply(200, batches.start(ident))
                raise BatchError(405, '此操作不适用于本批次。')
            except BatchError as exc:
                return reply(exc.status, {'error': str(exc)})
            except (ValueError, TypeError):
                return reply(400, {'error': '参数或工作簿内容无效。'})
            except (BrokenPipeError, ConnectionResetError):
                return
            except Exception:
                return reply(500, {'error': '跑批服务异常，请重新获取任务状态。'})

        def do_GET(self):
            parsed = urllib.parse.urlsplit(self.path)
            path = parsed.path
            qs = urllib.parse.parse_qs(parsed.query)

            if path in ('/', '/index.html'):
                return self._send_bytes(200, 'text/html; charset=utf-8', UI_HTML_PATH.read_bytes())
            if path in ('/batch', '/batch/'):
                return self._send_bytes(200, 'text/html; charset=utf-8', BATCH_UI_PATH.read_bytes(), {'Cache-Control': 'no-store'})
            if path.startswith('/api/batch/'):
                return self._batch(path, qs)
            if path == '/api/template.xlsx':
                return self._send_bytes(
                    200,
                    'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                    build_template_xlsx_bytes(),
                    {'Content-Disposition': 'attachment; filename="huaxia_chat_import_template.xlsx"'},
                )
            if path == '/api/template.csv':
                return self._send_bytes(
                    200,
                    'text/csv; charset=utf-8',
                    build_template_csv_bytes(),
                    {'Content-Disposition': 'attachment; filename="huaxia_chat_import_template.csv"'},
                )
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
                return self._send_bytes(code, 'application/json; charset=utf-8',
                                        json.dumps(result, ensure_ascii=False).encode(), {'Cache-Control': 'no-store'})
            if path == '/api/workflows/config':
                try:
                    code, wf_cfg = gateway.call('GET', '/v1/workflows/config')
                except Exception as exc:
                    code, wf_cfg = 503, {'error': str(exc)}
                return self._send_json(code, {
                    'tester_web_config': {
                        'receiver_url': gateway.base_url,
                        **ui_cfg,
                    },
                    'receiver_workflows': wf_cfg,
                })
            if path == '/api/health':
                ds_snap = mock_ds.snapshot()
                try:
                    code, rec_health = gateway.call('GET', '/healthz')
                    if (
                        code == 200
                        and isinstance(rec_health, dict)
                        and rec_health.get('status') == 'ok'
                        and ui_cfg.get('auto_bind_spot_downstream')
                    ):
                        ds_info = rec_health.get('downstream') if isinstance(rec_health.get('downstream'), dict) else {}
                        ep = rec_health.get('spot_downstream_endpoints') or ds_info.get('endpoints') or {}
                        if isinstance(ep, dict) and not any(ep.get(k) for k in ('inquiry', 'deal', 'batch_quote')):
                            srv_host, srv_port = self.server.server_address[:2]
                            cb_host = '127.0.0.1' if srv_host in ('0.0.0.0', '::', '') else srv_host
                            cb_base = f'http://{cb_host}:{srv_port}/mock-downstream/v1'
                            b_code, b_resp = gateway.call('POST', '/v1/downstream/config', {
                                'inquiry_url': f'{cb_base}/inquiry',
                                'deal_url': f'{cb_base}/deal',
                                'batch_quote_url': f'{cb_base}/batch-quote',
                            })
                            if b_code == 200 and isinstance(b_resp, dict) and isinstance(b_resp.get('endpoints'), dict):
                                if isinstance(rec_health.get('downstream'), dict):
                                    rec_health['downstream']['endpoints'] = b_resp['endpoints']
                except Exception as exc:
                    code, rec_health = 503, {'status': 'offline', 'error': str(exc)}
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
                except Exception as exc:
                    code, res = 503, {'error': str(exc)}
                return self._send_json(code, res)
            if path == '/api/mock-downstream/records':
                return self._send_json(200, mock_ds.snapshot())
            if path == '/api/es/status':
                preview = urllib.parse.quote(str((qs.get('preview') or ['12'])[0]), safe='')
                try:
                    code, res = gateway.call('GET', f'/v1/entities/es-status?preview={preview}')
                except Exception as exc:
                    code, res = 503, {'error': str(exc)}
                return self._send_json(code, res)
            if path == '/api/entities/by-pk':
                q_suffix = f'?{parsed.query}' if parsed.query else ''
                try:
                    code, res = gateway.call('GET', f'/v1/entities/by-pk{q_suffix}')
                except Exception as exc:
                    code, res = 503, {'error': str(exc)}
                return self._send_json(code, res)
            if path.startswith('/api/es/sample/'):
                kind = path[len('/api/es/sample/'):].strip().lower()
                if kind in ('bond', 'org', 'plan', 'prod'):
                    fname = f'hx_yingmi_{kind}_es_sync_20261208.txt'
                    sample_p = ROOT / 'datasets' / 'es_sync_samples' / fname
                    if sample_p.is_file():
                        return self._send_bytes(
                            200,
                            'text/plain; charset=utf-8',
                            sample_p.read_bytes(),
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
            if path.startswith('/api/sessions/'):
                suffix = path[len('/api'):]
                try:
                    code, res = gateway.call('GET', '/v1' + suffix)
                except (OSError, ValueError, http.client.HTTPException):
                    code, res = 503, {'error': 'RECEIVER_UNAVAILABLE'}
                return self._send_json(code, res)
            return self._send_json(404, {'error': 'NOT_FOUND'})

        def do_POST(self):
            parsed = urllib.parse.urlsplit(self.path)
            path = parsed.path
            qs = urllib.parse.parse_qs(parsed.query)
            if path.startswith('/api/batch/'):
                return self._batch(path, qs)
            raw = self._read_bytes()

            # 【现券专属】三路下游接口真实 HTTP 接收回调端点（供独立 msg_receiver 推送调用）
            if path in ('/mock-downstream/v1/inquiry', '/mock-downstream/v1/deal', '/mock-downstream/v1/batch-quote'):
                route = path.rsplit('/', 1)[-1].replace('-', '_')
                payload = json.loads(raw.decode('utf-8')) if raw else {}
                ack = mock_ds.record(route, payload)
                return self._send_json(200, ack)

            try:
                if path == '/api/messages/parse':
                    body = json.loads(raw.decode('utf-8'))
                    route = '/v1/messages/parse' + ('?async=1' if qs.get('async') == ['1'] else '')
                    try:
                        code, res = gateway.call('POST', route, body)
                    except (OSError, ValueError, http.client.HTTPException):
                        code, res = 504, {'status': 'unknown', 'error': 'RECEIVER_OUTCOME_UNKNOWN'}
                    return self._send_json(code, res)

                if path == '/api/sessions/reset':
                    body = json.loads(raw.decode('utf-8'))
                    code, res = gateway.call('POST', '/v1/sessions/reset', body)
                    return self._send_json(code, res)

                if path == '/api/workflows/config':
                    body = json.loads(raw.decode('utf-8'))
                    if 'demo_step_delay_ms' in body and body['demo_step_delay_ms'] is not None:
                        ui_cfg['demo_step_delay_ms'] = max(0, min(5000, int(body['demo_step_delay_ms'])))
                    code, res = gateway.call('POST', '/v1/workflows/config', body)
                    return self._send_json(code, {'tester_web_config': ui_cfg, 'receiver_workflows': res})

                if path == '/api/workflows/probe':
                    body = json.loads(raw.decode('utf-8'))
                    code, res = gateway.call('POST', '/v1/workflows/probe', body)
                    return self._send_json(code, res)

                if path == '/api/router/config':
                    body = json.loads(raw.decode('utf-8'))
                    code, res = gateway.call('POST', '/v1/router/config', body)
                    return self._send_json(code, res)

                if path == '/api/router/decide':
                    body = json.loads(raw.decode('utf-8'))
                    code, res = gateway.call('POST', '/v1/router/decide', body)
                    return self._send_json(code, res)

                if path == '/api/collectors/messages':
                    body = json.loads(raw.decode('utf-8'))
                    code, res = gateway.call('POST', '/v1/collectors/messages', body)
                    return self._send_json(code, res)

                if path in ('/api/es/fuzzy-match', '/api/entities/fuzzy-match'):
                    body = json.loads(raw.decode('utf-8'))
                    code, res = gateway.call('POST', '/v1/entities/fuzzy-match', body)
                    return self._send_json(code, res)

                if path == '/api/mq/drain':
                    body = json.loads(raw.decode('utf-8')) if raw else {}
                    code, res = gateway.call('POST', '/v1/mq/drain', body)
                    return self._send_json(code, res)

                if path.startswith('/api/mq/messages/') and path.endswith('/retry'):
                    mq_id = urllib.parse.quote(path[len('/api/mq/messages/'):-len('/retry')].strip('/'), safe='')
                    code, res = gateway.call('POST', f'/v1/mq/messages/{mq_id}/retry', {})
                    return self._send_json(code, res)

                if path == '/api/es/sync':
                    body = json.loads(raw.decode('utf-8')) if raw else {}
                    code, res = gateway.call('POST', '/v1/entities/es-sync', body)
                    return self._send_json(code, res)

                if path in ('/api/es/db-probe', '/api/entities/db-probe'):
                    body = json.loads(raw.decode('utf-8')) if raw else {}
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
                    body = json.loads(raw.decode('utf-8'))
                    code, res = gateway.call('POST', '/v1/entities/es-config', body)
                    return self._send_json(code, res)

                # 仅拆解 4 列导入文件/文本为原始消息序列（供前端逐条发送实时调用 Dify 解析）
                if path == '/api/parse-import-text':
                    body = json.loads(raw.decode('utf-8'))
                    msgs = parse_four_column_text(body.get('text') or '')
                    return self._send_json(200, {'messages': msgs, 'count': len(msgs)})

                if path == '/api/parse-import-file':
                    fname = (qs.get('filename') or [''])[0]
                    msgs = decode_uploaded_messages(fname, raw)
                    return self._send_json(200, {'messages': msgs, 'count': len(msgs)})

                # 保留兼容后端批量顺序解析接口
                if path == '/api/import-text':
                    body = json.loads(raw.decode('utf-8'))
                    msgs = parse_four_column_text(body.get('text') or '')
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
                    msgs = decode_uploaded_messages(fname, raw)
                    code, res = gateway.call('POST', '/v1/sessions/batch-parse', {
                        'domain': dom,
                        'reset_before': reset_before,
                        'messages': msgs,
                    })
                    return self._send_json(code, res)

                if path == '/api/presets/run':
                    body = json.loads(raw.decode('utf-8'))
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

            except ValueError as ve:
                return self._send_json(422, {'error': str(ve)})
            except Exception as exc:
                return self._send_json(500, {'error': f'{type(exc).__name__}:{exc}'})

            return self._send_json(404, {'error': 'NOT_FOUND'})

        def _relay_mq_websocket(self, raw_query: str) -> None:
            """将浏览器 `/api/mq/ws` 升级为 RFC 6455 WebSocket 并实时双向桥接至独立后端 `msg_receiver` `/v1/mq/ws`。"""
            sec_key = self.headers.get('Sec-WebSocket-Key')
            upgrade_hdr = (self.headers.get('Upgrade') or '').lower()
            if not sec_key or 'websocket' not in upgrade_hdr:
                return self._send_json(426, {'error': 'WEBSOCKET_UPGRADE_REQUIRED'})

            upstream_path = '/v1/mq/ws' + (f'?{raw_query}' if raw_query else '')
            ws_headers = {'Authorization': f'Bearer {gateway.api_key}'} if gateway.api_key else {}
            try:
                upstream = SimpleWebSocketClient(gateway.ws_url(upstream_path), headers=ws_headers, timeout_s=8.0)
            except Exception as exc:
                return self._send_json(503, {'error': f'UPSTREAM_WS_UNAVAILABLE:{exc}'})

            accept_val = compute_ws_accept(sec_key)
            client_sock = self.connection
            resp = (
                'HTTP/1.1 101 Switching Protocols\r\n'
                'Upgrade: websocket\r\n'
                'Connection: Upgrade\r\n'
                f'Sec-WebSocket-Accept: {accept_val}\r\n'
                '\r\n'
            )
            client_sock.sendall(resp.encode('ascii'))
            self.close_connection = True

            done_evt = threading.Event()
            write_lock = threading.Lock()

            def _send_to_browser(frame: bytes) -> bool:
                try:
                    with write_lock:
                        client_sock.sendall(frame)
                    return True
                except OSError:
                    return False

            def _browser_to_upstream() -> None:
                try:
                    client_sock.settimeout(60.0)
                    while not done_evt.is_set():
                        try:
                            opcode, data = ws_read_frame(client_sock)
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
            try:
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

    return Handler


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='华夏理财（现券+资金）手工验证页面测试服务 (msg_tester_web)')
    ap.add_argument('--env-file', default=os.environ.get('MSG_TESTER_ENV_FILE', 'msg_tester_web.env'))
    ap.add_argument('--host', default=None)
    ap.add_argument('--port', type=int, default=None)
    ap.add_argument('--receiver-url', default=None)
    ap.add_argument('--receiver-api-key', default=None)
    ap.add_argument('--no-auto-bind-downstream', action='store_true', help='不自动将 msg_receiver 的现券三路下游URL绑定到本测试台回调')
    ap.add_argument('--check-config', action='store_true', help='仅校验配置并输出 JSON 后退出')
    args = ap.parse_args(argv)

    resolved_env = load_env_file(Path(args.env_file))
    host = args.host or os.environ.get('MSG_TESTER_HOST', '127.0.0.1')
    port = args.port if args.port is not None else int(os.environ.get('MSG_TESTER_PORT', '18182'))
    receiver_url = args.receiver_url or os.environ.get('MSG_RECEIVER_URL', 'http://127.0.0.1:18181')
    receiver_api_key = args.receiver_api_key if args.receiver_api_key is not None else os.environ.get('MSG_RECEIVER_API_KEY', '')
    timeout_sec = int(os.environ.get('MSG_RECEIVER_TIMEOUT_SECONDS', '120'))
    default_domain = os.environ.get('DEFAULT_DOMAIN', 'spot_bond').strip().lower()
    if default_domain not in ('spot_bond', 'money_market'):
        default_domain = 'spot_bond'
    step_delay_ms = int(os.environ.get('DEMO_STEP_DELAY_MS', '2000'))
    env_auto_bind = os.environ.get('AUTO_BIND_SPOT_DOWNSTREAM', 'true').strip().lower() not in ('0', 'false', 'no')
    auto_bind = (not args.no_auto_bind_downstream) and env_auto_bind

    web_cfg = {
        'env_file': str(resolved_env) if resolved_env else '',
        'default_domain': default_domain,
        'demo_step_delay_ms': step_delay_ms,
        'auto_bind_spot_downstream': auto_bind,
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

    server = TesterWebHTTPServer(
        (host, port),
        make_tester_handler(gateway, mock_ds, presets, preset_catalog=catalog, web_config=web_cfg),
    )
    actual_host, actual_port = server.server_address
    callback_host = '127.0.0.1' if actual_host in ('0.0.0.0', '::') else actual_host
    callback_base = f'http://{callback_host}:{actual_port}/mock-downstream/v1'

    if auto_bind:
        try:
            code, resp = gateway.call('POST', '/v1/downstream/config', {
                'inquiry_url': f'{callback_base}/inquiry',
                'deal_url': f'{callback_base}/deal',
                'batch_quote_url': f'{callback_base}/batch-quote',
            })
            logging.info('[LIFECYCLE] auto-bound msg_receiver Spot Bond 3 downstream endpoints -> %s (HTTP %s: %s)', callback_base, code, resp)
        except Exception as exc:
            logging.warning('[LIFECYCLE] msg_receiver not yet reachable during startup bind (%s); can start msg_receiver anytime', exc)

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
