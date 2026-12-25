"""msg_receiver HTTP 请求处理器工厂（鉴权、CORS、编解码、OPTIONS/DELETE/GET 与 POST 委托）。"""

from __future__ import annotations

import hmac
import http
import http.server
import json
import logging
import os
import re
import time
import urllib.parse
import uuid

from huaxia.corpus_io import (
    build_preset_catalog,
    build_presets,
    build_template_csv_bytes,
    build_template_xlsx_bytes,
    read_es_sample_bytes,
)
from huaxia.msg_receiver._facade import facade_attr
from huaxia.msg_receiver.common import _PUBLIC_PATHS, _REQUEST_ID_RE, public_routes_only
from huaxia.msg_receiver.http_post_routes import handle_post_request
from huaxia.msg_receiver.http_server import _resolve_allowed_cors_origin
from huaxia.msg_receiver.hub import SessionEngineHub
from huaxia.tester_jobs import ParseStoreUnavailable, SessionBusy
from huaxia.tester_live_runtime import LiveChannel
from huaxia.tester_replay import ReplayRegistry


def make_receiver_handler(hub: SessionEngineHub, api_token: str | None = None, *,
                          live: LiveChannel | None = None, tester_private: bool = False):
    preset_catalog = facade_attr('build_preset_catalog', build_preset_catalog)()
    preset_map = facade_attr('build_presets', build_presets)()

    def public_only():
        return not tester_private and facade_attr('public_routes_only', public_routes_only)()

    def _replay_ready() -> bool:
        if tester_private:
            return bool(getattr(hub, 'require_tester_dify', False))
        if public_only():
            return False
        lock = getattr(hub, '_config_lock', None)
        if lock is not None:
            with lock:
                clients = getattr(hub, '_dify_clients', None) or {}
                return bool(getattr(hub, 'llm_enabled', False)) and bool(
                    clients.get('spot_bond') or clients.get('money_market')
                )
        clients = getattr(hub, '_dify_clients', None) or {}
        return bool(getattr(hub, 'llm_enabled', False)) and bool(
            clients.get('spot_bond') or clients.get('money_market')
        )

    if (tester_private or not public_only()) and callable(getattr(type(hub), 'new_replay_engine', None)):
        hub.test_replays = ReplayRegistry(hub, hub.new_replay_engine)

    class Handler(http.server.BaseHTTPRequestHandler):
        server_version = 'HuaxiaMsgReceiver/2.0'
        sys_version = ''

        def log_message(self, fmt, *args):
            return

        def send_error(self, code, message=None, explain=None):
            """标准库兜底错误（未实现的方法 PUT/PATCH/HEAD 等返回的 501、请求行错误）也统一回 JSON 并带 X-Request-ID。
            未实现的方法对外按 405 METHOD_NOT_ALLOWED 返回，与 DMZ nginx 口径一致。"""
            if getattr(self, 'headers', None) is None:
                return super().send_error(code, message, explain)
            self.close_connection = True
            try:
                if int(code) == 501:
                    code, obj = 405, {'error': 'METHOD_NOT_ALLOWED', 'retryable': False, 'request_id': self._request_id()}
                    # RFC 9110 §15.5.6：405 必须带 Allow
                    extra = {'Allow': 'POST, OPTIONS' if public_only() else 'GET, POST, DELETE, OPTIONS'}
                else:
                    try:
                        err = http.HTTPStatus(int(code)).name
                    except ValueError:
                        err = 'HTTP_ERROR'
                    code, obj, extra = int(code), {'error': err, 'retryable': False, 'request_id': self._request_id()}, None
                if getattr(self, 'command', None) == 'HEAD':
                    # RFC 9110 §9.3.2：HEAD 响应不带消息体
                    raw = json.dumps(obj, ensure_ascii=False).encode('utf-8')
                    self._hx_bytes = 0
                    self.send_response(code)
                    self.send_header('Content-Type', 'application/json; charset=utf-8')
                    self.send_header('Content-Length', str(len(raw)))
                    self.send_header('X-Request-ID', self._request_id())
                    for hk, hv in (extra or {}).items():
                        self.send_header(hk, hv)
                    self.end_headers()
                    return None
                return self._send_json(code, obj, extra_headers=extra)
            except Exception:
                return super().send_error(code, message, explain)

        def parse_request(self):
            self._hx_t0 = time.monotonic()
            self._hx_bytes = 0
            self._hx_rid = None
            return super().parse_request()

        def _request_id(self) -> str:
            """本次请求号：优先沿用 DMZ nginx 传入的 X-Request-ID（与 nginx 审计日志一致），否则生成。"""
            rid = getattr(self, '_hx_rid', None)
            if rid:
                return rid
            hdrs = getattr(self, 'headers', None)
            raw = ((hdrs.get('X-Request-ID') if hdrs is not None else '') or '').strip()
            rid = raw if _REQUEST_ID_RE.fullmatch(raw) else uuid.uuid4().hex
            self._hx_rid = rid
            return rid

        def log_request(self, code='-', size='-'):
            """访问日志（对外两个接口记 INFO，其余 DEBUG）。不记 Authorization、签名、请求体和查询串。
            各机器时钟不同步，跨 互联网 PC / DMZ / 应用 排障一律按 request_id 对齐，不按时间。"""
            try:
                hdrs = getattr(self, 'headers', None)
                path = urllib.parse.urlsplit(getattr(self, 'path', '') or '').path
                t0 = getattr(self, '_hx_t0', None)
                rec = {
                    'request_id': self._request_id(),
                    'method': getattr(self, 'command', None),
                    'path': path,
                    'status': int(code) if str(code).isdigit() else str(code),
                    'bytes_out': getattr(self, '_hx_bytes', 0),
                    'ms': round((time.monotonic() - t0) * 1000, 1) if t0 is not None else None,
                    'peer': (self.client_address or ('',))[0] if getattr(self, 'client_address', None) else None,
                    'x_real_ip': (hdrs.get('X-Real-IP') if hdrs is not None else None),
                    'x_forwarded_for': (hdrs.get('X-Forwarded-For') if hdrs is not None else None),
                    'collector_id': (hdrs.get('X-Huaxia-Collector-Id') if hdrs is not None else None),
                }
                if tester_private:
                    # 私有引擎不记录消息和会话。仅按请求号与测试台访问记录关联。
                    if path.startswith('/v1/sessions/') and path != '/v1/sessions/reset':
                        path = '/v1/sessions/history'
                    if not re.fullmatch(r'/[a-z0-9/-]{1,80}', path):
                        path = '/other'
                    if (path not in ('/v1/tester/live/events', '/healthz') or rec['status'] != 200
                            or os.getenv('MSG_TESTER_TRACE_POLLING') == '1'):
                        logging.getLogger('huaxia.msg_receiver').info(
                            '[TESTER-API] request_id=%s method=%s path=%s status=%s ms=%s',
                            rec['request_id'], rec['method'], path, rec['status'], rec['ms'])
                else:
                    level = logging.INFO if path in _PUBLIC_PATHS else logging.DEBUG
                    hub.logger.log(level, '[ACCESS] %s', json.dumps(rec, ensure_ascii=False))
            except Exception:
                pass

        def _authenticate(self, *, allow_source_token: bool = False) -> tuple[bool, str | None]:
            auth_hdr = self.headers.get('Authorization', '')
            x_key = (self.headers.get('X-API-Key') or '').strip()
            if not auth_hdr and x_key:
                auth_hdr = f'Bearer {x_key}'
            gw_src = self.headers.get('X-Huaxia-Verified-Source')

            if allow_source_token and hub.source_auth.has_dedicated_source_keys():
                ok_src, bound_src = hub.source_auth.authenticate_http_request(
                    auth_hdr,
                    gw_src,
                    allow_source_token=True,
                )
                if ok_src:
                    return True, bound_src
                if not api_token:
                    return False, None

            if api_token:
                ok_adm = hmac.compare_digest(auth_hdr.encode('utf-8'), f'Bearer {api_token}'.encode('utf-8'))
                if not ok_adm:
                    return False, None
                return True, (gw_src.strip() if gw_src else None)

            # 任一生产凭据（采集端、企点席位、QTrade、Webhook、复核回调）已配置时，管理面已退出本机免鉴权模式。
            if not hub.source_auth.has_admin_key() and self._production_auth_configured():
                return False, None
            return hub.source_auth.authenticate_http_request(
                auth_hdr,
                gw_src,
                allow_source_token=allow_source_token,
            )

        def _production_auth_configured(self) -> bool:
            """只要配置了任意一种生产凭据，就全局退出本机免鉴权模式（fail-closed）。"""
            return bool(api_token or self._integration_credentials_configured())

        def _integration_credentials_configured(self) -> bool:
            src_auth = getattr(hub, 'source_auth', None)
            if src_auth is not None and (src_auth.has_admin_key() or src_auth.has_dedicated_source_keys()):
                return True
            router = getattr(hub, 'parser_router', None)
            if router is not None and router.has_collector_credentials():
                return True
            if getattr(hub, 'upstream_webhook_secret', None):
                return True
            if any((os.environ.get(k) or '').strip() for k in (
                    'MSG_RECEIVER_POST_SECRET', 'UPSTREAM_WEBHOOK_SECRET', 'REVIEW_CALLBACK_SECRET')):
                return True
            return bool(live is not None and getattr(live, 'secrets', None))

        def _local_manual_simulation(self, authed_cid) -> bool:
            """独立演示页的本机管理请求。生产装配、带采集凭据和真实 Kafka 的接收器不适用。"""
            return bool(
                api_token and not authed_cid and not public_only() and not tester_private and not live
                and isinstance(hub, SessionEngineHub) and not hub.tester_sandbox and not hub._replay_mode
                and not hub.workflow_source and self._check_auth()
                and self.client_address[0] in ('127.0.0.1', '::1')
                and self.server.server_address[0] in ('127.0.0.1', '::1')
                and not self._integration_credentials_configured()
                and (hub.db_store is None or hub.db_store.dialect == 'sqlite')
                and not hub.mq_publisher.kafka_producer and not hub.mq_publisher.transport
            )

        def _authenticate_public(self, raw_body: bytes, *, dedicated=False) -> tuple[bool, str | None, str | None]:
            """对外多采集端鉴权：支持采集端专属密钥（COLLECTOR_API_KEYS_JSON / COLLECTOR_POST_SECRETS_JSON）
            以及全局 Bearer/X-API-Key 或 go-cqhttp X-Signature；旧企点席位密钥 QIDIAN_SOURCE_KEYS_JSON 仍仅用于 /v1/qidian/batches。
            """
            secret = (os.environ.get('MSG_RECEIVER_POST_SECRET') or '').strip() or None
            hdr_cid = (self.headers.get('X-Huaxia-Collector-Id') or '').strip() or None
            ok_pub, cid_pub, err_pub = hub.parser_router.authenticate_collector_request(
                raw_body=raw_body,
                auth_header=self.headers.get('Authorization'),
                x_api_key=self.headers.get('X-API-Key'),
                x_signature=self.headers.get('X-Signature'),
                x_huaxia_timestamp=self.headers.get('X-Huaxia-Timestamp'),
                x_huaxia_signature=self.headers.get('X-Huaxia-Signature'),
                claimed_collector_id=hdr_cid,
                global_api_token=None if dedicated else api_token,
                global_post_secret=None if dedicated else secret,
                require_auth=self._production_auth_configured(),
            )
            if (not ok_pub and not dedicated and err_pub != 'COLLECTOR_ID_MISMATCH'
                    and hub.source_auth.has_admin_key()):
                # 仅经 SourceAuthRegistry 注入的全局管理密钥与 MSG_RECEIVER_API_KEY 同等对待。
                auth_hdr = (self.headers.get('Authorization') or '').strip()
                x_key = (self.headers.get('X-API-Key') or '').strip()
                if not auth_hdr and x_key:
                    auth_hdr = f'Bearer {x_key}'
                if auth_hdr and hub.source_auth.authenticate_http_request(auth_hdr, None, allow_source_token=False)[0]:
                    return True, hdr_cid, None
            return ok_pub, cid_pub, err_pub

        def _check_auth(self) -> bool:
            ok, _ = self._authenticate(allow_source_token=False)
            return ok

        def _check_download_auth(self, qs) -> bool:
            if self._check_auth():
                return True
            query_key = (qs.get('api_key') or [''])[0]
            return bool(api_token and hmac.compare_digest(query_key.encode('utf-8'), api_token.encode('utf-8')))

        def _write_cors_headers(self) -> None:
            allowed_origin = _resolve_allowed_cors_origin(self.headers.get('Origin'))
            if allowed_origin:
                self.send_header('Access-Control-Allow-Origin', allowed_origin)
                self.send_header('Access-Control-Expose-Headers', 'X-Request-ID')
                self.send_header('Vary', 'Origin')
                self.send_header(
                    'Access-Control-Allow-Headers',
                    'Content-Type, Authorization, X-API-Key, Idempotency-Key, X-Huaxia-Timestamp, X-Huaxia-Signature, X-Huaxia-Collector-Id',
                )
                self.send_header('Access-Control-Allow-Methods', 'GET, POST, PUT, DELETE, OPTIONS')

        def _send_bytes(
            self,
            code: int,
            content_type: str,
            raw: bytes,
            extra_headers: dict[str, str] | None = None,
        ) -> None:
            self._hx_bytes = len(raw)
            self.send_response(code)
            self.send_header('Content-Type', content_type)
            self.send_header('Content-Length', str(len(raw)))
            self.send_header('X-Request-ID', self._request_id())
            self._write_cors_headers()
            if extra_headers:
                for hk, hv in extra_headers.items():
                    self.send_header(hk, hv)
            self.end_headers()
            self.wfile.write(raw)

        def _send_json(self, code: int, obj: dict, extra_headers: dict[str, str] | None = None) -> None:
            raw = json.dumps(obj, ensure_ascii=False, allow_nan=False).encode('utf-8')
            self._send_bytes(code, 'application/json; charset=utf-8', raw, extra_headers=extra_headers)

        def _read_raw_body(self, *, allow_empty: bool = False, max_bytes: int | None = None) -> bytes | None:
            eff_max = 16 * 1024 * 1024 if max_bytes is None else max(1, int(max_bytes))
            try:
                length = int(self.headers.get('Content-Length') or '0')
            except ValueError:
                self._send_json(400, {'error': 'INVALID_CONTENT_LENGTH'})
                return None
            if length < 0 or (length == 0 and not allow_empty):
                self._send_json(400, {'error': 'INVALID_CONTENT_LENGTH'})
                return None
            if length > eff_max:
                self.close_connection = True
                self._send_json(413, {'error': 'PAYLOAD_TOO_LARGE', 'max_bytes': eff_max})
                return None
            if length == 0:
                return b''
            data = self.rfile.read(length)
            if len(data) != length:
                self.close_connection = True
                self._send_json(400, {'error': 'REQUEST_BODY_TRUNCATED'})
                return None
            return data

        def _parse_json_bytes(self, raw_bytes: bytes) -> dict | None:
            try:
                val = json.loads(
                    raw_bytes.decode('utf-8'),
                    parse_constant=lambda _c: (_ for _ in ()).throw(ValueError('NON_STANDARD_JSON_CONSTANT')),
                )
                if not isinstance(val, dict):
                    self._send_json(422, {'error': 'JSON_OBJECT_REQUIRED'})
                    return None
                return val
            except Exception:
                self._send_json(400, {'error': 'INVALID_JSON'})
                return None

        def _read_json(self, *, max_bytes: int | None = None) -> dict | None:
            raw_bytes = self._read_raw_body(allow_empty=False, max_bytes=max_bytes)
            if raw_bytes is None:
                return None
            return self._parse_json_bytes(raw_bytes)

        def do_OPTIONS(self):
            self.send_response(204)
            self.send_header('X-Request-ID', self._request_id())
            self._write_cors_headers()
            self.end_headers()

        def do_DELETE(self):
            if public_only():
                return self._send_json(404, {'error': 'NOT_FOUND'})
            if not self._check_auth():
                return self._send_json(401, {'error': 'UNAUTHORIZED'})
            parsed = urllib.parse.urlsplit(self.path)
            path = parsed.path
            qs = urllib.parse.parse_qs(parsed.query)
            if path.startswith('/v1/sessions/'):
                parts = [urllib.parse.unquote(p) for p in path[len('/v1/sessions/'):].split('/') if p]
                if len(parts) == 2:
                    purge = ((qs.get('purge') or ['0'])[0]) in ('1', 'true', 'yes')
                    try:
                        removed = hub.reset_session(parts[0], parts[1], purge=purge)
                    except SessionBusy:
                        return self._send_json(409, {'error': 'SESSION_BUSY'})
                    return self._send_json(200, {'reset': True, 'purged': purge, 'existed': removed, 'domain': parts[0], 'session_id': parts[1]})
            return self._send_json(404, {'error': 'NOT_FOUND'})

        def do_GET(self):
            parsed = urllib.parse.urlsplit(self.path)
            path = parsed.path
            qs = urllib.parse.parse_qs(parsed.query)
            if public_only():
                return self._send_json(404, {'error': 'NOT_FOUND'})
            if tester_private and not self._check_auth():
                return self._send_json(401, {'error': 'UNAUTHORIZED'})
            if tester_private and path in ('/v1/tester/live/state', '/v1/tester/live/events'):
                if not live:
                    return self._send_json(503, {'enabled': False, 'error': 'LIVE_NOT_CONFIGURED'})
                if path.endswith('/state'):
                    return self._send_json(200, live.inbox.state())
                try:
                    after = int(qs.get('after', ['0'])[0])
                    limit = int(qs.get('limit', ['100'])[0])
                    if qs.get('stream_id', [live.inbox.stream])[0] != live.inbox.stream:
                        after = 0
                    return self._send_json(200, live.inbox.events(after, limit))
                except ValueError:
                    return self._send_json(422, {'error': 'LIVE_CURSOR_INVALID'})
            if path == '/healthz':
                if self._check_auth():
                    return self._send_json(200, hub.health_snapshot())
                return self._send_json(200, {'status': 'ok'})
            if path in ('/v1/templates/import.xlsx', '/v1/templates/import.csv') or path.startswith('/v1/entities/es-samples/'):
                # 下载模板与公开示例文件允许前端直接 `<a href>` 或带 token 下载
                if not self._check_download_auth(qs):
                    return self._send_json(401, {'error': 'UNAUTHORIZED'})
                if path == '/v1/templates/import.xlsx':
                    return self._send_bytes(
                        200,
                        'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                        build_template_xlsx_bytes(layout=qs.get('layout', ['legacy'])[0]),
                        {'Content-Disposition': 'attachment; filename="huaxia_chat_import_template.xlsx"'},
                    )
                if path == '/v1/templates/import.csv':
                    return self._send_bytes(
                        200,
                        'text/csv; charset=utf-8',
                        build_template_csv_bytes(layout=qs.get('layout', ['legacy'])[0]),
                        {'Content-Disposition': 'attachment; filename="huaxia_chat_import_template.csv"'},
                    )
                kind = path[len('/v1/entities/es-samples/'):].strip().lower()
                sample = read_es_sample_bytes(kind)
                if sample is None:
                    return self._send_json(404, {'error': 'SAMPLE_NOT_FOUND'})
                fname, sbytes = sample
                return self._send_bytes(
                    200,
                    'text/plain; charset=utf-8',
                    sbytes,
                    {'Content-Disposition': f'attachment; filename="{fname}"'},
                )

            if path == '/v1/mq/ws':
                if not self._check_download_auth(qs):
                    return self._send_json(401, {'error': 'UNAUTHORIZED'})
                if not self.server.transfer_to_ws():
                    return self._send_json(503, {'error': 'WS_CAPACITY_EXCEEDED'}, {'Retry-After': '1'})
                return hub.ws_hub.serve_http_upgrade(self, qs)

            if not self._check_auth():
                return self._send_json(401, {'error': 'UNAUTHORIZED'})
            if path == '/v1/health':
                return self._send_json(200, hub.health_snapshot())
            if path == '/v1/mq/messages':
                try:
                    lim = int((qs.get('limit') or ['100'])[0])
                    off = int((qs.get('offset') or ['0'])[0])
                except ValueError:
                    return self._send_json(422, {'error': 'LIMIT_PARAM_INVALID'})
                return self._send_json(200, {
                    'messages': hub.mq_publisher.list_messages(
                        domain=((qs.get('domain') or [''])[0]).strip() or None,
                        topic=((qs.get('topic') or [''])[0]).strip() or None,
                        route=((qs.get('route') or [''])[0]).strip() or None,
                        session_id=((qs.get('session_id') or [''])[0]).strip() or None,
                        status=((qs.get('status') or [''])[0]).strip() or None,
                        order_by_send_time=True,
                        limit=lim,
                        offset=off,
                    ),
                    'stats': hub.mq_publisher.stats_snapshot(),
                })
            if path == '/v1/messages/parse/status':
                try:
                    key = [(qs.get(k) or [''])[0] for k in ('domain', 'session_id', 'message_id')]
                    code, result = hub.tester_jobs.status(*key)
                except SessionBusy:
                    return self._send_json(409, {'error': 'SESSION_BUSY'})
                except ValueError as exc:
                    return self._send_json(422, {'error': str(exc)})
                except ParseStoreUnavailable:
                    return self._send_json(503, {'status': 'unknown', 'error': 'PARSE_STATUS_UNAVAILABLE'})
                return self._send_json(code, result, {'Cache-Control': 'no-store'})
            if path == '/v1/meta':
                return self._send_json(200, hub.meta_snapshot())
            if path == '/v1/db/stats':
                return self._send_json(200, hub.db_stats_snapshot())
            if path == '/v1/presets':
                dom_filter = ((qs.get('domain') or [''])[0]).strip().lower()
                items = [p for p in preset_catalog if not dom_filter or p['domain'] == dom_filter]
                return self._send_json(200, {'presets': items})
            if path == '/v1/qidian/sources':
                return self._send_json(200, hub.collector_sources_snapshot())
            if path == '/v1/collectors':
                return self._send_json(200, hub.collector_sources_snapshot())
            if path == '/v1/router/config':
                return self._send_json(200, hub.router_config_snapshot())
            if path == '/v1/workflows/config':
                headers = {'X-Huaxia-Tester-Replay': '1'} if _replay_ready() else None
                return self._send_json(200, hub.workflows_config_snapshot(), headers)
            if path in ('/v1/identity/config', '/v1/config/own-identity'):
                headers = {'X-Huaxia-Tester-Replay': '1'} if _replay_ready() else None
                return self._send_json(200, hub.own_identity_snapshot(), headers)
            if path == '/v1/entities/es-status':
                try:
                    preview = int((qs.get('preview') or ['8'])[0])
                except ValueError:
                    return self._send_json(422, {'error': 'PREVIEW_PARAM_INVALID'})
                return self._send_json(200, hub.es_service.status_snapshot(preview_per_type=max(0, min(preview, 50))))
            if path == '/v1/entities/by-pk':
                et = ((qs.get('entity_type') or [''])[0]).strip()
                pk = ((qs.get('primary_key') or [''])[0]).strip()
                if not et or not pk:
                    return self._send_json(422, {'error': 'ENTITY_TYPE_AND_PRIMARY_KEY_REQUIRED'})
                hit = hub.es_service.lookup_by_primary_key(et, pk)
                if hit is None:
                    return self._send_json(404, {'error': 'ENTITY_NOT_FOUND', 'entity_type': et, 'primary_key': pk})
                return self._send_json(200, {'entity': hit})
            if path == '/v1/sessions':
                dom_f = ((qs.get('domain') or [''])[0]).strip().lower() or None
                try:
                    lim = int((qs.get('limit') or ['200'])[0]) if 'limit' in qs else None
                    off = int((qs.get('offset') or ['0'])[0])
                except ValueError:
                    return self._send_json(422, {'error': 'LIMIT_PARAM_INVALID'})
                return self._send_json(200, {'sessions': hub.list_sessions(domain=dom_f, limit=lim, offset=off)})
            if path.startswith('/v1/sessions/'):
                parts = [urllib.parse.unquote(p) for p in path[len('/v1/sessions/'):].split('/') if p]
                if len(parts) == 5 and parts[2] == 'before':
                    domain, sid, _, cursor, epoch = parts
                    if (domain not in ('spot_bond', 'money_market')
                            or not re.fullmatch(r'[1-9][0-9]{0,14}', cursor)
                            or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', epoch)):
                        return self._send_json(422, {'error': 'INVALID_HISTORY_CURSOR'})
                    if hub.db_store is None:
                        return self._send_json(409, {'error': 'HISTORY_NOT_STORED'})
                    page = hub.db_store.load_earlier_turns(domain, sid, '' if epoch == '-' else epoch, int(cursor))
                    if page is None:
                        return self._send_json(409, {'error': 'SESSION_HISTORY_CHANGED'})
                    return self._send_json(200, page, {'Cache-Control': 'no-store'})
                if len(parts) == 2:
                    detail = hub.get_session_detail(parts[0], parts[1])
                    if detail is None:
                        return self._send_json(404, {'error': 'SESSION_NOT_FOUND'})
                    turns = detail.get('turns') or []
                    detail['has_earlier'] = bool(
                        turns and getattr(hub, 'db_store', None) is not None and turns[0].get('turn_no', 1) > 1
                    )
                    return self._send_json(200, detail)
            if path == '/v1/messages':
                if hub.db_store is None:
                    return self._send_json(200, {'total': 0, 'limit': 50, 'offset': 0, 'items': [], 'db_enabled': False})
                try:
                    lim = int((qs.get('limit') or ['50'])[0])
                    off = int((qs.get('offset') or ['0'])[0])
                except ValueError:
                    return self._send_json(422, {'error': 'LIMIT_PARAM_INVALID'})
                res = hub.db_store.query_messages(
                    domain=((qs.get('domain') or [''])[0]).strip() or None,
                    session_id=((qs.get('session_id') or [''])[0]).strip() or None,
                    status=((qs.get('status') or [''])[0]).strip() or None,
                    keyword=((qs.get('q') or [''])[0]).strip() or None,
                    limit=lim,
                    offset=off,
                )
                return self._send_json(200, res)
            if path == '/v1/inquiries':
                if hub.db_store is None:
                    return self._send_json(200, {'total': 0, 'limit': 50, 'offset': 0, 'items': [], 'db_enabled': False})
                try:
                    lim = int((qs.get('limit') or ['50'])[0])
                    off = int((qs.get('offset') or ['0'])[0])
                except ValueError:
                    return self._send_json(422, {'error': 'LIMIT_PARAM_INVALID'})
                raw_deal = ((qs.get('is_deal') or [''])[0]).strip().lower()
                is_deal_f = None if not raw_deal else (raw_deal in ('1', 'true', 'yes'))
                res = hub.db_store.query_inquiries(
                    domain=((qs.get('domain') or [''])[0]).strip() or None,
                    session_id=((qs.get('session_id') or [''])[0]).strip() or None,
                    status=((qs.get('status') or [''])[0]).strip() or None,
                    bond_code=((qs.get('bond_code') or [''])[0]).strip() or None,
                    is_deal=is_deal_f,
                    limit=lim,
                    offset=off,
                )
                return self._send_json(200, res)
            if path.startswith('/v1/inquiries/') and path.endswith('/revisions'):
                middle = path[len('/v1/inquiries/') : -len('/revisions')].strip('/')
                parts = [urllib.parse.unquote(p) for p in middle.split('/') if p]
                if len(parts) == 3:
                    if hub.db_store is None:
                        return self._send_json(200, {'revisions': []})
                    revs = hub.db_store.get_inquiry_revisions(parts[0], parts[1], parts[2])
                    return self._send_json(200, {'revisions': revs})
            if path == '/v1/mq/outbox':
                dom_f = ((qs.get('domain') or [''])[0]).strip() or None
                top_f = ((qs.get('topic') or [''])[0]).strip() or None
                sid_f = ((qs.get('session_id') or [''])[0]).strip() or None
                st_f = ((qs.get('status') or [''])[0]).strip() or None
                try:
                    limit = int((qs.get('limit') or ['100'])[0])
                except ValueError:
                    return self._send_json(422, {'error': 'LIMIT_PARAM_INVALID'})
                return self._send_json(200, {
                    'items': hub.mq_publisher.list_staged(
                        domain=dom_f,
                        topic=top_f,
                        session_id=sid_f,
                        status=st_f,
                        limit=limit,
                    ) if hub.mq_publisher is not None else [],
                    'stats': hub.mq_publisher.stats_snapshot() if hub.mq_publisher is not None else {},
                })
            if path == '/v1/deliveries':
                route = (qs.get('route') or [None])[0]
                sid = (qs.get('session_id') or [None])[0]
                dom_f = ((qs.get('domain') or [''])[0]).strip() or None
                st_f = ((qs.get('status') or [''])[0]).strip() or None
                try:
                    limit = int((qs.get('limit') or ['100'])[0])
                    offset = int((qs.get('offset') or ['0'])[0])
                except ValueError:
                    return self._send_json(422, {'error': 'LIMIT_PARAM_INVALID'})
                return self._send_json(200, {
                    'deliveries': hub.pusher.list_deliveries(
                        route=route,
                        session_id=sid,
                        limit=limit,
                        domain=dom_f,
                        status=st_f,
                        offset=offset,
                    ),
                    'stats': hub.pusher.stats_snapshot(),
                })
            return self._send_json(404, {'error': 'NOT_FOUND'})

        def do_POST(self):
            return handle_post_request(
                self,
                hub=hub,
                live=live,
                tester_private=tester_private,
                preset_map=preset_map,
                public_only=public_only,
                _replay_ready=_replay_ready,
            )

    if (not public_only() and not tester_private and not api_token and isinstance(hub, SessionEngineHub)
            and hub.db_store is None
            and hub.pusher.db_store is None):
        Handler.embedded_pusher = hub.pusher
    return Handler
