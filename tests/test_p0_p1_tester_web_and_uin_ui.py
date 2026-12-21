"""P0/P1 msg_tester_web 本方交易员 UIN 配置代理、跑批透传、过载非阻塞拒绝与双前端 UI 回归测试。"""
from __future__ import annotations

import http.client
import io
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import threading
import time
import unittest
from unittest import mock

import openpyxl

from huaxia import msg_tester_web as web
from huaxia.tester_batch import BatchService

ROOT = Path(__file__).resolve().parents[1]


def _make_xlsx_bytes(headers: list[str], rows: list[list[object]], sheet_name: str = 'S1') -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = sheet_name
    ws.append(headers)
    for r in rows:
        ws.append(r)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


class _FakeGateway:
    def __init__(self, responder):
        self.base_url = 'http://127.0.0.1:18181'
        self.api_key = None
        self.timeout = 5
        self.calls: list[tuple[str, str, dict | None]] = []
        self._responder = responder

    def call(self, method: str, path: str, body: dict | None = None, *, timeout: float | None = None):
        self.calls.append((method, path, body))
        return self._responder(method, path, body)


class _TesterWebServerHarness:
    def __init__(self, gateway, *, env_overrides: dict[str, str] | None = None):
        self.gateway = gateway
        self.env_overrides = env_overrides or {}
        self.server = None
        self.thread = None
        self._env_patch = None

    def __enter__(self):
        self._env_patch = mock.patch.dict(os.environ, self.env_overrides, clear=False)
        self._env_patch.start()
        self.spot_batches = BatchService(parser_factory=lambda: (lambda _msg: ([], '')))
        self.money_batches = BatchService(domain='money_market', parser_factory=lambda: (lambda _msg: ([], '')))
        handler = web.make_tester_handler(
            self.gateway,
            web.MockDownstreamStore(),
            {},
            preset_catalog=[],
            batch_service=self.spot_batches,
            money_batch_service=self.money_batches,
        )
        self.server = web.TesterWebHTTPServer(('127.0.0.1', 0), handler)
        self.port = self.server.server_port
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={'poll_interval': 0.05}, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
        if self.thread is not None:
            self.thread.join(timeout=3.0)
        if self._env_patch is not None:
            self._env_patch.stop()

    def request(self, method: str, path: str, body: bytes | dict | None = None, content_type: str = 'application/json'):
        conn = http.client.HTTPConnection('127.0.0.1', self.port, timeout=5)
        try:
            headers = {}
            payload = None
            if isinstance(body, dict):
                payload = json.dumps(body, ensure_ascii=False).encode('utf-8')
                headers['Content-Type'] = 'application/json; charset=utf-8'
            elif isinstance(body, (bytes, bytearray)):
                payload = bytes(body)
                headers['Content-Type'] = content_type
            conn.request(method, path, body=payload, headers=headers)
            resp = conn.getresponse()
            raw = resp.read()
            parsed = json.loads(raw.decode('utf-8')) if raw else {}
            return resp.status, dict(resp.getheaders()), parsed
        finally:
            conn.close()


class IdentityConfigProxyTests(unittest.TestCase):
    def test_get_and_post_identity_config_and_alias_proxy(self) -> None:
        stored = {
            'canonical_name': '华夏理财',
            'org_aliases': ['华夏理财', '华理'],
            'own_traders': [{'uin': '10086', 'name': '张测', 'note': '固收', 'is_test': True, 'enabled': True}],
            'own_trader_uins': ['10086'],
            'treat_active_test_traders_as_own': True,
            'enable_test_mask_aliases': False,
        }

        def responder(method, path, body):
            if method == 'GET' and path == '/v1/identity/config':
                return 200, {'status': 'ok', 'identity_profile': stored}
            if method == 'POST' and path == '/v1/identity/config':
                stored.update(body or {})
                return 200, {'status': 'ok', 'identity_profile': stored}
            return 404, {'error': 'UNEXPECTED'}

        gw = _FakeGateway(responder)
        with _TesterWebServerHarness(gw) as h:
            for ep in ('/api/identity/config', '/api/config/own-identity'):
                code, hdrs, data = h.request('GET', ep)
                self.assertEqual(code, 200)
                self.assertEqual(hdrs.get('Cache-Control'), 'no-store')
                self.assertEqual(data['identity_profile']['own_trader_uins'], ['10086'])

            patch_body = {
                'canonical_name': '华夏理财',
                'own_traders': [
                    {'uin': '10086', 'name': '张测', 'note': '固收', 'is_test': True, 'enabled': True},
                    {'uin': '20099', 'name': '李测', 'note': '资金', 'is_test': True, 'enabled': True},
                ],
                'own_trader_uins': ['10086', '20099'],
                'treat_active_test_traders_as_own': True,
                'persist_env': True,
            }
            for ep in ('/api/identity/config', '/api/config/own-identity'):
                code, _, data = h.request('POST', ep, patch_body)
                self.assertEqual(code, 200)
                self.assertEqual(data['identity_profile']['own_trader_uins'], ['10086', '20099'])

        self.assertEqual(
            [(m, p) for m, p, _ in gw.calls],
            [
                ('GET', '/v1/identity/config'),
                ('GET', '/v1/identity/config'),
                ('POST', '/v1/identity/config'),
                ('POST', '/v1/identity/config'),
            ],
        )

    def test_post_identity_config_guarded_by_control_ips_and_json_validation(self) -> None:
        gw = _FakeGateway(lambda m, p, b: (200, {'status': 'ok'}))
        # 1) 非 control_ips 客户端被 403 拦截，绝不触达 gateway
        with _TesterWebServerHarness(gw, env_overrides={'MSG_TESTER_LIVE_CONTROL_IPS': '192.168.99.99'}) as h:
            for ep in ('/api/identity/config', '/api/config/own-identity'):
                code, _, data = h.request('POST', ep, {'canonical_name': '华夏理财'})
                self.assertEqual(code, 403, ep)
                self.assertEqual(data.get('error'), 'TESTER_CONFIG_FORBIDDEN')
        self.assertEqual(gw.calls, [])

        # 2) 非法 JSON 与非对象 JSON 返回 422
        with _TesterWebServerHarness(gw) as h:
            for ep in ('/api/identity/config', '/api/config/own-identity'):
                code, _, data = h.request('POST', ep, b'{invalid-json')
                self.assertEqual(code, 422, ep)
                self.assertEqual(data.get('error'), 'INVALID_JSON')

                code2, _, data2 = h.request('POST', ep, b'[1, 2, 3]')
                self.assertEqual(code2, 422, ep)
                self.assertEqual(data2.get('error'), 'JSON_OBJECT_REQUIRED')
        self.assertEqual(gw.calls, [])

    def test_identity_config_returns_503_when_receiver_unavailable(self) -> None:
        def boom(_m, _p, _b):
            raise OSError('connection refused')

        gw = _FakeGateway(boom)
        with _TesterWebServerHarness(gw) as h:
            code_get, _, data_get = h.request('GET', '/api/identity/config')
            self.assertEqual(code_get, 503)
            self.assertEqual(data_get.get('error'), 'RECEIVER_UNAVAILABLE')

            code_post, _, data_post = h.request('POST', '/api/identity/config', {'canonical_name': '华夏理财'})
            self.assertEqual(code_post, 503)
            self.assertEqual(data_post.get('error'), 'RECEIVER_UNAVAILABLE')


class BatchImportIdentityForwardingTests(unittest.TestCase):
    def test_batch_import_spot_and_money_forward_own_identity_to_import_workbook(self) -> None:
        own_profile = {
            'schema_version': 'own-identity/v1',
            'canonical_name': '华夏理财',
            'org_aliases': ['华夏理财', '华理'],
            'own_traders': [{'uin': '880011', 'name': '在测甲', 'note': '固收', 'is_test': True, 'enabled': True}],
            'own_trader_uins': ['880011'],
            'treat_active_test_traders_as_own': True,
        }
        gw = _FakeGateway(lambda m, p, b: (200, {'identity_profile': own_profile}))

        spot_xlsx = _make_xlsx_bytes(
            ['发送方', '接收方', '序号', '消息时间', '消息内容'],
            [['880011', '国利信用', 1, '2026-12-19 10:00:00', '25国开05 bid 1.85 3000']],
            sheet_name='现券跑批',
        )
        money_xlsx = _make_xlsx_bytes(
            ['发送方', '接收方', '序号', '消息时间', '消息内容'],
            [['我方', '对方', 1, '2026-12-19 10:00:00', '借7D 1亿 1.65%']],
            sheet_name='资金跑批',
        )

        observed_profiles: list[tuple[str, dict | None]] = []
        orig_import_workbook = web.import_workbook

        def spy_import_workbook(*args, **kwargs):
            observed_profiles.append((kwargs.get('domain', 'spot_bond'), kwargs.get('identity_profile')))
            return orig_import_workbook(*args, **kwargs)

        with mock.patch.object(web, 'import_workbook', side_effect=spy_import_workbook):
            with _TesterWebServerHarness(gw) as h:
                # 1) /api/batch/import (现券标准入口，UIN 880011 命中在测交易员 -> sent)
                code1, _, snap1 = h.request(
                    'POST', '/api/batch/import?filename=spot_uin.xlsx', spot_xlsx, 'application/octet-stream'
                )
                self.assertEqual(code1, 200, snap1)
                job1 = h.spot_batches.get(snap1['id'])
                self.assertEqual(job1.items[0]['direction'], 'sent')
                self.assertEqual(job1.items[0]['our'], '880011')

                # 2) /api/batch/spot/import (现券别名入口)
                code2, _, snap2 = h.request(
                    'POST', '/api/batch/spot/import?filename=spot_alias.xlsx', spot_xlsx, 'application/octet-stream'
                )
                self.assertEqual(code2, 200, snap2)
                job2 = h.spot_batches.get(snap2['id'])
                self.assertEqual(job2.items[0]['direction'], 'sent')

                # 3) /api/batch/money/import (资金入口同样透传 identity_profile)
                code3, _, snap3 = h.request(
                    'POST', '/api/batch/money/import?filename=money_uin.xlsx', money_xlsx, 'application/octet-stream'
                )
                self.assertEqual(code3, 200, snap3)
                job3 = h.money_batches.get(snap3['id'])
                self.assertEqual(job3.items[0]['direction'], 'sent')

        self.assertEqual(len(observed_profiles), 3)
        self.assertEqual([dom for dom, _ in observed_profiles], ['spot_bond', 'spot_bond', 'money_market'])
        for _, prof in observed_profiles:
            self.assertEqual(prof, own_profile)
        self.assertGreaterEqual(sum(1 for m, p, _ in gw.calls if m == 'GET' and p == '/v1/identity/config'), 3)

    def test_batch_import_gracefully_falls_back_when_identity_endpoint_unavailable(self) -> None:
        def unavailable(_m, _p, _b):
            raise OSError('receiver down')

        gw = _FakeGateway(unavailable)

        with _TesterWebServerHarness(gw) as h:
            def upload(recipient):
                spot_xlsx = _make_xlsx_bytes(
                    ['发送方', '接收方', '序号', '消息时间', '消息内容'],
                    [['陌生对手', recipient, 1, '2026-12-19 10:00:00', '25国开05 bid 1.85 3000']],
                    sheet_name='现券跑批',
                )
                return h.request(
                    'POST', '/api/batch/import?filename=fallback.xlsx', spot_xlsx, 'application/octet-stream'
                )

            code, _, snap = upload('国利信用')
            self.assertEqual(code, 400, snap)
            self.assertIn('无法识别本方', snap['error'])
            self.assertNotIn('id', snap)

            code, _, snap = upload('本方交易员')
            self.assertEqual(code, 200, snap)
            job = h.spot_batches.get(snap['id'])
            self.assertEqual(job.items[0]['direction'], 'received')


class OverloadAcceptFixTests(unittest.TestCase):
    def test_overload_reject_does_not_block_accept_loop_for_2s(self) -> None:
        handler = web.make_tester_handler(
            _FakeGateway(lambda m, p, b: (200, {})),
            web.MockDownstreamStore(),
            {},
            preset_catalog=[],
        )
        srv = web.TesterWebHTTPServer(('127.0.0.1', 0), handler)
        try:
            # 占满所有并发槽位，触发过载拒绝路径
            acquired = 0
            while srv._conn_sem.acquire(blocking=False):
                acquired += 1
            self.assertGreaterEqual(acquired, 8)

            sent_chunks: list[bytes] = []
            timeouts: list[float | None] = []
            shutdown_done = threading.Event()

            class _SlowClientSocket:
                def settimeout(self, t):
                    timeouts.append(t)

                def sendall(self, data: bytes):
                    time.sleep(0.6)
                    sent_chunks.append(data)

                def shutdown(self, _how):
                    pass

                def close(self):
                    shutdown_done.set()

            fake_sock = _SlowClientSocket()
            t0 = time.monotonic()
            srv.process_request(fake_sock, ('127.0.0.1', 55555))
            elapsed = time.monotonic() - t0

            # 主 accept 线程必须立即返回，不能阻塞等待慢客户端 sendall 完成，更不能等待 2.0s
            self.assertLess(elapsed, 0.25, f'process_request blocked accept loop for {elapsed:.3f}s')
            self.assertTrue(shutdown_done.wait(timeout=2.0), 'helper thread did not complete shutdown_request')
            self.assertTrue(timeouts, 'settimeout was not called')
            self.assertLessEqual(timeouts[0], 0.2)
            self.assertIn(b'503 Service Unavailable', b''.join(sent_chunks))
            self.assertIn(b'SERVER_OVERLOADED', b''.join(sent_chunks))

            # 同时验证 _reject_sem 耗尽时的内联快速降级分支也不使用 2.0s 超时
            while srv._reject_sem.acquire(blocking=False):
                pass
            fb_timeouts: list[float | None] = []
            fb_closed = []

            class _FallbackSocket:
                def settimeout(self, t):
                    fb_timeouts.append(t)

                def sendall(self, _data: bytes):
                    raise TimeoutError('slow peer')

                def shutdown(self, _how):
                    pass

                def close(self):
                    fb_closed.append(True)

            srv.process_request(_FallbackSocket(), ('127.0.0.1', 55556))
            self.assertEqual(len(fb_timeouts), 1)
            self.assertLessEqual(fb_timeouts[0], 0.1)
            self.assertTrue(fb_closed)
        finally:
            srv.server_close()

    def test_overload_real_socket_receives_503_json_promptly(self) -> None:
        handler = web.make_tester_handler(
            _FakeGateway(lambda m, p, b: (200, {})),
            web.MockDownstreamStore(),
            {},
            preset_catalog=[],
        )
        srv = web.TesterWebHTTPServer(('127.0.0.1', 0), handler)
        thread = threading.Thread(target=srv.serve_forever, kwargs={'poll_interval': 0.05}, daemon=True)
        thread.start()
        try:
            while srv._conn_sem.acquire(blocking=False):
                pass
            t0 = time.monotonic()
            with socket.create_connection(('127.0.0.1', srv.server_port), timeout=2.0) as sock:
                sock.sendall(b'GET /api/meta HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n')
                chunks = []
                while True:
                    chunk = sock.recv(4096)
                    if not chunk:
                        break
                    chunks.append(chunk)
            elapsed = time.monotonic() - t0
            raw = b''.join(chunks)
            self.assertLess(elapsed, 1.0)
            self.assertIn(b'HTTP/1.1 503 Service Unavailable', raw)
            self.assertIn(b'{"error":"SERVER_OVERLOADED"}', raw)
        finally:
            srv.shutdown()
            srv.server_close()
            thread.join(timeout=3.0)


class IdentityModalUiTests(unittest.TestCase):
    def test_tester_ui_html_contains_identity_modal_and_handlers(self) -> None:
        html = (ROOT / 'huaxia/tester_ui.html').read_text(encoding='utf-8')
        for token in (
            '🪪 本方交易员UIN配置',
            'id="identity-modal"',
            'id="id-traders-tbody"',
            'id="id-bulk-uins"',
            'id="id-save-output"',
            'openIdentityModal',
            'saveIdentityConfig',
            'addIdentityTraderRow',
            'removeIdentityTraderRow',
            'bulkAppendIdentityUins',
            '/api/identity/config',
            'own_traders',
            'treat_active_test_traders_as_own',
            'enable_test_mask_aliases',
            'persist_env',
            '在测交易员',
            'escapeHtml(row.uin',
            'escapeHtml(row.name',
            'escapeHtml(row.note',
        ):
            self.assertIn(token, html, f'tester_ui.html missing {token}')
        # Escape 键必须同步关闭 identity-modal
        self.assertIn("closeModal('identity-modal')", html)
        # 确保 openIdentityModal 内无重复 addEventListener('click')
        m = re.search(r'async function openIdentityModal\(\)[\s\S]{0,1200}?\n    \}', html)
        self.assertIsNotNone(m)
        self.assertNotIn('addEventListener', m.group(0))

    def test_separated_frontend_contains_identity_modal_and_api_methods(self) -> None:
        index_html = (ROOT / 'frontend/index.html').read_text(encoding='utf-8')
        api_js = (ROOT / 'frontend/js/api.js').read_text(encoding='utf-8')
        app_js = (ROOT / 'frontend/js/app.js').read_text(encoding='utf-8')

        for token in (
            '🪪 本方交易员UIN配置',
            'id="identity-modal"',
            'id="id-traders-tbody"',
            'id="id-bulk-uins"',
            'id="id-save-output"',
            'window.hxApp.openIdentityModal()',
            'window.hxApp.saveIdentityConfig()',
            'window.hxApp.addIdentityTraderRow()',
            'window.hxApp.bulkAppendIdentityUins()',
            'treat_active_test_traders_as_own',
            'enable_test_mask_aliases',
            'persist_env',
            '在测交易员',
        ):
            self.assertIn(token, index_html, f'frontend/index.html missing {token}')

        for token in ('getIdentityConfig()', 'updateIdentityConfig(', '/v1/identity/config'):
            self.assertIn(token, api_js, f'frontend/js/api.js missing {token}')

        for token in (
            'async function openIdentityModal()',
            'async function saveIdentityConfig()',
            'own_traders',
            'treat_active_test_traders_as_own',
            'enable_test_mask_aliases',
            'persist_env',
            '在测交易员',
            'escapeHtml(row.uin',
            'escapeHtml(row.name',
            'escapeHtml(row.note',
            "closeModal('identity-modal')",
        ):
            self.assertIn(token, app_js, f'frontend/js/app.js missing {token}')

    @unittest.skipUnless(shutil.which('node'), 'JS syntax & XSS escape check requires node')
    def test_frontend_js_syntax_and_row_html_xss_escaping(self) -> None:
        for js_path in (ROOT / 'frontend/js/api.js', ROOT / 'frontend/js/app.js'):
            proc = subprocess.run(
                ['node', '--check', str(js_path)],
                cwd=ROOT,
                text=True,
                capture_output=True,
                timeout=15,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, f'node --check failed for {js_path}: {proc.stderr}')

        # 验证 buildIdentityTraderRowHtml 对恶意 UIN/姓名/备注做 HTML 转义，零 XSS 注入
        tester_html = (ROOT / 'huaxia/tester_ui.html').read_text(encoding='utf-8')
        m_esc = re.search(r'function escapeHtml\(s\)[\s\S]*?\n    \}', tester_html)
        m_row = re.search(r'function buildIdentityTraderRowHtml\(row = \{\}\)[\s\S]*?\n    \}', tester_html)
        self.assertIsNotNone(m_esc)
        self.assertIsNotNone(m_row)
        js_probe = (
            m_esc.group(0) + '\n' + m_row.group(0) + '\n'
            "const out = buildIdentityTraderRowHtml({"
            "uin: '\" onfocus=\"alert(1)', name: '<script>x()</script>', note: \"'&<>\", is_test: true, enabled: true"
            "});\n"
            "if (out.includes('<script>') || out.includes('\" onfocus=\"')) { process.exit(2); }\n"
            "if (!out.includes('&quot;') || !out.includes('&lt;script&gt;') || !out.includes('&#39;&amp;&lt;&gt;')) { process.exit(3); }\n"
        )
        proc = subprocess.run(
            ['node', '-e', js_probe],
            cwd=ROOT,
            text=True,
            capture_output=True,
            timeout=15,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, f'XSS check failed: {proc.stderr}')


if __name__ == '__main__':
    unittest.main()
