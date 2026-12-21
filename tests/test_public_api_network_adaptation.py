"""对外两个接口在 SDP + DMZ nginx 网络条件下的适配：
- 500 不回显异常原文，返回 INTERNAL_ERROR + request_id；
- X-Request-ID 透传/生成/校验，所有响应（含 OPTIONS）都带；
- [ACCESS] 访问日志带 request_id、来源头，不含凭证/查询串；
- 不依赖跨机器时钟：签名时间戳任意偏差、消息 time 远离服务器时间都照常接收。
"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'tests'))

from test_im_public_api import ImHarness, _event  # noqa: E402

API_KEY = 'net-adapt-key'
HEX32 = re.compile(r'[0-9a-f]{32}')


def _access_records(cm) -> list[dict]:
    out = []
    for line in cm.output:
        if '[ACCESS] ' in line:
            out.append(json.loads(line.split('[ACCESS] ', 1)[1]))
    return out


class PublicInternalErrorMaskingTests(unittest.TestCase):
    def setUp(self) -> None:
        env = patch.dict(os.environ, {'MSG_RECEIVER_PUBLIC_ONLY': '1', 'IM_REORDER_WINDOW_MS': '0'})
        env.start()
        self.addCleanup(env.stop)
        self.h = ImHarness(self, api_token=API_KEY)
        self.h.headers = {'Authorization': f'Bearer {API_KEY}'}

    def test_message_500_hides_exception_text_and_returns_request_id(self) -> None:
        secret_detail = 'OperationalError: could not connect to 10.9.8.7:5432 /opt/hx/secret.db'
        with patch.object(self.h.hub, 'receive_im_event', side_effect=RuntimeError(secret_detail)):
            with self.assertLogs('huaxia.msg_receiver', level='ERROR') as cm:
                code, body, hdrs = self.h.call('POST', '/v1/messages', _event('err-1', 1, 0, 'x'), headers={'X-Request-ID': 'nginx-rid-500'})
        self.assertEqual(code, 500)
        self.assertEqual(body, {'error': 'INTERNAL_ERROR', 'retryable': True, 'request_id': 'nginx-rid-500'})
        self.assertEqual(hdrs.get('x-request-id'), 'nginx-rid-500')
        raw = json.dumps(body)
        for leak in ('10.9.8.7', 'secret.db', 'RuntimeError', 'OperationalError'):
            self.assertNotIn(leak, raw)
        joined = '\n'.join(cm.output)
        self.assertIn('request_id=nginx-rid-500', joined)
        self.assertIn('secret.db', joined)  # 详情只在服务端日志

    def test_file_500_hides_exception_text(self) -> None:
        with patch.object(self.h.hub, 'receive_im_file', side_effect=OSError('disk /data/media full')):
            with self.assertLogs('huaxia.msg_receiver', level='ERROR'):
                code, body, hdrs = self.h.call('POST', '/v1/files?name=a.png&type=image', b'\x89PNG....', content_type='image/png')
        self.assertEqual(code, 500)
        self.assertEqual(body['error'], 'INTERNAL_ERROR')
        self.assertTrue(body['retryable'])
        self.assertRegex(body['request_id'], HEX32)
        self.assertEqual(hdrs.get('x-request-id'), body['request_id'])
        self.assertNotIn('/data/media', json.dumps(body))

    def test_business_errors_unchanged(self) -> None:
        code, body, _ = self.h.call('POST', '/v1/messages', {'post_type': 'bogus'})
        self.assertEqual((code, body.get('error')), (422, 'POST_TYPE_INVALID'))
        code, body, _ = self.h.call('POST', '/v1/messages', {'post_type': 'meta_event'}, headers={'Authorization': 'Bearer wrong'})
        self.assertEqual((code, body.get('error')), (401, 'UNAUTHORIZED'))


class RequestIdTests(unittest.TestCase):
    def setUp(self) -> None:
        env = patch.dict(os.environ, {'MSG_RECEIVER_PUBLIC_ONLY': '1', 'IM_REORDER_WINDOW_MS': '0'})
        env.start()
        self.addCleanup(env.stop)
        self.h = ImHarness(self, api_token=API_KEY)
        self.h.headers = {'Authorization': f'Bearer {API_KEY}'}

    def test_upstream_request_id_is_echoed(self) -> None:
        code, _, hdrs = self.h.call('POST', '/v1/messages', {'post_type': 'meta_event'}, headers={'X-Request-ID': '6c6b18e5f6f7ee4edd965939e7e9a3fc'})
        self.assertEqual(code, 200)
        self.assertEqual(hdrs.get('x-request-id'), '6c6b18e5f6f7ee4edd965939e7e9a3fc')

    def test_generated_when_absent_and_unique(self) -> None:
        ids = set()
        for _ in range(3):
            code, _, hdrs = self.h.call('POST', '/v1/messages', {'post_type': 'meta_event'})
            self.assertEqual(code, 200)
            self.assertRegex(hdrs.get('x-request-id') or '', HEX32)
            ids.add(hdrs['x-request-id'])
        self.assertEqual(len(ids), 3)

    def test_unsafe_request_id_is_replaced(self) -> None:
        for bad in ('a b', 'x' * 129, '<script>', 'id;rm'):
            _, _, hdrs = self.h.call('POST', '/v1/messages', {'post_type': 'meta_event'}, headers={'X-Request-ID': bad})
            self.assertRegex(hdrs.get('x-request-id') or '', HEX32, bad)

    def test_error_and_options_responses_carry_request_id(self) -> None:
        code, _, hdrs = self.h.call('POST', '/v1/messages', {'post_type': 'meta_event'}, headers={'Authorization': 'Bearer wrong', 'X-Request-ID': 'r-401'})
        self.assertEqual((code, hdrs.get('x-request-id')), (401, 'r-401'))
        code, _, hdrs = self.h.call('GET', '/healthz', headers={'X-Request-ID': 'r-404'})
        self.assertEqual((code, hdrs.get('x-request-id')), (404, 'r-404'))
        code, _, hdrs = self.h.call('OPTIONS', '/v1/messages', headers={'X-Request-ID': 'r-opt'})
        self.assertEqual((code, hdrs.get('x-request-id')), (204, 'r-opt'))

    def test_single_request_id_header(self) -> None:
        import http.client
        host, port = self.h.server.server_address
        conn = http.client.HTTPConnection(host, port, timeout=10)
        body = json.dumps({'post_type': 'meta_event'}).encode()
        conn.request('POST', '/v1/messages', body=body, headers={'Content-Type': 'application/json', 'Authorization': f'Bearer {API_KEY}', 'X-Request-ID': 'one'})
        resp = conn.getresponse()
        resp.read()
        self.assertEqual(resp.msg.get_all('X-Request-ID'), ['one'])
        conn.close()

    def test_unimplemented_methods_return_json_405_with_request_id(self) -> None:
        for method in ('PUT', 'PATCH'):
            with self.assertLogs('huaxia.msg_receiver', level='INFO') as cm:
                code, body, hdrs = self.h.call(method, '/v1/messages', {'post_type': 'meta_event'}, headers={'X-Request-ID': f'rid-{method}'})
            self.assertEqual(code, 405, method)
            self.assertEqual(body, {'error': 'METHOD_NOT_ALLOWED', 'retryable': False, 'request_id': f'rid-{method}'})
            self.assertEqual(hdrs.get('x-request-id'), f'rid-{method}')
            self.assertTrue(hdrs.get('content-type', '').startswith('application/json'))
            recs = [r for r in _access_records(cm) if r['request_id'] == f'rid-{method}']
            self.assertEqual([(r['method'], r['status']) for r in recs], [(method, 405)])


class AccessLogTests(unittest.TestCase):
    def setUp(self) -> None:
        env = patch.dict(os.environ, {'MSG_RECEIVER_PUBLIC_ONLY': '1', 'IM_REORDER_WINDOW_MS': '0'})
        env.start()
        self.addCleanup(env.stop)
        self.h = ImHarness(self, api_token=API_KEY)
        self.h.headers = {'Authorization': f'Bearer {API_KEY}'}

    def test_message_access_log_fields_and_no_secrets(self) -> None:
        with self.assertLogs('huaxia.msg_receiver', level='INFO') as cm:
            code, _, _ = self.h.call('POST', '/v1/messages', _event('acc-1', 1, 0, '240210 24国开10 2.05/2.03 5000/5000'), headers={
                'X-Request-ID': 'rid-acc-1', 'X-Real-IP': '10.31.10.15', 'X-Forwarded-For': '10.31.10.15', 'X-Huaxia-Collector-Id': 'im:10001'})
        self.assertEqual(code, 200)
        recs = [r for r in _access_records(cm) if r['request_id'] == 'rid-acc-1']
        self.assertEqual(len(recs), 1, cm.output)
        rec = recs[0]
        self.assertEqual((rec['method'], rec['path'], rec['status']), ('POST', '/v1/messages', 200))
        self.assertEqual((rec['x_real_ip'], rec['x_forwarded_for'], rec['collector_id']), ('10.31.10.15', '10.31.10.15', 'im:10001'))
        self.assertGreater(rec['bytes_out'], 0)
        self.assertIsInstance(rec['ms'], (int, float))
        joined = '\n'.join(cm.output)
        self.assertNotIn(API_KEY, joined)
        self.assertNotIn('24国开10', joined)  # 不记请求体

    def test_file_access_log_has_no_query_string(self) -> None:
        with self.assertLogs('huaxia.msg_receiver', level='INFO') as cm:
            self.h.upload(b'%PDF-1.4 test', name='客户机密报价单.pdf', ftype='file', content_type='application/pdf')
        recs = [r for r in _access_records(cm) if r['path'] == '/v1/files']
        self.assertEqual(len(recs), 1, cm.output)
        self.assertEqual(recs[0]['status'], 200)
        joined = '\n'.join(cm.output)
        self.assertNotIn('客户机密报价单', joined)
        self.assertNotIn('%E5', joined)

    def test_internal_routes_not_logged_at_info(self) -> None:
        with self.assertLogs('huaxia.msg_receiver', level='INFO') as cm:
            self.h.call('GET', '/healthz')
            self.h.call('POST', '/v1/messages', {'post_type': 'meta_event'})
        paths = [r['path'] for r in _access_records(cm)]
        self.assertNotIn('/healthz', paths)
        self.assertIn('/v1/messages', paths)


class NoClockDependencyTests(unittest.TestCase):
    """互联网 PC、DMZ、应用服务器时钟不同步：接口不得有跨机器时间比较。"""

    SECRET = 'collector-secret-xyz'

    def setUp(self) -> None:
        env = patch.dict(os.environ, {
            'MSG_RECEIVER_PUBLIC_ONLY': '1', 'IM_REORDER_WINDOW_MS': '0',
            'COLLECTOR_POST_SECRETS_JSON': json.dumps({'im:10001': self.SECRET}),
        })
        env.start()
        self.addCleanup(env.stop)
        self.h = ImHarness(self)

    def _signed(self, body: dict, ts: str) -> tuple[bytes, dict]:
        raw = json.dumps(body, ensure_ascii=False).encode('utf-8')
        sig = 'sha256=' + hmac.new(self.SECRET.encode(), ts.encode() + b'.' + raw, hashlib.sha256).hexdigest()
        return raw, {'X-Huaxia-Timestamp': ts, 'X-Huaxia-Signature': sig, 'X-Huaxia-Collector-Id': 'im:10001'}

    def test_signature_time_window_includes_300_seconds_and_rejects_301(self) -> None:
        from unittest.mock import patch

        # 只固定验签模块的当前时刻，签名计算和本地 HTTP 接收均沿用正式实现。
        now = 1797825600
        with patch('huaxia.integrations.time') as clock:
            clock.time.return_value = now
            for i, ts in enumerate(('1', '946684800', '4102444800', '99999999999')):
                raw, hdrs = self._signed(_event(f'skew-{i}', i + 1, i, f'msg {i}'), ts)
                code, body, _ = self.h.call('POST', '/v1/messages', raw, headers=hdrs, content_type='application/json')
                self.assertEqual(code, 401)
                self.assertEqual(body.get('error'), 'UNAUTHORIZED')

            for i, delta in enumerate((-301, -300, 0, 300, 301), start=5):
                with self.subTest(offset=delta):
                    ts = str(now + delta)
                    raw, hdrs = self._signed(_event(f'skew-{i}', i + 1, i, f'msg {i}'), ts)
                    code, body, _ = self.h.call('POST', '/v1/messages', raw, headers=hdrs, content_type='application/json')
                    if abs(delta) <= 300:
                        self.assertEqual(code, 200)
                        self.assertFalse(body.get('duplicate'))
                    else:
                        self.assertEqual(code, 401)
                        self.assertEqual(body.get('error'), 'UNAUTHORIZED')

    def test_bad_signature_still_rejected(self) -> None:
        raw, hdrs = self._signed(_event('skew-bad', 1, 0, 'x'), '1')
        hdrs['X-Huaxia-Signature'] = 'sha256=' + '0' * 64
        code, body, _ = self.h.call('POST', '/v1/messages', raw, headers=hdrs, content_type='application/json')
        self.assertEqual((code, body.get('error')), (401, 'UNAUTHORIZED'))

    def test_message_time_far_from_server_clock_accepted(self) -> None:
        # 采集端时钟慢 25 年 / 快 70 年：只要在 2000–2100 之间就接收，不与服务器时间比较
        from unittest.mock import patch

        now = 1797825600
        with patch('huaxia.integrations.time') as clock:
            clock.time.return_value = now
            for i, t in enumerate((978307200, 4092599349)):
                with self.subTest(index=i):
                    ev = _event(f'clk-{i}', i + 1, 0, f'clock {i}')
                    ev['time'] = t
                    raw, hdrs = self._signed(ev, '0')
                    code, body, _ = self.h.call('POST', '/v1/messages', raw, headers=hdrs, content_type='application/json')
                    self.assertEqual(code, 401)
                    self.assertEqual(body.get('error'), 'UNAUTHORIZED')
                    raw, hdrs = self._signed(ev, str(now))
                    code, body, _ = self.h.call('POST', '/v1/messages', raw, headers=hdrs, content_type='application/json')
                    self.assertEqual(code, 200)


class ConfigAndNginxTests(unittest.TestCase):
    def test_env_example_reorder_window_for_sdp(self) -> None:
        txt = (ROOT / 'msg_receiver.env.example').read_text(encoding='utf-8')
        self.assertRegex(txt, r'(?m)^IM_REORDER_WINDOW_MS=3000$')

    def test_nginx_conf_hides_upstream_request_id_and_json_errors(self) -> None:
        conf = (ROOT / 'deploy' / 'dmz' / 'nginx' / 'huaxia-msg-receiver-dmz.conf').read_text(encoding='utf-8')
        self.assertIn('proxy_hide_header X-Request-ID;', conf)
        self.assertIn('add_header X-Request-ID  $request_id always;', conf)
        self.assertIn('proxy_set_header X-Huaxia-Verified-Source "";', conf)
        for code in (400, 404, 405, 408, 413, 429, 500, 502, 503, 504):
            self.assertIn(f'error_page {code} @hx_err_{code};', conf)
            self.assertRegex(conf, rf"location @hx_err_{code} \{{[^\n]*\n\s+return {code} '\{{\"error\"")
        self.assertNotRegex(conf, r'X-Huaxia-Timestamp|NTP')


if __name__ == '__main__':
    unittest.main()
