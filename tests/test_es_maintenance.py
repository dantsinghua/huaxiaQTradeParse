"""离线包 ES 检查只访问合成回环计数端点，不使用真实配置。"""
import contextlib
import io
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from deploy.offline_services import manager


class _Counts(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.server.calls.append((self.command, self.path))
        response = {'count': 17 if '?' not in self.path else 11, '_shards': {'failed': 0}}
        if self.server.mode == 'missing':
            self.send_error(404, 'private_marker')
            return
        if self.server.mode == 'partial':
            response['_shards']['failed'] = 1
        data = json.dumps(response).encode()
        self.send_response(206 if self.server.mode == 'incomplete' else 200)
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_POST = do_DELETE = do_PUT = do_GET


class ReadOnlyCheck(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.base = Path(folder.name)
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), _Counts)
        self.server.calls = []
        self.server.mode = 'ok'
        threading.Thread(target=self.server.serve_forever, args=(.02,), daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.url = 'http://127.0.0.1:%d' % self.server.server_port
        self.receiver = self.base / 'msg_receiver.env'

    def check(self, expected):
        before = {p: p.read_bytes() if p.is_file() else None for p in self.base.rglob('*')}
        out = io.StringIO()
        with patch.object(manager, 'BASE', self.base), contextlib.redirect_stdout(out), \
                contextlib.redirect_stderr(out), patch('sys.argv', ['manager.py', 'es-check']):
            self.assertEqual(manager.main(), expected)
        after = {p: p.read_bytes() if p.is_file() else None for p in self.base.rglob('*')}
        self.assertEqual(before, after)
        self.assertNotIn('private_marker', out.getvalue())
        self.assertNotIn(self.url, out.getvalue())
        return out.getvalue()

    def test_status_does_not_create_missing_files_or_indexes(self):
        self.check(3)
        self.receiver.write_text('MSG_TESTER_INTERNAL_PORT=0\n')
        self.check(0)
        self.assertFalse(self.server.calls)
        self.receiver.write_text(f'ES_BASE_URL={self.url}\nES_INDEX=demo\n')
        self.server.mode = 'missing'
        self.assertIn('404', self.check(1))
        self.assertEqual(self.server.calls, [('GET', '/demo/_count')])

    def test_repeated_checks_count_only_and_cover_private_tester_config(self):
        self.receiver.write_text(f'ES_BASE_URL={self.url}\nES_INDEX=demo\nES_API_KEY=private_marker\n'
                                 'MSG_TESTER_INTERNAL_PORT=18185\nMSG_TESTER_DATA_DIR=isolated\n')
        tester = self.base / 'isolated'
        tester.mkdir()
        (tester / 'tester.env').write_text(f'ES_BASE_URL={self.url}\nES_INDEX=other\n')
        for _ in range(2):
            text = self.check(0)
            self.assertIn('17', text)
            self.assertIn('11', text)
        self.assertEqual(self.server.calls, [
            ('GET', '/' + index + '/_count' + query)
            for index in ('demo', 'other', 'demo', 'other') for query in ('', '?q=_exists_%3Aname.gram')
        ])

    def test_partial_count_and_delete_override_are_not_reported_as_healthy(self):
        self.receiver.write_text(f'ES_BASE_URL={self.url}\nES_ALLOW_DELETE=true\n')
        self.check(1)
        self.receiver.write_text(f'ES_BASE_URL={self.url}\n')
        self.server.mode = 'partial'
        self.check(1)
        self.assertTrue(all(method == 'GET' for method, _ in self.server.calls))

    def test_partial_http_or_bad_scope_config_still_checks_the_other_environment(self):
        self.receiver.write_text(f'ES_BASE_URL={self.url}\nES_TIMEOUT_SECONDS=invalid\n'
                                 'MSG_TESTER_INTERNAL_PORT=18185\nMSG_TESTER_DATA_DIR=isolated\n')
        tester = self.base / 'isolated'
        tester.mkdir()
        (tester / 'tester.env').write_text(f'ES_BASE_URL={self.url}\nES_INDEX=other\n')
        output = self.check(1)
        self.assertIn('receiver', output)
        self.assertIn('tester', output)
        self.assertEqual(len(self.server.calls), 2)
        self.server.calls.clear()
        self.receiver.write_text(f'ES_BASE_URL={self.url}\nES_INDEX=demo\n')
        self.server.mode = 'incomplete'
        self.assertIn('206', self.check(1))
        self.assertEqual(self.server.calls, [('GET', '/demo/_count')])
