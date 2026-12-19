"""隔离回归。只用合成应答和本机回环，不连接外部服务。"""
import hashlib
import http.client
import io
import threading
import time
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import Mock, patch

from huaxia import context_client as dify
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.fuzzy_http import SearchBudget, SearchHandler
from huaxia.msg_parser.config import ParserConfig
from huaxia.msg_parser.llm.executor import FlowCall, FlowExecutor
from huaxia.msg_parser.llm.guard import CircuitBreaker
from huaxia.workflow_wire import pack_workflow_object


def _http_error(code):
    return urllib.error.HTTPError('http://localhost/', code, '', {}, io.BytesIO())


def _output():
    return {'data': {'status': 'succeeded', 'id': '1', 'outputs': {'state_json': '{}', 'result_json': '{}'}}}


class MappingTests(unittest.TestCase):
    def setUp(self):
        self.es = EsFuzzyService(es_base_url='http://localhost', use_env_credentials=False)
        self.es._ensure_remote_index_raw = Mock(return_value='exists')

    def test_retry_on_next_write_after_transient_http_failure(self):
        self.es._es_request = Mock(side_effect=[_http_error(503), {}, {'errors': False}])
        docs = [{'entity_id': '1'}]
        with self.assertRaises(urllib.error.HTTPError):
            self.es._push_docs_to_remote_es(docs)
        self.assertFalse(self.es._additive_mapping_is_done())
        self.es._push_docs_to_remote_es(docs)
        self.assertEqual([c.kwargs['method'] for c in self.es._es_request.call_args_list], ['PUT', 'PUT', 'POST'])

    def test_no_manage_permission_only_checked_once(self):
        self.es._es_request = Mock(side_effect=_http_error(403))
        for _ in range(2):
            self.assertEqual(self.es.ensure_remote_index(), 'exists')
        self.es._es_request.assert_called_once()


@patch.object(dify, 'DIFY_RETRY_BASE_SECONDS', 0)
@patch.object(dify, 'DIFY_MAX_ATTEMPTS', 3)
class RetryTests(unittest.TestCase):
    def test_transient_retries_and_deterministic_failures(self):
        client = dify.DifyContextClient('http://localhost', api_key='local')
        for status in (408, 429, 500, 502, 503, 504):
            with self.subTest(status=status):
                client._request = Mock(side_effect=[_http_error(status), _output()])
                _, evidence = client.parse({})
                self.assertEqual(len(evidence['attempts']), 2)
        for status in (302, 400, 401, 403, 404, 422):
            with self.subTest(status=status):
                client._request = Mock(side_effect=_http_error(status))
                with self.assertRaises(urllib.error.HTTPError):
                    client.parse({})
                client._request.assert_called_once()

    def test_upload_retry_bound_and_single_failure(self):
        raw = b'GIF89a'
        client = dify.DifyContextClient('http://localhost', api_key='local')
        client._request = Mock(side_effect=_http_error(429))
        with self.assertRaises(urllib.error.HTTPError):
            client.upload({'bytes': raw, 'sha256': hashlib.sha256(raw).hexdigest()})
        self.assertEqual(client._request.call_count, 3)
        self.assertEqual(client._circuit_breaker.snapshot()['consecutive_failures'], 1)


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        self.client = dify.DifyContextClient('http://localhost', api_key='local')
        self.response = _output()
        self.out = self.response['data']['outputs']
        self.client._request = Mock(return_value=self.response)

    def test_restore_full_objects_before_return(self):
        result = {'current_results': [{'detail': 'a' * 1024}]}
        state = {'inquiries': [{'detail': 'b' * 1024}]}
        self.out['result_json'] = pack_workflow_object(result, 'result', 256)
        self.out['state_json'] = pack_workflow_object(state, 'state', 256)
        parsed, _ = self.client.parse({})
        self.assertEqual(parsed, dict(result, state=state))

    def test_wrong_archive_kind_cannot_close_probe(self):
        cb = self.client._circuit_breaker
        for _ in range(cb.failure_threshold):
            cb.record_failure(is_transport_failure=True)
        cb._opened_until = time.monotonic() - 0.01
        self.out['state_json'] = pack_workflow_object({'inquiries': [{'detail': 'x' * 1024}]}, 'result', 256)
        with self.assertRaisesRegex(dify.DifyRunError, '^WORKFLOW_ARCHIVE_INVALID$'):
            self.client.parse({})
        self.client._request.assert_called_once()
        self.assertTrue(cb.before_call())

    @patch.object(dify, 'DIFY_MODEL_OUTPUT_RETRIES', 1)
    def test_model_retry_reads_restored_issues(self):
        self.out['result_json'] = pack_workflow_object({'issues': [{'code': 'INVALID_JSON', 'detail': 'x' * 1024}]},
                                                       'result', 256)
        self.client._request.side_effect = [self.response, _output()]
        self.client.parse({})
        self.assertEqual(self.client._request.call_count, 2)


class ProbeTests(unittest.TestCase):
    def setUp(self):
        self.started = threading.Event()
        self.finish = threading.Event()
        self.pool = ThreadPoolExecutor(max_workers=1)
        self.addCleanup(self.pool.shutdown)
        self.addCleanup(self.finish.set)

    def slow(self, *args, **kwargs):
        self.started.set()
        self.assertTrue(self.finish.wait(5))
        return _output()

    def test_delayed_dify_success(self):
        cb = dify.DifyCircuitBreaker(failure_threshold=2)
        client = dify.DifyContextClient('http://localhost', api_key='local', circuit_breaker=cb)
        client._request = self.slow
        pending = self.pool.submit(client.parse, {})
        self.assertTrue(self.started.wait(5))
        for _ in range(2):
            cb.record_failure(is_transport_failure=True)
        cb._opened_until = time.monotonic() - 0.01
        self.assertTrue(cb.before_call())
        self.finish.set()
        pending.result(5)
        with self.assertRaises(dify.DifyCircuitOpenError):
            cb.before_call()
        cb.record_success()
        self.assertFalse(cb.before_call())

    def test_delayed_es_success(self):
        es = EsFuzzyService(es_base_url='http://localhost', use_env_credentials=False, cb_failure_threshold=1)
        cb = es.circuit_breaker
        es.fuzzy_match = self.slow
        pending = self.pool.submit(es.fuzzy_match_cached, {'text': '1'})
        self.assertTrue(self.started.wait(5))
        cb.record_failure()
        cb._opened_until = time.monotonic() - 0.01
        self.assertEqual(cb.try_acquire(), (True, True))
        self.finish.set()
        pending.result(5)
        self.assertTrue(cb.is_open())
        cb.record_success()
        self.assertFalse(cb.is_open())

    def test_delayed_flow_success(self):
        now = [0.0]
        client = Mock(run=self.slow)
        executor = FlowExecutor(ParserConfig(cb_failures=1), {'f': client}, clock=lambda: now[0])
        cb = executor._breakers['f']
        with patch('huaxia.msg_parser.llm.executor.parse_output', return_value=({}, None)):
            pending = self.pool.submit(executor.run_one, FlowCall('f', '1', {}))
            self.assertTrue(self.started.wait(5))
            cb.record_failure()
            now[0] = 31.0
            self.assertEqual(cb.try_acquire(), (True, True))
            self.finish.set()
            self.assertEqual(pending.result(5).status, 'ok')
        self.assertTrue(cb.would_reject())
        cb.record_success()
        self.assertFalse(cb.would_reject())

    def test_stale_probe_cannot_release_or_settle_next_round(self):
        now = [0.0]
        cb = CircuitBreaker(failure_threshold=1, open_seconds=1, half_open_max=2, clock=lambda: now[0])
        ordinary = cb.acquire_permit()
        cb.record_failure()
        now[0] = 1
        old = cb.acquire_permit()
        cb.record_failure(permit=cb.acquire_permit())
        now[0] = 2
        current = cb.acquire_permit()
        other = cb.acquire_permit()
        cb.release_probe(permit=old)
        cb.record_failure(permit=old)
        cb.record_success(permit=old)
        self.assertTrue(cb.would_reject())
        self.assertEqual(cb.state, 'half_open')
        cb.release_probe(permit=current)
        cb.release_probe(permit=current)
        self.assertIsNotNone(cb.acquire_permit())
        self.assertTrue(cb.would_reject())
        cb.record_success(permit=other)
        cb.record_failure(permit=ordinary)
        self.assertEqual(cb.state, 'closed')


class _Reply(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def setup(self):
        super().setup()
        with self.server.activity:
            self.server.opened += 1

    def finish(self):
        try:
            super().finish()
        finally:
            with self.server.activity:
                self.server.ended += 1
                self.server.activity.notify_all()

    def do_GET(self):
        self.send_response(200)
        self.send_header('Content-Length', '2')
        self.end_headers()
        self.wfile.write(b'{}')

    def log_message(self, *args):
        pass


class ConnectionTests(unittest.TestCase):
    def setUp(self):
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), _Reply)
        self.server.activity = threading.Condition()
        self.server.opened = self.server.ended = 0
        thread = threading.Thread(target=self.server.serve_forever, args=(0.02,), daemon=True)
        thread.start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(thread.join, 5)
        self.addCleanup(self.server.shutdown)
        self.url = f'http://127.0.0.1:{self.server.server_port}'

    def _assert_idle(self):
        with self.server.activity:
            self.assertTrue(self.server.activity.wait_for(lambda: self.server.opened == self.server.ended, 3))

    def _short_threads(self, call):
        for _ in range(3):
            with ThreadPoolExecutor(max_workers=4) as workers:
                tasks = [workers.submit(call) for _ in range(4)]
                for task in tasks:
                    task.result(5)
        self._assert_idle()

    def test_dify_reuses_then_closes_on_exit(self):
        client = dify.DifyContextClient(self.url, api_key='local')
        self.addCleanup(client.close)

        def run():
            client._request('/', None)
            client._request('/', None)

        self._short_threads(run)
        self.assertFalse(client._live_conns)
        before = self.server.opened
        run()
        self.assertEqual(self.server.opened, before + 1)
        self.assertEqual(len(client._live_conns), 1)
        client.close()
        self._assert_idle()
        self.assertFalse(client._live_conns)

    def test_es_releases_thread_handlers(self):
        es = EsFuzzyService(es_base_url=self.url, use_env_credentials=False)
        self.addCleanup(es.close)
        self._short_threads(lambda: es._es_request('/'))
        self.assertFalse(es._search_handlers)

    def test_remote_close_and_reopen_in_same_worker(self):
        es = EsFuzzyService(es_base_url=self.url, use_env_credentials=False)
        client = dify.DifyContextClient(self.url, api_key='local')
        with ThreadPoolExecutor(max_workers=1) as worker:
            for _ in range(2):
                worker.submit(es._es_request, '/').result(5)
                worker.submit(client._request, '/', None).result(5)
                self.assertEqual(len(es._search_handlers), 1)
                self.assertEqual(len(client._live_conns), 1)
                es.close()
                client.close()
                self._assert_idle()

    def test_es_origin_change_closes_previous_handler(self):
        es = EsFuzzyService(es_base_url=self.url, use_env_credentials=False)
        self.addCleanup(es.close)
        es._es_request('/')
        es._es_request('/')
        self.assertEqual(self.server.opened, 1)
        es._opener('http://localhost')
        self._assert_idle()
        self.assertEqual(len(es._search_handlers), 1)

    def test_unexpected_request_error_does_not_leave_unpooled_connections(self):
        client = dify.DifyContextClient(self.url, api_key='local')
        handler = SearchHandler()
        self.addCleanup(client.close)
        self.addCleanup(handler.close)
        with patch.object(http.client.HTTPConnection, 'request', side_effect=ValueError):
            with self.assertRaises(ValueError):
                client._request('/', None)
            with self.assertRaises(ValueError):
                handler.http_open(urllib.request.Request(self.url))
        self.assertFalse(client._live_conns)
        self.assertFalse(handler._live_conns)

    def test_shared_handler_releases_thread_connections(self):
        handler = SearchHandler()
        self.addCleanup(handler.close)

        def run():
            req = urllib.request.Request(self.url)
            req.search_budget = SearchBudget(3)
            try:
                with handler.http_open(req) as response:
                    self.assertEqual(response.status, 200)
            finally:
                req.search_budget.close()

        self._short_threads(run)
        self.assertFalse(handler._live_conns)
