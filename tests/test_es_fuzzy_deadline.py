"""远程模糊匹配的总时限、故障分类与长代码召回。只访问临时回环服务。"""

import json
import socket
import sqlite3
import threading
import time
import unittest
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

from huaxia import es_sync_fuzzy as fuzzy


def _empty():
    return {'hits': {'hits': []}}


def _requests(body):
    return [json.loads(line) for line in body.splitlines()[1::2]]


class _SlowES(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        rows = _requests(self.rfile.read(int(self.headers['Content-Length'])))
        self.server.seen.append(rows)
        if self.server.phase == 'redirect':
            self.send_response(302)
            self.send_header('Location', '/redirected')
            self.end_headers()
            return
        data = json.dumps({'responses': [_empty() for _ in rows]}).encode()
        head = b'HTTP/1.1 200 OK\r\nContent-Length: %d\r\nConnection: close\r\n\r\n' % len(data)
        try:
            if self.server.phase == 'header':
                self._send_slowly(head)
            else:
                self.wfile.write(head)
            if self.server.phase == 'body':
                self._send_slowly(data)
            else:
                self.wfile.write(data)
        except OSError:
            pass

    def do_GET(self):
        self.server.seen.append([])
        self.send_error(404)

    def _send_slowly(self, raw):
        for i in range(9):
            self.wfile.write(raw[i:i + 1])
            if self.server.stop.wait(.14):
                return
        self.wfile.write(raw[9:])


class RemoteDeadlineTests(unittest.TestCase):
    def setUp(self):
        server = ThreadingHTTPServer(('127.0.0.1', 0), _SlowES)
        server.stop = threading.Event()
        server.seen = []
        server.phase = 'fast'
        self.server = server
        thread = threading.Thread(target=server.serve_forever, args=(.02,), daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.addCleanup(server.stop.set)
        self.service = fuzzy.EsFuzzyService(
            es_base_url='http://127.0.0.1:%d' % server.server_port, use_env_credentials=False,
        )
        self.payload = {'text': '6500001', 'entity_types': ['bond']}

    def _assert_deadline(self, phase):
        self.server.phase = phase
        self.service.es_timeout = .35
        started = time.monotonic()
        with self.assertRaises(TimeoutError):
            self.service.fuzzy_match(self.payload)
        self.assertLess(time.monotonic() - started, .95)
        self.assertEqual(len(self.server.seen), 1)
        self.server.phase = 'fast'
        self.assertEqual(self.service.fuzzy_match(self.payload)['match_count'], 0)

    def test_slow_status_line_cannot_reset_deadline(self):
        self._assert_deadline('header')

    def test_slow_body_cannot_reset_deadline(self):
        self._assert_deadline('body')

    def test_late_dns_cannot_send_after_timeout(self):
        original = socket.getaddrinfo
        release = threading.Event()
        finished = threading.Event()

        def slow(*args):
            release.wait(1.3)
            finished.set()
            return original(*args)

        self.service.es_timeout = .25
        try:
            with patch.object(socket, 'getaddrinfo', slow):
                started = time.monotonic()
                with self.assertRaises(TimeoutError):
                    self.service.fuzzy_match(self.payload)
                self.assertLess(time.monotonic() - started, .9)
        finally:
            release.set()
        self.assertTrue(finished.wait(1))
        self.assertEqual(self.server.seen, [])

    def test_gateway_has_its_own_deadline_and_request_id(self):
        from huaxia.msg_tester_web import ReceiverGatewayClient
        client = ReceiverGatewayClient(self.service.es_base_url)
        client.timeout = .35
        self.server.phase = 'body'
        started = time.monotonic()
        status, detail = client.call('POST', '/v1/entities/fuzzy-match', self.payload)
        self.assertEqual((status, detail['error']), (504, 'RECEIVER_TIMEOUT'))
        self.assertTrue(detail['request_id'])
        self.assertLess(time.monotonic() - started, .95)

    def test_fuzzy_gateway_does_not_follow_redirects_outside_deadline(self):
        from huaxia.msg_tester_web import ReceiverGatewayClient
        self.server.phase = 'redirect'
        client = ReceiverGatewayClient(self.service.es_base_url)
        status, detail = client.call('POST', '/v1/entities/fuzzy-match', self.payload)
        self.assertEqual((status, detail['error']), (502, 'RECEIVER_ERROR'))
        self.assertEqual(len(self.server.seen), 1)

    def test_http_does_not_pay_for_an_unused_ca_bundle(self):
        with patch('ssl.create_default_context', side_effect=AssertionError), \
                patch('ssl._create_default_https_context', side_effect=AssertionError):
            self.assertEqual(self.service.fuzzy_match(self.payload)['match_count'], 0)

    def test_es_also_receives_remaining_budget(self):
        self.service.fuzzy_match(self.payload)
        budgets = [int(b['timeout'].removesuffix('ms')) for batch in self.server.seen for b in batch]
        self.assertTrue(budgets)
        self.assertLessEqual(max(budgets), self.service.es_timeout * 1000)
        self.assertGreater(min(budgets), 0)
        self.assertEqual(budgets, sorted(budgets, reverse=True))

    def test_es_errors_do_not_become_empty_matches(self):
        for row, status in [
            ({'timed_out': True}, 504), ({'status': 408}, 504),
            ({'timed_out': 'false'}, 502),
            ({'status': 429}, 503), ({'error': {'type': 'timeout_exception'}}, 504),
            ({'_shards': {'failed': 1}}, 502), ({'hits': None}, 502),
        ]:
            with self.subTest(status=status):
                reply = {'responses': [{**_empty(), **row}]}
                with patch.object(self.service, '_es_request', return_value=reply) as send:
                    with self.assertRaises(RuntimeError) as caught:
                        self.service.fuzzy_match(self.payload)
                    self.assertEqual(fuzzy.fuzzy_error_response(caught.exception)[0], status)
                    self.assertEqual(send.call_count, 1)

    def test_transport_error_classification_omits_internals(self):
        for exc, status, name in [
            (TimeoutError('sensitive'), 504, 'ES_TIMEOUT'),
            (urllib.error.URLError(TimeoutError('sensitive')), 504, 'ES_TIMEOUT'),
            (urllib.error.HTTPError('', 504, 'sensitive', {}, None), 504, 'ES_TIMEOUT'),
            (urllib.error.HTTPError('', 429, 'sensitive', {}, None), 503, 'ES_BUSY'),
            (ConnectionResetError('sensitive'), 503, 'ES_UNAVAILABLE'),
        ]:
            code, data = fuzzy.fuzzy_error_response(exc)
            self.assertEqual((code, data['error'], data['retryable']), (status, name, True))
            self.assertNotIn('sensitive', json.dumps(data))

    def test_programming_faults_are_neither_bad_input_nor_es_failures(self):
        for exc in [ValueError('sensitive'), json.JSONDecodeError('sensitive', '', 0),
                    RuntimeError('sensitive'), KeyError('sensitive'), TypeError('sensitive'),
                    OSError('sensitive')]:
            code, data = fuzzy.fuzzy_error_response(exc)
            self.assertEqual((code, data['error']), (500, 'FUZZY_INTERNAL_ERROR'))
            self.assertEqual(data['source'], 'matcher')
            self.assertNotIn('sensitive', json.dumps(data))

    def test_proxy_timeouts_are_distinct_from_es_timeouts(self):
        code, data = fuzzy.fuzzy_error_response(TimeoutError(), gateway=True)
        self.assertEqual((code, data['error'], data['source']), (504, 'RECEIVER_TIMEOUT', 'receiver'))
        self.assertTrue(data['request_id'])

    def test_proxy_never_accepts_conflicting_or_malformed_success(self):
        from huaxia.fuzzy_errors import receiver_fuzzy_response
        for response in ({'matches': [], 'error': 'sensitive', 'request_id': 'old'}, {'matches': [None]}):
            code, data = receiver_fuzzy_response(200, response, 'current')
            self.assertEqual((code, data['error'], data['request_id']), (502, 'RECEIVER_INVALID_RESPONSE', 'current'))
            self.assertNotIn('sensitive', json.dumps(data))

    def test_db_direct_fault_is_not_a_search_timeout(self):
        self.service.source_mode = 'db_direct'
        self.service.es_base_url = ''
        for exc, status in [(sqlite3.OperationalError('sensitive'), 503), (TimeoutError(), 504)]:
            with patch.object(self.service.db_source, 'is_configured', return_value=True), \
                    patch.object(self.service.db_source, 'fetch_all_documents', side_effect=exc):
                with self.assertRaises(fuzzy.MasterRefreshError) as caught:
                    self.service.fuzzy_match(self.payload)
                code, data = fuzzy.match_error_response(caught.exception)
                self.assertEqual((code, data['source']), (status, 'master_data'))
                self.assertNotIn('sensitive', json.dumps(data))

    def test_bad_document_is_not_a_scoring_fault_or_a_miss(self):
        for doc in ({'entity_type': 'bond'}, {'entity_type': 'bond', 'entity_id': ['x']},
                    {'entity_type': 'bond', 'entity_id': 'x', 'aliases': [{}]}):
            bad = {'responses': [{'hits': {'hits': [{'_source': doc}]}}]}
            with patch.object(self.service, '_es_request', return_value=bad):
                with self.assertRaises(RuntimeError) as caught:
                    self.service.fuzzy_match(self.payload)
                code, data = fuzzy.fuzzy_error_response(caught.exception)
                self.assertEqual((code, data['reason']), (502, 'ES_INVALID_RESPONSE'))

    def test_malformed_size_is_input_not_program_failure(self):
        for size in ('++5', '²', '5' * 8000):
            with self.assertRaises(fuzzy.MatchInputError) as caught:
                self.service.fuzzy_match({**self.payload, 'size': size})
            self.assertEqual(fuzzy.match_error_response(caught.exception)[0], 422)
        self.assertFalse(self.server.seen)

    def test_db_direct_remote_refresh_keeps_the_upstream_cause(self):
        self.service.source_mode = 'db_direct'
        for failure, status, source in (
            (urllib.error.HTTPError('', 504, 'sensitive', {}, None), 504, 'elasticsearch'),
            (urllib.error.HTTPError('', 403, 'sensitive', {}, None), 502, 'elasticsearch'),
            (urllib.error.URLError(TimeoutError()), 504, 'es_transport'),
            (RuntimeError('ELASTICSEARCH_BULK_PARTIAL_ERROR'), 502, 'elasticsearch'),
            (TypeError('sensitive'), 500, 'matcher'),
        ):
            with patch.object(self.service.db_source, 'is_configured', return_value=True), \
                    patch.object(self.service.db_source, 'fetch_all_documents', return_value={}), \
                    patch.object(self.service, '_push_docs_to_remote_es', side_effect=failure):
                with self.assertRaises((fuzzy.EsResponseError, TypeError)) as caught:
                    self.service.fuzzy_match(self.payload)
                code, data = fuzzy.match_error_response(caught.exception)
                self.assertEqual((code, data['source']), (status, source))
                self.assertNotIn('sensitive', json.dumps(data))

    def test_invalid_bulk_reply_does_not_commit_a_refresh_or_run_a_search(self):
        self.service.source_mode = 'db_direct'
        docs = {'bond': {'synthetic': {'entity_id': 'synthetic', 'entity_type': 'bond'}}}
        for reply in ({}, {'error': {}}, {'errors': 'false'}, {'errors': False, 'error': {}},
                      UnicodeDecodeError('utf-8', b'\xff', 0, 1, 'bad encoding')):
            with self.subTest(kind=type(reply).__name__), \
                    patch.object(self.service.db_source, 'is_configured', return_value=True), \
                    patch.object(self.service.db_source, 'fetch_all_documents', return_value=docs), \
                    patch.object(self.service, 'ensure_remote_index', return_value='exists'), \
                    patch.object(self.service, '_es_request', side_effect=[reply]) as request:
                with self.assertRaises(fuzzy.EsResponseError) as caught:
                    self.service.fuzzy_match(self.payload)
                self.assertEqual(fuzzy.match_error_response(caught.exception)[1]['reason'], 'ES_INVALID_RESPONSE')
                self.assertEqual(self.service._last_db_direct_refresh_ts, 0)
                self.assertEqual(request.call_count, 1)


class NumericCodeBatchTests(unittest.TestCase):
    def setUp(self):
        self.service = fuzzy.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False)
        self.codes = [str(6500000 + i) for i in range(20)]
        self.batches = []

    def _reply(self, path, *, body, **kwargs):
        rows = _requests(body)
        self.batches.append(rows)
        return {'responses': [_empty() for _ in rows]}

    def test_long_numeric_misses_share_contains_lookup(self):
        with patch.object(self.service, '_es_request', self._reply):
            result = self.service.fuzzy_match({'text': ' '.join(self.codes)})
        self.assertEqual(result['matches'], [])
        self.assertLessEqual(len(self.batches), 4)
        self.assertLessEqual(max(map(len, self.batches)), 8)
        self.assertLessEqual(sum(map(len, self.batches)), 24)

    def test_short_prefix_hit_does_not_trigger_lookup_for_seven_other_codes(self):
        short = '702000'

        def reply(path, *, body, **kwargs):
            result = self._reply(path, body=body, **kwargs)
            for query, row in zip(self.batches[-1], result['responses']):
                text = json.dumps(query)
                if short in text and 'regexp' in text:
                    row['hits']['hits'].append({'_id': 'probe'})
                elif short in text and 'wildcard' in text:
                    row['hits']['hits'].append({'_score': 2, '_source': {
                        'entity_id': 'partial', 'entity_type': 'bond', 'code': short + '1',
                    }})
            return result

        with patch.object(self.service, '_es_request', reply):
            result = self.service.fuzzy_match({
                'text': ' '.join([short] + self.codes), 'entity_types': ['bond'],
            })
        self.assertEqual([m['entity_id'] for m in result['matches']], ['partial'])
        self.assertEqual(sum('wildcard' in json.dumps(q) for batch in self.batches for q in batch), 1)

    def test_group_hit_preserves_original_scores_and_offsets(self):
        def reply(path, *, body, **kwargs):
            result = self._reply(path, body=body, **kwargs)
            for query, row in zip(self.batches[-1], result['responses']):
                raw = json.dumps(query)
                if self.codes[2] not in raw:
                    continue
                if 'regexp' in raw:
                    row['hits']['hits'].append({'_id': 'candidate'})
                elif 'wildcard' in raw:
                    row['hits']['hits'].append({'_score': 3.5, '_source': {
                        'entity_type': 'bond', 'code': self.codes[2] + '.IB',
                        'entity_id': 'candidate', 'name': '合成债',
                    }})
            return result

        with patch.object(self.service, '_es_request', reply):
            result = self.service.fuzzy_match({
                'text': ' '.join(self.codes + [self.codes[2]]), 'entity_types': ['bond'],
            })
        self.assertEqual([(m['start'], m['es_score']) for m in result['matches']], [(16, 3.5), (160, 3.5)])


class AbbreviatedNameTests(unittest.TestCase):
    def setUp(self):
        self.service = fuzzy.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False)
        self.payload = {'text': '清岚松月7号', 'size': 10}
        self.calls = []
        self.headers = []
        self.name = '示例机构清岚松月7号证券投资计划'
        self.probe = {'_source': {'name': self.name}, 'fields': {'name.keyword': [self.name]}}
        self.probe_rows = [self.probe]
        self.grams = False

    def _reply(self, path, *, body, **kwargs):
        queries = _requests(body)
        self.headers.extend(json.loads(line) for line in body.splitlines()[::2])
        self.calls.append(queries)
        results = []
        for query in queries:
            raw = json.dumps(query)
            result = _empty()
            if 'regexp' in raw:
                result['hits']['hits'] = self.probe_rows
            elif self.grams and 'hx_gram' in raw:
                result['hits']['hits'] = [{'matched_queries': ['hx_gram']}]
            elif '"plan"' in raw and ('constant_score' in raw or 'name.gram' in raw):
                result['hits']['hits'] = [{'_source': {'entity_type': 'plan', 'entity_id': 'id1',
                                                      'name': self.name}, '_score': 4.0}]
            results.append(result)
        return {'responses': results}

    def _match(self):
        with patch.object(self.service, '_es_request', self._reply):
            return self.service.fuzzy_match(self.payload)

    def test_legacy_sparse_candidates_avoid_repeated_leading_wildcards(self):
        found = self._match()
        self.assertEqual([(h['entity_id'], h['es_score']) for h in found['matches']], [('id1', 4.0)])
        self.assertLessEqual(len(self.calls), 3)
        self.assertLessEqual(max(map(len, self.calls)), 8)
        self.assertEqual(json.dumps(self.calls).count('"regexp"'), 3)
        self.assertNotIn('"value": "*', json.dumps(self.calls))

    def test_only_the_legacy_name_probe_requests_shard_caching(self):
        self._match()
        pairs = list(zip(self.headers, (q for batch in self.calls for q in batch), strict=True))
        cached = [q for header, q in pairs if header.get('request_cache')]
        self.assertEqual(len(cached), 1)
        self.assertIn('regexp', json.dumps(cached[0]))
        self.assertLessEqual(int(cached[0]['timeout'][:-2]), self.service.es_timeout * 1000)

    def test_gram_index_combines_single_name_recall_with_second_round(self):
        self.grams = True
        self.assertEqual(self._match()['match_count'], 1)
        self.assertEqual(len(self.calls), 2)
        self.assertNotIn('"regexp"', json.dumps(self.calls))

    def test_early_gram_fault_only_matters_when_prefix_does_not_resolve_the_name(self):
        for error in ({'timed_out': True}, {'status': 429}):
            for covered in (True, False):
                def reply(path, *, body, **kwargs):
                    result = self._reply(path, body=body, **kwargs)
                    for query, row in zip(self.calls[-1], result['responses']):
                        raw = json.dumps(query)
                        if 'hx_gram' in raw:
                            row.update(error)
                        elif covered and '"plan"' in raw and 'multi_match' in raw:
                            row['hits']['hits'] = [{'_source': {'entity_type': 'plan',
                                                  'entity_id': 'primary', 'name': self.name}}]
                    return result

                self.calls.clear()
                with patch.object(self.service, '_es_request', reply):
                    if covered:
                        self.assertEqual(self.service.fuzzy_match(self.payload)['match_count'], 1)
                    else:
                        with self.assertRaises(fuzzy.EsResponseError) as caught:
                            self.service.fuzzy_match(self.payload)
                        self.assertEqual(fuzzy.match_error_response(caught.exception)[0],
                                         504 if error.get('timed_out') else 503)
                self.assertEqual(len(self.calls), 2)

    def test_known_index_refresh_between_requests_restores_full_search(self):
        def reply(path, *, body, **kwargs):
            result = self._reply(path, body=body, **kwargs)
            if 'regexp' in json.dumps(self.calls[-1]):
                self.service._last_remote_sync_status = {'mode': 'es_http_bulk'}
            return result

        with patch.object(self.service, '_es_request', reply):
            self.service.fuzzy_match(self.payload)
        self.assertIn('"value": "*', json.dumps(self.calls[-1]))

    def test_partial_write_also_invalidates_a_pending_name_probe(self):
        def reply(path, *, body, **kwargs):
            if path.startswith('/_bulk'):
                return {'errors': True}
            result = self._reply(path, body=body, **kwargs)
            if 'regexp' in json.dumps(self.calls[-1]):
                with self.assertRaises(RuntimeError):
                    self.service._push_docs_to_remote_es([{'entity_id': 'synthetic'}])
            return result

        with patch.object(self.service, '_es_request', reply), \
                patch.object(self.service, 'ensure_remote_index', return_value='exists'):
            self.service.fuzzy_match(self.payload)
        self.assertIn('"value": "*', json.dumps(self.calls[-1]))
        self.calls.clear()
        self._match()
        self.assertNotIn('"value": "*', json.dumps(self.calls[-1]))

    def test_legacy_window_or_missing_fields_restore_original_search(self):
        for rows in [[], [self.probe] * 128, [{'_source': {'name': self.name}}]]:
            self.calls.clear()
            self.probe_rows = rows
            self._match()
            self.assertIn('"value": "*', json.dumps(self.calls[-1]))
            self.assertNotIn('"constant_score"', json.dumps(self.calls[-1]))

    def test_legacy_count_must_agree_with_returned_window(self):
        for total in ({'relation': 'eq', 'value': 2}, {'relation': 'gte', 'value': 1}):
            def reply(path, *, body, **kwargs):
                result = self._reply(path, body=body, **kwargs)
                for query, row in zip(self.calls[-1], result['responses']):
                    if 'regexp' in json.dumps(query):
                        row['hits']['total'] = total
                return result

            with patch.object(self.service, '_es_request', reply):
                self.service.fuzzy_match(self.payload)
            self.assertIn('"value": "*', json.dumps(self.calls[-1]))


class BatchFailureTests(unittest.TestCase):
    def test_both_batch_modes_report_the_source_without_caching_a_failure(self):
        from huaxia.tester_batch import _MoneyLookup, _TesterBondLookup
        for cls in (_MoneyLookup, _TesterBondLookup):
            for code, reason, label in [
                (504, 'ES_TIMEOUT', '超时'), (502, 'ES_QUERY_FAILED', 'ES 接口报错'),
                (500, 'FUZZY_INTERNAL_ERROR', '程序异常'), (504, 'RECEIVER_TIMEOUT', '转发超时'),
            ]:
                with self.subTest(lookup=cls.__name__, error=reason):
                    gateway = unittest.mock.Mock()
                    gateway.call.side_effect = [(code, {'error': reason, 'request_id': 'req42'}),
                                                (200, {'matches': []})]
                    lookup = cls(gateway)
                    query = {'text': '6500001', 'entity_types': ['bond']}
                    self.assertEqual(lookup.fuzzy_match(query)['matches'], [])
                    self.assertTrue(lookup.unavailable)
                    self.assertIn(label, lookup.match_warning)
                    self.assertIn('req42', lookup.match_warning)
                    self.assertEqual(lookup.fuzzy_match(query)['matches'], [])
                    self.assertEqual(lookup.fuzzy_match(query)['matches'], [])
                    self.assertEqual(gateway.call.call_count, 2)
