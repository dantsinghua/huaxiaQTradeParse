"""隔离接口验收。仅用合成工作簿、回环测试台和本地工作流替身。"""

import http.client
import io
import json
import threading
import unittest
import urllib.error
from contextlib import contextmanager
from unittest.mock import patch
from zipfile import ZIP_STORED, ZipFile

import openpyxl

from huaxia import context_client
from huaxia.msg_tester_web import (
    MockDownstreamStore,
    ReceiverGatewayClient,
    TesterWebHTTPServer,
    make_tester_handler,
)
from huaxia.tester_batch import BatchService, WorkflowParser
from huaxia.tester_batch_io import HEADERS, MAX_BYTES, import_workbook


def sheet_bytes(*sizes, cols=17, size=0):
    w = openpyxl.Workbook(write_only=True)
    for rows in sizes:
        sheet = w.create_sheet()
        sheet.append([*HEADERS, *['备注'] * (cols - len(HEADERS))])
        for i in range(rows):
            sheet.append(['本方', i + 1, None, f'批次合成{i}', '行情', '123789.IB'])
    stream = io.BytesIO()
    w.save(stream)
    raw = stream.getvalue()
    if not size:
        return raw

    def padded(n):
        out = io.BytesIO(raw)
        with ZipFile(out, 'a') as archive:
            archive.writestr('unused.dat', b'0' * n, compress_type=ZIP_STORED)
        return out.getvalue()

    return padded(size - len(padded(0)))


@contextmanager
def endpoint():
    calls = []

    def parse(payload):
        calls.append(payload['message_id'])
        return [], 'fake'

    service = BatchService(parser_factory=lambda: parse)
    gateway = ReceiverGatewayClient('http://127.0.0.1:1')
    handler = make_tester_handler(gateway, MockDownstreamStore(), {}, preset_catalog=[], batch_service=service)
    server = TesterWebHTTPServer(('127.0.0.1', 0), handler)
    thread = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01}, daemon=True)
    thread.start()

    def upload(path, data):
        client = http.client.HTTPConnection(*server.server_address, timeout=100)
        try:
            client.request('POST', path + '?filename=test.xlsx', data, {'Content-Type': 'application/octet-stream'})
            resp = client.getresponse()
            return resp.status, json.loads(resp.read())
        finally:
            client.close()

    try:
        yield service, upload, calls
    finally:
        server.shutdown()
        server.server_close()
        thread.join(5)


class FileBoundaries(unittest.TestCase):
    def _limits(self, ok, bad, expected):
        with endpoint() as (service, upload, calls):
            status, preview = upload('/api/batch/import', ok)
            self.assertEqual((status, preview['metrics']['total'], len(calls)), (200, expected, 0))
            self.assertGreaterEqual(upload('/api/batch/import', bad)[0], 400)
            normal = service.load('first.xlsx', sheet_bytes(1))
            ident = normal['id']
            service.start(ident)
            job = service.get(ident)
            self.assertTrue(job.finished_event.wait(10))
            target = f'/api/batch/{ident}/labels'
            code, result = upload(target, ok)
            self.assertEqual(code, 200)
            self.assertEqual(result['metrics']['matched'], 1)
            self.assertEqual(result['metrics']['unparsed'], expected - 1)
            self.assertGreaterEqual(upload(target, bad)[0], 400)
            self.assertEqual(job.version, result['version'])
            self.assertEqual(job.snapshot()['metrics'], result['metrics'])
            self.assertEqual(len(calls), 1)

    def test_i07_file_size(self):
        self._limits(sheet_bytes(1, size=MAX_BYTES), sheet_bytes(1, size=MAX_BYTES + 1), 1)

    def test_i08_across_two_sheets(self):
        self._limits(sheet_bytes(25_000, 25_000), sheet_bytes(25_000, 25_001), 50_000)

    def test_i09_nonempty_column_limit(self):
        self._limits(sheet_bytes(1, cols=128), sheet_bytes(1, cols=129), 1)


class WorkflowStateTest(unittest.TestCase):
    def test_real_client_retry_with_server_double_and_previous_successful_state(self):
        client = context_client.DifyContextClient.__new__(context_client.DifyContextClient)
        received = []

        def request(route, payload):
            self.assertEqual(route, '/workflows/run')
            inp = json.loads(payload)['inputs']
            m = json.loads(inp['message_json'])
            n = int(m['step_no'])
            self.assertNotIn('gold', m)
            self.assertNotIn('reason', m)
            self.assertNotIn('123789.IB', str(inp))
            received.append((n, json.loads(inp['state_json']).get('n'), len(json.loads(inp['history_json']))))
            if n == 2 or (n == 3 and sum(row[0] == 3 for row in received) == 1):
                raise urllib.error.URLError('transient')
            return {
                'data': {
                    'status': 'succeeded',
                    'workflow_id': 'pinned',
                    'id': f'run{n}',
                    'outputs': {
                        'result_json': json.dumps({'message_id': m['message_id']}),
                        'state_json': json.dumps({'conversation_id': m['conversation_id'], 'n': n}),
                    },
                }
            }

        client._request = request
        raw = sheet_bytes(3)
        with (
            patch.object(context_client, 'DIFY_MAX_ATTEMPTS', 2),
            patch.object(context_client, '_retry_delay', return_value=0),
        ):
            service = BatchService(parser_factory=lambda: WorkflowParser(client, 'pinned'), allow_dify_fallback=False)
            first = service.load('test.xlsx', raw)
            job = service.get(first['id'])
            service.start(job.id)
            self.assertTrue(job.finished_event.wait(10))
        self.assertEqual(received, [(1, None, 0), (2, 1, 1), (2, 1, 1), (3, 1, 1), (3, 1, 1)])
        self.assertEqual(job.phase, 'completed')
        self.assertEqual((job.finished, job.failed), (2, 1))
        metrics = job.snapshot()['metrics']
        self.assertEqual((metrics['graded'], metrics['failed_details']), (3, 3))
        self.assertEqual([v['state'] for v in job.rows.values()], ['done', 'failed', 'done'])

    def test_wrong_workflow_does_not_advance_session(self):
        class Unrelated:
            def parse(self, payload, **kwargs):
                return {}, {'workflow_id': 'other'}

        service = BatchService(parser_factory=lambda: WorkflowParser(Unrelated(), 'expected'))
        job = service.get(service.load('example.xlsx', sheet_bytes(2))['id'])
        service.start(job.id)
        self.assertTrue(job.finished_event.wait(5))
        self.assertEqual(job.phase, 'failed')
        self.assertFalse(job.results)
        self.assertEqual(job.finished, 0)

    def test_only_explicit_sender_role_or_trader_identifier_defaults_to_sent(self):
        f = io.BytesIO()
        book = openpyxl.Workbook()
        book.active.append(list(HEADERS[:4]))
        for i, sender in enumerate(
            ('我方', '交易员A', '本方', '交易员01', '交易员对接群', '我方交易员的联系人'), 1
        ):
            book.active.append([sender, i, None, '合成'])
        book.save(f)
        _, items = import_workbook('raw.xlsx', f.getvalue())
        self.assertEqual([x['direction'] for x in items], ['sent'] * 4 + ['received'] * 2)
