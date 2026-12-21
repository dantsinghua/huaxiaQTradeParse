"""代码评审（wave1-2）Web 跑批 / WS / Excel / 运维脚本修复回归。

覆盖 P1-11、P1-12、P2 3.3（11-16）与 P3（4-6）的可执行断言。
"""
from __future__ import annotations

import contextlib
import http.client
import io
import json
import os
import socket
import ssl
import tempfile
import threading
import time
import unittest
import zipfile
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]


def _item(mid, session, seq, text='你好'):
    return {
        'mid': mid, 'session': session, 'sender': '我方交易员', 'our': '我方交易员', 'peer': '对手',
        'direction': 'sent', 'time': '10:00:00', 'text': text, 'seq': seq, 'sheet': 'S1', 'row': seq + 1,
        'tab': 0, 'gold': [],
    }


class MoneyFallbackAndJobLifecycleTests(unittest.TestCase):
    def test_money_fallback_loads_all_four_entity_types_as_singleton(self):
        from huaxia import tester_batch

        svc = tester_batch.money_local_fuzzy_service()
        self.assertIsNotNone(svc)
        counts = svc.counts_by_type()
        for etype in ('institution', 'bond', 'plan', 'product'):
            self.assertGreater(counts.get(etype, 0), 0, etype)
        self.assertIs(tester_batch.money_local_fuzzy_service(), svc)

        env = {
            'MSG_TESTER_BATCH_MODE': 'dify',
            'MSG_TESTER_MONEY_BATCH_MODE': 'dify',
            'MSG_TESTER_MONEY_BATCH_DIFY_URL': 'http://127.0.0.1:9/v1',
            'MSG_TESTER_MONEY_BATCH_API_KEY': 'app-test',
            'MSG_TESTER_MONEY_BATCH_WORKFLOW_ID': '',
        }
        with mock.patch.dict(os.environ, env):
            for key in ('BUSINESS_ES_MODE', 'BUSINESS_ES_BASE_URL', 'MASTER_DATA_SOURCE_MODE'):
                os.environ.pop(key, None)
            with mock.patch.object(tester_batch, 'money_local_fuzzy_service') as local:
                raw = tester_batch.configured_parser(domain='money_market')
                local.assert_not_called()
            self.assertTrue(raw.fuzzy_service.business_disabled)

            os.environ['BUSINESS_ES_MODE'] = 'configured'
            parser = tester_batch.configured_parser(domain='money_market')
            self.assertIs(parser.fuzzy_service, svc)
            previews = svc.status_snapshot(preview_per_type=1)['previews']
            for kind in ('institution', 'bond', 'plan', 'product'):
                with self.subTest(entity_type=kind):
                    first = previews[kind][0]
                    query = {'text': first['full_name'], 'entity_types': [kind]}
                    found = parser.fuzzy_service.fuzzy_match(query)['matches']
                    self.assertIn(first['code'], [x['code'] for x in found if x['entity_type'] == kind])
                    self.assertFalse(raw.fuzzy_service.fuzzy_match(query)['matches'])
        hits = svc.fuzzy_match({'text': '华夏理财', 'entity_types': ['institution'], 'size': 5})
        self.assertIsInstance(hits.get('matches'), list)

    def _service(self, parser):
        from huaxia.tester_batch import BatchService

        svc = BatchService(parser_factory=lambda: parser, limit=4)
        svc.idle_ttl_seconds = 0.3
        return svc

    def test_long_batch_not_evicted_on_first_read_after_completion(self):
        from huaxia.tester_batch import BatchError, BatchJob

        def slow_parser(msg):
            time.sleep(0.25)
            return [], ''

        svc = self._service(slow_parser)
        job = BatchJob('raw', [_item('m1', 's1', 1), _item('m2', 's1', 2)])
        with svc.lock:
            svc.jobs[job.id] = job
        svc.start(job.id)
        self.assertTrue(job.finished_event.wait(10))
        # 批次总耗时（~0.5s）已超过空闲 TTL（0.3s），完成时刷新 last_access 后首次读取不能 404。
        got = svc.get(job.id)
        self.assertEqual(got.phase, 'completed')
        # 之后真正空闲超过 TTL 仍会被正常淘汰。
        job.last_access -= 1.0
        with self.assertRaises(BatchError) as ctx:
            svc.get(job.id)
        self.assertEqual(ctx.exception.status, 404)

    def test_skipped_after_error_grading_exception_does_not_abort_batch(self):
        from huaxia.tester_batch import BatchJob

        def parser(msg):
            if msg['message_id'].endswith('-m1'):
                raise ValueError('workflow_identity')
            return [], ''

        job = BatchJob('gold', [_item('m1', 's1', 1), _item('m2', 's1', 2), _item('m3', 's2', 3)],
                       halt_session_on_error=True)

        real_grade = job._grade

        def boom(item, gold, records):
            # 只让"前序失败已跳过"分支的评分抛错，正常行照常评分。
            if item['mid'] == 'm2':
                raise RuntimeError('grade exploded')
            return real_grade(item, gold, records)

        job._grade = boom
        svc = self._service(parser)
        with svc.lock:
            svc.jobs[job.id] = job
        svc.start(job.id)
        self.assertTrue(job.finished_event.wait(10))
        self.assertEqual(job.phase, 'completed', job.error)
        self.assertEqual(job.rows['m1']['state'], 'failed')
        self.assertEqual(job.rows['m2']['state'], 'skipped_after_error')
        self.assertEqual(job.rows['m3']['state'], 'done')

    def test_dify_message_secrets_redacted(self):
        from huaxia.tester_batch import _redact_secrets

        out = _redact_secrets('Authorization: Bearer app-AbCdEf123456 key=sk-ZZZZ9999 other app-xy')
        self.assertNotIn('AbCdEf123456', out)
        self.assertNotIn('ZZZZ9999', out)
        self.assertIn('Bearer ***', out)
        self.assertIn('sk-***', out)

    def test_tester_bond_lookup_cache_is_deep_copied(self):
        from huaxia.tester_batch import _TesterBondLookup

        class Gateway:
            calls = 0

            def call(self, method, path, payload):
                Gateway.calls += 1
                return 200, {'matches': [{'entity_id': 'b1', 'name': 'X'}]}

        lookup = _TesterBondLookup(Gateway())
        first = lookup.fuzzy_match({'text': '24国开10'})
        first['matches'][0]['name'] = 'MUTATED'
        second = lookup.fuzzy_match({'text': '24国开10'})
        self.assertEqual(second['matches'][0]['name'], 'X')
        second['matches'].clear()
        self.assertEqual(lookup.fuzzy_match({'text': '24国开10'})['matches'][0]['name'], 'X')
        self.assertEqual(Gateway.calls, 1)


class ExportSemaphoreTests(unittest.TestCase):
    def test_export_sem_released_before_slow_network_write(self):
        from huaxia import msg_tester_web as web
        from huaxia.tester_batch import BatchJob, BatchService

        spot = BatchService(parser_factory=lambda: None)
        job = BatchJob('raw', [_item('m1', 's1', 1)])
        job.phase = 'completed'
        spot.jobs[job.id] = job
        body = b'x' * (12 * 1024 * 1024)

        def fake_export(snap, sink):
            sink.write(body)

        gateway = web.ReceiverGatewayClient('http://127.0.0.1:9')
        handler = web.make_tester_handler(gateway, web.MockDownstreamStore(), {}, preset_catalog=[],
                                          batch_service=spot, money_batch_service=BatchService(domain='money_market'))
        server = web.TesterWebHTTPServer(('127.0.0.1', 0), handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        port = server.server_address[1]
        stalled = []
        with mock.patch.object(web, 'export_batch', fake_export):
            thread.start()
            try:
                path = f'/api/batch/{job.id}/export.xlsx'
                # 两个不读取响应体的慢客户端：旧实现会在网络写阻塞期间一直占着 2 个导出名额。
                for _ in range(2):
                    s = socket.create_connection(('127.0.0.1', port))
                    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
                    s.sendall(f'GET {path} HTTP/1.1\r\nHost: x\r\n\r\n'.encode())
                    stalled.append(s)
                time.sleep(1.0)
                conn = http.client.HTTPConnection('127.0.0.1', port, timeout=20)
                conn.request('GET', path)
                resp = conn.getresponse()
                data = resp.read()
                self.assertEqual(resp.status, 200)
                self.assertTrue(resp.getheader('X-Request-ID'))
                self.assertEqual(len(data), len(body))
                conn.close()
            finally:
                for s in stalled:
                    with contextlib.suppress(OSError):
                        s.close()
                server.shutdown()
                server.server_close()


class GatewayCaTests(unittest.TestCase):
    def test_receiver_gateway_client_uses_http_ca_file(self):
        from huaxia import msg_tester_web as web
        from huaxia.fuzzy_http import SearchHandler

        real = ssl.create_default_context
        calls = []

        def fake(*args, **kwargs):
            calls.append(kwargs.get('cafile'))
            return real()

        with mock.patch.dict(os.environ, {'HTTP_CA_FILE': '/opt/ca/internal.pem'}), \
                mock.patch.object(web.ssl, 'create_default_context', side_effect=fake):
            client = web.ReceiverGatewayClient('https://receiver.internal:18181')
        self.assertEqual(calls, ['/opt/ca/internal.pem'])
        handlers = [h for h in client._opener.handlers if isinstance(h, SearchHandler)]
        self.assertEqual(len(handlers), 1)
        self.assertIs(handlers[0].context, client.ssl_context)
        self.assertIsNotNone(client.ssl_context)


class WebSocketTests(unittest.TestCase):
    def test_ws_read_frame_survives_partial_frame_timeout(self):
        from huaxia.ws_hub import ws_encode_frame, ws_read_frame

        a, b = socket.socketpair()
        self.addCleanup(a.close)
        self.addCleanup(b.close)
        b.settimeout(0.2)
        payload1 = json.dumps({'k': 'v' * 300}).encode()
        payload2 = b'{"second":true}'
        f1 = ws_encode_frame(payload1, mask_key=b'\x01\x02\x03\x04')
        f2 = ws_encode_frame(payload2, mask_key=b'\x05\x06\x07\x08')
        buf = bytearray()
        a.sendall(f1[:3])
        with self.assertRaises(TimeoutError):
            ws_read_frame(b, buffer=buf)
        a.sendall(f1[3:200])
        with self.assertRaises(TimeoutError):
            ws_read_frame(b, buffer=buf)
        a.sendall(f1[200:] + f2)
        self.assertEqual(ws_read_frame(b, buffer=buf), (0x1, payload1))
        self.assertEqual(ws_read_frame(b, buffer=buf), (0x1, payload2))

        # 未传 buffer 时按 socket 自动绑定持久缓冲，API 保持兼容。
        a.sendall(f2[:5])
        with self.assertRaises(TimeoutError):
            ws_read_frame(b)
        a.sendall(f2[5:])
        self.assertEqual(ws_read_frame(b), (0x1, payload2))

    def _serve_once(self, responder):
        srv = socket.socket()
        srv.bind(('127.0.0.1', 0))
        srv.listen(1)
        self.addCleanup(srv.close)
        result = {}

        def run():
            conn, _ = srv.accept()
            conn.settimeout(5)
            with conn:
                data = b''
                while b'\r\n\r\n' not in data:
                    data += conn.recv(4096)
                responder(conn, data, result)

        t = threading.Thread(target=run, daemon=True)
        t.start()
        return srv.getsockname()[1], t, result

    def test_handshake_failure_closes_socket(self):
        from huaxia.ws_hub import SimpleWebSocketClient

        def reject(conn, data, result):
            conn.sendall(b'HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n')
            result['eof'] = conn.recv(10)

        port, t, result = self._serve_once(reject)
        with self.assertRaises(ConnectionError):
            SimpleWebSocketClient(f'ws://127.0.0.1:{port}/v1/mq/ws', timeout_s=5)
        t.join(5)
        self.assertEqual(result.get('eof'), b'')

    def test_close_is_idempotent_and_send_after_close_fails(self):
        from huaxia.ws_hub import SimpleWebSocketClient, compute_ws_accept, ws_encode_text, ws_read_frame

        def accept(conn, data, result):
            key = [ln.split(':', 1)[1].strip() for ln in data.decode().split('\r\n')
                   if ln.lower().startswith('sec-websocket-key')][0]
            conn.sendall(('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n'
                          f'Sec-WebSocket-Accept: {compute_ws_accept(key)}\r\n\r\n').encode())
            conn.sendall(ws_encode_text('{"hello":1}'))
            frames = []
            with contextlib.suppress(OSError, ConnectionError):
                while True:
                    frames.append(ws_read_frame(conn, buffer=result.setdefault('buf', bytearray())))
            result['frames'] = frames

        port, t, result = self._serve_once(accept)
        client = SimpleWebSocketClient(f'ws://127.0.0.1:{port}/v1/mq/ws', timeout_s=5)
        self.assertEqual(client.recv_json(timeout_s=5), {'hello': 1})
        client.send_json({'action': 'ping'})
        client.close()
        client.close()
        self.assertTrue(client.closed)
        with self.assertRaises(ConnectionError):
            client.send_json({'x': 1})
        t.join(5)
        opcodes = [op for op, _ in result.get('frames', [])]
        self.assertEqual(opcodes.count(0x8), 1)
        self.assertIn(0x1, opcodes)


def _xlsx(sheet_xml: bytes, *, rels_target='worksheets/sheet1.xml', sst: bytes | None = None) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, 'w', zipfile.ZIP_DEFLATED) as zf:
        zf.writestr('xl/workbook.xml',
                    '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
                    'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
                    '<sheets><sheet name="S1" sheetId="1" r:id="rId1"/></sheets></workbook>')
        zf.writestr('xl/_rels/workbook.xml.rels',
                    '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
                    f'<Relationship Id="rId1" Type="worksheet" Target="{rels_target}"/></Relationships>')
        if sst is not None:
            zf.writestr('xl/sharedStrings.xml', sst)
        zf.writestr('xl/worksheets/sheet1.xml', sheet_xml)
    return buf.getvalue()


class CorpusIoTests(unittest.TestCase):
    NS = b'xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"'

    def test_node_bomb_rejected_quickly(self):
        from huaxia.corpus_io import MAX_XLSX_XML_NODES, _xlsx_matrix

        bomb = b'<worksheet ' + self.NS + b'><x>' + b'<y/>' * (MAX_XLSX_XML_NODES + 10) + b'</x></worksheet>'
        raw = _xlsx(bomb)
        self.assertLess(len(raw), 1024 * 1024)
        t0 = time.perf_counter()
        with self.assertRaisesRegex(ValueError, 'XLSX_XML_NODE_LIMIT_EXCEEDED'):
            _xlsx_matrix(raw)
        self.assertLess(time.perf_counter() - t0, 15.0)

    def test_shared_strings_node_bomb_rejected(self):
        from huaxia.corpus_io import MAX_XLSX_XML_NODES, _xlsx_matrix

        sst = b'<sst ' + self.NS + b'><si>' + b'<t/>' * (MAX_XLSX_XML_NODES + 10) + b'</si></sst>'
        sheet = b'<worksheet ' + self.NS + b'><sheetData/></worksheet>'
        with self.assertRaisesRegex(ValueError, 'XLSX_XML_NODE_LIMIT_EXCEEDED'):
            _xlsx_matrix(_xlsx(sheet, sst=sst))

    def test_streaming_matrix_reads_cells_and_rejects_bad_target(self):
        from huaxia.corpus_io import _xlsx_matrix, build_template_xlsx_bytes, parse_four_column_xlsx

        sheet = (b'<worksheet ' + self.NS + b'><sheetData>'
                 b'<row r="1"><c r="A1" t="s"><v>0</v></c><c r="B1" t="inlineStr"><is><t>ib</t></is></c></row>'
                 b'<row r="2"><c r="D2"><v>42</v></c></row>'
                 b'</sheetData></worksheet>')
        sst = b'<sst ' + self.NS + b'><si><t>hello</t></si></sst>'
        self.assertEqual(_xlsx_matrix(_xlsx(sheet, sst=sst)), [['hello', 'ib'], ['', '', '', '42']])
        self.assertEqual(len(parse_four_column_xlsx(build_template_xlsx_bytes())), 11)
        with self.assertRaisesRegex(ValueError, 'XLSX_WORKSHEET_TARGET_INVALID'):
            _xlsx_matrix(_xlsx(sheet, rels_target='../../etc/passwd'))

    def test_csv_error_becomes_value_error(self):
        from huaxia.corpus_io import parse_four_column_text

        with self.assertRaises(ValueError):
            parse_four_column_text('我方,a,b,"' + 'x' * 200_000 + '"\n')

    def test_tester_batch_io_shared_workbook_budget(self):
        from huaxia.tester_batch_io import _attach_budget, _chunks

        buf = io.BytesIO()
        with zipfile.ZipFile(buf, 'w', zipfile.ZIP_DEFLATED) as zf:
            zf.writestr('a.xml', b'A' * 60_000)
            zf.writestr('b.xml', b'B' * 60_000)
        with zipfile.ZipFile(buf) as zf:
            _attach_budget(zf, limit=100_000)
            self.assertEqual(sum(len(c) for c in _chunks(zf, 'a.xml', max_bytes=80_000)), 60_000)
            with self.assertRaises(ValueError):
                list(_chunks(zf, 'b.xml', max_bytes=80_000))


class DispatcherEvictionTests(unittest.TestCase):
    def test_evict_session_cleans_all_per_session_dicts(self):
        from huaxia.session_dispatcher import SessionParallelDispatcher

        disp = SessionParallelDispatcher(lambda msg, prev: ({'message_id': msg['message_id']}, '{"n":1}'),
                                         max_workers=2)
        self.addCleanup(disp.close)
        disp.submit({'message_id': 'a1'}, session_key='k1').result(5)
        disp.submit({'message_id': 'a2'}, session_key='k1').result(5)
        disp.submit({'message_id': 'b1'}, session_key='k2').result(5)
        self.assertIn('k1', disp._processed_per_session)
        self.assertTrue(disp.evict_session('k1'))
        for attr in ('_states', '_session_locks', '_session_queues', '_in_flight_per_session',
                     '_faulted_sessions', '_processed_per_session', '_execution_order_per_session'):
            self.assertNotIn('k1', getattr(disp, attr), attr)
        stats = disp.stats()
        self.assertEqual(stats['total_messages'], 3)
        self.assertEqual(stats['total_sessions'], 2)
        self.assertNotIn('k1', stats['messages_per_session'])

    def test_hub_reset_and_lru_evict_dispatcher_sessions(self):
        from huaxia.msg_receiver_service import SessionEngineHub

        hub = SessionEngineHub(max_sessions=16, max_turns_per_session=8, max_qidian_cache=64)
        self.addCleanup(hub.close)
        hub.parse_batch([{'domain': 'spot_bond', 'session_id': 'ev-reset', 'raw_text': '你好'}])
        self.assertIn('spot_bond::ev-reset', hub._dispatcher._processed_per_session)
        hub.reset_session('spot_bond', 'ev-reset')
        self.assertNotIn('spot_bond::ev-reset', hub._dispatcher._processed_per_session)
        self.assertNotIn('spot_bond::ev-reset', hub._dispatcher._session_locks)

        for i in range(18):
            hub.parse_batch([{'domain': 'spot_bond', 'session_id': f'ev-lru-{i}', 'raw_text': '你好'}])
        self.assertNotIn('spot_bond::ev-lru-0', hub._dispatcher._processed_per_session)
        self.assertIn('spot_bond::ev-lru-17', hub._dispatcher._processed_per_session)


class TesterJobsTimeoutTests(unittest.TestCase):
    def test_wait_timeout_parsing_safe_fallback(self):
        from huaxia import tester_jobs

        for raw, expected in (('abc', 900.0), ('nan', 900.0), ('inf', 900.0), ('', 900.0), ('1', 5.0), ('42', 42.0)):
            with mock.patch.dict(os.environ, {'TESTER_JOB_WAIT_TIMEOUT_SECONDS': raw}):
                self.assertEqual(tester_jobs._wait_timeout_seconds(), expected, raw)

    def test_timeout_returns_schema_consistent_504(self):
        from huaxia import tester_jobs

        class Dispatcher:
            def __init__(self):
                self.items = []

            def submit(self, item, session_key=None):
                self.items.append(item)

        class Hub:
            max_workers = 2
            db_store = None
            _max_sessions = 16
            _dispatcher = Dispatcher()

        jobs = tester_jobs.TesterJobs(Hub())
        body = {'domain': 'spot_bond', 'session_id': 's-1', 'message_id': 'm-1', 'raw_text': 'x'}
        with mock.patch.dict(os.environ, {'TESTER_JOB_WAIT_TIMEOUT_SECONDS': 'garbage'}), \
                mock.patch.object(tester_jobs, '_wait_timeout_seconds', return_value=0.05):
            code, out = jobs.submit(body, wait=True)
        self.assertEqual(code, 504)
        self.assertEqual(out['error'], 'PARSE_WAIT_TIMEOUT')
        for k, v in (('domain', 'spot_bond'), ('session_id', 's-1'), ('message_id', 'm-1'),
                     ('status', 'queued'), ('stage', 'queue')):
            self.assertEqual(out[k], v, k)
        self.assertEqual(len(Hub._dispatcher.items), 1)


class ManagerCheckDifyTests(unittest.TestCase):
    def _run(self, web_cfg, rec_cfg=None):
        from deploy.offline_services import manager
        import huaxia.msg_receiver_service as mrs

        probes = []

        class FakeClient:
            def __init__(self, url, key, workflow_name=None, timeout=12, ca_file=None):
                probes.append({'url': url, 'key': key, 'ca': ca_file})

            def probe_info(self):
                return {'actual_workflow_name': 'wf', 'name_matched': True}

        out = io.StringIO()
        with tempfile.NamedTemporaryFile() as marker, \
                mock.patch.object(manager, 'env_file', return_value=Path(marker.name)), \
                mock.patch.object(manager, 'config', side_effect=lambda n: web_cfg if n == 'web' else (rec_cfg or {})), \
                mock.patch.object(manager, 'app_settings', return_value=iter(())), \
                mock.patch.object(manager, 'test_config', return_value={}), \
                mock.patch.object(mrs, 'LiveDify118Client', FakeClient), \
                contextlib.redirect_stdout(out):
            code = manager.check_dify()
        return code, out.getvalue(), probes

    def test_unreadable_key_file_and_missing_url_reported_per_app(self):
        with tempfile.NamedTemporaryFile('wb', suffix='.key', delete=False) as fh:
            fh.write(b'\xff\xfe\xfa\x00bad')
        self.addCleanup(os.unlink, fh.name)
        code, text, probes = self._run({
            'MSG_TESTER_BATCH_DIFY_URL': 'http://dify.local/v1',
            'MSG_TESTER_BATCH_KEY_FILE': fh.name,
            'MSG_TESTER_MONEY_BATCH_API_KEY': 'app-money',
        })
        self.assertEqual(code, 1)
        self.assertIn('batch.spot error=KeyFileUnreadable:UnicodeDecodeError', text)
        self.assertIn('batch.money error=MissingDifyUrl', text)
        self.assertEqual(probes, [])

    def test_batch_probe_uses_only_web_ca(self):
        code, text, probes = self._run(
            {'MSG_TESTER_BATCH_DIFY_URL': 'http://dify.local/v1', 'MSG_TESTER_BATCH_API_KEY': 'app-spot'},
            {'HTTP_CA_FILE': '/receiver/ca.pem'},
        )
        self.assertEqual(code, 0, text)
        self.assertEqual(len(probes), 1)
        self.assertIsNone(probes[0]['ca'])
        code, text, probes = self._run(
            {'MSG_TESTER_BATCH_DIFY_URL': 'http://dify.local/v1', 'MSG_TESTER_BATCH_API_KEY': 'app-spot',
             'HTTP_CA_FILE': '/web/ca.pem'},
            {'HTTP_CA_FILE': '/receiver/ca.pem'},
        )
        self.assertEqual(probes[0]['ca'], '/web/ca.pem')


class FrontendContractTests(unittest.TestCase):
    def test_batch_ui_poll_retry_reset_and_skipped_tone(self):
        html = (ROOT / 'huaxia' / 'tester_batch_ui.html').read_text(encoding='utf-8')
        expire = html[html.index('function expire('):html.index('async function refresh(')]
        self.assertIn('pollRetryCount = 0;', expire)
        recheck = html[html.index('function recheck('):html.index('function expire(')]
        self.assertIn('pollRetryCount = 0;', recheck)
        fresh = html[html.index('if (fresh) {'):html.index("if (action === 'labels')")]
        self.assertIn('pollRetryCount = 0;', fresh)
        self.assertIn("(row.state === 'failed' || row.state === 'skipped_after_error') ? '' : tone", html)
        self.assertIn("skipped_after_error:['已跳过','bad']", html)

    def test_tester_ui_es_mutex_and_step_delay_flag(self):
        html = (ROOT / 'huaxia' / 'tester_ui.html').read_text(encoding='utf-8')
        step = html[html.index('function onStepDelayChange()'):html.index('function togglePlaybackPause()')]
        self.assertIn('window._stepDelayInitialized = true;', step)
        for fn in ('saveEsConnectionConfig', 'syncFromConfiguredDir', 'reloadSampleEsFiles', 'uploadEsSyncFiles'):
            start = html.index(f'async function {fn}()')
            body = html[start:start + 4000]
            self.assertIn('if (!beginEsMutation()) return;', body, fn)
            self.assertIn('endEsMutation();', body, fn)


if __name__ == '__main__':
    unittest.main()
