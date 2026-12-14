"""联网测试台黑盒验收。启动原始 CLI，只向随机回环端口提交合成消息。"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from hashlib import sha256
from http.client import HTTPConnection
import hmac
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]
HOST = '127.0.0.1'
CONTROL = {'X-Tester-Live': '1'}


def _request(port, path, body=None, headers=None):
    fields = {'Accept': 'application/json', **(headers or {})}
    if isinstance(body, dict):
        fields['Content-Type'] = 'application/json'
        body = json.dumps(body, ensure_ascii=False).encode()
    with closing(HTTPConnection(HOST, port, timeout=15)) as conn:
        conn.request('GET' if body is None else 'POST', path, body, fields)
        result = conn.getresponse()
        return result.status, json.loads(result.read())


def _stop(process):
    if process.poll() is None:
        process.terminate()
    process.wait(timeout=15)


def _message(mid, seq=1):
    return {
        'post_type': 'message_sent', 'message_type': 'private', 'self_id': 'desk-A',
        'target_id': 'peer-B', 'user_id': 'desk-A', 'message_id': mid,
        'message_seq': seq, 'time': time.time_ns() // 1_000_000,
        'message': '收 24国开10 3000万，收 24国开15 2000万',
    }


def _snapshot(turn):
    # 结果包含原消息及解析正文，断言失败时只显示摘要。
    return sha256(json.dumps(turn, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def _change(state, mode):
    return {
        'mode': mode, 'stream_id': state['stream_id'], 'version': state['version'],
        'operation_id': str(uuid4()),
    }


class LiveTesterAcceptance(unittest.TestCase):
    """各项使用全新独立库。子进程不读取上层环境中的模型、数据库或下游配置。"""

    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix='tester-acceptance-')
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name)
        self.ordinary = self.home / 'ordinary'
        self.api_keys = {name: uuid4().hex for name in ('review', 'ordinary')}
        self.internal_key = uuid4().hex
        self.environment = {
            **{k: os.environ[k] for k in ('PATH', 'SystemRoot', 'WINDIR') if k in os.environ},
            'HOME': str(self.home), 'TMPDIR': str(self.home), 'TMP': str(self.home),
            'TEMP': str(self.home), 'MSG_RECEIVER_PUBLIC_ONLY': '1',
            'MSG_RECEIVER_DATA_DIR': str(self.ordinary),
            'MSG_RECEIVER_LOG_DIR': str(self.home / 'logs'),
            'MSG_TESTER_DATA_DIR': str(self.home / 'tester'),
            'MSG_TESTER_LIVE_COLLECTORS': 'review', 'MSG_TESTER_LIVE_ACCOUNTS': 'desk-A',
            'MSG_TESTER_INTERNAL_KEY': self.internal_key,
            'COLLECTOR_API_KEYS_JSON': json.dumps(self.api_keys),
            'AUTO_BIND_SPOT_DOWNSTREAM': 'true', 'KAFKA_BOOTSTRAP_SERVERS': '',
            'MQ_OUTBOX_RETRY_INTERVAL_S': '0', 'DB_BACKEND': 'sqlite',
            'ENGINE_MODE': 'dsl', 'LLM_ENABLED': '0', 'SPOT_VISION': 'off',
            'IM_REORDER_WINDOW_MS': '650', 'PARSE_WORKERS': '2',
        }

    def start(self):
        # 先分别占住三个随机端口，到对应进程启动前才交还给操作系统。
        with ExitStack() as stack:
            ports = [stack.enter_context(socket.socket()) for _ in range(3)]
            for sock in ports:
                sock.bind((HOST, 0))
            self.public, self.private, self.web = (s.getsockname()[1] for s in ports)
            self.environment['MSG_TESTER_INTERNAL_PORT'] = str(self.private)
            ports[0].close()
            ports[1].close()
            self.receiver = self._spawn('msg_receiver_service', self.public)
            ports[2].close()
            self.tester = self._spawn(
                'msg_tester_web', self.web, '--receiver-url', f'http://{HOST}:{self.private}',
                '--receiver-api-key', self.internal_key,
            )

    def _spawn(self, script, port, *extra):
        proc = subprocess.Popen(
            [sys.executable, '-I', '-S', '-B', '-X', 'utf8', str(ROOT / 'huaxia' / f'{script}.py'),
             '--host', HOST, '--port', str(port), '--env-file', str(self.home / 'absent.env'), *extra],
            cwd=self.home, env=self.environment, stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        self.addCleanup(_stop, proc)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            self.assertIsNone(proc.poll(), f'{script} 提前退出')
            try:
                with socket.create_connection((HOST, port), timeout=.2):
                    return proc
            except OSError:
                time.sleep(.05)
        self.fail(f'{script} 启动超时')

    def state(self):
        code, state = _request(self.web, '/api/live/state')
        self.assertEqual(code, 200, '测试台未连通内部联测接口')
        self.assertIs(state.get('enabled'), True)
        return state

    def switch(self, command, status=200):
        code, result = _request(self.web, '/api/live/mode', command, CONTROL)
        self.assertEqual(code, status)
        return result

    def send(self, message, source='review', path='/v1/messages', status=200):
        headers = {'X-Huaxia-Collector-Id': source, 'X-API-Key': self.api_keys[source]}
        code, result = _request(self.public, path, message, headers)
        self.assertEqual(code, status)
        if status == 200:
            self.assertIs(result['accepted'], True)
        return result

    def events(self, after=0, limit=100):
        code, page = _request(self.web, f'/api/live/events?after={after}&limit={limit}')
        self.assertEqual(code, 200)
        self.assertLessEqual(len(page['events']), limit)
        return page

    def finished(self, *mids):
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            page = self.events()
            latest = {r['message_id']: r for r in page['events']}
            if page['state']['busy'] == 0 and set(mids) <= latest.keys():
                self.assertEqual([latest[m]['status'] for m in mids], ['succeeded'] * len(mids))
                return latest
            time.sleep(.06)
        self.fail('联网消息未按时完成')

    def ordinary_rows(self):
        db = self.ordinary / 'huaxia_parse.sqlite3'
        with closing(sqlite3.connect(db.as_uri() + '?mode=ro', uri=True)) as conn:
            tables = ('hx_sessions', 'hx_messages', 'hx_qidian_messages', 'hx_files',
                      'hx_downstream_outbox', 'hx_mq_outbox')
            return {table: conn.execute(f'SELECT count(*) FROM {table}').fetchone()[0]
                    for table in tables}

    def test_public_paths_stay_public_only_and_health_never_binds_downstream(self):
        self.start()
        for route in ('/healthz', '/v1/tester/live/state', '/v1/tester/live/events'):
            self.assertEqual(_request(self.public, route)[0], 404)
        self.assertEqual(_request(self.public, '/v1/tester/live/mode', {}, CONTROL)[0], 404)
        state = self.state()
        self.assertEqual((state['mode'], state['busy']), ('money_market', 0))
        self.assertIs(state['can_switch'], True)
        for _ in range(2):
            code, health = _request(self.web, '/api/health')
            self.assertEqual((code, health['receiver_http']), (200, 200))
            self.assertIs(health['tester_config']['auto_bind_spot_downstream'], False)
            self.assertFalse(any(health['receiver']['downstream']['endpoints'].values()))
        db = self.ordinary / 'huaxia_parse.sqlite3'
        with closing(sqlite3.connect(db.as_uri() + '?mode=ro', uri=True)) as conn:
            count, = conn.execute(
                "SELECT count(*) FROM hx_runtime_configs WHERE config_key='downstream_endpoints'"
            ).fetchone()
            self.assertEqual(count, 0)


    def test_viewer_can_follow_messages_without_changing_the_channel(self):
        self.environment.update(MSG_TESTER_LIVE_CONTROL_IPS='', MSG_TESTER_LIVE_VIEW_IPS=HOST)
        self.start()
        initial = self.state()
        self.assertIs(initial['can_switch'], False)
        self.assertIs(self.events()['state']['can_switch'], False)
        self.switch(_change(initial, 'spot_bond'), 403)
        self.assertEqual(self.state()['version'], initial['version'])
        self.send(_message('observed'))
        self.assertEqual(self.finished('observed')['observed']['mode'], 'money_market')

    def test_only_new_receipts_follow_manual_mode_even_when_payload_claims_other_market(self):
        self.start()
        first = self.state()
        a = {**_message('A'), 'domain': 'spot_bond', 'target_parser': 'bond_parser',
             'route_decision': {'domain': 'spot_bond', 'target_parser': 'bond_parser'}}
        self.assertEqual(self.send(a)['domain'], 'money_market')
        saved = self.finished('A')['A']
        self.assertEqual((saved['mode'], saved['turn']['domain'], saved['turn']['target_parser']),
                         ('money_market', 'money_market', 'repo_parser'))
        self.assertEqual(self.state()['version'], first['version'])
        self.assertEqual(self.state()['mode'], 'money_market')
        after = self.switch(_change(first, 'spot_bond'))['state']
        self.assertGreater(after['version'], first['version'])
        self.assertEqual(after['mode'], 'spot_bond')
        # 发送时间早于切换的迟到消息，首次登记仍然采用新版本。
        b = {**_message('B', 2), 'time': a['time'] - 1000,
             'domain': 'money_market', 'target_parser': 'repo_parser'}
        self.assertEqual(self.send(b)['domain'], 'spot_bond')
        result = self.finished('A', 'B')
        self.assertEqual(result['A']['id'], saved['id'])
        self.assertEqual(_snapshot(result['A']['turn']), _snapshot(saved['turn']))
        second = result['B']
        self.assertEqual(second['conversation_id'], saved['conversation_id'])
        self.assertNotEqual(second['id'], saved['id'])
        self.assertEqual((second['mode'], second['version']), ('spot_bond', after['version']))
        self.assertEqual(second['turn']['target_parser'], 'bond_parser')
        inquiries = second['turn']['ui_view']['active_inquiries']
        self.assertEqual(len({i['inquiry_id'] for i in inquiries}), 2)
        repeated = self.send(a)
        self.assertIs(repeated['duplicate'], True)
        self.assertEqual(repeated['domain'], 'money_market')
        self.send({**a, 'message': '另一条内容'}, status=409)
        self.assertEqual(_snapshot(self.finished('A', 'B')['A']['turn']), _snapshot(saved['turn']))
        self.assertEqual(self.state()['mode'], 'spot_bond')
        self.assertFalse(any(self.ordinary_rows().values()))

    def test_inflight_blocks_live_mode_not_local_parse_or_local_reset(self):
        self.environment['IM_REORDER_WINDOW_MS'] = '2500'
        self.start()
        start = self.state()
        self.send(_message('A'))
        switch = _change(start, 'spot_bond')
        blocked = self.switch(switch, 409)
        self.assertEqual(blocked['error'], 'MODE_BUSY')
        self.assertGreater(blocked['state']['busy'], 0)
        in_progress = self.events()
        event = in_progress['events'][-1]
        self.assertIn(event['status'], ('queued', 'running'))
        local = {
            'domain': 'money_market', 'session_id': event['session_id'], 'message_id': 'A',
            'message_direction': 'sent', 'our_party': '本地我方', 'counterparty': '本地对方',
            'raw_text': '借7D 5000万',
        }
        code, turn = _request(self.web, '/api/messages/parse', local)
        self.assertEqual((code, turn['domain']), (200, 'money_market'))
        code, body = _request(self.web, '/api/sessions/reset', {
            'domain': local['domain'], 'session_id': local['session_id'],
        })
        self.assertEqual((code, body['reset']), (200, True))
        latest = self.finished('A')
        self.assertEqual(len(latest), 1)
        self.assertEqual(latest['A']['turn']['domain'], 'money_market')
        self.assertEqual(self.state()['mode'], 'money_market')
        self.assertEqual(self.switch(switch, 409)['error'], 'MODE_BUSY')
        self.assertEqual(self.switch(_change(start, 'spot_bond'))['state']['mode'], 'spot_bond')
        later = self.events(in_progress['next_cursor'])['events']
        self.assertTrue(any(x['id'] == event['id'] and x['status'] == 'succeeded' for x in later))
        self.assertFalse(any(self.ordinary_rows().values()))

    def test_same_version_control_race_commits_once_and_replay_does_not_switch_again(self):
        self.start()
        initial = self.state()
        commands = [_change(initial, name) for name in ('es_fuzzy', 'spot_bond')]
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda req: _request(self.web, '/api/live/mode', req, CONTROL),
                                    commands))
        codes = [code for code, _ in results]
        self.assertCountEqual(codes, [200, 409])
        self.assertEqual(results[codes.index(409)][1]['error'], 'MODE_CHANGED')
        command = commands[codes.index(200)]
        current = self.state()
        self.assertEqual((current['mode'], current['version']),
                         (command['mode'], initial['version'] + 1))
        self.switch(command)
        self.assertEqual(self.state()['version'], current['version'])

    def test_parallel_retries_and_cursor_pages_do_not_duplicate_or_lose_messages(self):
        self.start()
        a = _message('A')
        with ThreadPoolExecutor(max_workers=4) as pool:
            replies = list(pool.map(self.send, [a] * 4))
        self.assertEqual(sum(not r['duplicate'] for r in replies), 1)
        self.send(_message('B', 2))
        self.send(_message('C', 3))
        self.finished('A', 'B', 'C')
        cursor = 0
        latest = {}
        for _ in range(40):
            page = self.events(cursor, limit=1)
            for event in page['events']:
                self.assertGreater(event['seq'], cursor)
                self.assertLessEqual(event['seq'], page['next_cursor'])
                latest[event['id']] = event
            if not page['has_more']:
                break
            self.assertGreater(page['next_cursor'], cursor)
            cursor = page['next_cursor']
        else:
            self.fail('增量查询未收敛')
        self.assertEqual(len(latest), 3)
        ordered = sorted(latest.values(), key=lambda r: r['position'])
        self.assertEqual([r['message_id'] for r in ordered], ['A', 'B', 'C'])
        self.assertEqual([r['turn']['turn_no'] for r in ordered], [1, 2, 3])

    def test_unsequenced_messages_use_active_mode_and_es_only_never_enters_business(self):
        self.start()
        self.switch(_change(self.state(), 'es_fuzzy'))
        legacy = _message('legacy')
        del legacy['message_seq']
        self.send(legacy)
        hit = self.finished('legacy')['legacy']
        self.assertEqual(hit['mode'], 'es_fuzzy')
        self.assertIsNone(hit.get('turn'))
        self.assertIsInstance(hit['es_result']['matches'], list)
        self.send({**legacy, 'message_id': 'ignore'}, path='/v1/messages?parse=0')
        skipped = self.events()['events'][-1]
        self.assertEqual((skipped['message_id'], skipped['status']), ('ignore', 'skipped'))
        self.assertIsNone(skipped.get('turn'))
        self.assertIsNone(skipped.get('es_result'))
        self.switch(_change(self.state(), 'spot_bond'))
        same_skipped = self.send({**legacy, 'message_id': 'ignore'})
        self.assertEqual((same_skipped['duplicate'], same_skipped['status']), (True, 'skipped'))
        self.send({**legacy, 'message_id': 'S'})
        actual = self.finished('S')['S']['turn']
        self.assertEqual((actual['target_parser'], actual['turn_no']), ('bond_parser', 1))
        self.assertFalse(any(self.ordinary_rows().values()))

    def test_ordinary_collector_does_not_join_live_channel(self):
        self.start()
        self.state()
        a = {**_message('shared'), 'domain': 'spot_bond'}
        self.assertEqual(self.send(a, source='ordinary')['domain'], 'spot_bond')
        self.assertEqual(self.ordinary_rows()['hx_qidian_messages'], 1)
        self.assertEqual(self.events()['events'], [])
        self.assertEqual(self.send(a)['domain'], 'money_market')
        item = self.finished('shared')['shared']
        self.assertEqual(item['collector_id'], 'review')
        self.assertEqual(self.ordinary_rows()['hx_qidian_messages'], 1)

    def test_unlisted_account_on_test_source_is_not_rerouted_to_ordinary_business(self):
        self.start()
        other = {**_message('other-seat'), 'self_id': 'desk-Z', 'user_id': 'desk-Z'}
        self.send(other, status=403)
        self.assertEqual(self.events()['events'], [])
        self.assertFalse(any(self.ordinary_rows().values()))

    def test_qtrade_message_id_not_transport_sequence_drives_replay_and_direction(self):
        # QTrade c656981 的 webhook.body_for 与事件头。只使用当前用例生成的临时凭据。
        secret = uuid4().hex
        self.environment['MSG_TESTER_QTRADE_SECRETS_JSON'] = json.dumps({'review': secret})
        self.environment['COLLECTOR_API_KEYS_JSON'] = json.dumps({'ordinary': self.api_keys['ordinary']})
        self.start()

        def deliver(frame):
            raw = json.dumps(frame, ensure_ascii=False).encode()
            stamp, nonce = str(int(time.time())), uuid4().hex
            canonical = f'POST\n/v1/messages\n\n{sha256(raw).hexdigest()}\n{stamp}\n{nonce}'
            signature = hmac.new(secret.encode(), canonical.encode(), sha256).hexdigest()
            status, ack = _request(self.public, '/v1/messages', raw, {
                'Content-Type': 'application/json; charset=utf-8',
                'X-QT-Webhook-AppId': 'review', 'X-QT-Webhook-Timestamp': stamp,
                'X-QT-Webhook-Nonce': nonce, 'X-QT-Webhook-Signature': 'v1=' + signature,
            })
            self.assertEqual(status, 200)
            self.assertIs(ack['accepted'], True)
            return ack

        timestamp = '2026-12-15T10:00:01+08:00'
        payload = {
            'id': 'qt-A', 'ext_msg_id': 'ext-A', 'channel': 'qidian', 'account_id': 'desk-A',
            'dir': 'in', 'type': 'text', 'state': 'DELIVERED', 'self': False,
            'session': {'id': 'desk-A:peer-B', 'name': '对方', 'kind': 'private'},
            'sender': {'id': 'peer-B', 'name': '对方'}, 'identity_epoch': 1,
            'text': '再借隔夜3000万', 'ts': timestamp, 'received_at': timestamp, 'media': [],
        }
        envelope = {
            'event': 'message', 'seq': 123, 'ts': timestamp, 'trace_id': 'local-1',
            'account_id': 'desk-A', 'channel': 'qidian', 'payload': payload,
        }
        deliver(envelope)
        a = self.finished('qt-A')['qt-A']
        self.assertEqual((a['message_direction'], a['account_id']), ('received', 'desk-A'))
        self.switch(_change(self.state(), 'spot_bond'))
        replay = deliver({**envelope, 'seq': 124, 'trace_id': 'local-2'})
        self.assertIs(replay['duplicate'], True)
        self.assertEqual(replay['domain'], 'money_market')
        outbound = {**payload, 'id': 'qt-B', 'ext_msg_id': 'ext-B', 'dir': 'out', 'self': True,
                    'sender': {'id': 'desk-A', 'name': '我方'}, 'text': '收 24国开10 3000万'}
        deliver({**envelope, 'seq': 125, 'payload': outbound})
        complete = self.finished('qt-A', 'qt-B')
        b = complete['qt-B']
        self.assertEqual(len(complete), 2)
        self.assertEqual(a['conversation_id'], b['conversation_id'])
        self.assertEqual((b['message_direction'], b['turn']['domain']), ('sent', 'spot_bond'))
        self.assertFalse(any(self.ordinary_rows().values()))

    def test_missing_file_reserves_original_mode_until_upload_and_retry(self):
        self.start()
        initial = self.state()
        contents = b'isolated test attachment'
        checksum = sha256(contents).hexdigest()
        a = _message('missing')
        a['message'] = [{'type': 'text', 'data': {'text': '再借隔夜3000万'}},
                        {'type': 'file', 'data': {'file_id': checksum, 'name': 'note.txt'}}]
        refused = self.send(a, status=424)
        self.assertIs(refused['accepted'], False)
        self.assertEqual(refused['status'], 'atomic_rollback')
        self.assertIs(refused['atomic_rollback'], True)
        self.assertIs(refused['retryable'], True)
        self.assertEqual(refused['action'], 'REUPLOAD_FILE_AND_RESEND_MESSAGE')
        self.assertEqual(refused['error'], 'ATTACHMENT_FILE_VERIFY_FAILED')
        self.assertTrue(refused['failed_files'])
        self.assertEqual(self.state()['busy'], 0)
        self.switch(_change(initial, 'spot_bond'))
        code, uploaded = _request(
            self.public, '/v1/files?name=note.txt&type=file&self_id=desk-A&message_id=missing',
            contents, {'Content-Type': 'application/octet-stream', 'X-Huaxia-Collector-Id': 'review',
                       'X-API-Key': self.api_keys['review']},
        )
        self.assertEqual((code, uploaded['file_id']), (200, checksum))
        self.assertEqual(self.send(a)['domain'], 'money_market')
        restored = self.finished('missing')['missing']
        self.assertEqual((restored['mode'], restored['version']), ('money_market', initial['version']))
        self.assertEqual(self.state()['mode'], 'spot_bond')
        self.assertFalse(any(self.ordinary_rows().values()))

    def test_completed_history_and_current_mode_survive_process_restart(self):
        self.start()
        a = _message('durable')
        self.send(a)
        saved = self.finished('durable')['durable']
        selected = self.switch(_change(self.state(), 'spot_bond'))['state']
        _stop(self.tester)
        _stop(self.receiver)
        self.start()
        current = self.state()
        self.assertEqual((current['mode'], current['version']), ('spot_bond', selected['version']))
        self.assertIs(self.send(a)['duplicate'], True)
        original = self.finished('durable')['durable']
        self.assertEqual(original['id'], saved['id'])
        self.assertEqual(_snapshot(original['turn']), _snapshot(saved['turn']))
        self.assertEqual(self.state()['mode'], 'spot_bond')


if __name__ == '__main__':
    unittest.main()
