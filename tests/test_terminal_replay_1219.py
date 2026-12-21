"""终端消息、回放隔离和版本切换。仅合成数据，真实 Dify 与窗口验收另行留证。"""
from __future__ import annotations

import copy
from datetime import datetime
import io
import json
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from huaxia.corpus_io import decode_uploaded_messages, parse_four_column_text
from huaxia.msg_receiver_service import SessionEngineHub
from huaxia.persistence import UnifiedRelationalStore
from huaxia.spot_bond_context import _extract_new_bond_from_line
from huaxia.terminal_messages import TERMINAL_HEADERS, playback_message
from huaxia.tester_batch import BatchError, BatchJob
from huaxia.tester_batch_export import export_batch
from huaxia.tester_batch_io import import_workbook
from huaxia.tester_live_protocol import normalize_live_message
from huaxia.tester_replay import ReplayChanged, ReplayRegistry, ReplayScope, validate_tester_result


def workbook(*rows, before=False):
    from openpyxl import Workbook

    wb = Workbook()
    ws = wb.create_sheet() if before else wb.active
    ws.append([*TERMINAL_HEADERS, *[f'既有输出{i}' for i in range(57)]])
    for r in rows:
        ws.append([*r, '不要送入流程'])
    f = io.BytesIO()
    wb.save(f)
    return f.getvalue()


def data_row(when, *, actor='本甲', peer='外甲', org='乙机构', word='消息', role='接收'):
    return [role, actor, 'QT用户', peer, '', org, when, word]


class TerminalTests(unittest.TestCase):
    def test_multi_sheet_wide_input_and_zero(self):
        rows = [data_row(datetime(2025, 7, 9, 11), role='发送', word='  两行\n末尾  '),
                data_row('2025-07-09T02:00:00Z', word=0), data_row('2025/7/9 10:00', actor='本乙')]
        for blank_first in (True, False):
            raw = workbook(*rows, before=blank_first)
            messages = decode_uploaded_messages('A.xlsx', raw)
            for domain in ('spot_bond', 'money_market'):
                mode, items = import_workbook('A.xlsx', raw, domain=domain)
                self.assertEqual(mode, 'raw')
                self.assertEqual(messages, [playback_message(x) for x in items])
                self.assertEqual([x['seq'] for x in items], [1, 1, 2])
                self.assertEqual([x['row'] for x in items], [3, 4, 2])
                self.assertEqual([x['raw_text'] for x in messages], ['0', '消息', rows[0][7]])
                self.assertNotIn('不要送入流程', str(messages))

    def test_ambiguous_same_names_require_institution(self):
        raw = workbook(*(data_row('2025-07-09T10:00:00', org=org) for org in ('甲公司', '乙公司', '')))
        with self.assertRaisesRegex(ValueError, '同名会话'):
            import_workbook('A.xlsx', raw)

    def test_time_required_and_preserve_spaces(self):
        head = '\t'.join(TERMINAL_HEADERS)
        with self.assertRaisesRegex(ValueError, '时分'):
            parse_four_column_text(head + '\n' + '\t'.join(data_row('2025/7/9')))
        msg = parse_four_column_text(head + '\n' + '\t'.join(data_row('2025/7/9 00:00', word='  A  ')))[0]
        self.assertEqual(msg['raw_text'], '  A  ')

    def test_message_sent_with_user_id_of_peer(self):
        event = dict(self_id='local', message_type='private', user_id='other', target_id='other',
                     post_type='message_sent', message='测试', message_seq=1, message_id='event-1',
                     time='2025-07-09T10:00:00+08:00')
        result = normalize_live_message(event, collector_id='test')
        self.assertEqual((result['sender_id'], result['message_direction']), ('local', 'sent'))
        self.assertEqual(result['event']['peer_id'], 'other')

    def test_name_then_separate_code_column(self):
        for text in ('7月9日 T+0,25城投01,2522001,', '25城投01,2522001,2000万',
                     '25城投01(2522001)', '25城投01 券码:2522001'):
            with self.subTest(layout=text.count(',')):
                code, _, name, _ = _extract_new_bond_from_line(text)
                self.assertEqual((code, name), ('2522001', '25城投01'))
        for v in ('800000元', 'QT号:1234567', '约定号:1234567', '1.98', '收700000万'):
            self.assertIsNone(_extract_new_bond_from_line('25城投01,' + v)[0])

    def test_post_label_order_repeats_and_mixed_layout(self):
        raw = workbook(*(data_row('2025-07-09T10:00:00', word=v) for v in ['甲', '乙', '乙']))
        job = BatchJob(*import_workbook('A.xlsx', raw))
        job.phase = 'completed'
        for item in job.items:
            job.rows[item['mid']].update(state='done', seconds=0.5)
            job.results[item['mid']] = []
        label = copy.deepcopy(job.items[-1])
        job.attach([label])
        self.assertEqual(list(job.rows), ['m1', 'm2', 'm3'])
        self.assertTrue(job.rows['m2']['label_warning'])
        with self.assertRaisesRegex(BatchError, '同一版本'):
            job.attach([{**label, 'terminal': False}])
        _, recovered = import_workbook('B.xlsx', export_batch(job.export_snapshot()), mode='raw')
        self.assertEqual([playback_message(x) for x in recovered], [playback_message(x) for x in job.items])


class AuthorityTests(unittest.TestCase):
    def setUp(self):
        self.msg = dict(message_id='m1', source_account_id='a', conversation_id='s', session_id='s')
        self.proof = dict(workflow_id='V1', workflow_run_id='R1', workflow_status='succeeded')
        self.state = dict(schema_version='spot-bond-context-1.0', conversation_id='s', source_account_id='a',
                          business_date='2025-07-09', version=1, sources={}, seen_message_ids=['m1'],
                          quotes=[], inquiries=[], deals=[])
        self.result = dict(schema_version=self.state['schema_version'], message_id='m1', state=self.state,
                           business_rows=[])
        self.owner = SimpleNamespace(
            _config_lock=threading.RLock(), _dify_clients={'spot_bond': object()}, llm_enabled=True,
            _workflow_cfg={'spot_bond': {'timeout': 60}}, workflow_revision={'spot_bond': 1, 'money_market': 1},
            _own_identity={'v': 1}, _own_identity_profile=lambda: {'v': 1},
        )

    def test_invalid_or_different_domain_cannot_advance(self):
        validate_tester_result('spot_bond', self.msg, self.result, self.proof)
        for patch in ({'schema_version': 'context-1.0'}, {'conversation_id': 'other'}, {'quotes': 1},
                      {'inquiries': 'bad'}, {'sources': []}, {'version': None}, {'deals': ['bad']}):
            with self.assertRaises(RuntimeError):
                validate_tester_result('spot_bond', self.msg, {**self.result, 'state': {**self.state, **patch}}, self.proof)
        for key in ('workflow_id', 'workflow_run_id'):
            with self.assertRaises(RuntimeError):
                validate_tester_result('spot_bond', self.msg, self.result, {**self.proof, key: ''})

    def test_detect_same_application_republish_and_other_domain_isolation(self):
        scope = ReplayScope('spot_bond', 1, {'v': 1}, object())
        scope.accept(self.proof)
        self.owner.workflow_revision['money_market'] = 2
        scope.check_config(self.owner, 'spot_bond')
        with self.assertRaises(ReplayChanged) as ctx:
            scope.accept(dict(workflow_id='V2', workflow_run_id='R2'))
        self.assertEqual((scope.workflow_id, ctx.exception.workflow_id, ctx.exception.run_id), ('V1', 'V2', 'R2'))
        self.owner._own_identity = {'v': 2}
        with self.assertRaises(ReplayChanged):
            scope.check_config(self.owner, 'spot_bond')

    def test_duplicate_cannot_commit_twice_and_close_waits(self):
        entered, resume = threading.Event(), threading.Event()
        engine = Mock()
        def parse(_):
            entered.set()
            if not resume.wait(timeout=4):
                raise TimeoutError()
            return self.proof
        engine.parse_message.side_effect = parse
        registry = ReplayRegistry(self.owner, lambda: engine)
        _, res = registry.handle(dict(action='begin', domain='spot_bond'))
        payload = dict(action='turn', handle=res['handle'], message=self.msg)
        thread = threading.Thread(target=registry.handle, args=(payload,))
        thread.start()
        try:
            self.assertTrue(entered.wait(timeout=2))
            self.assertEqual(registry.handle(payload), (409, {'error': 'REPLAY_MESSAGE_DUPLICATE'}))
            registry.handle(dict(action='close', handle=res['handle']))
            engine.close.assert_not_called()
        finally:
            resume.set()
            thread.join(timeout=5)
        self.assertFalse(thread.is_alive())
        engine.close.assert_called_once()
        engine.parse_message.assert_called_once()

    def test_restore_published_result_without_new_projection(self):
        trace = {**self.proof, 'fast_path': True, 'workflow_attempts': [self.proof]}
        row = dict(turn_no=1, message_id='m1', message_json=json.dumps(self.msg), ui_view_json='{}',
                   engine_result_json=json.dumps({**self.result, 'business_rows': [{'version': 42}]}),
                   parser_trace_json=json.dumps(trace), execution_engine='dify-http:R1')
        store = object.__new__(UnifiedRelationalStore)
        for domain in ('spot_bond', 'money_market'):
            turn = store._restore_turns(domain, 's', [row], [])[0]
            self.assertEqual((turn['workflow_id'], turn['workflow_run_id'], turn['used_llm']), ('V1', 'R1', False))
            self.assertEqual(turn['business_rows'], [{'version': 42}])
            self.assertEqual(turn['workflow_attempts'], [self.proof])

    def test_failed_config_write_keeps_previous_environment(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'tester.env'
            original = b'# existing\r\nENGINE_MODE=auto\r\n'
            path.write_bytes(original)
            engine = SessionEngineHub(engine_mode='dsl', tester_sandbox=True, env_file_path=path)
            try:
                engine.db_store = Mock()
                engine.db_store.save_config.side_effect = OSError('db unavailable')
                before = copy.deepcopy(engine._workflow_cfg)
                with self.assertRaises(OSError):
                    engine.update_workflows_config({'persist_env': True, 'workflows': {'spot_bond': {'timeout': 333}}})
                self.assertEqual(engine._workflow_cfg, before)
                self.assertEqual(engine.workflow_revision['spot_bond'], 0)
                self.assertEqual(path.read_bytes(), original)
            finally:
                engine.close()


class ActiveProfileTests(unittest.TestCase):
    def test_disabled_test_trader_omitted_from_dispatch_not_admin(self):
        hub = SessionEngineHub(engine_mode='dsl', tester_sandbox=True)
        self.addCleanup(hub.close)
        profile = hub.update_own_identity({
            'own_traders': [
                {'uin': 'trial', 'name': '甲', 'enabled': True, 'is_test': True, 'note': '管理备注'},
                {'uin': 'active', 'name': '乙', 'enabled': True, 'is_test': False},
            ],
            'treat_active_test_traders_as_own': False,
        })
        self.assertEqual(profile['active_trader_count'], 1)
        self.assertEqual(len(profile['own_traders']), 2)
        base = {'domain': 'spot_bond', 'raw_text': '消息', 'sender_id': 'trial', 'role': 'received'}
        msg = hub.normalize_inbound_message(base)[2]
        self.assertEqual(msg['message_direction'], 'received')
        self.assertNotIn('trial', msg['identity_profile']['own_trader_uins'])
        self.assertNotIn('管理备注', str(msg['identity_profile']))
        hub.update_own_identity({'treat_active_test_traders_as_own': True})
        self.assertEqual(hub.normalize_inbound_message(base)[2]['message_direction'], 'sent')
        with self.assertRaisesRegex(ValueError, 'MESSAGE_DIRECTION_INVALID'):
            hub.normalize_inbound_message({**base, 'role': 'unrecognized'})

    def test_identity_write_rollback(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'tester.env'
            path.write_bytes(b'# stored\n')
            hub = SessionEngineHub(engine_mode='dsl', tester_sandbox=True, env_file_path=path)
            try:
                before = hub.own_identity_snapshot()
                hub.db_store = Mock()
                hub.db_store.save_config.side_effect = OSError('storage unavailable')
                with self.assertRaises(OSError):
                    hub.update_own_identity({'own_trader_uins': ['other'], 'persist_env': True})
                self.assertEqual(before, hub.own_identity_snapshot())
                self.assertEqual(path.read_bytes(), b'# stored\n')
            finally:
                hub.close()

    def test_workflow_capability_follows_current_identity_response(self):
        from huaxia.msg_tester_web import ReceiverGatewayClient
        from unittest.mock import MagicMock

        gateway = ReceiverGatewayClient('http://127.0.0.1:1')
        transport = gateway._opener = Mock()
        for active in (False, True, False):
            reply = MagicMock()
            reply.__enter__.return_value = reply
            reply.headers = {'X-Huaxia-Tester-Replay': '1'} if active else {}
            reply.status = 200
            reply.read.return_value = b'{}'
            transport.open.return_value = reply
            gateway.call('GET', '/v1/identity/config')
            self.assertEqual(gateway.supports_replay, active)

    def test_readonly_blocked_first_money_turn_has_no_deal_ledger(self):
        from huaxia.context_engine import initial_state
        msg = {'source_account_id': 'a', 'conversation_id': 's', 'message_id': 'm1',
               'message_time': '2025-07-09T10:00:00+08:00'}
        result = dict(state=initial_state(msg), schema_version='context-1.0', message_id='m1',
                      processing_status='security_blocked', business_rows=[], money_rows=[], money_row_links=[])
        proof = dict(workflow_id='wf', workflow_run_id='run')
        validate_tester_result('money_market', msg, result, proof)
        with self.assertRaises(RuntimeError):
            validate_tester_result('money_market', msg, {**result, 'business_rows': [{}]}, proof)

    def test_closed_dispatcher_finishes_an_accepted_tail(self):
        from huaxia.session_dispatcher import SessionParallelDispatcher

        entered, resume = threading.Event(), threading.Event()
        calls = []
        def handler(msg, state):
            calls.append(msg['message_id'])
            entered.set()
            if not resume.wait(3):
                raise TimeoutError
            return {}, '{}'

        dispatch = SessionParallelDispatcher(handler, max_workers=1)
        base = {'conversation_id': 's', 'source_account_id': 'a'}
        first = dispatch.submit({**base, 'message_id': 'm1'})
        self.assertTrue(entered.wait(3))
        second = dispatch.submit({**base, 'message_id': 'm2'})
        close = threading.Thread(target=dispatch.close)
        close.start()
        try:
            with dispatch._coord_lock:
                self.assertIn('m1', calls)
        finally:
            resume.set()
            close.join(5)
        self.assertFalse(close.is_alive())
        self.assertTrue(first.done() and second.done())
        self.assertEqual(calls, ['m1', 'm2'])
        with self.assertRaisesRegex(RuntimeError, 'CLOSED'):
            dispatch.submit({**base, 'message_id': 'm3'})


class PoolLifecycleTests(unittest.TestCase):
    def test_reader_finishes_its_transaction_when_pool_closes(self):
        import sqlite3
        from concurrent.futures import ThreadPoolExecutor
        from huaxia.persistence import _SQLiteDriver

        ready, finish = threading.Event(), threading.Event()
        with tempfile.TemporaryDirectory() as tmp:
            driver = _SQLiteDriver(Path(tmp) / 'read.sqlite3')

            def read():
                with driver.transaction(write=False) as cur:
                    cur.execute('SELECT 1 AS n')
                    self.assertEqual(cur.fetchone()['n'], 1)
                    ready.set()
                    self.assertTrue(finish.wait(5))
                    cur.execute('SELECT 2 AS n')
                    return cur.fetchone()['n']

            with ThreadPoolExecutor(max_workers=1) as pool:
                ongoing = pool.submit(read)
                try:
                    self.assertTrue(ready.wait(3))
                    driver.close()
                    with self.assertRaises(sqlite3.ProgrammingError):
                        with driver.transaction(write=False):
                            self.fail('closed pool allowed another transaction')
                finally:
                    finish.set()
                self.assertEqual(ongoing.result(3), 2)
            self.assertFalse(driver._reader_conns)
            self.assertTrue(driver._reader_pool.empty())

    def test_mysql_in_use_is_closed_only_after_commit(self):
        from huaxia.persistence import _MySQLDriver

        connection = Mock()
        driver = _MySQLDriver(connection_factory=lambda: connection, legacy_odku_values=False)
        with driver.transaction():
            driver.close()
            connection.close.assert_not_called()
        connection.commit.assert_called_once()
        connection.close.assert_called_once()
        self.assertFalse(driver._all_conns)
        with self.assertRaisesRegex(RuntimeError, 'CLOSED'):
            driver._checkout()

    def test_mysql_failed_begin_discards_lease(self):
        from huaxia.persistence import _MySQLDriver

        connection = Mock()
        connection.begin.side_effect = OSError('failed begin')
        driver = _MySQLDriver(connection_factory=lambda: connection, legacy_odku_values=True)
        try:
            with self.assertRaises(OSError):
                with driver.transaction():
                    self.fail('begin should fail')
            connection.close.assert_called_once()
            self.assertFalse(driver._all_conns)
        finally:
            driver.close()
