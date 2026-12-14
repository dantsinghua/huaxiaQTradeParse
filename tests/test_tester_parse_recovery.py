"""测试台任务在接收端重启后的幂等回查。"""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.msg_receiver_service import SessionEngineHub
from huaxia.persistence import UnifiedRelationalStore


class ParseRecovery(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / 'sandbox.sqlite'
        self.hub = self.start()
        self.addCleanup(lambda: self.hub.close())

    def start(self):
        return SessionEngineHub(
            db_store=UnifiedRelationalStore.from_sqlite(self.path),
            engine_mode='dsl', es_service=EsFuzzyService(), llm_enabled=False,
            start_background_workers=False,
        )

    def test_committed_turn_recoverable_without_reprocessing_after_restart(self):
        payload = {'domain': 'spot_bond', 'session_id': 'manual-a', 'message_id': 'sample-1', 'raw_text': '本地校验'}
        code, original = self.hub.tester_jobs.submit(payload, wait=True)
        self.assertEqual(code, 200)
        self.hub.close()
        self.hub = self.start()
        with patch.object(self.hub, 'parse_message', side_effect=AssertionError) as parse:
            code, recovered = self.hub.tester_jobs.status('spot_bond', 'manual-a', 'sample-1')
            self.assertEqual(code, 200)
            self.assertEqual(recovered['turn']['ui_view'], original['ui_view'])
            for name in ('parser', 'route_decision', 'mq_event_id', 'target_parser', 'mq_deliveries'):
                self.assertEqual(recovered['turn'][name], original[name])
            self.assertEqual(self.hub.tester_jobs.submit(payload, wait=True)[0], 200)
            self.assertEqual(self.hub.tester_jobs.submit(dict(payload, raw_text='不同输入'), wait=True)[0], 409)
            parse.assert_not_called()
        self.hub.reset_session('spot_bond', 'manual-a')
        self.assertEqual(self.hub.tester_jobs.status('spot_bond', 'manual-a', 'sample-1')[0], 404)

    def test_cold_conflict_does_not_poison_the_saved_reply(self):
        body = {'domain': 'money_market', 'session_id': 'demo', 'message_id': 'step', 'raw_text': '手工输入'}
        self.assertEqual(self.hub.tester_jobs.submit(body, wait=True)[0], 200)
        self.hub.close()
        self.hub = self.start()
        with patch.object(self.hub, 'parse_message', side_effect=AssertionError) as parse:
            self.assertEqual(self.hub.tester_jobs.submit(dict(body, raw_text='改写'), wait=True)[0], 409)
            self.assertEqual(self.hub.tester_jobs.status('money_market', 'demo', 'step')[0], 200)
            self.assertEqual(self.hub.tester_jobs.submit(body, wait=True)[0], 200)
            parse.assert_not_called()

    def test_post_commit_exception_preserves_parse_and_flags_missing_receipt(self):
        jobs = self.hub.tester_jobs
        for idx, failure in enumerate((OSError(), TimeoutError(), ValueError())):
            key = ('spot_bond', 'late', str(idx))
            body = {'domain': key[0], 'session_id': key[1], 'message_id': key[2], 'raw_text': '本地回读'}
            with patch.object(self.hub.pusher, 'push_for_message', side_effect=failure) as calls:
                code, turn = jobs.submit(body, wait=True)
                self.assertEqual(code, 200)
                self.assertTrue(turn['delivery_unconfirmed'])
                self.assertEqual(jobs.status(*key)[1]['turn']['message']['message_id'], key[2])
                self.assertEqual(jobs.submit(body, wait=True)[0], 200)
                self.assertEqual(calls.call_count, 1)

    def test_reset_error_leaves_epoch_history_and_unknown_task_intact(self):
        jobs = self.hub.tester_jobs
        scope = ('money_market', 'original')
        body = {'domain': scope[0], 'session_id': scope[1], 'message_id': '1', 'raw_text': '本地暂存'}
        self.assertEqual(jobs.submit(body, wait=True)[0], 200)
        epoch = self.hub._sessions[scope]['session_epoch']
        with patch.object(self.hub, 'parse_message', side_effect=TimeoutError()):
            self.assertEqual(jobs.submit(dict(body, message_id='2'), wait=True)[0], 504)
        for purge in (True, False):
            with (
                patch.object(self.hub.db_store, 'reset_session', side_effect=OSError()),
                self.assertRaises(OSError),
            ):
                self.hub.reset_session(*scope, purge=purge)
            current = self.hub.get_session_detail(*scope)
            self.assertEqual((current['turn_count'], self.hub._sessions[scope]['session_epoch']), (1, epoch))
            self.assertEqual(jobs.status(*scope, '2')[0], 504)
