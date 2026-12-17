"""两个服务实例操作同一测试库时，同步与异步入口使用相同的会话修订号。"""
import unittest

from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.msg_receiver_service import SessionEngineHub
from huaxia.persistence import StorageConflictError, UnifiedRelationalStore


class SharedSessionRevision(unittest.TestCase):
    def setUp(self):
        self.db = UnifiedRelationalStore.from_sqlite(':memory:')
        self.addCleanup(self.db.close)
        self.a, self.b = [
            SessionEngineHub(db_store=self.db, es_service=EsFuzzyService(sync_dir=None),
                             media_store=object(), llm_enabled=False, start_background_workers=False)
            for _ in range(2)
        ]
        self.addCleanup(self.a.close)
        self.addCleanup(self.b.close)

    @staticmethod
    def send(hub, n):
        return hub.parse_message(dict(domain='money_market', session_id='cross', message_id=str(n),
                                     message_time=f'2026-12-15T13:01:{n:02d}+08:00',
                                     raw_text=f'出{n}D 1000万 1.81'))

    def assert_turns(self, n):
        saved = self.db.load_session('money_market', 'cross')
        self.assertEqual(saved['total_turns'], n)
        self.assertEqual(len(saved['history']), n)
        self.assertEqual([t['turn_no'] for t in saved['turns']], list(range(1, n + 1)))

    def test_alternating_instances_refresh_their_cache(self):
        self.send(self.a, 1)
        self.send(self.b, 2)
        self.send(self.a, 3)
        self.assert_turns(3)

    def test_commit_race_replays_only_the_uncommitted_turn(self):
        self.send(self.a, 1)
        persist = self.db.record_turn_and_outbox

        def compete(**kw):
            self.db.record_turn_and_outbox = persist
            self.send(self.b, 2)
            return persist(**kw)

        self.db.record_turn_and_outbox = compete
        self.send(self.a, 3)
        self.assert_turns(3)

    def test_reset_during_parse_does_not_resurrect_old_state(self):
        self.send(self.a, 1)
        persist = self.db.record_turn_and_outbox

        def reset(**kw):
            self.db.record_turn_and_outbox = persist
            self.b.reset_session('money_market', 'cross')
            return persist(**kw)

        self.db.record_turn_and_outbox = reset
        with self.assertRaises(StorageConflictError):
            self.send(self.a, 2)
        self.assert_turns(0)
        self.send(self.a, 3)
        self.assert_turns(1)

    def test_reset_ends_retry_but_preserves_unclaimed_input(self):
        def put(mid):
            self.db.enqueue_im_message(source_id='test', message_id=mid, domain='money_market',
                                       session_id='cross', immutable_sha256=mid, occurred_at_ms=int(mid),
                                       source_sequence=int(mid), dispatch_payload={'message_id': mid},
                                       available_at_ms=0)

        self.send(self.a, 1)
        put('2')
        put('3')
        first = self.db.claim_next_queued_qidian_message()
        self.db.finish_queued_qidian_message(first, error='injected', retry_base_ms=0)
        self.b.reset_session('money_market', 'cross')
        next_item = self.db.claim_next_queued_qidian_message()
        self.assertEqual(next_item['message_id'], '3')

    def test_slow_owner_can_finish_until_its_token_is_replaced(self):
        from unittest.mock import patch
        self.db.enqueue_im_message(source_id='test', message_id='1', domain='money_market',
                                   session_id='cross', immutable_sha256='1', occurred_at_ms=1,
                                   source_sequence=1, dispatch_payload={'message_id': '1'}, available_at_ms=0)
        with patch('huaxia.persistence.epoch_ms_now', return_value=1):
            claim = self.db.claim_next_queued_qidian_message(lease_ms=5000)
        with patch('huaxia.persistence.epoch_ms_now', return_value=90000):
            self.assertTrue(self.db.finish_queued_qidian_message(claim))
            self.assertIsNone(self.db.claim_next_queued_qidian_message())
