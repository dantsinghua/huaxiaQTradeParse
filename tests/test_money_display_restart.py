"""隔离 SQLite 测试台重建会话时，显示价量来自已存快照。"""
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.msg_receiver_service import SessionEngineHub
from huaxia.persistence import UnifiedRelationalStore


class MoneyDisplayRecovery(TestCase):
    def test_session_reload_preserves_both_sides_and_original_message(self):
        with TemporaryDirectory() as tmp, patch.dict('os.environ', {}, clear=True):
            root = Path(tmp)

            def hub():
                return SessionEngineHub(
                    db_store=UnifiedRelationalStore.from_sqlite(root / 'demo.db'), tester_sandbox=True,
                    engine_mode='dsl', llm_enabled=False, es_service=EsFuzzyService(use_env_credentials=False),
                    journal_path=root / 'journal.jsonl', kafka_bootstrap_servers='',
                )

            def run(h, i, text):
                turn = h.parse_message(dict(
                    domain='money_market', session_id='demo', message_id=f'm{i}',
                    message_time=f'2026-12-15T09:10:0{i}+08:00',
                    role='sent' if i == 1 else 'received', raw_text=text,
                    our_party='我方', counterparty='对方',
                ))
                return turn['ui_view']['money_rows'][0]

            instance = hub()
            try:
                first = '  借7天3000万 1.8% 本方户甲户一号\n'
                self.assertEqual(run(instance, 1, first)['消息内容'], first)
                second = run(instance, 2, '1.9%')
                self.assertEqual(second['我方报价'], 1.8)
                self.assertEqual(second['对方报价'], 1.9)
            finally:
                instance.close()
            instance = hub()
            try:
                for i, raw in enumerate(('量改为5000万', '成交'), 3):
                    row = run(instance, i, raw)
                    self.assertEqual(row['我方报价'], 1.8)
                    self.assertEqual(row['对方报价'], 1.9)
                    self.assertEqual(row['对方报量'], 5000)
                self.assertEqual(row['成交价格'], 1.9)
                self.assertEqual(row['成交量'], 5000)
                self.assertFalse(row['对方户'])
                state = instance.db_store.load_session('money_market', 'demo')
                self.assertNotIn('money_prices_by_date', state['state'])
                self.assertEqual(state['turns'][0]['ui_view']['money_rows'][0]['消息内容'], first)
            finally:
                instance.close()
