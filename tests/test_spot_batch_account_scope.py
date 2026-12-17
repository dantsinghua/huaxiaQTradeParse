"""同批、同品种、多父询价的合成回执。改变回执顺序不应改变户名归属。"""

import unittest

from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.spot_bond_context import process_spot_message
from scripts.spot_eval.original import business_rows, projection_context
from scripts.spot_eval.project import inquiry_ids


ACCOUNT = '中诚信托岚序3200号'
NAMES = ('26兰渡二级01', '26云檐二级02', '26五岭二级03', '26沐野二级04', '26竹洲二级05')


class BatchAccountScopeTests(unittest.TestCase):
    def setUp(self):
        self.state = None
        self.builder = SpotBusinessSheetBuilder(fuzzy_service=None)

    def say(self, text, direction='sent'):
        n = (self.state or {}).get('turn_seq', 0) + 1
        msg = {
            'conversation_id': 'synthetic-account-scope',
            'session_id': 'synthetic-account-scope',
            'message_id': f'scope-{n}',
            'message_time': f'2026-12-16 13:30:{n:02d}',
            'message_direction': direction,
            'sender_id': direction,
            'raw_text': text,
        }
        result = process_spot_message(msg, self.state)
        self.state = result['state']
        self.builder.add_message(
            msg, result, state=self.state, session_key=msg['session_id'],
            session_seq=n, session_pair=msg['session_id'], source_kind='合成现券',
        )
        return msg, result

    def assert_pending_for_whole_batch(self, phrase, scope, *, reverse=False):
        tickets = []
        for i, name in enumerate(NAMES):
            asset = f'{916371 + i}.SH {name}'
            price, size = f'2.{22 + 2 * i}', 1100 + 100 * i
            self.say(f'{asset} {price} bid {size}')
            tickets.append(f'{asset} {price} {size} 12.17+0 文岚理财 出给 华夏理财')
        if reverse:
            tickets.reverse()
        _, closed = self.say('\n'.join(tickets), 'received')
        deals = closed['deal_results']
        self.assertEqual(len(deals), len(NAMES))
        self.assertEqual(len({d['source_message_id'] for d in deals}), 1)
        self.assertEqual(len({d['inquiry_id'] for d in deals if d.get('inquiry_id')}), len(NAMES))
        self.assertEqual([i['status'] for i in closed['state']['inquiries']], ['filled'] * len(NAMES))

        msg, result = self.say(phrase)
        self.assertEqual(self.state['inquiries'], closed['state']['inquiries'])
        self.assertEqual(self.state['deals'], closed['state']['deals'])
        self.assertFalse(result['deal_results'])
        self.assertFalse(result['deal_supplements'])
        self.assertFalse(result['amendment_results'])
        self.assertEqual(result['processing_status'], 'needs_clarification')
        analysis = result['message_analysis']
        self.assertEqual(analysis.get('pending_account'), ACCOUNT)
        self.assertEqual(analysis.get('pending_account_scope'), scope)
        self.assertFalse(analysis['target_inquiry_ids'])

        rows = self.builder.finalize()['deal_rows']
        self.assertEqual(len(rows), len(NAMES))
        self.assertTrue(all(not row.get('our_account_raw') for row in rows))
        view, = build_bond_business_rows(result, message=msg)
        self.assertEqual((view['intent_category'], view['our_account_raw']), ('补充', ACCOUNT))
        self.assertFalse(view.get('deal_id') or view.get('inquiry_id'))
        ids = inquiry_ids(result, self.state, msg['session_id'], conversation=msg['conversation_id'])
        context = projection_context(msg, result, self.state, ids)
        exported, = business_rows({'records': [], **context})
        self.assertEqual((exported['intent'], exported['own_account']), ('补充', ACCOUNT))
        self.assertFalse(exported.get('deal_id') or exported.get('inq_id'))

    def test_category_does_not_select_the_last_three_orders(self):
        self.assert_pending_for_whole_batch('二永放' + ACCOUNT, 'category')

    def test_reversed_ticket_order_cannot_change_category_scope(self):
        self.assert_pending_for_whole_batch('二永放' + ACCOUNT, 'category', reverse=True)

    def test_unspecified_remainder_cannot_fall_back_to_the_last_order(self):
        self.assert_pending_for_whole_batch('其余放' + ACCOUNT, 'remainder')

    def test_account_alone_cannot_fall_back_to_the_last_order(self):
        self.assert_pending_for_whole_batch(ACCOUNT, 'single')
