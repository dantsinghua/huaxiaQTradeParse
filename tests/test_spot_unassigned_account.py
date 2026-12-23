"""仅用合成消息验证独立户名的归属、账户分配和最终展示。"""

import unittest

from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.spot_bond_context import process_spot_message
from scripts.spot_eval.original import business_rows, projection_context
from scripts.spot_eval.project import convert, inquiry_ids


ASSET = '926761.SH 26洲羽01'
ORDER = f'{ASSET} 2.47 bid 4400'
OTHER_ORDER = '926762.SH 26新澜02 2.47 bid 4400'
BOOK = f'2.2Y {ASSET} 2.51/2.43 3600/4600 中债2.45'
ACCOUNT = '中诚信托岚序3200号'
SECOND = '建信信托青层71号'


def ticket(amount):
    return f'{ASSET} 2.47 {amount} 12.17+0 文岚理财 出给 华夏理财'


class AccountTests(unittest.TestCase):
    def setUp(self):
        self.state = None
        self.sheets = SpotBusinessSheetBuilder(fuzzy_service=None)

    def say(self, text, direction='sent', **reference):
        step = (self.state or {}).get('turn_seq', 0) + 1
        msg = {
            'message_id': f'account-{step}',
            'sender_id': direction,
            'conversation_id': 'synthetic-account',
            'session_id': 'synthetic-account',
            'message_direction': direction,
            'message_time': f'2026-12-16 14:24:{step:02d}',
            'raw_text': text,
            **reference,
        }
        result = process_spot_message(msg, self.state)
        self.state = result['state']
        self.sheets.add_message(
            msg, result, state=self.state, session_key=msg['session_id'],
            session_seq=step, session_pair=msg['session_id'], source_kind='合成现券',
        )
        return result

    def assert_pending(self, result, account=ACCOUNT):
        self.assertEqual(result['processing_status'], 'needs_clarification')
        self.assertEqual(result['message_analysis'].get('pending_account'), account)
        self.assertFalse(result['message_analysis']['target_inquiry_ids'])
        self.assertFalse(result['message_analysis']['llm_patch_allowed'])
        for key in ('deal_results', 'deal_supplements', 'amendment_results', 'quote_results'):
            self.assertFalse(result.get(key))
        msg = self.state['sources'][result['message_id']].copy()
        msg.update(session_id='synthetic-account', conversation_id='synthetic-account')
        row, = build_bond_business_rows(result, message=msg)
        self.assertEqual((row['intent_category'], row.get('our_account_raw')), ('补充', account))
        self.assertIn('待核', row['risk_flags_text'])
        self.assertFalse(row.get('inquiry_id') or row.get('deal_id'))

        tables = self.sheets.finalize()
        ids = inquiry_ids(result, self.state, msg['session_id'], conversation=msg['conversation_id'])
        event = projection_context(msg, result, self.state, ids)
        event['records'] = [
            convert(record, category)
            for key, category in (('quote_rows', '行情'), ('inquiry_rows', '询价'), ('deal_rows', '成交'))
            for record in tables[key] if record['message_id'] == result['message_id']
        ]
        exported, = business_rows(event)
        self.assertEqual((exported['intent'], exported.get('own_account')), ('补充', account))
        self.assertIn('待核', exported.get('_source', ''))
        for key in ('deal_id', 'inq_id', 'side', 'own_qty', 'deal_qty', 'price', 'bid', 'ofr'):
            self.assertIsNone(exported.get(key))

    def test_unbound_account_number_is_not_a_price_or_quantity(self):
        result = self.say(ACCOUNT)
        self.assert_pending(result)
        self.assertFalse(self.state['inquiries'])
        self.assertFalse(self.state['deals'])
        self.assertFalse(self.state['quotes'])

    def test_book_alone_cannot_own_an_account_with_a_numeric_suffix(self):
        quoted = self.say(BOOK, 'received')
        result = self.say('西藏1800')
        self.assert_pending(result, '西藏1800')
        self.assertFalse(self.state['inquiries'])
        self.assertEqual(self.state['quotes'], quoted['state']['quotes'])

    def test_pending_name_is_not_applied_to_the_next_order(self):
        self.say(ACCOUNT)
        result = self.say(OTHER_ORDER)
        self.assertFalse(result['message_analysis'].get('pending_account'))
        order, = result['current_results']
        self.assertFalse(order['fields'].get('our_account_raw'))
        self.assertEqual(order['fields']['volume_wan'], 4400)

    def test_one_open_inquiry_can_receive_an_account_without_repricing(self):
        self.say(ORDER)
        result = self.say('放' + ACCOUNT)
        self.assertFalse(result['message_analysis'].get('pending_account'))
        order, = result['current_results']
        fields = order['fields']
        self.assertEqual(fields['our_account_raw'], ACCOUNT)
        self.assertEqual((fields['yield_pct'], fields['volume_wan']), (2.47, 4400))
        self.assertFalse(result['state']['deals'])

    def test_equally_open_inquiries_do_not_claim_an_unqualified_name(self):
        self.say(ORDER)
        before = self.say(OTHER_ORDER)
        result = self.say(ACCOUNT)
        self.assert_pending(result)
        self.assertEqual(self.state['inquiries'], before['state']['inquiries'])

    def test_explicit_reference_only_supplements_the_selected_order(self):
        self.say(ORDER)
        self.say(OTHER_ORDER)
        result = self.say(ACCOUNT, reply_to_message_id='account-1')
        first, second = result['current_results']
        self.assertEqual(first['fields']['our_account_raw'], ACCOUNT)
        self.assertFalse(second['fields'].get('our_account_raw'))
        self.assertFalse(result['message_analysis'].get('pending_account'))

    def test_counterparty_name_cannot_be_used_as_our_account_on_a_market_book(self):
        self.say(BOOK, 'received')
        result = self.say(ACCOUNT, 'received')
        self.assertFalse(result['message_analysis'].get('pending_account'))
        self.assertFalse(self.state['inquiries'])
        self.assertFalse(self.state['deals'])

    def test_negative_account_request_never_changes_the_open_order(self):
        order = self.say(ORDER)
        result = self.say('不要放' + ACCOUNT)
        self.assertFalse(result['message_analysis'].get('pending_account'))
        self.assertEqual(self.state['inquiries'], order['state']['inquiries'])

    def test_unique_recent_execution_keeps_direct_supplement_on_its_parent(self):
        self.say(ORDER)
        closed = self.say('done', 'received')
        result = self.say(ACCOUNT)
        self.assertFalse(result['message_analysis'].get('pending_account'))
        self.assertFalse(result['deal_results'])
        self.assertEqual(self.state['deals'], closed['state']['deals'])
        inquiry, = self.state['inquiries']
        self.assertEqual(inquiry['fields']['our_account_raw'], ACCOUNT)
        row, = self.sheets.finalize()['deal_rows']
        self.assertEqual(row['our_account_raw'], ACCOUNT)

    def test_two_tickets_from_separate_messages_do_not_inherit_a_single_name(self):
        self.say(ORDER)
        self.say(ticket(2000), 'received')
        prior = self.say(ticket(2400), 'received')
        self.assertEqual(len(self.state['deals']), 2)
        # 2026-12-23 口径（AGENTS.md）：首张 2000 回单即按实成量一次结案原询价，次条 2400 回单独立计笔（inquiry_id=None）；
        # 面对两笔成交时的裸户名仍须待核（pending_account），不得写入任一笔。
        self.assertEqual([d['inquiry_id'] for d in self.state['deals']], [self.state['inquiries'][0]['inquiry_id'], None])
        result = self.say(ACCOUNT)
        self.assert_pending(result)
        self.assertEqual(self.state['deals'], prior['state']['deals'])
        self.assertEqual(self.state['inquiries'], prior['state']['inquiries'])
        rows = self.sheets.finalize()['deal_rows']
        self.assertEqual(len(rows), 2)
        self.assertTrue(all(not row.get('our_account_raw') for row in rows))

    def test_two_tickets_in_one_message_do_not_copy_an_unallocated_name(self):
        self.say(ORDER)
        self.say(ticket(2000) + '\n' + ticket(2400), 'received')
        result = self.say('放' + ACCOUNT)
        rows = self.sheets.finalize()['deal_rows']
        self.assertEqual(len(rows), 2)
        self.assertTrue(all(not row.get('our_account_raw') for row in rows))
        self.assert_pending(result)

    def test_explicit_instructions_still_allocate_each_fill_to_its_account(self):
        self.say(ORDER)
        self.say(ticket(2000) + '\n' + ticket(2400), 'received')
        result = self.say(f'洲羽 {ACCOUNT} 2000w {SECOND} 2400w')
        self.assertFalse(result['message_analysis'].get('pending_account'))
        self.assertFalse(result['deal_results'])
        self.assertEqual(len(result['deal_supplements']), 2)
        rows = self.sheets.finalize()['deal_rows']
        self.assertEqual([(r['our_account_raw'], r['deal_volume_wan']) for r in rows],
                         [(ACCOUNT, 2000), (SECOND, 2400)])

    def test_rejected_allocation_cannot_attach_a_name_despite_explicit_amount(self):
        self.say(ORDER)
        closed = self.say('done', 'received')
        result = self.say(f'不要放{ACCOUNT} 2k')
        self.assertFalse(result.get('deal_supplements'))
        self.assertFalse(result['message_analysis'].get('pending_account'))
        self.assertEqual(self.state['deals'], closed['state']['deals'])
        row, = self.sheets.finalize()['deal_rows']
        self.assertFalse(row.get('our_account_raw'))

    def test_reply_to_shared_parent_is_not_authorization_to_populate_all_fills(self):
        # 2026-12-23 口径（AGENTS.md / docs/私聊报价与成交上下文实施说明-20261223.md）：
        # 同条消息多张分单共享父询价（account-1）时，引用父询价给单一户名仍不得批量覆盖多笔；
        # 若两张回单分属两条消息，首单已一次结案 account-1、次单独立，回复 account-1 仅定位首单且绝不触碰次单。
        self.say(ORDER)
        self.say(ticket(2000) + '\n' + ticket(2400), 'received')
        self.assertEqual(len({d['inquiry_id'] for d in self.state['deals']}), 1)
        shared_reply = self.say(ACCOUNT, reply_to_message_id='account-1')
        self.assert_pending(shared_reply)
        rows = self.sheets.finalize()['deal_rows']
        self.assertEqual(len(rows), 2)
        self.assertFalse(any(row.get('our_account_raw') for row in rows))

        # 两条独立消息到达时，次笔未挂靠 account-1，引用 account-1 只补首笔而不污染次笔
        self.setUp()
        self.say(ORDER)
        self.say(ticket(2000), 'received')
        self.say(ticket(2400), 'received')
        self.say(ACCOUNT, reply_to_message_id='account-1')
        sep_rows = self.sheets.finalize()['deal_rows']
        self.assertEqual([(r['deal_volume_wan'], r.get('our_account_raw') or '') for r in sep_rows],
                         [(2000.0, ACCOUNT), (2400.0, '')])

    def test_mentioning_a_bond_does_not_select_one_of_its_multiple_fills(self):
        self.say(ORDER)
        self.say(ticket(2000) + '\n' + ticket(2400), 'received')
        self.say(f'{ASSET} 放{ACCOUNT}')
        rows = self.sheets.finalize()['deal_rows']
        self.assertEqual(len(rows), 2)
        self.assertFalse(any(row.get('our_account_raw') for row in rows))

    def test_reply_to_first_ticket_never_updates_the_other_ticket(self):
        self.say(ORDER)
        first = self.say(ticket(2000), 'received')['deal_results'][0]
        second = self.say(ticket(2400), 'received')['deal_results'][0]
        result = self.say(ACCOUNT, reply_to_message_id='account-2')
        rows = {row['deal_id']: row for row in self.sheets.finalize()['deal_rows']}
        self.assertFalse(rows[second['deal_id']].get('our_account_raw'))
        self.assertTrue(
            rows[first['deal_id']].get('our_account_raw') == ACCOUNT
            or result['message_analysis'].get('pending_account') == ACCOUNT
        )

    def test_explicit_open_order_reference_beats_the_most_recent_close(self):
        self.say(ORDER)
        self.say(OTHER_ORDER)
        self.say('done', 'received', reply_to_message_id='account-2')
        result = self.say(ACCOUNT, reply_to_message_id='account-1')
        first, second = result['state']['inquiries']
        self.assertEqual(first['fields']['our_account_raw'], ACCOUNT)
        self.assertFalse(second['fields'].get('our_account_raw'))
        deal, = self.sheets.finalize()['deal_rows']
        self.assertFalse(deal.get('our_account_raw'))
