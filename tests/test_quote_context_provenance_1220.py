"""合成会话。联系人和实际成交机构可能同名，也可能完全不同。"""

import unittest

from huaxia.spot_bond_context import process_spot_message


_BOND = '259918.SH 25松浦03'
_CONTACT = '松岚银行'
_SELLER = '银杉银行'
_ROBOT = '债券代码:259918.SH 债券名称:25松浦03 金额:1300 价格:2.37 交易方向:bid DONE'


def _turn(state, text, direction='received', **extra):
    seq = (state or {}).get('turn_seq', 0) + 1
    message = {
        'conversation_id': 'synthetic-peer',
        'message_id': f't{seq}',
        'message_time': f'2026-12-16 11:00:{seq:02d}',
        'message_direction': direction,
        'counterparty_name': _CONTACT,
        'raw_text': text,
        **extra,
    }
    return process_spot_message(message, state)['state']


def _ticket(seller=_SELLER):
    return f'【国利】1) {_BOND} 2.37 1300 12.16+0 {seller} 出给 华夏理财'


def _book_inquiry():
    book = _turn(None, f'{_BOND} 2.44/2.37 1100/1300')
    return _turn(book, '给我吧', 'sent')


class QuoteContextProvenanceTests(unittest.TestCase):
    def _check_first_ticket(self, state):
        inquiry, = state['inquiries']
        oral, = state['deals']
        self.assertEqual(inquiry['fields']['counterparty_institution_raw'], _CONTACT)
        self.assertIs(inquiry['fields']['counterparty_institution_from_session'], True)
        self.assertEqual(oral['fields']['counterparty_name'], _CONTACT)
        self.assertIs(oral['fields']['counterparty_from_session'], True)
        self.assertEqual(oral['confirmation_stage'], 'oral_done')
        self.assertEqual(oral['inquiry_id'], inquiry['inquiry_id'])

        confirmed = _turn(state, _ticket())
        trade, = confirmed['deals']
        updated, = confirmed['inquiries']
        self.assertEqual(trade['deal_id'], oral['deal_id'])
        self.assertEqual(trade['status'], 'confirmed')
        self.assertEqual([c['stage'] for c in trade['confirmation_chain']], ['oral_done', 'broker_ticket'])
        self.assertEqual(trade['fields']['counterparty_name'], _SELLER)
        self.assertEqual(trade['fields']['seller_raw'], _SELLER)
        self.assertIs(trade['fields']['counterparty_from_session'], False)
        self.assertEqual(updated['fields']['counterparty_institution_raw'], _SELLER)
        self.assertIs(updated['fields']['counterparty_institution_from_session'], False)
        self.assertEqual(updated['fields']['filled_volume_wan'], 1300)
        replayed = _turn(confirmed, _ticket())
        self.assertEqual(replayed['deals'], confirmed['deals'])
        self.assertEqual(replayed['inquiries'][0]['fields']['filled_volume_wan'], updated['fields']['filled_volume_wan'])

    def test_standalone_inquiry_uses_session_until_first_ticket(self):
        inquiry = _turn(None, f'{_BOND} 2.37 bid 1300', 'sent')
        self.assertFalse(inquiry['inquiries'][0]['related_quote_ids'])
        self._check_first_ticket(_turn(inquiry, 'gvn'))

    def test_book_acceptance_carries_session_source_from_inquiry_to_trade(self):
        inquiry = _book_inquiry()
        quote, = inquiry['quotes']
        order, = inquiry['inquiries']
        self.assertEqual(order['related_quote_ids'], [quote['quote_id']])
        self.assertEqual((quote['source_message_id'], order['created_message_id']), ('t1', 't2'))
        self.assertIs(order['fields']['counterparty_institution_from_session'], True)
        self._check_first_ticket(_turn(inquiry, 'done'))

    def test_unattributed_robot_confirmation_keeps_the_session_source(self):
        state = _turn(_turn(_book_inquiry(), 'done'), _ROBOT)
        oral, = state['deals']
        self.assertEqual(oral['confirmation_stage'], 'robot_confirm')
        self.assertIs(oral['fields']['counterparty_from_session'], True)
        self.assertIs(state['inquiries'][0]['fields']['counterparty_institution_from_session'], True)
        confirmed, = _turn(state, _ticket())['deals']
        self.assertEqual(confirmed['deal_id'], oral['deal_id'])
        self.assertEqual(confirmed['fields']['counterparty_name'], _SELLER)
        self.assertIs(confirmed['fields']['counterparty_from_session'], False)

    def test_explicit_institution_in_saved_inquiry_wins_even_if_equal_to_contact(self):
        state = _book_inquiry()
        state['inquiries'][0]['fields']['counterparty_institution_from_session'] = False
        self._check_conflict(_turn(state, 'done'), _CONTACT)

    def test_old_book_inquiry_without_source_only_falls_back_for_the_session_name(self):
        state = _book_inquiry()
        fields = state['inquiries'][0]['fields']
        fields.pop('counterparty_institution_from_session', None)
        oral = _turn(state, 'done')
        self.assertIs(oral['deals'][0]['fields']['counterparty_from_session'], True)
        confirmed, = _turn(oral, _ticket())['deals']
        self.assertEqual(confirmed['deal_id'], oral['deals'][0]['deal_id'])
        self.assertEqual(confirmed['fields']['counterparty_name'], _SELLER)

        fields['counterparty_institution_raw'] = '青石银行'
        self._check_conflict(_turn(state, 'done'), '青石银行')

    def _check_conflict(self, state, expected):
        oral, = state['deals']
        self.assertEqual(oral['fields']['counterparty_name'], expected)
        self.assertIs(oral['fields']['counterparty_from_session'], False)
        conflict = _turn(state, _ticket())
        prior, other = conflict['deals']
        self.assertEqual(prior['deal_id'], oral['deal_id'])
        self.assertEqual(prior['confirmation_chain'], oral['confirmation_chain'])
        self.assertEqual(prior['fields']['counterparty_name'], expected)
        self.assertNotEqual(prior['deal_id'], other['deal_id'])
        self.assertEqual(other['fields']['counterparty_name'], _SELLER)
        self.assertIsNone(other.get('inquiry_id'))
        original, = conflict['inquiries']
        self.assertEqual(original['inquiry_id'], oral['inquiry_id'])
        self.assertEqual(original['fields']['counterparty_institution_raw'], expected)
        self.assertEqual(original['fields']['filled_volume_wan'], 0)
        self.assertEqual(original['status'], 'matched')

        matched = _turn(conflict, _ticket(expected))
        first, second = matched['deals']
        self.assertEqual(first['deal_id'], oral['deal_id'])
        self.assertEqual(first['confirmation_stage'], 'broker_ticket')
        self.assertEqual(second['deal_id'], other['deal_id'])
        self.assertEqual(matched['inquiries'][0]['fields']['filled_volume_wan'], 1300)
        self.assertIn('DEAL_COUNTERPARTY_CONFLICT', [i['code'] for i in conflict['issues']])

    def test_explicit_robot_party_or_correction_excludes_conflicting_ticket(self):
        for text, expected in (
            (f'{_ROBOT} 交易对手:{_CONTACT}', _CONTACT),
            (f'交易对手改为{_CONTACT}', _CONTACT),
            ('交易对手改为青石银行', '青石银行'),
        ):
            with self.subTest(text=text):
                state = _turn(_turn(_book_inquiry(), 'done'), text)
                fields = state['inquiries'][0]['fields']
                self.assertEqual(fields['counterparty_institution_raw'], expected)
                self.assertIs(fields['counterparty_institution_from_session'], False)
                self._check_conflict(state, expected)

    def test_amending_one_of_two_fills_does_not_reassign_the_whole_inquiry(self):
        order = _turn(None, f'{_BOND} 2.37 bid 2600', 'sent')
        fills = _turn(_turn(order, _ticket() + ' 约定号: 91357001'), _ticket() + ' 约定号: 91357002')
        inquiry, = fills['inquiries']
        self.assertEqual({d['fields']['agreement_no'] for d in fills['deals']}, {'91357001', '91357002'})
        # 2026-12-23 裁决：现券按首笔实成量一次结案且不派生余额，t2 以 1300 万结案原 2600 万询价，t3 另条消息的回单独立计笔。
        self.assertEqual([d['inquiry_id'] for d in fills['deals']], [inquiry['inquiry_id'], None])
        self.assertEqual(fills['deals'][0]['proposal_before_confirmation']['volume_wan'], 2600)
        self.assertEqual(inquiry['status'], 'filled')
        self.assertEqual(inquiry['fields']['remaining_volume_wan'], 0)
        corrected = _turn(fills, '交易对手改为青石银行', reply_to_message_id='t2')
        self.assertEqual(corrected['deals'], fills['deals'])
        self.assertIn('DEAL_COUNTERPARTY_CONFLICT', [i['code'] for i in corrected['issues']])
        corrected = _turn(fills, '清算改为08.19+1', reply_to_message_id='t2')
        self.assertEqual(corrected['deals'][0]['fields']['settlement_raw'], '08.19+1')
        self.assertEqual(corrected['deals'][1], fills['deals'][1])
        self.assertEqual([d['fields']['counterparty_name'] for d in corrected['deals']], [_SELLER] * 2)
        fields = corrected['inquiries'][0]['fields']
        self.assertEqual(fields['counterparty_institution_raw'], _SELLER)
        self.assertIs(fields['counterparty_institution_from_session'], False)
        self.assertEqual(fields['filled_volume_wan'], 1300)
        self.assertEqual(fields['remaining_volume_wan'], 0)

    def test_two_explicit_institutions_on_one_contact_match_their_own_numbers(self):
        first = _turn(_turn(None, f'{_BOND} 2.37 bid 1300', 'sent'), 'gvn')
        first = _turn(first, '交易对手改为青石银行')
        second = _turn(_turn(first, f'{_BOND} 继续要 1300 2.37 bid', 'sent'), 'gvn')
        second = _turn(second, f'交易对手改为{_CONTACT}', reply_to_message_id='t5')
        older, newer = second['deals']
        self.assertNotEqual(older['deal_id'], newer['deal_id'])
        after = _turn(second, _ticket('青石银行'))
        self.assertEqual([d['confirmation_stage'] for d in after['deals']], ['broker_ticket', 'oral_done'])
        finished = _turn(after, _ticket(_CONTACT))
        self.assertEqual(
            [(d['deal_id'], d['fields']['counterparty_name'], d['status']) for d in finished['deals']],
            [(older['deal_id'], '青石银行', 'confirmed'), (newer['deal_id'], _CONTACT, 'confirmed')],
        )
