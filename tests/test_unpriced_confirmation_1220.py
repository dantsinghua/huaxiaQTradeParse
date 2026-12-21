"""合成的两券会话，隔离同方自确认、跨券借价和有效承接。"""

import copy
import unittest

from huaxia.spot_bond_context import process_spot_message


_FIRST_BOOK = '259918.SH 25松浦03 2.44/2.37 1100/1300'
_OTHER_BOOK = '259912.SH 25鹤汀02 2.48 ofr 1800 中债2.50'
_OTHER_TICKET = '【国利】1) 259912.SH 25鹤汀02 2.48 1800 12.17+0 银杉银行 出给 华夏理财'


def _turn(state, text, *, sent=False, **metadata):
    seq = (state or {}).get('turn_seq', 0) + 1
    return process_spot_message({
        'conversation_id': 'synthetic-two-bonds',
        'message_id': f's{seq}',
        'message_time': f'2026-12-17 09:20:{seq:02d}',
        'message_direction': 'sent' if sent else 'received',
        'sender_id': 'synthetic-trader' if sent else 'synthetic-peer',
        'counterparty_name': '对端联系人',
        'raw_text': text,
        **metadata,
    }, copy.deepcopy(state))


def _with_empty_focus(*, two_bonds):
    state = _turn(None, _OTHER_BOOK)['state']
    if two_bonds:
        state = _turn(state, _FIRST_BOOK)['state']
        state = _turn(state, '松浦 2.39 bid 1300', sent=True)['state']
        state = _turn(state, '给我吧', sent=True)['state']
    return _turn(state, '鹤汀 能做')['state']


class UnpricedConfirmationTests(unittest.TestCase):
    def _check_unchanged(self, before, result):
        after = result['state']
        self.assertFalse(result['deal_results'])
        self.assertEqual(after['deals'], before['deals'])
        self.assertEqual(after['next_ids']['deal'], before['next_ids']['deal'])
        self.assertEqual(after['inquiries'], before['inquiries'])
        for key in ('focus_inquiry_id', 'focus_inquiry_stack', 'last_closed_inquiry_id', 'last_closed_deal_id'):
            self.assertEqual(after.get(key), before.get(key))

    def test_external_confirmation_without_participation_cannot_lock_a_trade(self):
        state = _with_empty_focus(two_bonds=False)
        inquiry, = state['inquiries']
        self.assertFalse(inquiry.get('our_participated'))
        self.assertFalse(inquiry.get('created_by_our'))
        self.assertEqual(inquiry['related_quote_ids'], [state['quotes'][0]['quote_id']])
        self.assertEqual(inquiry['fields']['our_direction'], 'bid')
        self.assertEqual(inquiry['fields'].get('our_direction_source'), 'counter_quote')
        for prefix in ('', 'counter_'):
            for key in ('yield_pct', 'net_price', 'full_price', 'volume_wan'):
                self.assertIsNone(inquiry['fields'].get(prefix + key))
        self.assertEqual(inquiry['fields']['filled_volume_wan'], 0)
        self._check_unchanged(state, _turn(state, 'done'))

    def test_no_other_bond_is_selected_and_a_later_complete_ticket_is_not_lost(self):
        state = _with_empty_focus(two_bonds=True)
        first, second = state['inquiries']
        self.assertEqual(first['status'], 'matched')
        self.assertEqual(first['fields']['bond_code'], '259918')
        self.assertEqual(second['fields']['bond_code'], '259912')
        self.assertEqual(state['focus_inquiry_id'], second['inquiry_id'])
        for text, meta in (('done', {}), ('鹤汀 done', {}), ('done', {'reply_to_message_id': 's5'})):
            with self.subTest(text=text, reference=bool(meta)):
                result = _turn(state, text, **meta)
                self._check_unchanged(state, result)
                confirmed = _turn(result['state'], _OTHER_TICKET)
                deal, = confirmed['state']['deals']
                self.assertEqual(deal['deal_id'], confirmed['deal_results'][0]['deal_id'])
                self.assertEqual(deal['confirmation_stage'], 'broker_ticket')
                self.assertEqual(deal['status'], 'confirmed')
                self.assertNotEqual(deal.get('inquiry_id'), first['inquiry_id'])
                self.assertEqual(confirmed['state']['inquiries'][0], first)
                fields = deal['fields']
                self.assertEqual(fields['bond_code'], '259912')
                self.assertEqual((fields['our_direction'], fields['yield_pct'], fields['volume_wan']), ('bid', 2.48, 1800))

    def test_explicit_reference_or_name_selects_the_agreed_bond_with_its_own_terms(self):
        state = _with_empty_focus(two_bonds=True)
        first, second = state['inquiries']
        quote_id, = first['related_quote_ids']
        for text, meta in (
            ('done', {'reply_to_message_id': 's4'}),
            ('done', {'target_quote_id': quote_id}),
            ('松浦 done', {}),
        ):
            with self.subTest(text=text, metadata=tuple(meta)):
                updated = _turn(state, text, **meta)['state']
                deal, = updated['deals']
                self.assertEqual(deal['inquiry_id'], first['inquiry_id'])
                self.assertEqual(deal['quote_id'], quote_id)
                self.assertEqual(updated['inquiries'][1], second)
                self.assertEqual(deal['confirmation_stage'], 'oral_done')
                fields = deal['fields']
                self.assertEqual(fields['bond_code'], '259918')
                self.assertEqual((fields['our_direction'], fields['yield_pct'], fields['volume_wan']), ('bid', 2.37, 1300))

    def test_same_bond_accepted_offer_can_still_be_confirmed(self):
        book = _turn(None, _FIRST_BOOK)['state']
        accepted = _turn(book, '给我吧', sent=True)['state']
        inquiry, = accepted['inquiries']
        self.assertEqual(inquiry['status'], 'matched')
        for prefix in ('', 'counter_'):
            self.assertEqual(inquiry['fields'][prefix + 'yield_pct'], 2.37)
            self.assertEqual(inquiry['fields'][prefix + 'volume_wan'], 1300)
        result = _turn(accepted, 'done')
        deal, = result['state']['deals']
        self.assertEqual(deal['inquiry_id'], inquiry['inquiry_id'])
        self.assertEqual(deal['confirmation_stage'], 'oral_done')
        self.assertEqual(deal['fields']['yield_pct'], 2.37)
        self.assertEqual(deal['fields']['volume_wan'], 1300)

    def test_bilateral_confirmation_takes_price_and_volume_from_the_accepted_side(self):
        bid = _turn(None, '259918.SH 25松浦03 2.39 bid 1200', sent=True)['state']
        state = _turn(bid, '松浦 2.37 ofr 1300')['state']
        inquiry, = state['inquiries']
        fields = inquiry['fields']
        self.assertEqual((fields['yield_pct'], fields['volume_wan']), (2.39, 1200))
        self.assertEqual((fields['counter_yield_pct'], fields['counter_volume_wan']), (2.37, 1300))
        for sent, expected in ((True, (2.37, 1300)), (False, (2.39, 1200))):
            with self.subTest(sent=sent):
                deal, = _turn(state, 'done', sent=sent)['state']['deals']
                self.assertEqual(deal['inquiry_id'], inquiry['inquiry_id'])
                self.assertEqual(deal['confirmation_stage'], 'oral_done')
                self.assertEqual((deal['fields']['yield_pct'], deal['fields']['volume_wan']), expected)
