"""现券口头确认按被接受的一侧整组取价。仅使用合成消息。"""

import json
import unittest

from huaxia.spot_bond_context import process_spot_message
from huaxia.spot_bond_parser import parse_market_quotes
from huaxia.spot_bond_workflow import _volume_has_valid_evidence, finalize_spot_context
from huaxia.workflow_wire import loads_workflow_object


def _turn(state, side, text):
    seq = (state or {}).get('turn_seq', 0) + 1
    return process_spot_message({
        'conversation_id': 'cash-acceptance',
        'sender_id': 'local' if side == 'sent' else 'external',
        'message_id': str(seq),
        'message_time': f'2026-12-18 10:00:{seq:02}',
        'message_direction': side,
        'raw_text': text,
    }, state)['state']


def _offers(our='净价99.11', counter='净价99.22', quantity=2000):
    state = _turn(None, 'sent', f'240001.IB {our} bid 3000')
    return _turn(state, 'received', f'{counter} {quantity}')


def _prices(fields, prefix=''):
    return tuple(fields.get(prefix + k) for k in ('yield_pct', 'net_price', 'full_price'))


class SpotVolumeEvidenceTests(unittest.TestCase):
    def _result(self, terms, model_size):
        message = dict(conversation_id='qty', message_id='1', message_direction='sent',
                       raw_text=f'240001.IB 24国开01 {terms}')
        events = [] if model_size is None else [{'intent': 'NEW_INQUIRY', 'fields': {'volume_wan': model_size}}]
        out = finalize_spot_context(json.dumps({'events': events}), json.dumps(message), '{}')
        return loads_workflow_object(out['result_json'], 'result')

    def test_price_side_and_quantity_without_spaces_are_rule_owned(self):
        for side in ('bid', 'OFR', 'offer'):
            for size in ('2400', '2,400', '2.4K'):
                for hint in (None, 2400, 3500):
                    with self.subTest(side=side, size=size, hint=hint):
                        result = self._result(f'2.37{side}{size}', hint)
                        fields = result['current_results'][0]['fields']
                        self.assertEqual(fields['yield_pct'], 2.37)
                        self.assertEqual(fields['volume_wan'], 2400)
                        self.assertEqual(fields['remaining_volume_wan'], 2400)
                        self.assertFalse(result['message_analysis'].get('llm_patch_applied'))

    def test_model_must_not_choose_between_distinct_sizes(self):
        for hint in (None, 2310, 2440):
            with self.subTest(hint=hint):
                result = self._result('2.37 bid 2310 或 2440', hint)
                self.assertIsNone(result['current_results'][0]['fields']['volume_wan'])
                self.assertFalse(result['message_analysis'].get('llm_patch_applied'))
        result = self._result('2.37 bid 2310', 2310)
        self.assertEqual(result['current_results'][0]['fields']['volume_wan'], 2310)
        self.assertTrue(result['message_analysis']['llm_patch_applied'])

    def test_quantity_evidence_normalizes_same_size_and_excludes_identifiers(self):
        for text, amount, accepted in (
            ('2.4k 2400万', 2400, True), ('2.4k', 240, False), ('2400 2400', 2400, True),
            ('2.4k 或 3k', 2400, False), ('forbid2400', 2400, False),
            ('2400万 2.37%', 2400, True), ('60万', 60, True), ('60', 60, False),
            ('净价100 2400', 100, False), ('净价100 2400', 2400, True),
        ):
            with self.subTest(amount=amount, accepted=accepted):
                self.assertEqual(_volume_has_valid_evidence(amount, text), accepted)


class SpotCounterCashTests(unittest.TestCase):
    def test_cash_label_belongs_to_the_following_price_not_the_bond_number(self):
        for form, key, side in (('净价', 'net_price', 'bid'), ('全价', 'full_price', 'ofr')):
            for terms in (f'{form}99.11 {side} 2000万', f'2000 {form}99.11 {side}',
                          f'99.11{form} {side} 2000万', f'99.11{form} 2k {side}'):
                with self.subTest(form=form, side=side):
                    rows, _ = parse_market_quotes(f'3Y 240001.IB 24国开01 {terms}')
                    self.assertEqual(len(rows), 1)
                    self.assertEqual(rows[0]['bond_name'], '24国开01')
                    self.assertEqual(rows[0][key], 99.11)
                    self.assertEqual(rows[0][side + '_volume_wan'], 2000)
                    self.assertIsNone(rows[0]['yield_pct'])

    def test_two_actual_prices_on_one_side_stay_ambiguous(self):
        rows, _ = parse_market_quotes('3Y 240001.IB 24国开01 净价99.11 净价99.22 ofr 2000万')
        self.assertEqual(rows[0]['market_prices']['ofr']['risk'], 'QUOTE_PRICE_AMBIGUOUS')
        self.assertIsNone(rows[0]['net_price'])

    def test_reference_percentage_does_not_supply_a_new_orders_yield(self):
        state = _turn(None, 'sent', '240001.IB 净价99.11 2.31% bid')
        self.assertEqual(_prices(state['inquiries'][0]['fields']), (None, 99.11, None))

    def test_acceptance_aligns_price_and_size_and_keeps_proposals(self):
        for form in ('净价', '全价'):
            for side in ('sent', 'received'):
                with self.subTest(form=form, side=side):
                    state = _offers(form + '99.11', form + '99.22')
                    before = state['inquiries'][0]['fields']
                    state = _turn(state, side, 'done')
                    self.assertEqual(len(state['deals']), 1)
                    deal = state['deals'][0]
                    proposal = deal['proposal_before_confirmation']
                    accepted = 'counter_' if side == 'sent' else ''
                    expected = _prices(before, accepted)
                    for prefix in ('', 'counter_'):
                        self.assertEqual(_prices(proposal, prefix), _prices(before, prefix))
                        self.assertEqual(_prices(state['inquiries'][0]['fields'], prefix), expected)
                    self.assertEqual(_prices(deal['fields']), expected)
                    self.assertEqual(deal['fields']['price_form'], form)
                    self.assertEqual(deal['fields']['volume_wan'], before[accepted + 'volume_wan'])
                    self.assertIn(str(expected[1] or expected[2]), deal['fields']['price_display'])

    def test_acceptance_does_not_borrow_another_price_type(self):
        for our, counter, side, price in (
            ('净价99.11', '全价99.22', 'sent', (None, None, 99.22)),
            ('全价99.11', '净价99.22', 'received', (None, None, 99.11)),
            ('2.31', '净价99.22', 'sent', (None, 99.22, None)),
            ('2.31', '净价99.22', 'received', (2.31, None, None)),
            ('净价99.11', '2.32', 'sent', (2.32, None, None)),
            ('全价99.11', '2.32', 'received', (None, None, 99.11)),
            ('净价99.11', '2.32% 全价99.22', 'sent', (2.32, None, 99.22)),
            ('行权收益率2.31 净价99.11', '全价99.22', 'received', (2.31, 99.11, None)),
            ('净价99.11', '全价99.22 12.21+0', 'sent', (None, None, 99.22)),
        ):
            with self.subTest(side=side, price=price):
                state = _turn(_offers(our, counter), side, 'done')
                self.assertEqual(_prices(state['deals'][0]['fields']), price)

    def test_updated_counter_offer_replaces_the_old_price_type_but_size_alone_preserves_it(self):
        state = _turn(_offers(), 'received', '全价99.33 2000')
        state = _turn(state, 'received', '1000')
        state = _turn(state, 'sent', 'done')
        self.assertEqual(_prices(state['deals'][0]['fields']), (None, None, 99.33))
        self.assertEqual(state['deals'][0]['fields']['volume_wan'], 1000)

    def test_acceptance_before_done_uses_the_accepted_cash_price(self):
        for side, action, response, price in (
            ('sent', '拿', 'received', 99.22),
            ('sent', '点1000', 'received', 99.22),
            ('received', '给你', 'sent', 99.11),
        ):
            with self.subTest(side=side, price=price):
                state = _turn(_offers(), side, action)
                state = _turn(state, response, 'done')
                self.assertEqual(_prices(state['deals'][0]['fields']), (None, price, None))

    def test_stated_trade_price_wins_and_is_locked(self):
        for side, text, price in (
            ('sent', '净价99.33 1000 done', (None, 99.33, None)),
            ('received', '全价99.33 1000 done', (None, None, 99.33)),
            ('sent', '2.33 1000 done', (2.33, None, None)),
            ('received', '2.33成交', (2.33, None, None)),
        ):
            with self.subTest(side=side, price=price):
                state = _turn(_offers(quantity=3000), side, text)
                self.assertEqual(_prices(state['deals'][0]['fields']), price)
                state = _turn(state, 'sent', '改成交净价99.44')
                self.assertEqual(_prices(state['deals'][0]['fields']), price)

    def test_only_the_accepted_price_can_confirm_the_same_trade(self):
        for form in ('净价', '全价'):
            for price, count in ((99.22, 1), (99.11, 2)):
                with self.subTest(form=form, price=price):
                    state = _turn(_offers(form + '99.11', form + '99.22'), 'sent', 'done')
                    original = state['deals'][0]['deal_id']
                    state = _turn(state, 'received', f'240001.IB {form}{price} 2000 12.21+0 甲银行 出给 华夏理财')
                    self.assertEqual(len(state['deals']), count)
                    self.assertEqual(state['deals'][0]['deal_id'], original)
                    self.assertEqual(len(state['deals'][0]['confirmation_chain']), 2 if count == 1 else 1)
                    if count == 1:
                        self.assertEqual(state['deals'][0]['status'], 'confirmed')
                        self.assertEqual(state['inquiries'][0]['fields']['filled_volume_wan'], 2000)

    def test_one_sided_cash_offer_cannot_confirm_itself(self):
        for side, offer in (('sent', '240001.IB 净价99.11 bid 3000'),
                            ('received', '240001.IB 2000 全价99.22 给你')):
            state = _turn(None, side, offer)
            self.assertEqual(len(state['inquiries']), 1)
            for word in ('好', 'done', '240001.IB done'):
                with self.subTest(side=side, word=word):
                    updated = _turn(state, side, word)
                    self.assertFalse(updated['deals'])
                    self.assertEqual(updated['inquiries'][0]['status'], state['inquiries'][0]['status'])
