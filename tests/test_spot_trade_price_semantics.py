"""以合成现券对话区分市场成交参考、以成交价报价及明确报成。"""

import unittest

from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.spot_bond_context import process_spot_message


ALPHA = '926761.SH 26洲羽01'
BETA = '926762.SH 26新澜02'
BOOK = f'2.2Y {ALPHA} 2.51/2.43 3600/4600 中债2.45'
ORDER = f'{ALPHA} 2.47 bid 4400'
ROLES = ('sent', 'received')


def send(previous, text, role='received', **reference):
    state = previous['state'] if previous else None
    n = state['turn_seq'] + 1 if state else 1
    message = {
        'conversation_id': 'synthetic-trade-prices',
        'message_id': f'x{n}',
        'message_time': f'2026-12-16 13:30:{n:02d}',
        'message_direction': role,
        'sender_id': role,
        'raw_text': text,
        **reference,
    }
    return process_spot_message(message, state)


def business(result, category):
    msg = result['state']['sources'][result['message_id']]
    return [
        r for r in build_bond_business_rows(result, message=msg)
        if r['intent_category'] == category
    ]


def active_pair():
    first = send(None, ORDER, 'sent')
    return send(first, f'{BETA} 2.47 bid 4400', 'sent')


def offers(result):
    keys = (
        'our_direction', 'yield_pct', 'volume_wan', 'counter_yield_pct', 'counter_volume_wan',
        'counter_market_bid_yield_pct', 'counter_market_bid_volume_wan',
        'counter_market_ofr_yield_pct', 'counter_market_ofr_volume_wan',
    )
    return {
        i['inquiry_id']: (i['status'], *(i['fields'].get(k) for k in keys))
        for i in result['state']['inquiries']
    }


def books(result):
    return {
        q['quote_id']: tuple(
            q['fields'].get(k)
            for k in ('bid_yield_pct', 'bid_volume_wan', 'ofr_yield_pct', 'ofr_volume_wan')
        )
        for q in result['state']['quotes']
    }


class MarketTradeReferenceTests(unittest.TestCase):
    def test_market_reference_has_no_effect_on_either_side_or_active_book(self):
        order = send(send(None, ORDER, 'sent'), BOOK)
        self.assertEqual(len(books(order)), 1)
        for role in ROLES:
            for i, text in enumerate(('市场成交2.56', '市场成交 2.68 1600万', '市场成交价2.56')):
                with self.subTest(role=role, variant=i):
                    result = send(order, text, role)
                    self.assertEqual(offers(result), offers(order))
                    self.assertEqual(books(result), books(order))
                    self.assertFalse(result['state']['deals'])
                    self.assertFalse(result['message_analysis'].get('reported_deal'))
                    self.assertNotEqual(result['message_analysis']['primary_intent'], 'DEAL_REPORT')

    def test_market_reference_with_a_bond_name_is_not_a_new_quote_or_order(self):
        for role in ROLES:
            with self.subTest(role=role):
                result = send(None, f'{ALPHA} 市场成交2.68', role)
                self.assertFalse(offers(result))
                self.assertFalse(books(result))
                self.assertFalse(result['state']['deals'])
                self.assertFalse(result['message_analysis'].get('reported_deal'))

    def test_named_reference_cannot_replace_an_existing_book_or_be_accepted(self):
        current = send(None, BOOK)
        ref = send(current, f'{ALPHA} 市场成交2.56')
        self.assertEqual(books(ref), books(current))
        self.assertFalse(offers(ref))
        accepted = send(ref, '这只给我吧', 'sent')
        row, = accepted['final_results']
        self.assertEqual(row['fields']['yield_pct'], 2.43)
        self.assertEqual(row['fields']['volume_wan'], 4600)

    def test_independent_firm_offer_after_reference_uses_only_its_new_terms(self):
        order = send(None, ORDER, 'sent')
        updated = send(order, '市场成交2.56 3200万，现在2.68出1600万')
        row, = updated['current_results']
        f = row['fields']
        self.assertEqual((f['counter_yield_pct'], f['counter_volume_wan']), (2.68, 1600))
        self.assertEqual((f['yield_pct'], f['volume_wan']), (2.47, 4400))
        self.assertFalse(updated['state']['deals'])
        self.assertFalse(updated['message_analysis'].get('reported_deal'))

    def test_reference_is_not_an_offer_that_a_pure_reply_can_accept(self):
        order = send(None, ORDER, 'sent')
        ref = send(order, '市场成交2.56')
        ack = send(ref, '好的', 'sent')
        self.assertEqual(offers(ack), offers(order))
        self.assertFalse(ack['state']['deals'])


class QuoteAtTradePriceTests(unittest.TestCase):
    def test_our_sell_offer_has_a_yield_quantity_and_inquiry_intent(self):
        for text, price, size in (
            ('2.56成交价出3.2k', 2.56, 3200),
            ('2.68 成交价 出 1600万', 2.68, 1600),
        ):
            with self.subTest(size=size):
                result = send(None, f'{ALPHA} {text}', 'sent')
                row, = business(result, '询价')
                self.assertEqual((row['our_direction'], row['our_price_form']), ('ofr', '收益率'))
                self.assertEqual((row['our_price'], row['our_volume_wan']), (price, size))
                self.assertFalse(result['state']['deals'])
                self.assertFalse(result['message_analysis'].get('reported_deal'))

    def test_our_new_offer_does_not_borrow_price_or_quantity_from_the_market(self):
        book = send(None, BOOK)
        result = send(book, '2.68成交价出1.6k', 'sent')
        row, = business(result, '询价')
        self.assertEqual((row['our_direction'], row['our_price'], row['our_volume_wan']), ('ofr', 2.68, 1600))
        self.assertEqual(books(result), books(book))
        self.assertFalse(result['state']['deals'])

    def test_counterparty_named_offer_is_a_market_sell_not_an_execution(self):
        result = send(None, f'{ALPHA} 2.56成交价出3.2k')
        quote, = result['quote_results']
        f = quote['fields']
        self.assertEqual((f['ofr_yield_pct'], f['ofr_volume_wan']), (2.56, 3200))
        self.assertIsNone(f.get('bid_yield_pct'))
        self.assertIsNone(f.get('bid_volume_wan'))
        self.assertFalse(result['state']['deals'])
        self.assertFalse(result['message_analysis'].get('reported_deal'))

    def test_counterparty_can_update_the_offer_against_our_active_bid(self):
        order = send(send(None, ORDER, 'sent'), BOOK)
        result = send(order, '2.68成交价出1.6k')
        row, = result['current_results']
        f = row['fields']
        self.assertEqual((f['our_direction'], f['yield_pct'], f['volume_wan']), ('bid', 2.47, 4400))
        self.assertEqual((f['counter_yield_pct'], f['counter_volume_wan']), (2.68, 1600))
        self.assertFalse(result['state']['deals'])
        self.assertFalse(result['final_results'])

    def test_two_sellers_do_not_create_a_fictitious_market_bid(self):
        original = send(None, f'{ALPHA} 2.47 ofr 4400', 'sent')
        result = send(original, '2.56成交价出3.2k')
        prior_id = original['current_results'][0]['inquiry_id']
        old = next(i['fields'] for i in result['current_results'] if i['inquiry_id'] == prior_id)
        self.assertEqual((old['our_direction'], old['yield_pct'], old['volume_wan']), ('ofr', 2.47, 4400))
        self.assertIsNone(old.get('counter_yield_pct'))
        self.assertIsNone(old.get('counter_volume_wan'))
        market_offers = {(q[2], q[3]) for q in books(result).values()}
        market_offers.add((old.get('counter_market_ofr_yield_pct'), old.get('counter_market_ofr_volume_wan')))
        self.assertIn((2.56, 3200), market_offers)
        self.assertFalse(result['state']['deals'])


class ExplicitTradePriceTests(unittest.TestCase):
    def assert_report(self, result, price):
        analysis = result['message_analysis']
        self.assertEqual(analysis['primary_intent'], 'DEAL_REPORT')
        self.assertEqual(analysis['primary_intent_cn'], '成交')
        report = analysis.get('reported_deal') or {}
        self.assertEqual((report.get('yield_pct'), report.get('price_form')), (price, '收益率'))
        return report

    def assert_unbound(self, result, price):
        report = self.assert_report(result, price)
        self.assertEqual(result['processing_status'], 'needs_clarification')
        self.assertFalse(result['state']['deals'])
        self.assertFalse(result['deal_results'])
        self.assertFalse(result['final_results'])
        self.assertFalse(report.get('our_direction'))
        self.assertIsNone(report.get('volume_wan'))
        return report

    def test_explicit_trade_price_beats_older_proposals_for_either_party(self):
        order = send(send(None, ORDER, 'sent'), BOOK)
        for role in ROLES:
            for price in (2.56, 2.68):
                with self.subTest(role=role, variant=price):
                    result = send(order, f'{price}成交', role)
                    self.assert_report(result, price)
                    deal, = result['deal_results']
                    self.assertEqual(deal['inquiry_id'], order['current_results'][0]['inquiry_id'])
                    self.assertEqual(deal['fields']['yield_pct'], price)
                    self.assertEqual(deal['fields']['our_direction'], 'bid')
                    row, = business(result, '成交')
                    self.assertEqual((row['our_price'], row['counter_price']), (price, price))
                    self.assertEqual(books(result), books(order))

    def test_no_context_preserves_trade_price_without_making_up_a_trade(self):
        for role in ROLES:
            with self.subTest(role=role):
                result = send(None, '2.56成交', role)
                report = self.assert_unbound(result, 2.56)
                self.assertFalse(report.get('bond_code'))
                self.assertFalse(report.get('bond_name'))
                self.assertFalse(offers(result))
                self.assertFalse(books(result))

    def test_named_trade_without_direction_and_quantity_retains_only_known_terms(self):
        for role in ROLES:
            with self.subTest(role=role):
                result = send(None, f'{ALPHA} 2.68成交', role)
                report = self.assert_unbound(result, 2.68)
                self.assertEqual(str(report.get('bond_code')).partition('.')[0], ALPHA.partition('.')[0])
                self.assertFalse(offers(result))
                self.assertFalse(books(result))

    def test_multiple_equal_orders_need_a_target_despite_an_explicit_price(self):
        orders = active_pair()
        self.assertEqual(len(offers(orders)), 2)
        result = send(orders, '2.56成交')
        report = self.assert_unbound(result, 2.56)
        self.assertFalse(report.get('bond_code'))
        self.assertEqual(offers(result), offers(orders))

    def test_explicit_reply_selects_the_referenced_order_and_updates_no_other(self):
        orders = active_pair()
        first, second = orders['current_results']
        result = send(orders, '2.56 成交', reply_to_message_id='x1')
        self.assert_report(result, 2.56)
        deal, = result['deal_results']
        self.assertEqual(deal['inquiry_id'], first['inquiry_id'])
        self.assertEqual(deal['fields']['yield_pct'], 2.56)
        self.assertEqual(offers(result)[second['inquiry_id']], offers(orders)[second['inquiry_id']])

    def test_named_trade_resolves_the_earlier_of_two_open_orders(self):
        orders = active_pair()
        first, second = orders['current_results']
        result = send(orders, f'{ALPHA} 2.68成交', 'sent')
        self.assert_report(result, 2.68)
        deal, = result['deal_results']
        self.assertEqual(deal['inquiry_id'], first['inquiry_id'])
        self.assertEqual(deal['fields']['yield_pct'], 2.68)
        self.assertEqual(offers(result)[second['inquiry_id']], offers(orders)[second['inquiry_id']])

    def test_negative_conditional_and_question_do_not_report_or_reprice(self):
        order = send(None, ORDER, 'sent')
        for role in ROLES:
            for i, clause in enumerate(('2.56成交吗？', '2.56没成交', '如果可以就2.56成交', '2.56成交价出3.2k吗？')):
                with self.subTest(role=role, variant=i):
                    result = send(order, clause, role)
                    self.assertFalse(result['message_analysis'].get('reported_deal'))
                    self.assertNotEqual(result['message_analysis']['primary_intent'], 'DEAL_REPORT')
                    self.assertEqual(offers(result), offers(order))
                    self.assertFalse(result['state']['deals'])
                    self.assertFalse(books(result))


class MarketAndTradeBoundaryTests(unittest.TestCase):
    def test_forwarded_book_keeps_identity_and_our_explicit_offer(self):
        result = send(None, BOOK + '\n2.30成交价出2k', 'sent')
        self.assertEqual(result['quote_results'], [])
        self.assertEqual(result['message_analysis']['target_quote_ids'], [])
        mentions = result['message_analysis']['bond_mentions']
        self.assertEqual(len(mentions), 1)
        for bond in mentions:
            self.assertTrue(bond.get('bond_name') or bond.get('bond_code'))
            self.assertEqual(set(bond), {'bond_name', 'bond_code', 'market'})
        self.assertEqual(books(result), {})
        received = send(None, BOOK, 'received')
        received_fields = received['quote_results'][0]['fields']
        self.assertEqual(mentions[0], {k: received_fields.get(k) for k in mentions[0]})
        book, = books(received).values()
        self.assertEqual(book, (2.51, 3600, 2.43, 4600))
        order, = business(result, '询价')
        self.assertEqual((order['our_direction'], order['our_price_form']), ('ofr', '收益率'))
        self.assertEqual((order['our_price'], order['our_volume_wan']), (2.30, 2000))
        self.assertFalse(result['state']['deals'])

    def test_counterparty_book_with_explicit_sell_tail_updates_the_market_offer(self):
        result = send(None, BOOK + '\n2.30成交价出2k')
        quote, = result['quote_results']
        self.assertEqual((quote['fields']['ofr_yield_pct'], quote['fields']['ofr_volume_wan']), (2.30, 2000))
        self.assertFalse(result['state']['deals'])
        self.assertFalse(result['message_analysis'].get('reported_deal'))

    def test_market_reference_tail_keeps_the_original_offer_in_both_directions(self):
        for role in ROLES:
            with self.subTest(role=role):
                result = send(None, BOOK + '\n市场成交2.30', role)
                if role == 'sent':
                    self.assertEqual(result['message_intents'], ['BOND_INFO'])
                    self.assertEqual(result['quote_results'], [])
                    self.assertEqual(result['message_analysis']['target_quote_ids'], [])
                    mentions = result['message_analysis']['bond_mentions']
                    self.assertEqual(len(mentions), 1)
                    for bond in mentions:
                        self.assertTrue(bond.get('bond_name') or bond.get('bond_code'))
                        self.assertEqual(set(bond), {'bond_name', 'bond_code', 'market'})
                    self.assertEqual(books(result), {})
                else:
                    book, = books(result).values()
                    self.assertEqual(book, (2.51, 3600, 2.43, 4600))
                self.assertFalse(result['state']['deals'])
                self.assertFalse(result['message_analysis'].get('reported_deal'))

    def test_explicit_price_with_missing_reference_must_not_use_an_unrelated_live_order(self):
        order = send(None, ORDER, 'sent')
        result = send(order, '2.56成交', target_quote_id='sq-absent')
        self.assertEqual(offers(result), offers(order))
        self.assertFalse(result['state']['deals'])
        self.assertFalse(result['final_results'])

    def test_explicit_price_after_a_completed_execution_cannot_reprice_that_deal(self):
        closed = send(send(None, ORDER, 'sent'), 'done')
        original, = closed['state']['deals']
        result = send(closed, '2.56成交', 'sent')
        protected = next(d for d in result['state']['deals'] if d['deal_id'] == original['deal_id'])
        self.assertEqual(protected['fields'], original['fields'])

    def test_non_execution_language_never_updates_a_living_order(self):
        order = send(None, ORDER, 'sent')
        for i, text in enumerate(('2.56未成交', '2.56不成交', '2.56成交价暂时不出3.2k')):
            with self.subTest(variant=i):
                result = send(order, text)
                self.assertEqual(offers(result), offers(order))
                self.assertFalse(result['state']['deals'])
                self.assertFalse(result['message_analysis'].get('reported_deal'))

    def test_workflow_history_replay_packs_the_explicit_price_and_the_deal(self):
        import json

        from huaxia.spot_bond_workflow import prepare_spot_context

        origin = {'conversation_id': 'trade-price-replay', 'message_direction': 'sent',
                  'message_id': 'history-order', 'raw_text': ORDER}
        for role in ROLES:
            with self.subTest(role=role):
                msg = {**origin, 'message_direction': role, 'message_id': 'price-report', 'raw_text': '2.30成交'}
                packed = prepare_spot_context(json.dumps(msg), history_json=json.dumps([origin]))
                analysis = json.loads(packed['message_analysis_json'])
                self.assertEqual(analysis['primary_intent'], 'DEAL_REPORT')
                self.assertEqual(analysis['reported_deal']['yield_pct'], 2.30)
                deals = json.loads(packed['deal_results_json'])
                self.assertEqual(len(deals), 1)
                self.assertEqual(deals[0]['fields']['yield_pct'], 2.30)
