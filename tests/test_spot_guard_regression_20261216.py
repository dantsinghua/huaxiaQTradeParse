"""独立合成对话，验证成交后分流、市场参考、接受条件和目标归属。"""

import unittest

from huaxia.spot_bond_context import process_spot_message


ALPHA = '912786.SH 26蓝鹭01'
BETA = '912985.SH 26林丘02'
ORDER = f'{ALPHA} 2.27 bid 3000'
BOOK = f'4.3Y {ALPHA} 2.31/2.28 4200/3100 中债2.30'
OTHER_BOOK = f'2.6Y {BETA} 2.54/2.51 4200/3100 中债2.55'


def turn(previous, text, direction='received', **reference):
    state = previous['state'] if previous else None
    n = state['turn_seq'] + 1 if state else 1
    message = {
        'conversation_id': 'synthetic-spot-guards',
        'message_id': f'm{n}',
        'message_time': f'2026-12-16 11:15:{n:02d}',
        'message_direction': direction,
        'sender_id': 'peer' if direction == 'received' else 'owner',
        'raw_text': text,
        **reference,
    }
    return process_spot_message(message, state)


def terms(record):
    f = record['fields']
    return f['bond_code'], f['our_direction'], f.get('yield_pct'), f.get('volume_wan')


def counter_terms(inquiry):
    f = inquiry['fields']
    return f.get('counter_yield_pct'), f.get('counter_volume_wan')


class AfterExecutionTests(unittest.TestCase):
    def setUp(self):
        self.closed = turn(turn(None, ORDER, 'sent'), 'done')
        self.deal, = self.closed['deal_results']
        self.assertEqual(terms(self.deal)[1:], ('bid', 2.27, 3000))

    def assert_still_closed(self, result):
        self.assertFalse(result['deal_results'])
        self.assertFalse(result['amendment_results'])
        self.assertEqual(result['state']['deals'], self.closed['state']['deals'])
        self.assertEqual(result['state']['inquiries'], self.closed['state']['inquiries'])

    def test_bare_volume_does_not_start_another_order(self):
        self.assert_still_closed(turn(self.closed, '2500w'))

    def test_repeated_volume_with_settlement_neither_reopens_nor_amends(self):
        self.assert_still_closed(turn(self.closed, '明天+0 3000w'))

    def test_settlement_alone_neither_reopens_nor_amends(self):
        self.assert_still_closed(turn(self.closed, '明天+0'))

    def test_same_price_and_new_volume_without_authorization_stay_locked(self):
        self.assert_still_closed(turn(self.closed, '2.27 2500w'))

    def test_different_price_with_size_starts_new_negotiation(self):
        result = turn(self.closed, '2.24 2500w')
        self.assertEqual(result['state']['deals'], self.closed['state']['deals'])
        first, new = result['state']['inquiries']
        self.assertNotEqual(first['inquiry_id'], new['inquiry_id'])
        self.assertEqual(counter_terms(new), (2.24, 2500))

    def test_explicit_continuation_wins_even_with_deal_reference(self):
        result = turn(self.closed, '再拿2500', 'sent', reply_to_message_id='m2')
        first, new = result['state']['inquiries']
        self.assertNotEqual(first['inquiry_id'], new['inquiry_id'])
        self.assertEqual(new['fields']['volume_wan'], 2500)
        self.assertEqual(result['state']['deals'], self.closed['state']['deals'])

    def test_fresh_named_quote_and_done_create_independent_deal(self):
        fresh = turn(self.closed, f'{ALPHA} 2.24 bid 2500', 'sent')
        result = turn(fresh, 'done')
        original, new = result['state']['deals']
        self.assertEqual(terms(original), terms(self.deal))
        self.assertNotEqual(original['deal_id'], new['deal_id'])
        self.assertEqual(terms(new), (terms(self.deal)[0], 'bid', 2.24, 2500))

    def test_amendment_requires_explicit_intent_or_deal_reference(self):
        for result in (
            turn(self.closed, '成交量改为2500', 'sent'),
            turn(self.closed, '2500w', reply_to_message_id='m2'),
        ):
            amended, = result['state']['deals']
            self.assertEqual(amended['deal_id'], self.deal['deal_id'])
            self.assertEqual(terms(amended), (*terms(self.deal)[:3], 2500))
            self.assertEqual(len(result['state']['inquiries']), 1)

    def test_only_remaining_open_order_gets_the_undirected_size(self):
        pending = turn(None, f'{BETA} 2.51 bid 4700', 'sent')
        open_id = pending['current_results'][0]['inquiry_id']
        closed = turn(turn(pending, ORDER, 'sent'), 'done')
        self.assertEqual(terms(closed['deal_results'][0]), terms(self.deal))
        result = turn(closed, '2500w')
        self.assertEqual(result['message_analysis']['target_inquiry_ids'], [open_id])
        self.assertEqual(counter_terms(result['state']['inquiries'][0]), (None, 2500))
        self.assertEqual(result['state']['deals'], closed['state']['deals'])


class ReferenceQuoteTests(unittest.TestCase):
    def test_reference_keeps_both_legs_and_future_take_uses_the_original_offer(self):
        result = turn(None, BOOK + '\n市场成交2.35')
        quote, = result['quote_results']
        f = quote['fields']
        self.assertEqual((f['bid_yield_pct'], f['bid_volume_wan']), (2.31, 4200))
        self.assertEqual((f['ofr_yield_pct'], f['ofr_volume_wan']), (2.28, 3100))
        self.assertFalse(result['deal_results'])
        accepted = turn(result, '给我吧', 'sent')
        inquiry, = accepted['state']['inquiries']
        self.assertEqual(terms(inquiry)[1:], ('bid', 2.28, 3100))

    def test_reference_does_not_overwrite_negotiated_offer(self):
        result = turn(turn(None, ORDER, 'sent'), BOOK + '\n市场成交2.35')
        inquiry, = result['state']['inquiries']
        self.assertEqual(counter_terms(inquiry), (2.28, 3100))
        self.assertEqual(terms(inquiry)[1:], ('bid', 2.27, 3000))

    def test_standalone_reference_creates_no_proposal_to_accept(self):
        order = turn(None, ORDER, 'sent')
        info = turn(order, '市场成交2.35')
        self.assertEqual(counter_terms(info['state']['inquiries'][0]), (None, None))
        reply = turn(info, '好的', 'sent')
        self.assertFalse(reply['final_results'])
        self.assertFalse(reply['deal_results'])

    def test_reference_and_directed_own_price_keep_distinct_roles(self):
        result = turn(None, BOOK + '\n2.35成交，你ofr2.24')
        inquiry, = result['state']['inquiries']
        self.assertEqual(terms(inquiry)[1:3], ('ofr', 2.24))
        self.assertEqual(counter_terms(inquiry), (2.31, 4200))
        self.assertFalse(result['deal_results'])

    def test_price_only_firm_refresh_drops_old_quantity(self):
        result = turn(None, BOOK + '\nofr改到2.24')
        quote, = result['quote_results']
        self.assertEqual(quote['fields']['ofr_yield_pct'], 2.24)
        self.assertIsNone(quote['fields'].get('ofr_volume_wan'))

    def test_executable_offer_at_trade_price_keeps_its_explicit_size(self):
        result = turn(None, BOOK + '\n2.24成交价出2500w')
        quote, = result['quote_results']
        self.assertEqual(quote['fields']['ofr_yield_pct'], 2.24)
        self.assertEqual(quote['fields']['ofr_volume_wan'], 2500)
        self.assertFalse(result['deal_results'])


class AcceptedTermsTests(unittest.TestCase):
    def setUp(self):
        self.order = turn(None, ORDER, 'sent')

    def test_done_with_explicit_amount_aligns_accepted_terms_not_the_market(self):
        result = turn(self.order, 'done 2500w')
        deal, = result['deal_results']
        inquiry, = result['state']['inquiries']
        self.assertEqual(terms(deal)[1:], ('bid', 2.27, 2500))
        self.assertEqual(counter_terms(inquiry), (2.27, 2500))
        # 2026-12-23 口径（AGENTS.md / docs/私聊报价与成交上下文实施说明-20261223.md）：
        # 现券按实成量 2500 一次结案（remaining=0），原询价报量 3000 保存在 proposal_before_confirmation。
        self.assertEqual(inquiry['fields']['volume_wan'], 2500)
        self.assertEqual(inquiry['fields']['remaining_volume_wan'], 0)
        self.assertEqual(deal['proposal_before_confirmation']['volume_wan'], 3000)
        self.assertIsNone(inquiry['fields'].get('counter_market_ofr_volume_wan'))

    def test_directed_hit_accepts_the_only_available_price(self):
        result = turn(self.order, '我点2500w')
        inquiry, = result['final_results']
        self.assertEqual(counter_terms(inquiry), (2.27, 2500))
        self.assertEqual(terms(inquiry)[1:], ('bid', 2.27, 2500))

    def test_acceptance_does_not_change_reported_market_volume(self):
        order = turn(self.order, BOOK)
        result = turn(order, 'done 2500w')
        inquiry, = result['state']['inquiries']
        self.assertEqual(counter_terms(inquiry), (2.27, 2500))
        self.assertEqual(inquiry['fields']['counter_market_ofr_volume_wan'], 3100)
        self.assertEqual(inquiry['fields']['counter_market_ofr_yield_pct'], 2.28)

    def test_quantity_alone_is_not_acceptance(self):
        result = turn(self.order, '2500w')
        inquiry, = result['state']['inquiries']
        self.assertEqual(counter_terms(inquiry), (None, 2500))
        self.assertEqual(terms(inquiry)[1:], ('bid', 2.27, 3000))
        self.assertFalse(result['final_results'])

    def test_invalid_or_excess_quantity_does_not_authorize_confirmation(self):
        for phrase in ('我点4200w', 'done 4200w', '我点0w', 'done 0w'):
            with self.subTest():
                result = turn(self.order, phrase)
                self.assertFalse(result['deal_results'])
                self.assertFalse(result['final_results'])
                self.assertEqual(terms(result['current_results'][0]), terms(self.order['current_results'][0]))

    def test_conditional_question_and_element_ack_do_not_authorize_confirmation(self):
        for phrase in ('不行就我点2500w', '我点2500w吗', '量可以'):
            with self.subTest():
                result = turn(self.order, phrase)
                self.assertFalse(result['deal_results'])
                self.assertFalse(result['final_results'])
                self.assertEqual(counter_terms(result['current_results'][0]), (None, None))


class ShortReplyTargetTests(unittest.TestCase):
    def test_explicit_quote_wins_over_newer_focus_and_replied_message(self):
        earlier = turn(None, BOOK)
        quote_id = earlier['quote_results'][0]['quote_id']
        newer = turn(earlier, OTHER_BOOK)
        # 2026-12-23 口径（docs/私聊报价与成交上下文实施说明-20261223.md 第 2.6 节 / test_private_bond_name_priority.py）：
        # target_quote_id 与指向另一条报价的 reply_to_message_id 冲突时须拦截（REFERENCE_TARGET_CONFLICT）；
        # 无冲突的显式 target_quote_id（单传或配一致的 reply_to_message_id='m1'）仍胜过较新焦点。
        conflict = turn(newer, '给我吧', 'sent', target_quote_id=quote_id, reply_to_message_id='m2')
        self.assertEqual(conflict['processing_status'], 'needs_clarification')
        self.assertIn('REFERENCE_TARGET_CONFLICT', [i['code'] for i in conflict['issues']])
        self.assertFalse(conflict['final_results'])
        for ref in ({'target_quote_id': quote_id}, {'target_quote_id': quote_id, 'reply_to_message_id': 'm1'}):
            reply = turn(newer, '给我吧', 'sent', **ref)
            accepted, = reply['final_results']
            self.assertIn(quote_id, accepted['related_quote_ids'])
            self.assertEqual(terms(accepted)[1:], ('bid', 2.28, 3100))

    def test_missing_quote_reference_does_not_fall_back_to_another_bond(self):
        books = turn(turn(None, BOOK), OTHER_BOOK)
        result = turn(books, '给我吧', 'sent', target_quote_id='sq-missing')
        self.assertFalse(result['state']['inquiries'])
        self.assertFalse(result['state']['deals'])

    def test_two_equally_executable_orders_require_disambiguation_before_done(self):
        orders = turn(turn(None, ORDER, 'sent'), f'{BETA} 2.27 bid 3000', 'sent')
        self.assertEqual(len(orders['current_results']), 2)
        result = turn(orders, 'done')
        self.assertFalse(result['deal_results'])
        self.assertFalse(result['final_results'])
        self.assertEqual(result['state']['inquiries'], orders['state']['inquiries'])

    def test_reply_id_selects_the_first_of_two_executable_orders(self):
        orders = turn(turn(None, ORDER, 'sent'), f'{BETA} 2.27 bid 3000', 'sent')
        first, second = orders['current_results']
        result = turn(orders, 'done', reply_to_message_id='m1')
        deal, = result['deal_results']
        self.assertEqual(deal['inquiry_id'], first['inquiry_id'])
        self.assertEqual(result['current_results'][1], second)

    def test_ambiguous_reference_to_batch_cannot_pick_one_quote_silently(self):
        batch = turn(None, BOOK + '\n' + OTHER_BOOK)
        self.assertEqual(len(batch['quote_results']), 2)
        result = turn(batch, '给我吧', 'sent', reply_to_message_id='m1')
        self.assertFalse(result['final_results'])
        self.assertFalse(result['state']['deals'])

    def test_explicit_batch_take_then_done_still_fills_both_targets(self):
        batch = turn(None, BOOK + '\n' + OTHER_BOOK)
        accepted = turn(batch, '这两只都要', 'sent')
        result = turn(accepted, 'done')
        self.assertEqual(len(result['deal_results']), 2)
        self.assertEqual({terms(d)[2:] for d in result['deal_results']}, {(2.28, 3100), (2.51, 3100)})


class DeicticOrderTests(unittest.TestCase):
    def setUp(self):
        self.batch = turn(None, BOOK + '\n' + OTHER_BOOK)
        first, _ = self.batch['quote_results']
        self.first_id = first['quote_id']

    def test_singular_buy_or_sale_needs_one_unambiguous_quote(self):
        for i, phrase in enumerate(('这只给我吧', '那只出给你', '这支我要了', '这笔我卖给你')):
            with self.subTest(variant=i):
                result = turn(self.batch, phrase, 'sent')
                self.assertFalse(result['state']['inquiries'])
                self.assertFalse(result['state']['deals'])
                self.assertEqual(result['processing_status'], 'needs_clarification')

    def test_single_reference_to_a_multi_quote_message_is_not_an_explicit_lot(self):
        result = turn(self.batch, '这笔给你', 'sent', reply_to_message_id='m1')
        self.assertFalse(result['state']['inquiries'])
        self.assertEqual(result['processing_status'], 'needs_clarification')

    def test_explicit_lot_resolves_buy_and_sale_against_their_own_opposite_leg(self):
        for side, phrase, price, size in (
            ('bid', '这支我要了', 2.28, 3100),
            ('ofr', '那只出给你', 2.31, 4200),
        ):
            with self.subTest(side=side):
                result = turn(self.batch, phrase, 'sent', target_quote_id=self.first_id)
                accepted, = result['final_results']
                self.assertIn(self.first_id, accepted['related_quote_ids'])
                self.assertEqual(terms(accepted)[1:], (side, price, size))

    def test_deictic_buy_after_only_one_quote_remains_executable(self):
        result = turn(turn(None, BOOK), '这只给我吧', 'sent')
        accepted, = result['final_results']
        self.assertEqual(terms(accepted)[1:], ('bid', 2.28, 3100))

    def test_negative_or_question_stays_non_executable_even_with_explicit_lot(self):
        for i, phrase in enumerate(('这支我不拿', '这笔给我可以吗')):
            with self.subTest(variant=i):
                result = turn(self.batch, phrase, 'sent', target_quote_id=self.first_id)
                self.assertFalse(result['final_results'])
                self.assertFalse(result['deal_results'])


class FirstQuantityReplyTests(unittest.TestCase):
    def setUp(self):
        self.pending = turn(None, f'{ALPHA} 2.27还有量吗', 'sent')
        self.orders = turn(self.pending, f'{BETA} 2.51 bid 4700', 'sent')
        self.older, self.newer = self.orders['current_results']
        self.assertTrue(self.older.get('has_pending_ask'))

    def test_immediate_pure_quantity_answers_the_newly_placed_order(self):
        reply = turn(self.orders, '1800w')
        self.assertEqual(reply['message_analysis']['target_inquiry_ids'], [self.newer['inquiry_id']])
        older, newer = reply['current_results']
        self.assertEqual(counter_terms(older), (None, None))
        self.assertEqual(counter_terms(newer), (None, 1800))
        self.assertEqual(terms(newer), terms(self.newer))

    def test_explicit_reply_to_pending_order_beats_proximity(self):
        reply = turn(self.orders, '1800w', reply_to_message_id='m1')
        self.assertEqual(reply['message_analysis']['target_inquiry_ids'], [self.older['inquiry_id']])
        older, newer = reply['current_results']
        self.assertEqual(counter_terms(older), (None, 1800))
        self.assertEqual(counter_terms(newer), (None, None))

    def test_closed_newer_order_yields_to_the_only_still_pending_order(self):
        closed = turn(self.orders, 'done', reply_to_message_id='m2')
        deal, = closed['deal_results']
        self.assertEqual(deal['inquiry_id'], self.newer['inquiry_id'])
        reply = turn(closed, '1800w')
        self.assertEqual(reply['message_analysis']['target_inquiry_ids'], [self.older['inquiry_id']])
        self.assertEqual(reply['state']['deals'], closed['state']['deals'])
        self.assertEqual(counter_terms(reply['current_results'][0]), (None, 1800))


class ConditionalPriceTests(unittest.TestCase):
    def setUp(self):
        self.order = turn(None, ORDER, 'sent')

    def test_failure_condition_blocks_even_pronouns_spaces_and_embedded_prices(self):
        variants = (
            '不成 的话 那我们 就 2.24 拿',
            '不行的话，我就 2.24 拿',
            '谈不到的话 那 我 也就 2.24 拿',
            '不行的话 那 我 2.24 就拿',
            '拿不到的话 您 就 改到2.24',
            '谈不到的话 我们就 1800w 拿',
        )
        for i, phrase in enumerate(variants):
            with self.subTest(variant=i):
                reply = turn(self.order, phrase, 'sent')
                self.assertFalse(reply['amendment_results'])
                self.assertFalse(reply['state']['deals'])
                self.assertFalse(reply['final_results'])
                only, = reply['current_results']
                self.assertEqual(terms(only), terms(self.order['current_results'][0]))

    def test_independent_quote_survives_the_conditional_fallback_in_the_same_message(self):
        for i, phrase in enumerate(('2.24 bid，谈不到的话 那我们就2.35拿', '2.24 bid  谈不到的话  我就 2.35 拿')):
            with self.subTest(variant=i):
                reply = turn(self.order, phrase, 'sent')
                inquiry, = reply['current_results']
                self.assertEqual(terms(inquiry)[1:], ('bid', 2.24, 3000))
                self.assertFalse(reply['final_results'])
                self.assertFalse(reply['state']['deals'])


class HistoricalTradeSizeTests(unittest.TestCase):
    def test_reference_price_and_volume_cannot_become_a_live_counter_offer(self):
        order = turn(None, ORDER, 'sent')
        for i, phrase in enumerate(('市场成交2.35 2500w', '市场成交2.35，量2500万', '市场成交量2500万，价格2.35')):
            with self.subTest(variant=i):
                result = turn(order, phrase)
                inquiry, = result['current_results']
                self.assertEqual(counter_terms(inquiry), (None, None))
                self.assertEqual(terms(inquiry), terms(order['current_results'][0]))
                self.assertFalse(result['state']['deals'])

    def test_reference_volume_does_not_replace_book_size_or_the_next_acceptance(self):
        quoted = turn(None, BOOK + '\n市场成交2.35 2500w')
        quote, = quoted['quote_results']
        self.assertEqual(quote['fields']['ofr_volume_wan'], 3100)
        result = turn(quoted, '这只给我吧', 'sent')
        accepted, = result['final_results']
        self.assertEqual(terms(accepted)[1:], ('bid', 2.28, 3100))

    def test_new_offer_uses_its_own_amount_after_a_sized_market_reference(self):
        result = turn(turn(None, ORDER, 'sent'), '刚成交2.35 2500w，现在2.24出1800w')
        inquiry, = result['current_results']
        self.assertEqual(counter_terms(inquiry), (2.24, 1800))
        self.assertFalse(result['deal_results'])

    def test_new_price_without_volume_does_not_pick_up_a_historical_trade_size(self):
        result = turn(None, BOOK + '\n市场成交2.35，ofr改到2.24')
        quote, = result['quote_results']
        self.assertEqual(quote['fields']['ofr_yield_pct'], 2.24)
        self.assertIsNone(quote['fields'].get('ofr_volume_wan'))


class ExecutableQuantityTests(unittest.TestCase):
    def setUp(self):
        self.order = turn(None, ORDER, 'sent')
        self.proposal = turn(self.order, BOOK)

    def test_invalid_or_excess_done_is_blocked_with_identifiers_and_verb_suffixes(self):
        variants = (
            f'{ALPHA} done 4200w', f'{ALPHA} 0w done', '这笔 done 0w', '这笔 done 4200w',
            '0w成交了', '4200w成交了', '-4200w done', 'done 0001',
        )
        for direction, source in (('sent', self.proposal), ('received', self.order)):
            source_order, = source['current_results']
            for i, phrase in enumerate(variants):
                with self.subTest(direction=direction, variant=i):
                    result = turn(source, phrase, direction)
                    self.assertFalse(result['state']['deals'])
                    self.assertFalse(result['final_results'])
                    inquiry, = result['current_results']
                    self.assertEqual(terms(inquiry), terms(source_order))
                    self.assertEqual(counter_terms(inquiry), counter_terms(source_order))

    def test_our_zero_and_negative_quantities_cannot_become_executable(self):
        for i, phrase in enumerate(('我点0w', '给我0w', '给我-1800w')):
            with self.subTest(variant=i):
                result = turn(self.proposal, phrase, 'sent')
                self.assertFalse(result['final_results'])
                self.assertFalse(result['state']['deals'])
                inquiry, = result['current_results']
                self.assertEqual(terms(inquiry), terms(self.proposal['current_results'][0]))

    def test_request_above_available_size_stays_negotiable(self):
        for i, phrase in enumerate(('要4200w', '给我4200w', '4200w给我')):
            with self.subTest(variant=i):
                result = turn(self.proposal, phrase, 'sent')
                self.assertFalse(result['final_results'])
                self.assertFalse(result['state']['deals'])
                inquiry, = result['current_results']
                self.assertEqual(inquiry['status'], 'negotiating')
                self.assertEqual(inquiry['fields']['volume_wan'], 4200)
                self.assertEqual(counter_terms(inquiry), (2.28, 3100))

    def test_smaller_partial_take_can_still_accept_the_quoted_price(self):
        result = turn(self.proposal, '要1800w', 'sent')
        accepted, = result['final_results']
        self.assertEqual(terms(accepted)[1:], ('bid', 2.28, 1800))
        self.assertEqual(accepted['fields']['counter_market_ofr_volume_wan'], 3100)

    def test_repeated_done_with_a_different_quantity_cannot_edit_locked_order(self):
        closed = turn(self.order, 'done')
        for i, phrase in enumerate(('done 4200w', 'done 0w', 'done 2500w')):
            with self.subTest(variant=i):
                result = turn(closed, phrase)
                self.assertEqual(result['state']['deals'], closed['state']['deals'])
                self.assertEqual(result['state']['inquiries'], closed['state']['inquiries'])

    def test_quantity_that_fits_both_orders_cannot_select_a_target(self):
        orders = turn(self.order, f'{BETA} 2.27 bid 3000', 'sent')
        for i, phrase in enumerate(('done 2500w', '我点2500w', '这笔 done 2500w')):
            with self.subTest(variant=i):
                result = turn(orders, phrase)
                self.assertFalse(result['final_results'])
                self.assertFalse(result['state']['deals'])
                self.assertEqual(result['state']['inquiries'], orders['state']['inquiries'])

    def test_quantity_with_unambiguous_reply_can_accept_one_of_two_equal_orders(self):
        orders = turn(self.order, f'{BETA} 2.27 bid 3000', 'sent')
        first, second = orders['current_results']
        for i, phrase in enumerate(('done 2500w', '我点2500w', '这笔 done 2500w')):
            with self.subTest(variant=i):
                result = turn(orders, phrase, reply_to_message_id='m1')
                accepted, = result['final_results']
                self.assertEqual(accepted['inquiry_id'], first['inquiry_id'])
                self.assertEqual(result['current_results'][1], second)


def broker_ticket(volume):
    return f'{ALPHA} 2.27 {volume} 12.17+0 北岚理财 出给 华夏理财'


class FormalTicketAndContinuationTests(unittest.TestCase):
    def test_two_formal_fills_reduce_the_remaining_quantity_separately(self):
        # 2026-12-23 口径（AGENTS.md）：现券按实成量一次结案，首张 1800 正式回单即结案原询价
        # （filled=1800, remaining=0，原 3000 留于 proposal_before_confirmation），次张 1200 另编独立成交。
        order = turn(None, ORDER, 'sent')
        first = turn(order, broker_ticket(1800))
        closed, = first['current_results']
        self.assertEqual(closed['status'], 'filled')
        self.assertEqual(closed['fields']['filled_volume_wan'], 1800)
        self.assertEqual(closed['fields']['remaining_volume_wan'], 0)
        self.assertEqual(first['deal_results'][0]['proposal_before_confirmation']['volume_wan'], 3000)
        second = turn(first, broker_ticket(1200))
        a, b = second['state']['deals']
        self.assertNotEqual(a['deal_id'], b['deal_id'])
        self.assertEqual(a['inquiry_id'], closed['inquiry_id'])
        self.assertIsNone(b['inquiry_id'])
        filled, = second['current_results']
        self.assertEqual(filled['status'], 'filled')
        self.assertEqual(filled['fields']['filled_volume_wan'], 1800)
        self.assertEqual(filled['fields']['remaining_volume_wan'], 0)

    def test_first_formal_ticket_only_confirms_the_oral_deal_once(self):
        oral = turn(turn(None, ORDER, 'sent'), 'done')
        result = turn(oral, broker_ticket(3000))
        confirmed, = result['state']['deals']
        self.assertEqual(confirmed['deal_id'], oral['deal_results'][0]['deal_id'])
        self.assertEqual(confirmed['status'], 'confirmed')
        self.assertEqual(result['current_results'][0]['fields']['filled_volume_wan'], 3000)

    def test_larger_unlinked_formal_ticket_remains_independent_of_smaller_order(self):
        # 2026-12-23 口径（AGENTS.md / docs/现券成交锁定与改成交-开发修改说明.md）：
        # 询价量不构成额度上限，唯一同券同向同价在谈询价可由 4200 正式回单一次结案（快照保留原 3000）；
        # 已结案后，后续另一张 4200 回单仍独立建单（inquiry_id=None）。
        order = turn(None, ORDER, 'sent')
        result = turn(order, broker_ticket(4200))
        deal, = result['deal_results']
        self.assertEqual(terms(deal)[1:], ('bid', 2.27, 4200))
        self.assertEqual(deal['inquiry_id'], order['current_results'][0]['inquiry_id'])
        self.assertEqual(deal['proposal_before_confirmation']['volume_wan'], 3000)
        self.assertEqual(result['current_results'][0]['fields']['filled_volume_wan'], 4200)
        self.assertEqual(result['current_results'][0]['fields']['remaining_volume_wan'], 0)
        # 已结案后，后续另一笔不同量的完整回单独立建单（inquiry_id=None），不与原询价关联。
        extra = turn(result, broker_ticket(3600))
        self.assertIsNone(extra['deal_results'][0].get('inquiry_id'))
        self.assertNotEqual(extra['deal_results'][0]['deal_id'], deal['deal_id'])

    def test_explicit_continuation_and_done_have_their_own_price_and_quantity(self):
        original = turn(turn(None, ORDER, 'sent'), 'done')
        renewed = turn(original, '继续要 2.24 bid 1800w', 'sent')
        result = turn(renewed, 'done')
        previous, next_deal = result['state']['deals']
        self.assertEqual(terms(previous), terms(original['deal_results'][0]))
        self.assertNotEqual(previous['inquiry_id'], next_deal['inquiry_id'])
        self.assertNotEqual(previous['deal_id'], next_deal['deal_id'])
        self.assertEqual(terms(next_deal)[1:], ('bid', 2.24, 1800))


class ClauseBoundaryTests(unittest.TestCase):
    def test_pronoun_position_or_separator_cannot_select_last_quote(self):
        batch = turn(None, BOOK + '\n' + OTHER_BOOK)
        qid = batch['quote_results'][0]['quote_id']
        for i, phrase in enumerate(('这张，我要了', '我这只要了', '这个我就要了', '这笔，我给你吧')):
            with self.subTest(variant=i):
                ambiguous = turn(batch, phrase, 'sent')
                self.assertFalse(ambiguous['state']['inquiries'])
                self.assertFalse(ambiguous['state']['deals'])
                resolved = turn(batch, phrase, 'sent', target_quote_id=qid)
                accepted, = resolved['final_results']
                self.assertIn(qid, accepted['related_quote_ids'])

    def test_conditional_prefix_and_threshold_numbers_are_not_firm_quotes(self):
        order = turn(None, ORDER, 'sent')
        clauses = ('如果不行，我就2.24拿', '如果谈不到2.27，那我们就2.24拿',
                   '如果2.31没拿到，就2.24给我', '2.31不行，就2.24拿')
        for i, phrase in enumerate(clauses):
            with self.subTest(variant=i):
                result = turn(order, phrase, 'sent')
                self.assertFalse(result['amendment_results'])
                self.assertFalse(result['final_results'])
                self.assertEqual(terms(result['current_results'][0]), terms(order['current_results'][0]))

    def test_independent_change_after_condition_survives(self):
        order = turn(None, ORDER, 'sent')
        result = turn(order, '如果谈不到，就2.24拿；另改价到2.31', 'sent')
        self.assertEqual(terms(result['current_results'][0])[1:], ('bid', 2.31, 3000))
        self.assertFalse(result['state']['deals'])

    def test_labeled_reference_quantity_does_not_create_a_live_offer(self):
        order = turn(None, ORDER, 'sent')
        for i, phrase in enumerate(('市场成交2.35 数量2500万', '市场成交收益率2.35 数量2500万')):
            with self.subTest(variant=i):
                result = turn(order, phrase)
                self.assertEqual(counter_terms(result['current_results'][0]), (None, None))
                self.assertFalse(result['state']['deals'])

    def test_separate_offer_quantity_supersedes_the_reference_quantity(self):
        order = turn(None, ORDER, 'sent')
        result = turn(order, '市场成交2.35 2500w，出1800w')
        inquiry, = result['current_results']
        self.assertEqual(inquiry['fields']['counter_volume_wan'], 1800)
        self.assertFalse(result['state']['deals'])


class ConfirmationNumberTests(unittest.TestCase):
    def setUp(self):
        received = turn(None, ORDER, 'sent')
        self.cases = (('received', received), ('sent', turn(received, BOOK)))

    def test_zero_or_alternative_sizes_cannot_fall_back_to_a_full_fill(self):
        for direction, source in self.cases:
            for i, phrase in enumerate(('0.0 done', '1800w或2500w done')):
                with self.subTest(direction=direction, variant=i):
                    result = turn(source, phrase, direction)
                    self.assertFalse(result['state']['deals'])
                    self.assertFalse(result['final_results'])
                    self.assertEqual(terms(result['current_results'][0]), terms(source['current_results'][0]))

    def test_negative_confirmation_size_must_not_turn_into_a_positive_quote(self):
        for direction, source in self.cases:
            for i, phrase in enumerate(('done -1800w', '我点-1800w')):
                with self.subTest(direction=direction, variant=i):
                    result = turn(source, phrase, direction)
                    inquiry, = result['current_results']
                    prior, = source['current_results']
                    self.assertFalse(result['state']['deals'])
                    self.assertEqual(terms(inquiry), terms(prior))
                    self.assertEqual(counter_terms(inquiry), counter_terms(prior))

    def test_one_price_and_one_explicit_amount_are_not_alternative_sizes(self):
        for direction, source in self.cases:
            with self.subTest(direction=direction):
                result = turn(source, '2.27 1800w done', direction)
                deal, = result['deal_results']
                self.assertEqual(terms(deal)[2:], (2.27, 1800))
