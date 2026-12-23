"""用对手双边盘口验收口头确认。先定报价侧，再选择分档和核量。"""
import unittest

from huaxia.spot_bond_context import process_spot_message


SECURITY = '2621011.IB 26农行永续03A'
SPLIT = '1300(行权)+2200(到期)'


def step(state, text, *, sent=True, ref=None, target=None, untimed=False):
    seq = state.get('turn_seq', 0) + 1
    msg = dict(message_id='msg' + str(seq), conversation_id='two-sided-book', source_account_id='test',
               conversation_type='single', message_time=f'2026-12-23T10:30:{seq:02d}+08:00',
               message_direction='sent' if sent else 'received', our_trader_name='本方交易员',
               sender_id='local' if sent else 'other', counterparty_name='向阳银行',
               content_type='text', raw_text=text, llm_enabled=False)
    if ref:
        msg['reply_to_message_id'] = 'msg' + str(ref)
    if target:
        msg['target_quote_id'] = target
    if untimed:
        msg.pop('message_time')
    return process_spot_message(msg, state)


def quote(state=None, *, bid='1800', ofr='2000', prices='2.43/2.42'):
    text = '3.54Y ' + SECURITY + ' ' + prices + ' ' + bid + '/' + ofr
    return step(state or {}, text, sent=False)['state']


class ExecutionSide(unittest.TestCase):
    def assert_fill(self, out, direction, rate, size, exercise=None):
        deal, = out['deal_results']
        order, = out['state']['inquiries']
        self.assertEqual(order['inquiry_id'], deal['inquiry_id'])
        self.assertEqual(order['fields']['our_direction'], direction)
        self.assertNotEqual(order['fields'].get('our_direction_source'), 'default_bid')
        f = deal['fields']
        self.assertEqual((f['our_direction'], f['yield_pct'], f['volume_wan']), (direction, rate, size))
        self.assertEqual(f['seller_raw' if direction == 'bid' else 'buyer_raw'], '向阳银行')
        self.assertEqual(deal['credited_volume_wan'], size)
        self.assertEqual(order['fields']['filled_volume_wan'], size)
        if exercise:
            self.assertEqual(f['exercise_flag'], exercise)
            self.assertEqual(order['fields']['exercise_flag'], exercise)
            self.assertEqual(order['fields']['counter_volume_wan'], 2200)

    def assert_held(self, state, text, ref=None):
        out = step(state, text, ref=ref)
        self.assertFalse(out['deal_results'])
        self.assertFalse(out['amendment_results'])
        self.assertEqual(out['state']['deals'], state['deals'])
        self.assertEqual(out['state']['inquiries'], state['inquiries'])
        self.assertTrue(set(x['code'] for x in out['issues']) &
                        {'DEAL_DIRECTION_UNRESOLVED', 'DEAL_VOLUME_CONFLICT', 'OUR_DIRECTION_CONFLICT'})

    def test_unique_second_lot_identifies_the_opposite_side(self):
        for side, rate in [('bid', 2.42), ('ofr', 2.43)]:
            cfg = {'ofr': SPLIT} if side == 'bid' else {'bid': SPLIT}
            for ref in (None, 1):
                for text, amount in [('第二档成交1000万', 1000), ('第二档成交', 2200), ('到期成交1000万', 1000)]:
                    with self.subTest(side=side, ref=ref, text=text):
                        self.assert_fill(step(quote(**cfg), text, ref=ref), side, rate, amount, '到期')

    def test_tied_sides_require_direction_or_one_price(self):
        book = quote(bid=SPLIT, ofr=SPLIT)
        for ref in (None, 1):
            for action, side, rate in [('点', 'bid', 2.42), ('给你', 'ofr', 2.43),
                                       ('2.42 ', 'bid', 2.42), ('2.43 ', 'ofr', 2.43)]:
                with self.subTest(action=action, ref=ref):
                    out = step(book, '第二档' + action + '1000万成交', ref=ref)
                    self.assert_fill(out, side, rate, 1000, '到期')
            for text in ('第二档成交', '第二档成交1000万', '到期成交1000万', '第二档2.55 1000万成交'):
                with self.subTest(text=text, ref=ref):
                    self.assert_held(book, text, ref)

    def test_short_taking_action_uses_the_requested_lot_without_auto_dealing(self):
        book = quote(ofr=SPLIT)
        for ref in (None, 1):
            for text in ('第二档点', '点第二档', '第二档要', '第二档收', '第二档点了'):
                with self.subTest(text=text, ref=ref):
                    result = step(book, text, ref=ref)
                    self.assertFalse(result['deal_results'])
                    order, = result['state']['inquiries']
                    terms = order['fields']
                    self.assertEqual(order['status'], 'matched')
                    self.assertEqual((terms['our_direction'], terms['yield_pct'], terms['volume_wan'],
                                      terms['exercise_flag']), ('bid', 2.42, 2200, '到期'))
                    self.assertFalse(terms['filled_volume_wan'])
        for text in ('第二档点吗', '第二档点不了', '如果可以第二档点', '第二档点位再看'):
            with self.subTest(text=text):
                result = step(book, text)
                self.assertFalse(result['deal_results'])
                self.assertFalse(result['final_results'])

    def test_exercise_condition_stays_on_its_quoted_side(self):
        for terms, action, side, rate in (('1800/' + SPLIT, '你ofr 2.43', 'ofr', 2.43),
                                          (SPLIT + '/1800', '你bid 2.42', 'bid', 2.42)):
            with self.subTest(terms=terms):
                out = step({}, '3.54Y ' + SECURITY + ' 2.43/2.42 ' + terms + '\n' + action, sent=False)
                inquiry, = out['state']['inquiries']
                f = inquiry['fields']
                self.assertEqual((f['our_direction'], f['counter_yield_pct'], f['counter_volume_wan']),
                                 (side, rate, 1800))
                self.assertIsNone(f.get('exercise_flag'))

    def test_no_fallback_to_another_leg_or_invented_volume(self):
        for ref in (None, 1):
            for kwargs, text in [
                    ({'ofr': SPLIT}, '第二档给你1000万成交'),
                    ({'bid': SPLIT}, '第二档要1000万成交'),
                    ({'ofr': SPLIT}, '第二档行权成交1000万'),
                    ({'ofr': SPLIT}, '第二档点2300万成交'),
                    ({'ofr': SPLIT}, '第三档成交1000万'),
                    ({'ofr': SPLIT}, '第二档和第一档点1600万成交'),
                    ({'ofr': SPLIT}, '第一档和第二档给我1000万成交'),
                    ({}, '第二档点1000万成交'),
                    ({'prices': '2.42/2.42'}, '2.42 1000万 done')]:
                with self.subTest(text=text, ref=ref):
                    self.assert_held(quote(**kwargs), text, ref)

    def test_bilateral_confirmation_has_no_default_side(self):
        for sent in (False, True):
            for side, rate in [('bid', 2.42), ('ofr', 2.43)]:
                with self.subTest(sent=sent, side=side):
                    result = step(quote(), f'{SECURITY} 1000万 {rate} 行权 done', sent=sent)
                    self.assert_fill(result, side, rate, 1000)
            with self.subTest(sent=sent):
                res = step({}, SECURITY + ' 1200万 2.45 done', sent=sent)
                self.assertFalse(res['state']['deals'])
                self.assertFalse(res['deal_results'])
                self.assertIn('DEAL_DIRECTION_UNRESOLVED', [e['code'] for e in res['issues']])

    def test_existing_order_limits_the_available_side_without_changing_its_price(self):
        for direction, price, wrong in [('bid', 2.42, '给你'), ('ofr', 2.43, '要')]:
            with self.subTest(direction=direction):
                first = step({}, SECURITY + ' ' + direction + ' 2.45 3800万')
                active = quote(first['state'], bid=SPLIT, ofr=SPLIT)
                self.assert_held(active, '第二档' + wrong + '1000万成交', 2)
                self.assert_fill(step(active, '第二档成交1000万', ref=2), direction, price, 1000, '到期')

    def test_receipt_can_repeat_our_explicit_same_price_direction(self):
        for direction in ('bid', 'ofr'):
            start = step({}, SECURITY + ' ' + direction + ' 2.39 1800万')['state']
            with self.subTest(side=direction):
                same = step(start, SECURITY + ' ' + direction + ' 2.39 1800万 done', sent=False)
                self.assert_fill(same, direction, 2.39, 1800)
                different = step(start, SECURITY + ' ' + direction + ' 2.38 1800万 done', sent=False)
                self.assertFalse(different['deal_results'])
                for declaration in (('我方买入', '我也收') if direction == 'bid' else ('我方卖出', '我也出')):
                    other = step(start, SECURITY + ' ' + declaration + ' ' + direction + ' 2.39 1800万成交',
                                 sent=False)
                    self.assertFalse(other['deal_results'])
                    self.assertFalse(other['state']['deals'])


ASK = SECURITY + ' BID 2.41 2600万'
PEER = SECURITY + ' OFR 2.39 1800万'
FIRST = '3.54Y ' + SECURITY + ' 2.31/2.30 2300/2500'
OTHER = '2.17Y 2621021.IB 26工行永续06B 2.24/2.23 2100/1900'


class NegotiationAndMarket(unittest.TestCase):
    def test_explicit_opposite_proposal_cannot_borrow_the_old_leg(self):
        for ours, peer in (('OFR', 'BID'), ('BID', 'OFR')):
            initial = step({}, SECURITY + ' ' + ours + ' 2.41 2600万')['state']
            prev = step(initial, SECURITY + ' ' + peer + ' 2.43 2800万', sent=False)['state']
            revised = step(prev, SECURITY + ' ' + ours + ' 2.41 1600万', sent=False)
            posted = revised['quote_results'][0]
            self.assertFalse(posted['fields'].get('echo_of_message_id'))
            self.assertEqual(revised['state']['inquiries'][0], prev['inquiries'][0])
            for request in ({'ref': 3}, {'target': posted['quote_id']}):
                with self.subTest(ours=ours, reference=request):
                    large = step(revised['state'], '成交2000万', **request)
                    self.assertFalse(large['deal_results'])
                    self.assertEqual(large['state']['inquiries'], revised['state']['inquiries'])
                    small = step(revised['state'], '成交1000万', **request)
                    deal, = small['deal_results']
                    self.assertEqual((deal['quote_id'], deal['fields']['our_direction'],
                                      deal['fields']['yield_pct'], deal.get('credited_volume_wan')),
                                     (posted['quote_id'], peer.lower(), 2.41, 1000))

    def test_one_active_quote_and_its_inquiry_are_one_reference(self):
        start = step({}, SECURITY + ' OFR 2.41 2600万')['state']
        book = step(start, FIRST + '\n' + OTHER, sent=False)['state']
        echo = step(book, SECURITY + ' OFR 2.41 1600万', sent=False)['state']
        for sent in (False, True):
            for text, amount in (('成交', 1600), ('成交1200万', 1200)):
                with self.subTest(sent=sent, text=text):
                    res = step(echo, text, sent=sent, ref=3)
                    fill, = res['deal_results']
                    self.assertEqual((fill['fields']['our_direction'], fill['fields']['yield_pct'],
                                      fill['fields']['volume_wan']), ('ofr', 2.41, amount))

    def test_earlier_directed_offer_needs_real_evidence_and_no_new_execution(self):
        first = step({}, '3.21Y 2621028.IB 26建行永续07A 2.32 1900万', sent=False)['state']
        directed = step(first, 'ofr', sent=False)['state']
        new = step(directed, FIRST + '\n' + OTHER, sent=False)['state']
        for action in ('成交', '给我1600万成交', '点1600万成交'):
            result = step(new, action)
            self.assertFalse(result['deal_results'])
            self.assertFalse(result['state']['deals'])

    def test_new_table_must_not_select_last_row_or_override_quote_id(self):
        for rows in ((FIRST, OTHER), (OTHER, FIRST)):
            table = step({}, '\n'.join(rows), sent=False)['state']
            first = next(q['quote_id'] for q in table['quotes'] if q['fields']['bond_code'] == '2621011')
            for word in ('点', '给你', '给我'):
                command = word + '1600万成交'
                with self.subTest(first=rows[0], action=word):
                    self.assertFalse(step(table, command)['deal_results'])
                    self.assertFalse(step(table, command, ref=1)['deal_results'])
                    mismatch = step(table, '26工行永续06B ' + command, target=first)
                    self.assertIn('REFERENCE_TARGET_CONFLICT', [x['code'] for x in mismatch['issues']])
                    self.assertFalse(mismatch['deal_results'])
                    deal, = step(table, command, target=first)['deal_results']
                    self.assertEqual(deal['quote_id'], first)
                    self.assertEqual(deal['fields']['bond_code'], '2621011')
                    self.assertEqual(deal['fields']['yield_pct'], 2.31 if word == '给你' else 2.30)

    def test_other_business_and_noop_messages_do_not_take_a_leg(self):
        table = step({}, FIRST + '\n' + OTHER, sent=False)['state']
        for text in ('收到', '收到了', '点位看看', '先别成交', '如果领导同意就成交'):
            with self.subTest(text=text):
                out = step(table, text)
                self.assertNotIn('AMBIGUOUS_BATCH_TARGET', [e['code'] for e in out['issues']])
                self.assertEqual(out['state']['inquiries'], [])
                self.assertFalse(out['deal_results'])
        selected = table['quotes'][0]['quote_id']
        for name in ('2621041.IB 26建行永续08A', '26建行永续08A'):
            with self.subTest(name=name):
                denied = step(table, name + ' 点1600万成交', target=selected)
                self.assertFalse(denied['state']['inquiries'])
                self.assertFalse(denied['state']['deals'])
                self.assertIn('REFERENCE_TARGET_CONFLICT', [e['code'] for e in denied['issues']])

    def test_first_response_to_a_matched_basket_is_not_an_unrelated_board(self):
        request = step({}, ASK + '\n2621021.IB 26工行永续06B BID 2.27 1200万')['state']
        self.assertEqual(len(request['inquiries']), 2)
        for rows in ((FIRST, OTHER), (OTHER, FIRST)):
            reply = step(request, '\n'.join(rows), sent=False)
            current = reply['state']['inquiries']
            self.assertEqual([x['inquiry_id'] for x in current], [x['inquiry_id'] for x in request['inquiries']])
            self.assertEqual([x['fields']['counter_yield_pct'] for x in current], [2.30, 2.23])

    def test_pending_first_replies_match_one_row_at_a_time(self):
        for rows in ((FIRST, OTHER), (OTHER, FIRST)):
            for together in (False, True):
                with self.subTest(first=rows[0], two=together):
                    old = step({}, ASK)['state']
                    if together:
                        old = step(old, '2621021.IB 26工行永续06B BID 2.27 1200万')['state']
                    current = step(old, '\n'.join(rows), sent=False)['state']
                    self.assertEqual(len(current['inquiries']), len(old['inquiries']))
                    for i, q in enumerate(current['inquiries']):
                        self.assertEqual(q['inquiry_id'], old['inquiries'][i]['inquiry_id'])
                        self.assertEqual(q['status'], 'negotiating')
                        self.assertEqual(q['fields']['counter_yield_pct'], [2.30, 2.23][i])
                        self.assertEqual(q['fields']['counter_volume_wan'], [2500, 1900][i])

    def test_first_reply_for_one_bond_must_not_displace_other_bond_terms(self):
        prev = self.agreed(True)
        old = step(prev, '2621021.IB 26工行永续06B BID 2.27 1200万')['state']
        after = step(old, FIRST + '\n' + OTHER, sent=False)['state']
        self.assertEqual(after['inquiries'][0], old['inquiries'][0])
        self.assertEqual(after['inquiries'][1]['fields']['counter_yield_pct'], 2.23)
        self.assertFalse(step(after, '成交2000万', ref=3)['deal_results'])

    def test_a_passive_board_can_refresh_its_own_leg_until_a_direct_reply(self):
        initial = step({}, ASK)['state']
        posted = step(initial, FIRST + '\n' + OTHER, sent=False)['state']
        new_book = FIRST.replace('2.31/2.30 2300/2500', '2.33/2.32 2400/2150')
        refreshed = step(posted, OTHER + '\n' + new_book, sent=False)['state']
        inquiry, = refreshed['inquiries']
        f = inquiry['fields']
        self.assertEqual((f['counter_yield_pct'], f['counter_volume_wan']), (2.32, 2150))
        self.assertNotEqual(inquiry.get('terms_changed_message_id'), None)
        self.assertFalse(step(refreshed, '成交2000万', ref=2)['deal_results'])
        negotiated = step(refreshed, '2.37 1700万', sent=False)['state']
        latest = step(negotiated, FIRST + '\n' + OTHER, sent=False)['state']
        self.assertEqual(latest['inquiries'], negotiated['inquiries'])
        self.assertFalse(step(latest, '成交2000万', ref=4)['deal_results'])

    def test_priced_acceptance_of_forwarded_size_is_an_inquiry_only(self):
        earlier = step({}, '2621051.IB 26招行永续02 2.17 bid 1200万')['state']
        sent = step(earlier, '3.54Y ' + SECURITY + ' 2.42/2.42 --/2300')['state']
        for command in ('这只按42要', '这个也42要', '这笔2.42要', '这只也可以按42要', '这个在42也能要'):
            with self.subTest(command=command):
                reply = step(sent, command)
                inquiry = reply['state']['inquiries'][-1]
                f = inquiry['fields']
                self.assertEqual((f['bond_code'], f.get('our_direction'), f.get('yield_pct'),
                                  f.get('volume_wan'), f.get('remaining_volume_wan')),
                                 ('2621011', 'bid', 2.42, 2300, 2300))
                self.assertEqual(inquiry['status'], 'inquiring')
                self.assertEqual(inquiry.get('bond_info_source_id'), 'msg2')
                self.assertFalse(f.get('filled_volume_wan'))
                self.assertFalse(f.get('counter_volume_wan') or f.get('counter_yield_pct'))
                self.assertEqual(reply['state']['inquiries'][:-1], earlier['inquiries'])
                self.assertEqual(reply['state']['quotes'], earlier['quotes'])
                self.assertFalse(reply['deal_results'])

    def test_a_price_question_or_an_unusable_reference_cannot_take_all(self):
        base = '3.54Y ' + SECURITY + ' 2.42/2.42 '
        sent = step({}, base + '--/2300')['state']
        def check(state, command):
            reply = step(state, command)
            self.assertFalse(reply['deal_results'])
            self.assertFalse(any(i['fields'].get('volume_wan') == 2300 for i in reply['state']['inquiries']))
        for command in ('这个42还有吗', '这个42要吗', '这只42有人要', '这个42不要', '这个43要',
                        '这个42要1000万', '这个42要一点', '这只42我再问问', '这个在42也能要吗',
                        '这只如果到42可以要', '这只42有人也能要'):
            with self.subTest(command=command):
                check(sent, command)
        for terms in ('2300/--', '1800/2300', '--/2300(行权)+1600(到期)'):
            check(step({}, base + terms)['state'], '这个42要')
        check(step(sent, '我再想想')['state'], '这个42要')
        check(step({}, base + '--/2300', untimed=True)['state'], '这个42要')

    def test_a_quoted_group_accepts_only_an_exact_unique_action_price(self):
        third = '1.64Y 2621041.IB 26建行永续08A 2.11/2.10 1300/1600'
        board = step({}, '\n'.join([FIRST, OTHER, third]), sent=False)['state']
        for expression in ('点1k', '22点1k', '24点1k', '2.229点1k'):
            with self.subTest(expression=expression):
                wait = step(board, expression, ref=1)
                self.assertFalse(wait['state']['inquiries'])
                self.assertFalse(wait['deal_results'])
                self.assertEqual(wait['state']['quotes'], board['quotes'])
                if expression == '点1k':
                    self.assertEqual(wait['message_analysis']['attribution_level'], 'NONE')
        for command in ('23点1k', '2300点1k', '2.23点1000万'):
            with self.subTest(command=command):
                result = step(board, command, ref=1)
                order, = result['state']['inquiries']
                self.assertFalse(result['deal_results'])
                self.assertEqual(order['related_quote_ids'], [board['quotes'][1]['quote_id']])
                f = order['fields']
                self.assertEqual((f['bond_code'], f['our_direction'], f['yield_pct'], f['volume_wan']),
                                 ('2621021', 'bid', 2.23, 1000))
        tied = step({}, '\n'.join([FIRST, OTHER, third.replace('2.10', '2.23')]), sent=False)['state']
        self.assertFalse(step(tied, '23点1k', ref=1)['state']['inquiries'])

    def test_only_explicit_current_reference_can_select_an_untimed_book_for_inquiry(self):
        text = FIRST + '\n' + OTHER
        untimed = step({}, text, sent=False, untimed=True)['state']
        selected = step(untimed, '2300点1k', ref=1, untimed=True)
        self.assertEqual(selected['message_analysis']['attribution_level'], 'L2_REPLY_REFERENCE')
        order, = selected['state']['inquiries']
        self.assertEqual(order['fields']['bond_code'], '2621021')
        self.assertFalse(selected['deal_results'])
        for options in (dict(untimed=True), dict(ref=1)):
            with self.subTest(options=options):
                denied = step(untimed, '2300点1k', **options)
                self.assertFalse(denied['state']['inquiries'])
                self.assertFalse(denied['deal_results'])
        timed = step({}, text, sent=False)['state']
        self.assertFalse(step(timed, '2300点1k', ref=1, untimed=True)['state']['inquiries'])
        self.assertFalse(step(untimed, '2300点1k成交', ref=1, untimed=True)['deal_results'])

    def agreed(self, with_quote=False):
        before = step({}, ASK)['state']
        if with_quote:
            before = step(before, PEER, sent=False)['state']
        return step(before, '2.37 1700万', sent=False)['state']

    def test_independent_board_cannot_expand_previous_negotiation(self):
        for rows in ((FIRST, OTHER), (OTHER, FIRST)):
            for with_quote in (False, True):
                with self.subTest(order=rows[0], with_quote=with_quote):
                    initial = self.agreed(with_quote)
                    displayed = step(initial, '\n'.join(rows), sent=False)
                    self.assertEqual(len(displayed['quote_results']), 2)
                    fresh = displayed['state']
                    self.assertEqual(fresh['inquiries'], initial['inquiries'])
                    self.assertEqual(fresh['quotes'][:len(initial['quotes'])], initial['quotes'])
                    self.assertEqual(fresh['conversation_focus']['stage'], 'quote')
                    for text, reference in [('成交2000万', None), ('成交', None),
                                            ('成交2000万', 3 if with_quote else 2)]:
                        attempted = step(fresh, text, ref=reference)
                        self.assertFalse(attempted['deal_results'])
                        self.assertEqual(attempted['state']['inquiries'], initial['inquiries'])
                    linked = step(fresh, '成交1000万', ref=3 if with_quote else 2)
                    deal, = linked['deal_results']
                    self.assertEqual(deal['fields']['yield_pct'], 2.37)
                    self.assertEqual(deal['credited_volume_wan'], 1000)

    def test_repricing_supersedes_the_old_message_and_keeps_the_new_one_live(self):
        for message in ('2.28 1500万', SECURITY + ' OFR 2.28 1500万'):
            with self.subTest(message=message):
                initial = self.agreed(True)
                recent = step(initial, message, sent=False)['state']
                f = recent['inquiries'][0]['fields']
                self.assertEqual((f['counter_yield_pct'], f['counter_volume_wan']), (2.28, 1500))
                stale = step(recent, '成交', ref=3)
                self.assertFalse(stale['deal_results'])
                self.assertIn('REFERENCE_TARGET_CONFLICT', [x['code'] for x in stale['issues']])
                deal, = step(recent, '成交', ref=4)['deal_results']
                self.assertEqual((deal['fields']['yield_pct'], deal['fields']['volume_wan']), (2.28, 1500))

    def test_market_order_does_not_decide_which_bond_fills(self):
        state = self.agreed(True)
        state = step(state, '2621021.IB 26工行永续06B BID 2.49 2800万')['state']
        state = step(state, '2.46 1500万', sent=False)['state']
        self.assertEqual(len(state['inquiries']), 2)
        for rows in ((FIRST, OTHER), (OTHER, FIRST)):
            with self.subTest(top=rows[0]):
                table = step(state, '\n'.join(rows), sent=False)['state']
                self.assertEqual(table['inquiries'], state['inquiries'])
                for text in ('成交', '成交2000万', 'done'):
                    response = step(table, text)
                    self.assertFalse(response['state']['deals'])
                    self.assertEqual(response['state']['inquiries'], state['inquiries'])
