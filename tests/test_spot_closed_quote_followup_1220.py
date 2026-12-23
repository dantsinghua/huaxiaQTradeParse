"""用合成消息验证已结盘口不会把成交补充说明变成新询价。"""

import unittest

from huaxia.spot_bond_context import process_spot_message


def _send(state, text, *, sent=False, day=18, clock=None, reply_to=None):
    seq = (state or {}).get('turn_seq', 0) + 1
    clock = clock or f'10:00:{seq:02}'
    message = {
        'conversation_id': 'closed-quote-followup',
        'message_id': f'm{seq}',
        'message_time': f'2026-12-{day} {clock}',
        'message_direction': 'sent' if sent else 'received',
        'sender_id': 'local' if sent else 'external',
        'raw_text': text,
    }
    if reply_to:
        message['reply_to_message_id'] = reply_to
    return process_spot_message(message, state)


def _identity(fields):
    return tuple(fields.get(k) for k in ('bond_code', 'our_direction', 'yield_pct', 'net_price', 'full_price'))


class ClosedQuoteFollowupTests(unittest.TestCase):
    ticket = '240002.IB 2.36 2000 12.21+0 甲银行 出给 华夏理财'
    quote = '3Y 240001.IB 24国开01 2.37 ofr 3000'

    def _expired(self):
        state = _send(None, self.ticket)['state']
        state = _send(state, self.quote)['state']
        previous_quote_id = state['focus_quote_id']
        self.assertTrue(previous_quote_id)
        self.assertIn(previous_quote_id, state['inquiries'][0]['related_quote_ids'])
        state = _send(state, '早上好', day=20)['state']
        self.assertEqual(len(state['deals']), 1)
        self.assertEqual(len(state['inquiries']), 1)
        inquiry = state['inquiries'][0]
        self.assertEqual(inquiry['status'], 'expired')
        self.assertIsNone(state['focus_quote_id'])
        self.assertEqual(state['focus_quote_turn'], 0)
        self.assertIn(previous_quote_id, inquiry['related_quote_ids'])
        quote, = state['quotes']
        self.assertEqual(quote['quote_id'], previous_quote_id)
        self.assertEqual(quote['status'], 'expired')
        self.assertIsNone(state.get('focus_inquiry_id'))
        return state

    def _book(self, *, prior_deal=True, clock='10:00:00'):
        prior = _send(None, self.ticket, clock='00:00:00')['state'] if prior_deal else None
        state = _send(prior, '3Y 240001.IB 24国开01 --/2.37 --/3000', clock=clock)['state']
        self.assertFalse(state['inquiries'])
        quote, = state['quotes']
        self.assertEqual(quote['status'], 'active')
        self.assertEqual(quote['fields']['ofr_yield_pct'], 2.37)
        self.assertEqual(quote['fields']['ofr_volume_wan'], 3000)
        return state

    def test_exercise_can_supplement_a_live_quote_independently_of_unrelated_deals(self):
        for prior_deal in (True, False):
            for flag in ('行权', '到期'):
                with self.subTest(prior_deal=prior_deal, flag=flag):
                    before = self._book(prior_deal=prior_deal, clock='01:00:00')
                    after = _send(before, flag, clock='19:00:00')['state']
                    self.assertEqual(len(after['inquiries']), 1)
                    inquiry, = after['inquiries']
                    self.assertEqual(inquiry['related_quote_ids'], [before['focus_quote_id']])
                    self.assertEqual(inquiry['fields']['exercise_flag'], flag)
                    self.assertEqual(inquiry['fields']['counter_market_ofr_yield_pct'], 2.37)
                    self.assertEqual(inquiry['fields']['counter_market_ofr_volume_wan'], 3000)
                    self.assertIsNone(inquiry['fields'].get('yield_pct'))
                    self.assertIsNone(inquiry['fields'].get('volume_wan'))
                    self.assertEqual(after['deals'], before['deals'])

    def test_explicit_cancel_blocks_exercise_but_recall_copy_preserves_quote(self):
        for posted, day, clock in (('01:00:00', 18, '19:00:01'), ('23:59:00', 19, '00:01:00')):
            with self.subTest(posted=posted, day=day):
                before = self._book(clock=posted)
                after = _send(before, '行权', day=day, clock=clock)['state']
                self.assertFalse(after['inquiries'])
                self.assertEqual(after['deals'], before['deals'])
        for action in ('报价作废', '[withdraw msg]3Y 240001.IB 24国开01 --/2.37 --/3000'):
            with self.subTest(action=action):
                original = self._book()
                result = _send(original, action)
                before = result['state']
                if action.lstrip().lower().startswith('[withdraw msg]'):
                    self.assertEqual(result['message_analysis']['ignored_reason'], 'WITHDRAWN_COPY')
                    self.assertEqual(before['quotes'], original['quotes'])
                    self.assertFalse(result.get('withdrawn_results'))
                else:
                    self.assertEqual(before['quotes'][0]['status'], 'cancelled')
                after = _send(before, '行权')['state']
                if action.lstrip().lower().startswith('[withdraw msg]'):
                    inquiry, = after['inquiries']
                    self.assertEqual(inquiry['related_quote_ids'], [original['quotes'][0]['quote_id']])
                else:
                    self.assertFalse(after['inquiries'])
                self.assertEqual(after['deals'], before['deals'])

    def test_counterparty_alone_does_not_open_even_on_a_live_quote(self):
        before = self._book()
        after = _send(before, '对手乙银行')['state']
        self.assertFalse(after['inquiries'])
        self.assertEqual(after['deals'], before['deals'])

    def test_deal_only_followup_cannot_start_an_inquiry_from_expired_quote(self):
        for text in ('对手乙银行', '对方机构：乙银行', '行权', '到期', '对手乙银行\n不行'):
            with self.subTest(text=text):
                before = self._expired()
                result = _send(before, text, day=20)
                after = result['state']
                self.assertEqual(after['inquiries'], before['inquiries'])
                self.assertEqual(after['deals'], before['deals'])
                self.assertEqual(after['next_ids']['inquiry'], before['next_ids']['inquiry'])
                self.assertIsNone(after.get('focus_inquiry_id'))
                self.assertFalse(result['deal_results'])
                self.assertNotIn('NEW_INQUIRY', result['message_intents'])
                self.assertNotIn('COUNTER_QUOTE', result['message_intents'])

    def test_counterparty_institution_stays_fixed_with_or_without_reply(self):
        for reply in (False, True):
            for text in ('对手乙银行', '交易对手改为乙银行'):
                with self.subTest(reply=reply, text=text):
                    before = self._expired() if reply else _send(None, self.ticket)['state']
                    self.assertEqual(before['deals'][0]['fields']['counterparty_name'], '甲银行')
                    result = _send(before, text, sent=True, day=20 if reply else 18,
                                   reply_to='m1' if reply else None)
                    after = result['state']
                    self.assertEqual(after['deals'], before['deals'])
                    self.assertEqual(after['inquiries'], before['inquiries'])
                    self.assertEqual(after['next_ids'], before['next_ids'])
                    self.assertFalse(result['deal_results'])
                    self.assertFalse(result['amendment_results'])
                    if '改为' in text:
                        self.assertIn('DEAL_COUNTERPARTY_CONFLICT', {issue['code'] for issue in result['issues']})

    def test_reply_to_standalone_deal_keeps_the_trade_identity(self):
        for text, field, value in (('对手产品改为乙信托7号', 'counterparty_account_raw', '乙信托7号'),
                                   ('行权', 'exercise_flag', '行权')):
            with self.subTest(field=field):
                before = self._expired()
                # 跨日改成交只允许引用原成交。缺引用、失效引用、误引昨日行情均不能写入。
                quote_mid = before['quotes'][0]['source_message_id']
                self.assertTrue(quote_mid)
                self.assertNotEqual(quote_mid, before['deals'][0]['source_message_id'])
                for ref in (None, 'missing-message', quote_mid):
                    with self.subTest(wrong_target=ref):
                        rejected = _send(before, text, sent=True, day=20, reply_to=ref)
                        self.assertFalse(rejected['amendment_results'])
                        self.assertFalse(rejected['deal_results'])
                        for key in ('inquiries', 'deals', 'quotes'):
                            self.assertEqual(rejected['state'][key], before[key])
                result = _send(before, text, sent=True, day=20, reply_to='m1')
                after = result['state']
                original, = before['deals']
                amended, = after['deals']
                self.assertEqual(amended['deal_id'], original['deal_id'])
                self.assertEqual(_identity(amended['fields']), _identity(original['fields']))
                self.assertEqual(amended['fields']['counterparty_name'], original['fields']['counterparty_name'])
                self.assertEqual(amended['fields'][field], value)
                self.assertEqual(after['inquiries'], before['inquiries'])
                self.assertTrue(result['amendment_results'])
                self.assertEqual(after['quotes'], before['quotes'])
                self.assertIsNone(after['focus_quote_id'])
                self.assertEqual(len(result['amendment_results']), 1)
                self.assertEqual(len(result['deal_results']), 1)
                self.assertEqual(result['deal_results'][0]['deal_id'], original['deal_id'])

    def test_explicit_amendment_is_applied_before_the_new_inquiry_gate(self):
        for text, field, value in (('本方产品改为华夏合盈8号', 'our_account_raw', '华夏合盈8号'),
                                   ('改为行权', 'exercise_flag', '行权'),
                                   ('改量为1000', 'volume_wan', 1000),
                                   ('改清算12.22+0', 'settlement_raw', '12.22+0')):
            with self.subTest(field=field):
                before = _send(None, self.ticket)['state']
                after = _send(before, text, sent=True)['state']
                original, = before['deals']
                amended, = after['deals']
                self.assertEqual(amended['deal_id'], original['deal_id'])
                self.assertEqual(_identity(amended['fields']), _identity(original['fields']))
                self.assertEqual(amended['fields']['counterparty_name'], original['fields']['counterparty_name'])
                self.assertEqual(amended['fields'][field], value)
                self.assertFalse(after['inquiries'])

    def test_new_terms_start_a_separate_inquiry_without_reopening_the_old_quote(self):
        expected_code = '240001'
        for text, sent, expected in (
            ('240001.IB 2.38 bid 1000', True, dict(our_direction='bid', yield_pct=2.38, volume_wan=1000)),
            ('2.38 ofr 1000', False, dict(our_direction='bid', counter_yield_pct=2.38, counter_volume_wan=1000)),
            ('继续要1000', True, dict(our_direction='bid', volume_wan=1000)),
            ('2.38', True, dict(yield_pct=2.38)),
            ('bid', True, dict(our_direction='bid')),
        ):
            with self.subTest(text=text):
                before = self._expired()
                prior_quote, = before['quotes']
                self.assertEqual(prior_quote['fields']['bond_code'], expected_code)
                if expected_code not in text:
                    # 不点名也不引用，不能用昨天的唯一标的填今天的短句。
                    unbound = _send(before, text, sent=sent, day=20)
                    self.assertFalse(unbound['deal_results'])
                    self.assertFalse(unbound['amendment_results'])
                    for key in ('inquiries', 'quotes', 'deals', 'next_ids'):
                        self.assertEqual(unbound['state'][key], before[key])
                    self.assertIsNone(unbound['state']['focus_quote_id'])
                    self.assertIsNone(unbound['state']['focus_inquiry_id'])
                    # 保留原价量与方向的正例，仅补足当日明确的券码。
                    text = f'{expected_code} {text}'
                after = _send(before, text, sent=sent, day=20)['state']
                old, new = after['inquiries']
                self.assertEqual(old, before['inquiries'][0])
                self.assertNotEqual(old['inquiry_id'], new['inquiry_id'])
                self.assertNotIn(prior_quote['quote_id'], new['related_quote_ids'])
                self.assertIn(prior_quote, after['quotes'])
                self.assertEqual(new['fields']['bond_code'], expected_code)
                self.assertEqual(new['created_message_id'], after['seen_message_ids'][-1])
                for field, value in expected.items():
                    self.assertEqual(new['fields'][field], value)
                self.assertEqual(after['deals'], before['deals'])
