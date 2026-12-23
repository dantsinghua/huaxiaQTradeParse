"""私聊多轮的改单、报户、跨期限承价与成单保护。"""

import json
import unittest

from huaxia.context_workflow import prepare_context
from huaxia.workflow_wire import loads_workflow_object


def say(seq, policy='oral_required'):
    prev, hist = '{}', []
    result = None
    for n, part in enumerate(seq, 1):
        text, side, kw = (part, 'sent', {}) if isinstance(part, str) else (*part, {})[:3]
        msg = dict(raw_text=text, message_direction=side, message_id=f'demo-m{n}',
                   message_time=f'2026-12-15T09:12:{n:02d}+08:00', conversation_type='single',
                   conversation_id='demo-negotiation', source_account_id='own',
                   sender_id='own' if side == 'sent' else 'peer', source_text_complete=True,
                   content_type='text', our_trader_name='本方甲', counterparty_name='对方乙',
                   deal_condition_rule=policy)
        msg.update(kw)
        answer = prepare_context(json.dumps(msg), prev, json.dumps(hist))
        if answer['fast'] != 'yes':
            return None
        prev = answer['state_json']
        result = loads_workflow_object(answer['result_json'], 'result')
        result['state'] = loads_workflow_object(prev, 'state')
        hist.append(msg)
    return result


RECV = 'received'
ASK = '华夏合盈27号借隔夜 21800万 1.48%'
MARKET = ('出隔夜 1亿 1.5%', RECV)
SPLIT = ('1.48出隔夜 1.878++0.861+1.538', RECV)
SECOND = '华夏合盈32号借7D 8000万 1.6%'


class FundingNegotiationBoundaries(unittest.TestCase):
    def test_first_message_separates_amount_parts_from_an_independent_rate(self):
        for text, tenor, quantity, rate, parts in (
                ('1.38e+8000 1.59%', None, 21800, 1.59, [13800, 8000]),
                ('1.38e+8000隔夜1.48', '1D', 21800, 1.48, [13800, 8000]),
                ('1e+8000++2.4 隔夜1.48', '1D', 42000, 1.48, [10000, 8000, 24000]),
                ('1E＋8,000＋＋2.4 1.59%', None, 42000, 1.59, [10000, 8000, 24000]),
                ('出隔夜 3,500.25 1.8%', '1D', 3500.25, 1.80, None)):
            with self.subTest(text=text):
                out = say([(text, RECV)])
                self.assertIsNotNone(out)
                self.assertFalse(out['state']['deals'])
                self.assertFalse(out['state']['inquiries'])
                q, = out['state']['quotes']
                f = q['fields']
                self.assertEqual((f.get('amount_wan'), f.get('tenor'), f.get('rate_pct')),
                                 (quantity, tenor, rate))
                self.assertEqual(f.get('amount_parts_wan') or None, parts)
                self.assertEqual(f.get('funding_direction'), '借' if '出' in text else None)

    def test_combined_quote_reply_only_updates_the_opposite_side(self):
        for reply, expected in [('1.38e+8000 1.59%', 1.59), ('1.38e+8000隔夜1.48', 1.48)]:
            with self.subTest(reply=reply):
                state = say(['华夏合盈27号借隔夜 21800万', (reply, RECV, {'reply_to_message_id': 'demo-m1'})])
                self.assertIsNotNone(state)
                entry, = state['state']['inquiries']
                self.assertEqual(entry['fields']['amount_wan'], 21800)
                self.assertEqual(entry['fields']['rate_pct'], expected)
                self.assertFalse(state['state']['deals'])
                row, = state['money_rows']
                self.assertEqual((row['counter_amount'], row['counter_rate']), (21800, expected))

    def test_short_lender_product_with_one_draft(self):
        for product in ('晨星添利宝', '恒盛年金', '星河安盈专户', '海风精选组合'):
            with self.subTest(product=product):
                result = say([ASK, (product, RECV)])
                self.assertIsNotNone(result)
                item, = result['state']['inquiries']
                self.assertEqual(item['fields']['counterparty_account_raw'], product)
                self.assertEqual(item['fields']['our_account_raw'], '华夏合盈27号')
                self.assertEqual(item['fields']['amount_wan'], 21800)
                self.assertFalse(result.get('deal_results'))

    def test_no_bare_account_write_on_incomplete_or_conflicting_evidence(self):
        for seq in ([ASK, ('利率债', RECV)], [ASK, ('等我看看', RECV)], [ASK, ('华夏合盈31号', RECV)],
                    [ASK, ('对方产品吗？', RECV)], [ASK, ('产品', RECV)], [ASK, ('好啊宝宝', RECV)],
                    [ASK, SECOND, ('晨星添利宝', RECV)], [ASK, ('晨星添利宝', 'sent')]):
            with self.subTest(n=len(seq)):
                result = say(seq)
                if result:
                    self.assertFalse(any(i['fields'].get('counterparty_account_raw')
                                         for i in result['state']['inquiries']))
                    self.assertFalse(result.get('deal_results'))

    def test_last_spoken_total_is_an_assignment_despite_older_markets(self):
        for phrase in ('2.5e合计', '2.5e总共', '2.5亿合计金额', '2.5e 总计', '2.5e 共计', '2.5e+1K 合计'):
            with self.subTest(phrase=phrase):
                out = say([MARKET, ASK, (phrase, RECV)])
                self.assertIsNotNone(out)
                item, = out['state']['inquiries']
                self.assertEqual(item['fields']['amount_wan'], 26000 if '+' in phrase else 25000)
                self.assertEqual(item['fields']['rate_pct'], 1.48)
                self.assertEqual(len(out['state']['quotes']), 1)
                self.assertFalse(out.get('deal_results'))

    def test_total_is_not_an_individual_operation_on_two_inquiries(self):
        for text in ('3亿合计', '3亿总计', '3亿共计', '3亿合计金额'):
            with self.subTest(text=text):
                out = say([ASK, SECOND, (text, RECV)])
                if out:
                    self.assertEqual([i['fields']['amount_wan'] for i in out['state']['inquiries']],
                                     [21800, 8000])
                    self.assertFalse(out.get('deal_results'))

    def test_multi_tenor_unpriced_inventory_preserves_one_quantity_per_tenor(self):
        for first, second in [('1.38e+8000', '2亿'), ('1.39e+8k', '3,500万')]:
            with self.subTest(first=first):
                phrase = '出隔夜 ' + first + '\n出7D ' + second + '（周五）'
                out = say([MARKET, (phrase, RECV)])
                self.assertIsNotNone(out)
                self.assertFalse(out['state']['inquiries'])
                quotes = out['quote_results']
                self.assertEqual(len({q['quote_id'] for q in quotes}), 2)
                self.assertEqual([q['fields']['tenor'] for q in quotes], ['1D', '7D'])
                self.assertEqual([q['fields']['amount_wan'] for q in quotes],
                                 [21800, 20000] if first.startswith('1.38') else [21900, 3500])
                self.assertTrue(all(q['fields'].get('rate_pct') is None for q in quotes))
                self.assertFalse(out.get('deal_results'))

    def test_one_word_without_terms_never_fabricates_fields(self):
        for reply in ('给', '先给', '给了'):
            with self.subTest(reply=reply):
                out = say([ASK, reply])
                self.assertIsNotNone(out)
                self.assertFalse(out.get('changes'))
                self.assertFalse(out.get('deal_results'))
                self.assertFalse(out['issues'])

    def test_different_tenors_never_collapse_only_completed_negotiation_is_eligible(self):
        out = say([SPLIT, SECOND, ('星河安盈专户', RECV), '成交'])
        self.assertIsNotNone(out)
        first, second = out['state']['inquiries']
        self.assertEqual(first['fields']['amount_wan'], 42770)
        self.assertEqual(first['fields']['tenor'], '1D')
        self.assertNotEqual(first['business_quote_id'], second['business_quote_id'])
        deal, = out['state']['deals']
        self.assertEqual(deal['inquiry_id'], second['inquiry_id'])
        self.assertEqual(deal['fields']['tenor'], '7D')
        self.assertEqual(deal['fields']['amount_wan'], 8000)

    def test_no_confirmation_by_recency_or_by_one_party(self):
        for seq in ([ASK, SECOND, '成交'], [ASK + ' 发晨星添利宝', SECOND, '成交'],
                    [SPLIT, SECOND + ' 发晨星添利宝', '成交'],
                    [SPLIT, SECOND, ('如果明天不变成交', RECV)]):
            with self.subTest(n=len(seq)):
                out = say(seq)
                if out:
                    self.assertFalse(out.get('deal_results'))
                    self.assertFalse(out['state'].get('deals'))

    def test_product_rejection_and_calendar_cannot_fill_funding_account(self):
        prefix = [SPLIT, ('本方户名改为华夏理财合盈一号', 'sent', {'reply_to_message_id': 'demo-m1'})]
        for word in ('不要云海宝', '不是云海宝', '12月22号', '明天23号', '12345号', '等待报户', '暂不用云海宝',
                     '我问问云海宝', '没定云海宝', '先不要云海宝', '稍后云海宝'):
            with self.subTest(word=word):
                out = say(prefix + [(word, RECV)], 'confirmed_or_oral')
                self.assertIsNotNone(out)
                self.assertFalse(out['state']['inquiries'][0]['fields'].get('counterparty_account_raw'))
                self.assertFalse(out.get('deal_results'))

    def test_new_term_is_a_distinct_offer_even_if_quoted(self):
        first = '出7D 1.49%'
        for notice in ('出隔夜 1.48%。', '出隔夜1.48！', '出隔夜2亿', '2亿隔夜',
                       '出隔夜1.48要不要', '1.39e+8k 出隔夜1.48', '1.38e+8000 1.49隔夜出'):
            for ref in ({}, {'reply_to_message_id': 'demo-m1'},
                        {'reply_snapshot': {'message_id': 'demo-m1', 'raw_text': first}}):
                with self.subTest(notice=notice, ref=bool(ref)):
                    out = say([(first, RECV), (notice, RECV, ref)])
                    self.assertIsNotNone(out)
                    a, b = out['state']['quotes']
                    self.assertNotEqual(a['quote_id'], b['quote_id'])
                    self.assertEqual(out['state']['message_quote_links']['demo-m2'], [b['quote_id']])
                    self.assertEqual((a['fields']['tenor'], a['fields']['rate_pct']), ('7D', 1.49))
                    self.assertEqual(b['fields']['tenor'], '1D')
                    if notice in ('出隔夜2亿', '2亿隔夜'):
                        self.assertEqual(b['fields']['amount_wan'], 20000)
                        self.assertIsNone(b['fields']['rate_pct'])

    def test_stale_focus_does_not_receive_supplements_after_independent_offer(self):
        linked = {'reply_to_message_id': 'demo-m1'}
        prefix = [('1.49出7D 1亿+2亿', RECV),
                  ('本方户名改为华夏理财合盈一号', 'sent', linked), (*SPLIT, linked)]
        for seq in [[('云海宝', RECV)], [('4.277亿合计', RECV), ('云海宝', RECV)],
                    [('金额改为 1.5亿', RECV)], ['成交']]:
            with self.subTest(seq=seq):
                out = say(prefix + seq, 'confirmed_or_oral')
                self.assertIsNotNone(out)
                inquiry, = out['state']['inquiries']
                self.assertEqual(inquiry['fields']['tenor'], '7D')
                self.assertEqual(inquiry['fields']['amount_wan'], 30000)
                self.assertEqual(inquiry['fields']['amount_parts_wan'], [10000, 20000])
                self.assertFalse(inquiry['fields'].get('counterparty_account_raw'))
                self.assertFalse(out['state'].get('deals'))

    def test_explicit_new_order_does_not_update_same_tenor(self):
        for prefix in ('另开一笔', '另起一笔', '新开一笔'):
            with self.subTest(prefix=prefix):
                out = say(['1.49借隔夜 1亿+1亿', (prefix + '出隔夜1亿+2亿 1.48', RECV)])
                self.assertIsNotNone(out)
                state = out['state']
                first = state['inquiries'][0]
                self.assertEqual(first['fields']['rate_pct'], 1.49)
                self.assertEqual(first['fields']['amount_wan'], 20000)
                self.assertEqual(len(state['inquiries']) + len(state['quotes']), 2)
                self.assertEqual(len(state['message_quote_links']['demo-m2']), 1)
                self.assertNotIn(first['business_quote_id'], state['message_quote_links']['demo-m2'])

    def test_invalid_reference_cannot_update_either_tenor(self):
        for snapshot in ({'message_id': 'demo-m1', 'raw_text': '另外一笔'},
                         {'message_id': 'demo-m1', 'source_account_id': 'other'},
                         {'message_id': 'demo-m8'}):
            with self.subTest(keys=sorted(snapshot)):
                out = say([('出7D 1.49%', RECV), ('出隔夜1.48%', RECV,
                           {'reply_snapshot': snapshot, 'reply_to_message_id': 'demo-m1'})])
                self.assertIsNotNone(out)
                self.assertEqual(len(out['state']['quotes']), 1)
                self.assertFalse(out['state'].get('inquiries'))
                self.assertNotIn('demo-m2', out['state']['message_quote_links'])

    def test_unspecified_followup_does_not_mutate_other_term(self):
        for second in ('2亿隔夜', '出隔夜1.48要不要'):
            with self.subTest(second=second):
                out = say([('1.49出7D 1亿+2亿', RECV), (second, RECV), '好'])
                self.assertIsNotNone(out)
                i, = out['state']['inquiries']
                self.assertEqual((i['fields']['tenor'], i['fields']['amount_wan'],
                                  i['fields']['rate_pct']), ('7D', 30000, 1.49))
                self.assertFalse(out.get('deal_results'))
                self.assertEqual(out['state']['quotes'][0]['fields']['tenor'], '1D')

    def test_tier_limits_and_pledge_modifications_are_revalidated(self):
        quote = ('出7D 押利率债 1.49%\n7D 押信用债 1.50%', RECV)
        take = ('7D我要4亿押利率债', 'sent', {'reply_to_message_id': 'demo-m1'})
        ref = {'reply_to_message_id': 'demo-m2'}
        seq = [quote, take, ('金额改为6亿，不押利率债', 'sent', ref)]
        out = say(seq)
        # 2026-12-23 口径（docs/私聊报价与成交上下文实施说明-20261223.md §5）：
        # 换押/超门槛条件不满足时，候选（amendment_results）显示本次调整并清空失效候选利率，原生效询价保持不变。
        self.assertEqual(out['processing_status'], 'needs_clarification')
        amend, = out['amendment_results']
        self.assertTrue(amend['applied_to_candidate'])
        self.assertIsNone(amend['candidate_fields']['rate_pct'])
        self.assertEqual(amend['candidate_fields']['amount_wan'], 60000)
        self.assertNotIn('collateral_types', amend['candidate_fields'])
        self.assertIn('QUOTE_CONDITIONS_UNMET', amend['issues'])
        i, = out['state']['inquiries']
        self.assertEqual((i['fields']['amount_wan'], i['fields']['rate_pct'], i['fields']['collateral_types']),
                         (40000, 1.49, ['利率债']))
        # 对手仅应答“好的”不得把失效候选确认成交
        ack_out = say(seq + [('好的', RECV)], 'confirmed_or_oral')
        if ack_out:
            self.assertFalse(ack_out['state'].get('deals'))
        # oral_required 下补户仍不自动成单；confirmed_or_oral 下显式引用原单补户仅按原 4 亿/1.49%/利率债，绝不按 6 亿成交
        oral_out = say(seq + [('本方户名改为华夏理财合盈一号', 'sent', ref),
                              ('云海宝', RECV)], 'oral_required')
        if oral_out:
            self.assertFalse(oral_out['state'].get('deals'))
        for lower, upper in [('5亿及以上', '小于5亿'), ('超过5亿', '5亿及以下'),
                             ('5亿以上', '5亿以下')]:
            with self.subTest(lower=lower):
                first = ('出7D 押信用债 ' + lower + ' 1.49%\n7D 押信用债 ' + upper + ' 1.50%', RECV)
                choose = ('7D我要4亿押信用债', 'sent', {'reply_to_message_id': 'demo-m1'})
                raised = [first, choose, ('金额改为6亿', 'sent', ref)]
                out = say(raised)
                self.assertIsNotNone(out)
                self.assertEqual(out['processing_status'], 'needs_clarification')
                raised_amend, = out['amendment_results']
                self.assertIsNone(raised_amend['candidate_fields']['rate_pct'])
                self.assertEqual(raised_amend['candidate_fields']['amount_wan'], 60000)
                self.assertIn('QUOTE_CONDITIONS_UNMET', raised_amend['issues'])
                self.assertEqual(out['state']['inquiries'][0]['fields']['amount_wan'], 40000)
                out = say(raised + [('金额改为3亿', 'sent', ref)])
                self.assertIsNotNone(out)
                i, = out['state']['inquiries']
                self.assertEqual(i['fields']['amount_wan'], 30000)
                self.assertEqual(i['fields']['rate_pct'], 1.50)
                self.assertEqual(i['field_sources']['rate_pct']['quote_id'], out['state']['quotes'][1]['quote_id'])

    def test_pledge_eligibility_and_display_have_separate_sources(self):
        quote = ('出7D 1.49% 押AA+信用债 单笔5亿以上\n7D 1.50% 押AAA信用债 小于5亿', RECV)
        ref = {'reply_to_message_id': 'demo-m1'}
        accept = ('7D我要1亿++2亿押AAA信用债！', 'sent', ref)
        out = say([quote, accept])
        self.assertIsNotNone(out)
        i, = out['state']['inquiries']
        self.assertEqual(i['fields']['amount_wan'], 30000)
        self.assertEqual(i['fields']['amount_parts_wan'], [10000, 20000])
        self.assertEqual(i['fields']['rate_pct'], 1.50)
        self.assertEqual(i['fields']['rating_requirement_raw'], 'AAA')
        self.assertEqual(i['fields']['collateral_types'], ['信用债'])
        self.assertIn('信用债', out['money_rows'][0]['collateral'])
        self.assertIn('AAA', out['business_rows'][0]['collateral_summary'])
        ref = {'reply_to_message_id': 'demo-m2'}
        out = say([quote, accept, ('本方户名改为华夏理财合盈一号', 'sent', ref),
                   ('云海宝', RECV)], 'confirmed_or_oral')
        order, = out['state']['deals']
        self.assertIn('信用债', order['fields']['collateral_summary'])
        self.assertIn('AAA', order['fields']['collateral_summary'])

    def test_semantically_distinct_quotes_and_cross_day_new_takes(self):
        for second in ('出隔夜1.48可以吗', '出隔夜1.48？', '出隔夜1.48%！'):
            out = say([('1.49出7D 1亿+2亿', RECV), (second, RECV), '好'])
            self.assertEqual(out['state']['inquiries'][0]['fields']['amount_wan'], 30000)
            self.assertEqual(out['state']['inquiries'][0]['fields']['tenor'], '7D')
            self.assertEqual(out['state']['quotes'][0]['fields']['tenor'], '1D')
        quote = ('出7D 单笔5亿以上 1.49%\n14D 1.51%\n7D <5亿 1.50%', RECV)
        ref = {'reply_to_message_id': 'demo-m1', 'message_time': '2026-12-16T09:20:00+08:00'}
        for phrase, who in [('7D我要2亿', 'sent'), ('出隔夜1.48%', RECV)]:
            out = say([quote, (phrase, who, ref)])
            self.assertIsNotNone(out)
            self.assertEqual(len(out['state']['quotes']), 3)
            self.assertFalse(out['state']['inquiries'])
            self.assertFalse(out.get('deal_results'))
            self.assertEqual(out['processing_status'], 'needs_clarification')

    def test_full_decimal_quantities_do_not_leak_into_interest_rates(self):
        for raw, expected in [('3,500.25', 3500.25), ('1,234,567.89', 1234567.89),
                              ('1.25千万', 1250), ('0.35个亿', 3500), ('1250.00', 1250)]:
            for message in ('华夏合盈46号出7D ' + raw + ' 1.8%', '1.8% 华夏合盈46号出7D ' + raw):
                with self.subTest(amount=raw, rate_first=message.startswith('1.8')):
                    out = say([message])
                    self.assertIsNotNone(out)
                    i, = out['state']['inquiries']
                    self.assertEqual((i['fields']['amount_wan'], i['fields']['rate_pct']), (expected, 1.8))
