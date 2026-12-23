"""合成回归：在连续多轮中核对成交价格、对手方向和原始量。"""
import unittest

from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.spot_bond_context import process_spot_message


class QuoteProvenanceTests(unittest.TestCase):
    first = '123456.IB 26春江01'
    second = '123457.IB 26春江02'

    def setUp(self):
        self.state = {}
        self.seq = 0

    def turn(self, text, *, sent=False, **extra):
        self.seq += 1
        message = dict(
            message_id=f'm{self.seq}', session_id='local-test', conversation_id='local-test',
            message_direction='sent' if sent else 'received', sender_id='local' if sent else 'peer',
            message_time=f'2026-12-16 09:20:{self.seq:02}', raw_text=text, **extra,
        )
        result = process_spot_message(message, self.state)
        self.state = result['state']
        self.message = message
        return result

    def open_order(self):
        self.turn(f'{self.first} 2.30 bid 2000', sent=True)
        self.turn(f'{self.first} 2.26 ofr 1500')

    def test_qualified_or_unrelated_price_cannot_execute_another_bond(self):
        for prefix in ('市场', '如果可以', '对方没确认', '昨日市场', '参考市场成交', '不做',
                       self.second, f'{self.second} 2.35 ofr 1200'):
            with self.subTest(prefix=prefix):
                self.setUp()
                self.open_order()
                result = self.turn(f'{prefix}\n\n2.30成交')
                self.assertFalse(result['deal_results'])
                self.assertFalse(self.state['deals'])

    def test_unrelated_market_reference_does_not_reopen_same_price_confirmation(self):
        self.turn(f'{self.first} 2.30 bid 2000', sent=True)
        self.turn(f'{self.second} 2.35 bid 2000', sent=True)
        self.turn('2.30成交')
        self.turn('好的')
        self.turn('市场成交2.30')
        self.assertFalse(self.turn('2.30成交')['deal_results'])
        self.assertEqual(len(self.state['deals']), 1)
        self.assertEqual(self.turn('2.35成交')['deal_results'][0]['fields']['bond_code'], '123457')

    def test_quoted_bond_is_retained_in_unbound_trade_report(self):
        result = self.turn(f'{self.first} 2.26 ofr 1500\n{self.second} 2.25 ofr 1200')
        quote = result['quote_results'][0]
        report = self.turn('2.30成交', target_quote_id=quote['quote_id'])
        self.assertFalse(report['deal_results'])
        self.assertEqual(report['message_analysis']['reported_deal']['bond_code'], '123456')

    def test_reversal_is_an_independent_inquiry(self):
        self.open_order()
        self.turn('2.30成交价出2k', sent=True)
        buy, sale = self.state['inquiries']
        self.assertEqual(buy['fields']['our_direction'], 'bid')
        self.assertEqual(sale['fields']['our_direction'], 'ofr')
        self.assertIsNone(sale['fields'].get('counter_yield_pct'))

    def test_market_sell_is_visible_without_hypothetical_buyer(self):
        self.turn(f'{self.first} 2.32 ofr 1500', sent=True)
        result = self.turn('2.30成交价出2k')
        rows = build_bond_business_rows(result, message=self.message)
        self.assertTrue(any(row.get('intent_category') == '询价' and row.get('counter_price') == 2.30
                            and row.get('counter_volume_wan') == 2000 for row in rows))
        self.assertFalse(any(q['fields'].get('bid_yield_pct') == 2.30 for q in result['quote_results']))

    def test_proposal_preserved_on_confirmation(self):
        self.open_order()
        result = self.turn('1000 done')
        ticket = result['deal_results'][0]
        prior = ticket['proposal_before_confirmation']
        self.assertEqual((prior['yield_pct'], prior['volume_wan']), (2.30, 2000))
        self.assertEqual((prior['counter_yield_pct'], prior['counter_volume_wan']), (2.26, 1500))
        self.assertEqual(ticket['fields']['volume_wan'], 1000)
        self.assertEqual(self.state['deals'][0]['proposal_before_confirmation'], prior)

    def test_partial_fill_retains_total_and_remaining(self):
        # 2026-12-23 口径（AGENTS.md / docs/私聊报价与成交上下文实施说明-20261223.md）：
        # 现券按实成量 1000 一次结案（remaining=0，原 2000 报量留于 proposal_before_confirmation），
        # 后续无新询价的口头 done（不论 1200 或 800）均不能在已结案询价上再次成交。
        for amount in (1200, 800):
            with self.subTest(amount=amount):
                self.setUp()
                self.open_order()
                self.turn(f'{self.first} 2.30 1000 12.18+0 兴华理财 出给 华夏理财')
                self.turn(f'{amount} done', sent=True)
                f = self.state['inquiries'][0]['fields']
                self.assertEqual(len(self.state['deals']), 1)
                self.assertEqual(self.state['deals'][0]['proposal_before_confirmation']['volume_wan'], 2000)
                self.assertEqual((f['volume_wan'], f['filled_volume_wan'], f['remaining_volume_wan']), (1000, 1000, 0))

    def test_range_or_alternative_does_not_post_the_first_amount(self):
        for separator in ('至', '或', '~', '-', '到', '—'):
            with self.subTest(separator=separator):
                self.setUp()
                self.open_order()
                before = self.state['inquiries'][0]['fields'].copy()
                out = self.turn(f'2.30成交价出1k{separator}2k')
                self.assertTrue(out['issues'])
                self.assertEqual(self.state['inquiries'][0]['fields'], before)

    def test_only_conditional_consequence_is_ignored(self):
        self.open_order()
        self.turn('2.31 bid 1500 不行就点', sent=True)
        f = self.state['inquiries'][0]['fields']
        self.assertEqual((f['yield_pct'], f['volume_wan']), (2.31, 1500))
        self.assertFalse(self.state['deals'])
