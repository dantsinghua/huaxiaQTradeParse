"""现券行情价型验收。仅使用合成报价，校验解析、业务表和待发报文。"""

import unittest

from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.bond_parser.pipeline import BondPipeline


class SpotQuotePriceAcceptanceTest(unittest.TestCase):
    def setUp(self):
        self.pipeline = BondPipeline.from_env({'LLM_POLICY_ALL': 'off'})

    def parse(self, text, *, our_direction='bid'):
        msg = {
            'message_id': 'synthetic-market-price',
            'message_time': '2026-11-11 10:00:01',
            'message_direction': 'received',
            'our_direction': our_direction,
            'raw_text': text,
        }
        response = self.pipeline.parse({'message': msg, 'options': {'llm_enabled': False}})
        sheet = SpotBusinessSheetBuilder()
        sheet.add_message(msg, response.result, state=response.state, review_flags=response.review_flags)
        self.assertEqual(len(sheet.quote_rows), len(response.result['quote_results']))
        return response, sheet.quote_rows

    def quote_messages(self, response):
        return [m['payload']['data'] for m in response.mq_messages if m['route'] == 'batch_quote']

    def assert_default_net_leg(self, response, row, index, side, expected):
        fields = response.result['quote_results'][index]['fields']
        leg = fields['market_prices'][side]
        self.assertEqual((leg['kind'], leg['value']), ('N', expected))
        self.assertEqual(row[side + '_price_form'], '净价')
        self.assertIsNone(leg.get('risk'))
        self.assertIsNone(fields.get(side + '_yield_pct'))
        self.assertIsNone(fields.get('full_price'))
        self.assertIsNone(row.get('full_price'))
        for flags in (response.result['issues'], response.review_flags, response.parser_trace['risk_flags']):
            self.assertEqual([f for f in flags if f.get('source') == 'quote_price'], [])

    def test_declared_price_wins_even_when_its_label_follows_the_percentage(self):
        for index, (token, label, price_type) in enumerate((
            ('99.37元(2.31%净价)', '净价', '1'),
            ('99.37元(2.31%)全价', '全价', '2'),
            ('RMB 99.37(净)(2.31%)', '净价', '1'),
            ('CNY99.37(2.31%)(全)', '全价', '2'),
            ('人民币99.37净价(2.31%)', '净价', '1'),
            ('全价99.37元（2.31%）', '全价', '2'),
        )):
            with self.subTest(index=index):
                response, rows = self.parse(f'1.35Y 269771.IB 26测试债01 ofr {token} 3100万')
                self.assertEqual(len(rows), 1)
                row = rows[0]
                self.assertEqual((row['price_form'], row['ofr_price'], row['ofr_volume_wan']), (label, 99.37, 3100))
                self.assertIn('对应收益率', row['parse_note'])
                self.assertIn('2.31%', row['parse_note'])
                fields = response.result['quote_results'][0]['fields']
                self.assertIsNone(fields['ofr_yield_pct'])
                self.assertIsNone(fields['yield_pct'])
                self.assertEqual((fields['net_price'], fields['full_price']),
                                 (99.37, None) if label == '净价' else (None, 99.37))
                messages = self.quote_messages(response)
                self.assertEqual([(m['priceType'], m['price'], m['size']) for m in messages],
                                 [(price_type, '99.37', '3100')])

    def test_untyped_amount_with_percentage_uses_only_the_yield(self):
        response, rows = self.parse('1.35Y 269771.IB 26测试债01 ofr 100元(2.89%) 3100万')
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual((row['price_form'], row['ofr_price'], row['ofr_volume_wan']), ('收益率', 2.89, 3100))
        self.assertIsNone(row['net_price'])
        self.assertIsNone(row['full_price'])
        self.assertNotIn('对应收益率', row['parse_note'])
        self.assertEqual(response.result['quote_results'][0]['fields']['ofr_yield_pct'], 2.89)
        self.assertEqual([(m['priceType'], m['price']) for m in self.quote_messages(response)], [('3', '2.89')])

    def test_unlabeled_cash_keeps_evidence_and_independent_size_as_net_price(self):
        for index, token in enumerate(('100元', 'RMB 100', 'CNY100', '人民币100', '价格99.37', '99.37')):
            with self.subTest(index=index):
                text = f'1.35Y 269771.IB 26测试债01 ofr {token} 3100万'
                response, rows = self.parse(text)
                self.assertEqual(len(rows), 1)
                row = rows[0]
                self.assertEqual(row['raw_text'], text)
                self.assertEqual(row['ofr_volume_wan'], 3100)
                expected_price = (100, 100, 100, 100, 99.37, 99.37)[index]
                self.assertEqual(row['ofr_price'], expected_price)
                self.assertIsNone(row['bid_price'])
                self.assertEqual(row['price_form'], '净价')
                self.assertEqual(row['net_price'], expected_price)
                self.assertNotIn('卖价', row['risk_flags_text'])
                self.assert_default_net_leg(response, row, 0, 'ofr', expected_price)
                self.assertEqual(response.result['quote_results'][0]['fields']['net_price'], expected_price)
                self.assertEqual(
                    [(m['priceType'], m['price'], m['size']) for m in self.quote_messages(response)],
                    [('1', str(expected_price), '3100')],
                )

    def test_money_without_a_separate_size_does_not_become_volume(self):
        response, rows = self.parse('1.35Y 269771.IB 26测试债01 ofr 100元')
        self.assertEqual(len(rows), 1)
        self.assertIsNone(rows[0]['ofr_volume_wan'])
        self.assertEqual(rows[0]['ofr_price'], 100)
        self.assertEqual(rows[0]['price_form'], '净价')
        self.assertEqual(rows[0]['net_price'], 100)
        self.assert_default_net_leg(response, rows[0], 0, 'ofr', 100)
        fields = response.result['quote_results'][0]['fields']
        self.assertEqual(fields['net_price'], 100)
        self.assertIsNone(fields.get('ofr_volume_wan'))
        self.assertEqual(
            [(m['priceType'], m['price'], m['size']) for m in self.quote_messages(response)],
            [('1', '100', '')],
        )

    def test_multiline_market_quotes_keep_each_bonds_price_and_reference_separate(self):
        response, rows = self.parse(
            '1.35Y 269771.IB 26测试债01 ofr 99.37元(2.31%净价) 3100万\n'
            '1.61Y 269772.IB 26测试债02 ofr CNY101.43(全)(2.43%) 3300万\n'
            '1.91Y 269773.IB 26测试债03 ofr 人民币100(2.89%) 3500万'
        )
        self.assertEqual([(r['price_form'], r['ofr_price'], r['ofr_volume_wan']) for r in rows],
                         [('净价', 99.37, 3100), ('全价', 101.43, 3300), ('收益率', 2.89, 3500)])
        self.assertIn('2.31%', rows[0]['parse_note'])
        self.assertIn('2.43%', rows[1]['parse_note'])
        self.assertNotIn('对应收益率', rows[2]['parse_note'])
        self.assertEqual([(m['priceType'], m['price'], m['size']) for m in self.quote_messages(response)],
                         [('1', '99.37', '3100'), ('2', '101.43', '3300'), ('3', '2.89', '3500')])

    def test_tabular_bid_and_offer_have_independent_price_types_and_yields(self):
        response, rows = self.parse(
            '代码 简称 买价 买量 卖价 卖量\n'
            '269771.IB 26测试债01 RMB 99.37(2.31%净价) 2700 人民币101.43(全)(2.43%) 3400\n'
            '269772.IB 26测试债02 100元(2.89%) 1900 99.91 4700'
        )
        self.assertEqual(
            [(r['bid_price'], r['bid_volume_wan'], r['ofr_price'], r['ofr_volume_wan']) for r in rows],
            [(99.37, 2700, 101.43, 3400), (2.89, 1900, 99.91, 4700)],
        )
        self.assertIn('买价对应收益率 2.31%', rows[0]['parse_note'])
        self.assertIn('卖价对应收益率 2.43%', rows[0]['parse_note'])
        self.assertNotIn('卖价', rows[0]['risk_flags_text'])
        self.assertNotIn('卖价', rows[1]['risk_flags_text'])
        self.assert_default_net_leg(response, rows[1], 1, 'ofr', 99.91)
        self.assertEqual((rows[0]['bid_price_form'], rows[0]['ofr_price_form']), ('净价', '全价'))
        self.assertEqual(rows[1]['bid_price_form'], '收益率')
        self.assertEqual(
            [(m['priceType'], m['price'], m['size']) for m in self.quote_messages(response)],
            [('1', '99.37', '2700'), ('2', '101.43', '3400'),
             ('3', '2.89', '1900'), ('1', '99.91', '4700')],
        )

    def test_yield_and_unlabeled_cash_legs_preserve_sizes_and_original_our_direction(self):
        for side, pair, our_direction, mq_side, size, suffix in (
            ('bid', '100元 2700万 / 2.31% 3400万', 'bid', '1', '3400', '-o'),
            ('ofr', '2.31% 2700万 / 100元 3400万', 'ofr', '2', '2700', '-b'),
        ):
            with self.subTest(side=side):
                text = f'1.35Y 269771.IB 26测试债01 {pair}'
                response, rows = self.parse(text, our_direction=our_direction)
                self.assertEqual(len(rows), 1)
                row = rows[0]
                self.assertEqual(row['raw_text'], text)
                self.assertEqual((row['bid_volume_wan'], row['ofr_volume_wan']), (2700, 3400))
                self.assertEqual(row[side + '_price'], 100)
                self.assertEqual(row['ofr_price' if side == 'bid' else 'bid_price'], 2.31)
                self.assert_default_net_leg(response, row, 0, side, 100)
                opposite = 'ofr' if side == 'bid' else 'bid'
                self.assertEqual(row[opposite + '_price_form'], '收益率')
                self.assertEqual(response.result['quote_results'][0]['fields'][opposite + '_yield_pct'], 2.31)
                net_suffix, net_size = ('-b', '2700') if side == 'bid' else ('-o', '3400')
                net_leg = (row['quote_id'] + net_suffix, mq_side, '1', '100', net_size)
                yield_leg = (row['quote_id'] + suffix, mq_side, '3', '2.31', size)
                messages = self.quote_messages(response)
                self.assertEqual(
                    [(m['quoteID'], m['side'], m['priceType'], m['price'], m['size']) for m in messages],
                    [net_leg, yield_leg] if side == 'bid' else [yield_leg, net_leg],
                )
