"""通过现券解析入口验收合成行情，只核对业务价量和路由。"""

import unittest

from huaxia.bond_parser.pipeline import BondPipeline


def _parse(text, direction='received'):
    return BondPipeline.from_env({'LLM_POLICY_ALL': 'off'}).parse({
        'message': {
            'message_id': 'synthetic-bulk-quote',
            'message_direction': direction,
            'message_time': '2026-12-14 10:13:24',
            'raw_text': text,
        },
        'options': {'llm_enabled': False},
    })


def _book(response):
    return [
        (f['quote_side'], f['bid_yield_pct'], f['bid_volume_wan'],
         f['ofr_yield_pct'], f['ofr_volume_wan'])
        for q in response.result['quote_results']
        for f in [q['fields']]
    ]


class SpotBulkQuoteAcceptanceTests(unittest.TestCase):
    def _assert_header_prices_and_amounts(self, table):
        response = _parse('OFR:\n' + table)
        self.assertEqual(_book(response), [
            ('ofr', None, None, 2.16, 1380),
            ('ofr', None, None, 1.96, 2460),
        ])

    def test_header_respects_named_columns_valuation_before_price(self):
        self._assert_header_prices_and_amounts(
            '剩余年限 债券代码 债券简称 票面利率 中债估值 挂单价 金额(万) 评级\n'
            '3.12 998771501.IB 26拟星甲MTN001 3.41 2.14 2.16 1380 AA+\n'
            '1.27 998771502.IB 26拟星乙MTN002 2.79 1.93 1.96 2460 AAA'
        )

    def test_header_respects_named_columns_amount_before_price(self):
        self._assert_header_prices_and_amounts(
            '债券代码 债券简称 金额(万) 剩余年限 挂单价 票面利率 评级 中债估值\n'
            '998771501.IB 26拟星甲MTN001 1380 3.12 2.16 3.41 AA+ 2.14\n'
            '998771502.IB 26拟星乙MTN002 2460 1.27 1.96 2.79 AAA 1.93'
        )

    def _assert_global_bid_without_opening_orders(self, direction):
        response = _parse(
            'Bid:\n'
            '2.51Y 998771503.IB 26拟星丙MTN003 AAA 1.4k 2.11 中债估值:2.05\n'
            '1.42Y 998771504.IB 26拟星丁MTN004 AA+ 780万 1.87 中债估值:1.82',
            direction,
        )
        if direction == 'sent':
            self.assertEqual(response.result['message_intents'], ['BOND_INFO'])
            self.assertEqual(response.result['quote_results'], [])
            self.assertEqual(response.result['message_analysis']['target_quote_ids'], [])
            mentions = response.result['message_analysis']['bond_mentions']
            self.assertEqual(len(mentions), 2)
            for bond in mentions:
                self.assertTrue(bond.get('bond_name') or bond.get('bond_code'))
                self.assertEqual(set(bond), {'bond_name', 'bond_code', 'market'})
            self.assertEqual(response.state['quotes'], [])
            self.assertNotEqual(mentions[0], mentions[1])
        else:
            self.assertEqual(_book(response), [
                ('bid', 2.11, 1400, None, None),
                ('bid', 1.87, 780, None, None),
            ])
        self.assertFalse(response.state['inquiries'])
        self.assertFalse(response.state['deals'])

    def test_global_bid_preserves_size_and_yield_received(self):
        self._assert_global_bid_without_opening_orders('received')

    def test_global_bid_sent_recognizes_both_bonds_only(self):
        self._assert_global_bid_without_opening_orders('sent')

    def test_small_volume_survives_missing_price_without_using_valuation(self):
        response = _parse(
            'OFR:\n'
            '0.84Y 998771505.IB 26拟星戊MTN005 AA+/AAA 73万 -- 中债估值:1.83\n'
            '2.64Y 998771506.IB 26拟星己MTN006 AAA 560万 2.18 中债估值:2.15'
        )
        self.assertEqual(_book(response), [
            ('ofr', None, None, None, 73),
            ('ofr', None, None, 2.18, 560),
        ])

    def test_explicit_last_quote_keeps_its_own_side_after_offer_table(self):
        response = _parse(
            '年限说明 债券代码 债券名称 量 ofr\n'
            '1.32Y 998771507.IB 26拟星庚MTN007 1520 1.94\n'
            '2.76Y 998771508.IB 26拟星辛MTN008 2380 2.28\n'
            '1.68Y 998771509.IB 26拟星壬MTN009 Bid 2.04% 870万 中债估值:1.98'
        )
        self.assertEqual(_book(response), [
            ('ofr', None, None, 1.94, 1520),
            ('ofr', None, None, 2.28, 2380),
            ('bid', 2.04, 870, None, None),
        ])

    def test_empty_row_cannot_turn_rating_or_valuation_into_a_bid(self):
        response = _parse(
            'Bid:\n'
            '剩余年限 债券代码 债券简称 评级 中债估值 票面利率 挂单价 金额(万)\n'
            '1.67 998771510.IB 26拟星癸MTN010 AA+/AAA 2.03 2.57 -- --\n'
            '3.27 998771511.IB 26拟星玄MTN011 AAA 2.32 3.65 2.35 1450'
        )
        # 允许保留空行的标的信息，但不能产生价量。
        live = [row for row in _book(response) if any(v is not None for v in row[1:])]
        self.assertEqual(live, [('bid', 2.35, 1450, None, None)])
