"""独立行情中简称、品种括注和报价说明的边界。样例均为合成数据。"""
import unittest

from huaxia.spot_bond_parser import parse_market_quotes


class SpotBulkNameBoundaries(unittest.TestCase):
    def test_long_product_annotation_stays_with_each_name_even_without_code(self):
        names = ['26合成MTN001(绿色低碳转型专项债券)', '26示例MTN002(乡村振兴创新发展专项债)']
        text = 'OFR\n' + '\n'.join(name + ' 1.82 3000' for name in names)
        rows, tail = parse_market_quotes(text)
        self.assertEqual([r['bond_name'] for r in rows], names)
        self.assertFalse(tail)
        self.assertTrue(all(not r.get('bond_code') and r['ofr_yield_pct'] == 1.82
                            and r['ofr_volume_wan'] == 3000 for r in rows))

    def test_long_statement_does_not_become_a_name_or_swallow_the_next_bond(self):
        rows, _ = parse_market_quotes(
            'OFR\n26合成MTN001(请先与对方再次确认一下) 1.85 2000\n26示例MTN002(科创债) 1.90 4000'
        )
        self.assertEqual([r['bond_name'] for r in rows], ['26合成MTN001', '26示例MTN002(科创债)'])

    def test_numbered_decorated_amount_rows_keep_tranche_without_issue_year(self):
        rows, tail = parse_market_quotes('1.合成池12A(150001)，卖出3000万\n2.试验组09B(150002)，买入500万')
        self.assertEqual([(r['bond_code'], r['bond_name']) for r in rows],
                         [('150001', '合成池12A'), ('150002', '试验组09B')])
        self.assertEqual([r['quote_side'] for r in rows], ['ofr', 'bid'])
        self.assertEqual([r['volume_wan'] for r in rows], [3000, 500])
        self.assertTrue(all(r['yield_pct'] is None for r in rows))
        self.assertFalse(tail)

    def test_tranche_requires_bond_context_and_does_not_match_an_account(self):
        rows, _ = parse_market_quotes('合成池12A 户\n试验组09B 户')
        self.assertFalse(rows)

    def test_executable_quantity_first_quote_does_not_consume_trade_note(self):
        rows, _ = parse_market_quotes('2k 150001.SH 26示例MTN001(盘中) 1.83% offer\n3k 150002.SH 26示例MTN002(科创债) 1.81% offer\n4k 150003.SH 26示例MTN003(BC) 1.8% offer')
        self.assertEqual([q['bond_name'] for q in rows],
                         ['26示例MTN001', '26示例MTN002(科创债)', '26示例MTN003(BC)'])
        self.assertEqual([q['ofr_volume_wan'] for q in rows], [2000, 3000, 4000])
        self.assertIn('(盘中)', rows[0]['evidence_text'])

    def test_typed_bond_suffix_is_not_removed_by_explicit_direction(self):
        names = ('26示例01(免)', '26示例02(绿色债券)', '26示例03(乡村振兴创新发展专项债)')
        text = '\n'.join(f'1k 15000{i}.SH {n} 1.81% offer' for i, n in enumerate(names, 1))
        rows, _ = parse_market_quotes(text)
        self.assertEqual([r['bond_name'] for r in rows], list(names))


    def test_trade_annotations_do_not_strip_properties_or_other_market_shapes(self):
        text = '\n'.join((
            '2k 150001.SH 26示例01(普惠) 1.83% ofr',
            '1k 150002.SH 26示例02(扶贫) 1.81% ofr',
            '1k 150003.SH 26示例03(蓝色) 1.85% ofr',
        ))
        rows, _ = parse_market_quotes(text)
        self.assertEqual([q['bond_name'] for q in rows], ['26示例01(普惠)', '26示例02(扶贫)', '26示例03(蓝色)'])
        rows, _ = parse_market_quotes('OFR\n150001.SH 26示例01(普通) 1.83 2000\n150002.SH 26示例02(普通) 1.81 3000')
        self.assertEqual([q['bond_name'] for q in rows], ['26示例01(普通)', '26示例02(普通)'])

    def test_bracketed_long_form_survives_full_workflow(self):
        from huaxia.tester_batch import WorkflowParser, _LocalDslClient
        from scripts.spot_eval.fields import message

        names = ['26合成MTN001(绿色低碳转型专项债券)', '26示例MTN002(乡村振兴创新发展专项债)']
        text = 'OFR\n' + '\n'.join(name + ' 1.82 3000' for name in names)
        event = message('m1', 'demo', '对方', '我方', '对方', 'received', '2026-12-15T10:10:01+08:00', text, 1)
        records, _ = WorkflowParser(_LocalDslClient())(event)
        self.assertEqual([x['name'] for x in records], names)
        self.assertTrue(all(x['ofr'] == 1.82 and x['ofr_qty'] == 3000 for x in records))

    def test_size_first_needs_all_fields_and_keeps_each_side(self):
        rows, tail = parse_market_quotes('1k 150001.SH 26示例01 bid 1.89%\n2k 150002.SH 26示例02 1.85% ofr')
        self.assertEqual([(r['quote_side'], r['yield_pct'], r['volume_wan']) for r in rows],
                         [('bid', 1.89, 1000), ('ofr', 1.85, 2000)])
        self.assertFalse(tail)
        dialogue, _ = parse_market_quotes('1k 150001.SH 26示例01 1.89% bid吗\n2k 150002.SH 26示例02 1.85% ofr吗')
        self.assertFalse(dialogue)

    def test_broker_prefix_does_not_affect_size_first_rows(self):
        body = '1k 150001.SH 26示例01 1.89% bid\n2k 150002.SH 26示例02 1.85% ofr'
        rows, _ = parse_market_quotes(body)
        decorated, _ = parse_market_quotes('\n'.join('【信唐】' + line for line in body.splitlines()))
        keys = ('bond_code', 'bond_name', 'market', 'quote_side', 'yield_pct', 'volume_wan')
        self.assertEqual([[row[k] for k in keys] for row in rows],
                         [[row[k] for k in keys] for row in decorated])
