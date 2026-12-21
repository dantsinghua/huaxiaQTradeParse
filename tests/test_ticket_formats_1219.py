"""一对一现券成交单格式、现金价和修正入口的开发回归。"""
import unittest

from huaxia.bond_parser.extractors import extract_price_type_and_value, extract_settlement_quebee
from huaxia.spot_bond_parser import (
    extract_price_form_token,
    parse_deal_tickets,
    parse_market_quotes,
    resolve_delivery_date,
)


class TicketFormatTests(unittest.TestCase):
    def parse(self, text, peer='甲方证券股份有限公司'):
        return parse_deal_tickets(
            text, message_direction='received', identity_profile={'enable_test_mask_aliases': False},
            counterparty_institution=peer,
        )

    def test_labelled_trade_parties_and_seats(self):
        text = ('8月3日+1，25示范01（432801.SH），面值4千万，行权2.375%，净价101.2879元，约定号【109】\n'
                '卖出方：甲方证券 Z00102 询价留痕甲 QT号：3214567890\n'
                '买入方：乙类组合一号Z00104，询价留痕乙，QT号：3214567891')
        (deal,), tail = self.parse(text)
        self.assertFalse(tail)
        self.assertEqual((deal['seller_raw'], deal['buyer_raw']), ('甲方证券', '乙类组合一号'))
        self.assertEqual(deal['counterparty_name'], '甲方证券')
        self.assertEqual((deal['bond_code'], deal['market'], deal['bond_name']), ('432801', 'SH', '25示范01'))
        self.assertEqual((deal['yield_pct'], deal['net_price'], deal['volume_wan']), (2.375, 101.2879, 4000))
        self.assertEqual((deal['exercise_flag'], deal['our_direction']), ('行权', 'bid'))
        self.assertEqual(deal['settlement_raw'], '8月3日+1')

    def test_ticket_amount_before_rate_and_reverse_party(self):
        (deal,), tail = self.parse('0804+0 1.65Y 100123456.IB 25示范MTN002 4300 2.16 乙类产品3号 to 甲方 发甲方请求')
        self.assertFalse(tail)
        self.assertEqual((deal['volume_wan'], deal['yield_pct'], deal['net_price']), (4300, 2.16, None))
        self.assertEqual((deal['seller_raw'], deal['buyer_raw'], deal['our_direction']), ('乙类产品3号', '甲方', 'ofr'))
        self.assertEqual(resolve_delivery_date(deal['settlement_raw'], '2026-08-03')['delivery_date'], '2026-08-04')
        self.assertEqual(extract_settlement_quebee('0804+0', message_time='2026-08-03T12:00:00')['settl_date'], '20260804')

    def test_name_only_and_multi_ticket_row_scope(self):
        text = ('老板，今天交易哈\n'
                '0805+0 3Y 25示范PPN001 2.36 4000 甲方 to 乙方（专户28号） 发请求\n'
                '0806+0 62D+4Y 109876.SH 25甲乙2A 2.22行权 2500 净价98.1206 甲方Z00001 TO 丙类3号，约定号100\n'
                '0807+1 1.8Y+N（休1） 130123.SZ 25示范03 全价99.11 3kw 乙方 to 甲方')
        deals, tail = self.parse(text)
        self.assertFalse(tail)
        self.assertEqual([x['bond_code'] for x in deals], [None, '109876', '130123'])
        self.assertEqual([x['settlement_raw'] for x in deals], ['0805+0', '0806+0', '0807+1'])
        self.assertEqual([x['volume_wan'] for x in deals], [4000, 2500, 3000])
        self.assertEqual([x['yield_pct'] for x in deals], [2.36, 2.22, None])
        self.assertEqual([x['net_price'] for x in deals], [None, 98.1206, None])
        self.assertEqual([x['full_price'] for x in deals], [None, None, 99.11])
        self.assertEqual([x['our_direction'] for x in deals], ['bid', 'bid', 'ofr'])
        self.assertEqual(deals[0]['buyer_raw'], '乙方(专户28号)')

    def test_integer_and_implicit_net_cash_price(self):
        for idx, (pair, price) in enumerate([('净价100 1亿', 100), ('99.8765 1亿', 99.8765),
                                             ('1亿 100', 100), ('100 10000', 100), ('10000 100.00', 100)]):
            with self.subTest(index=idx):
                (d,), _ = self.parse('0807+0 2Y+NY 100987654.IB 25示范MTN002 ' + pair + ' 甲方 to 乙类理财')
                self.assertEqual((d['price_form'], d['net_price'], d['yield_pct'], d['volume_wan']),
                                 ('净价', price, None, 10000))
                self.assertEqual(extract_price_type_and_value(d['evidence_text'], net_price=d['net_price'])[:2], ('1', str(price)))

    def test_request_receipt(self):
        text = ('8月9日，T+0，25示范01，4328001，4000万，净价99.8888，【】（买入）发【请求】报价给【甲方】（卖出）\n'
                '卖出方：甲方，交易员甲，QT3000012300\n买入方：【】')
        (d,), tail = self.parse(text)
        self.assertFalse(tail)
        self.assertEqual((d['our_direction'], d['buyer_raw'], d['seller_raw']), ('bid', '【】', '甲方'))
        self.assertEqual((d['net_price'], d['volume_wan'], d['settlement_raw']), (99.8888, 4000, '8月9日+0'))

    def test_short_amendment_is_not_a_new_ticket(self):
        txt = ('0810+0 25示例01 (244333.SH) 2.15行权 7000 净价101.33 甲方 to 乙方\n'
               '25示范MTN001A 3kw 24示例02 2kw~ 更正 这两笔今天交易 请留意')
        d, tail = self.parse(txt)
        self.assertFalse(tail)
        self.assertEqual([t['volume_wan'] for t in d], [7000, 3000, 2000])
        self.assertEqual([bool(t.get('amend_only')) for t in d], [False, True, True])
        self.assertEqual([t['bond_name'] for t in d[1:]], ['25示范MTN001A', '24示例02'])

    def test_proposals_and_nonaffirmative_tickets(self):
        base = '0820+0 3Y 123456.SH 25示范01 3000 2.11 甲方 to 乙方'
        for idx, t in enumerate([base+' 未成交', base+' 作废', base+' 撤销成交', base+'？', '如果明天不变\n'+base,
                                 '若有变化 '+base, '25甲方01 1kw 25乙方01 3kw', '25甲方01 1kw 25乙方01 3kw 更正询价量',
                                 '0820+0 123456.SH 25示范01 2.10 甲方 to 乙方 约定号908',
                                 '0820+0 123456.SH 25示范01 甲方 to 乙方 约定号908',
                                 '0820+0 123456.SH 25示范01 ofr 2.10 3000 有人收吗',
                                 '0820+0 123456.SH 25示范01 2.11 3000 甲方 to 乙方 可以吗']):
            with self.subTest(index=idx):
                self.assertFalse(self.parse(t)[0])

    def test_unmarked_cash_price_for_quote_and_dialog(self):
        self.assertEqual(extract_price_form_token('净价100 3000')['value'], 100)
        self.assertEqual(extract_price_form_token('99.8791 bid 4kw')['price_form'], '净价')
        self.assertIsNone(extract_price_form_token('2.15 bid 3000'))
        for i, v in enumerate(('100', '100.00', '99.7811')):
            with self.subTest(index=i):
                (q,), tail = parse_market_quotes(f'ofr\n3Y 123456.SH 25示范01 {v} 5000')
                self.assertEqual((q['net_price'], q['ofr_volume_wan']), (float(v), 5000))

    def test_party_guard_and_legacy_directions(self):
        for i, (verb, side) in enumerate([('出给', 'bid'), ('卖给', 'bid'), ('买自', 'ofr'), ('tkn', 'ofr'), ('gvn', 'bid')]):
            with self.subTest(index=i):
                (x,), _ = self.parse('123456.SH 25示范01 2.16 4000 8.03+1 甲方 ' + verb + ' 华夏理财')
                self.assertEqual((x['our_direction'], x['yield_pct'], x['volume_wan']), (side, 2.16, 4000))
                self.assertEqual(x['counterparty_name'], '甲方')

    def test_transfer_wrapped_after_independent_settlement_line(self):
        text = '0905+1\n26示例MTN004 4000万 净价【100.1234】\n甲方 to 乙方产品3号 发请求'
        (ticket,), tail = self.parse(text)
        self.assertFalse(tail)
        self.assertEqual((ticket['settlement_raw'], ticket['net_price'], ticket['volume_wan']),
                         ('0905+1', 100.1234, 4000))
        self.assertEqual(ticket['price_display'], '净价100.1234')
        self.assertEqual(extract_price_type_and_value(text)[:2], ('1', '100.1234'))
        self.assertFalse(self.parse('[withdraw msg] ' + text + '\n' + text)[0])
        self.assertFalse(self.parse('ofr\n123456.SH 26示例09 净价99.98 3000\n甲方 to 乙方 暂缓')[0])

    def test_table_cash_must_be_consistent_on_both_sides(self):
        prefix = '123456.SH\t26示例01\t甲方证券产品2号'
        for quote in ('', '\t99.876'):
            (d,), tail = self.parse(prefix + quote + ' to 乙理财专户6号\t99.876\t4000\tT+1')
            self.assertFalse(tail)
            self.assertEqual((d['seller_raw'], d['our_direction'], d['buyer_raw']),
                             ('甲方证券产品2号', 'bid', '乙理财专户6号'))
            self.assertEqual((d['yield_pct'], d['volume_wan'], d['net_price']), (None, 4000, 99.876))
        self.assertFalse(self.parse(prefix + ' 99.875 to 乙理财专户6号\t99.876\t4000\tT+1')[0])

    def test_explicit_price_after_transfer_and_compound_quantity(self):
        for sett, expected in (('+1/09.09+0', '09.09+0'), ('9/9+0', '9/9+0')):
            (d,), _ = self.parse(f'123456.SH 26示例01 2.25行权 3万+5万 {sett} 甲方 出给 乙方 净价100.4391')
            self.assertEqual((d['settlement_raw'], d['volume_wan'], d['yield_pct'], d['net_price']),
                             (expected, 8, 2.25, 100.4391))
        self.assertEqual(extract_settlement_quebee('9/9+0', message_time='2026-09-02')['settl_date'], '20260909')
        self.assertEqual(extract_price_type_and_value('净价 4000')[1], '')
        self.assertFalse(self.parse('123456.SH 26示例01 2.25行权 3000/5000 9/9+0 甲方 出给 乙方')[0])

    def test_robot_and_summary_cash_only(self):
        bot = '债券代码:123456.SH 债券名称:26示例01 金额:5000 价格:99.667 交易方向:bid DONE'
        summary = '单券汇总\n123456.SH 26示例01 全价101.7 卖出5000'
        (rb,), _ = self.parse(bot)
        (sm,), _ = self.parse(summary)
        self.assertEqual((rb['net_price'], rb['yield_pct']), (99.667, None))
        self.assertEqual((sm['full_price'], sm['yield_pct']), (101.7, None))
        self.assertFalse(self.parse('如果价格不变 ' + bot)[0])
        self.assertFalse(self.parse(summary + ' 已取消')[0])

