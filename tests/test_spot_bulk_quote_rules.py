"""现券批量行情的列位、行边界和盘口隔离。全部使用构造数据。"""
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from huaxia.spot_bond_parser import parse_market_quotes
from huaxia.bond_parser.extractors import extract_bilateral_side_flags
from huaxia.bond_parser.driver import build_bond_parser_driver
from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.msg_receiver_service import ThreeRouteDownstreamPusher, build_spot_ui_view
from scripts.export_spot_business_excel import read_batch_corpus


class BulkQuoteRulesTest(unittest.TestCase):
    def test_attached_proposal_belongs_to_its_row_not_the_last_quote(self):
        for table in (False, True):
            with self.subTest(table=table):
                header = '代码 简称 Bid Ofr 量\n' if table else ''
                def line(i):
                    name = f'10291410{i}.IB 29星安MTN00{i}'
                    return f'{name} 2.4 2.31 6200' if table else f'1.3Y {name} 2.4/2.31 1900/6200 AAA'
                out = self._parse_rounds(header + line(1) + '，2.28给你3k\n' + line(2))
                books = out.result['quote_results']
                self.assertEqual([q['fields']['ofr_yield_pct'] for q in books], [2.31, 2.31])
                self.assertEqual([q['fields']['ofr_volume_wan'] for q in books], [6200, 6200])
                targets = out.result['message_analysis']['target_inquiry_ids']
                self.assertEqual(len(targets), 1)
                fields = next(i['fields'] for i in out.state['inquiries'] if i['inquiry_id'] == targets[0])
                self.assertEqual(fields['bond_code'], books[0]['fields']['bond_code'])
                self.assertEqual(fields['counter_yield_pct'], 2.28)
                self.assertEqual(fields['counter_volume_wan'], 3000)
                self.assertFalse(out.result['deal_results'])

    def test_header_defaults_unlabeled_yuan_to_net_and_preserves_explicit_labels(self):
        for label, token, field in (
            ('ofr(元)', '99.25', 'ofr_price_yuan'),
            ('净价(元)', '99.25元', 'net_price'),
            ('全价(元)', '99.25', 'full_price'),
        ):
            with self.subTest(label=label):
                rows, _ = parse_market_quotes(
                    f'代码 简称 卖量(万) {label}\n102913101.IB 29临波MTN001 740 {token}'
                )
                self.assertEqual(len(rows), 1)
                if field == 'ofr_price_yuan':
                    self.assertIsNone(rows[0].get(field))
                    self.assertEqual(rows[0]['net_price'], 99.25)
                    self.assertIsNone(rows[0].get('full_price'))
                    self.assertIsNone(rows[0].get('yield_pct'))
                    leg = rows[0]['market_prices']['ofr']
                    self.assertEqual((leg['kind'], leg['value']), ('N', 99.25))
                    self.assertIsNone(leg.get('risk'))
                else:
                    self.assertEqual(rows[0].get(field), 99.25)
                self.assertIsNone(rows[0]['ofr_yield_pct'])

    def test_table_tail_without_a_trade_action_is_not_a_new_offer(self):
        rows, tail = parse_market_quotes(
            '代码 简称 量 ofr\n102913101.IB 29临波MTN001 900 2.51\n说明：价格随市场变动'
        )
        self.assertEqual(len(rows), 1)
        self.assertFalse(tail)

    def test_missing_last_tab_cell_does_not_drop_the_bid(self):
        rows, _ = parse_market_quotes(
            '代码\t简称\t量\tBid\tOfr\n'
            '102913101.IB\t29临波MTN001\t900\t2.51\t'
        )
        self.assertEqual([(r['quote_side'], r['bid_yield_pct'], r['bid_volume_wan']) for r in rows],
                         [('bid', 2.51, 900)])

    def test_table_does_not_consume_following_question_or_inquiry(self):
        rows, tail = parse_market_quotes(
            '代码 简称 量 ofr\n102913101.IB 29临波MTN001 900 2.51\n'
            '102913102.IB 29临波MTN002 bid 2.28 有吗？\n继续出'
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(len(tail.splitlines()), 2)
        self.assertTrue(tail.endswith('继续出'))

    def assert_bond_info(self, result):
        self.assertEqual(result['message_intents'], ['BOND_INFO'])
        self.assertEqual(result['quote_results'], [])
        self.assertEqual(result['message_analysis']['target_quote_ids'], [])
        mentions = result['message_analysis']['bond_mentions']
        self.assertEqual(len(mentions), 1)
        for bond in mentions:
            self.assertTrue(bond.get('bond_name') or bond.get('bond_code'))
            self.assertEqual(set(bond), {'bond_name', 'bond_code', 'market'})
        return mentions[0]

    def test_requote_only_updates_the_book_for_received_rows(self):
        driver = build_bond_parser_driver({'LLM_POLICY_ALL': 'off'})
        self.addCleanup(driver.close)
        msg = {
            'message_id': 'quote-1', 'conversation_id': 'repeat-table',
            'message_direction': 'sent', 'sender_id': 'sender',
            'raw_text': '2.1Y 102913101.IB 29临波MTN001 --/2.5 --/600 AAA 中债估值:2.44',
        }
        def publish(payload):
            first = driver.parse(payload, {})
            update = {**payload, 'message_id': 'quote-2', 'raw_text': payload['raw_text'].replace('--/2.5', '--/2.48')}
            second = driver.parse(update, first.state, [payload])
            view = build_spot_ui_view(update, second.result, 0)
            routes = ThreeRouteDownstreamPusher().build_route_payloads(
                'spot_bond', 'repeat-table', update, second.result, view)
            return first, second, view, routes

        first, second, view, routes = publish(msg)
        self.assertNotIn('batch_quote', [key for key, _ in routes])
        self.assertEqual(view['batch_quotes'], [])
        for forwarded in (first, second):
            self.assert_bond_info(forwarded.result)
            self.assertEqual(forwarded.state['quotes'], [])
            self.assertFalse(forwarded.result['current_results'])
        forwarded_identity = first.result['message_analysis']['bond_mentions'][0]
        self.assertEqual([forwarded_identity], second.result['message_analysis']['bond_mentions'])

        first, second, view, routes = publish({**msg, 'message_direction': 'received'})
        fields = first.result['quote_results'][0]['fields']
        self.assertEqual(forwarded_identity, {k: fields.get(k) for k in forwarded_identity})
        self.assertEqual([key for key, _ in routes], ['batch_quote'])
        self.assertEqual(view['batch_quotes'][0]['ofr_yield_pct'], 2.48)
        self.assertEqual(view['batch_quotes'][0]['quote_id'], first.result['quote_results'][0]['quote_id'])
        self.assertFalse(second.result['current_results'])

    def test_side_specific_volume_columns_and_units(self):
        rows, _ = parse_market_quotes(
            '代码 简称 买价 买量(万) 卖价 卖量(亿)\n'
            '102913101.IB 29临波MTN001 2.51 31 2.45 0.8\n'
            '102913102.IB 29临波MTN002 2.57 -- 2.46 0.65'
        )
        self.assertEqual([(q['bid_volume_wan'], q['ofr_volume_wan']) for q in rows],
                         [(31, 8000), (None, 6500)])

    def test_quantity_with_no_price_cannot_supply_the_other_sides_payload(self):
        out = self._parse_rounds(
            '代码 简称 Bid Bid量 Ofr Ofr量\n'
            '102913101.IB 29临波MTN001 2.54 -- -- 1800'
        )
        q = out.result['quote_results'][0]['fields']
        self.assertIsNone(q['bid_volume_wan'])
        self.assertIsNone(q['ofr_yield_pct'])
        self.assertEqual(q['ofr_volume_wan'], 1800)
        payloads = [v['payload']['data'] for v in out.mq_messages if v['route'] == 'batch_quote']
        self.assertEqual(len(payloads), 1)
        self.assertEqual(payloads[0]['size'], '')

    def test_chinese_buy_and_sell_override_the_list_title(self):
        rows, _ = parse_market_quotes(
            'ofr\n29临波MTN001(102913101)买入520万\n29临波MTN002(102913102)卖出860万'
        )
        self.assertEqual([(q['quote_side'], q['bid_volume_wan'], q['ofr_volume_wan']) for q in rows],
                         [('bid', 520, None), ('ofr', None, 860)])

    def test_one_market_quote_keeps_compatible_route_and_single_quote_label(self):
        driver = build_bond_parser_driver({'LLM_POLICY_ALL': 'off'})
        self.addCleanup(driver.close)
        for role in ('sent', 'received'):
            with self.subTest(role=role):
                msg = {
                    'message_id': 'one-' + role, 'conversation_id': 'single-table',
                    'message_direction': role, 'sender_id': 'sender',
                    'raw_text': '3.4Y 102912101.IB 29青波MTN011 --/2.51* 600*+200* AAA 中债估值:2.55',
                }
                out = driver.parse(msg, {})
                view = build_spot_ui_view(msg, out.result, 0)
                routes = ThreeRouteDownstreamPusher().build_route_payloads(
                    'spot_bond', 'single-table', msg, out.result, view)
                if role == 'sent':
                    self.assert_bond_info(out.result)
                    self.assertEqual(view['batch_quotes'], [])
                    self.assertNotIn('batch_quote', [key for key, _ in routes])
                else:
                    self.assertEqual([key for key, _ in routes], ['batch_quote'])
                    self.assertEqual(routes[0][1]['quote_count'], 1)
                    # 下游兼容路由仍发送一条单腿报价，界面按业务条数标为单券。
                    self.assertEqual(view['primary_intent_cn'], '单券报价')
                    self.assertEqual(view['quote_scope'], 'single')
                    self.assertEqual(len(view['batch_quotes']), 1)
                    self.assertEqual(out.result['message_intents'], ['NEW_QUOTE'])
                    self.assertEqual(view['batch_quotes'][0]['ofr_volume_wan'], 800)
                    self.assertEqual(out.state['quotes'][0]['fields']['ofr_volume_wan'], 800)
                self.assertFalse(out.result['deal_results'])
                self.assertFalse(out.result['current_results'])
                if role == 'sent':
                    # 转发只提供标的。后续承接不能借用转发行的数量。
                    anchor = next(iter(out.state['bond_anchors'].values()))
                    self.assertIsNone(anchor['ofr_volume_wan'])
                    self.assertEqual(out.state['quotes'], [])
                    self.assertIsNone(anchor.get('last_quote_id'))
                    self.assertIsNone(anchor.get('last_yield_pct'))
                    reply = {**msg, 'message_id': 'confirm', 'raw_text': '拿'}
                    accepted = driver.parse(reply, out.state, [msg])
                    self.assertEqual(accepted.result['message_intents'], ['MATCH_CONFIRM'])
                    self.assertIsNone(accepted.result['current_results'][0]['fields']['volume_wan'])

    def test_quantity_only_side_never_borrows_a_yield_or_creates_an_order(self):
        out = self._parse_rounds(
            '29青波MTN011 102912101.IB 发行规模1.5亿 票面利率2.9% ofr 2k'
        )
        self.assertEqual(out.result['message_intents'], ['NEW_QUOTE'])
        q = out.result['quote_results'][0]['fields']
        self.assertEqual(q['ofr_volume_wan'], 2000)
        self.assertIsNone(q['ofr_yield_pct'])
        self.assertFalse(out.mq_messages)

    def test_bank_workbook_column_and_legacy_single_column(self):
        ns = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'
        rel = 'http://schemas.openxmlformats.org/officeDocument/2006/relationships'
        with TemporaryDirectory() as td:
            for bank in (True, False):
                with self.subTest(bank=bank):
                    path = Path(td) / 'sample.xlsx'
                    col = 'C' if bank else 'A'
                    name = '批量语料' if bank else 'Sheet1'
                    with ZipFile(path, 'w') as z:
                        z.writestr('xl/workbook.xml', f'<workbook xmlns="{ns}" xmlns:r="{rel}"><sheets>'
                                   f'<sheet name="说明" r:id="r1"/><sheet name="{name}" r:id="r2"/></sheets></workbook>')
                        z.writestr('xl/_rels/workbook.xml.rels', '<Relationships>'
                                   '<Relationship Id="r1" Target="worksheets/sheet1.xml"/>'
                                   '<Relationship Id="r2" Target="worksheets/sheet2.xml"/></Relationships>')
                        z.writestr('xl/worksheets/sheet1.xml', f'<worksheet xmlns="{ns}"><sheetData/></worksheet>')
                        z.writestr('xl/worksheets/sheet2.xml', f'<worksheet xmlns="{ns}"><sheetData>'
                                   f'<row r="1"><c r="{col}1" t="inlineStr"><is><t>原始语料</t></is></c></row>'
                                   f'<row r="2"><c r="{col}2" t="inlineStr"><is><t>第一组</t></is></c></row>'
                                   f'<row r="3"><c r="{col}3"/></row>'
                                   f'<row r="4"><c r="{col}4" t="inlineStr"><is><t>第三组</t></is></c></row>'
                                   '</sheetData></worksheet>')
                    self.assertEqual(read_batch_corpus(path), [(2, '第一组'), (4, '第三组')])

    def test_single_table_preserves_quantity_only_in_received_book(self):
        driver = build_bond_parser_driver({'LLM_POLICY_ALL': 'off'})
        self.addCleanup(driver.close)
        msg = {
            'message_id': 'one-row-table', 'conversation_id': 'table-single',
            'message_direction': 'sent', 'sender_id': 'sender',
            'raw_text': '代码 简称 卖量(亿) OFFER\n102912101.IB 29青波MTN011 0.12 净价101',
        }
        out = driver.parse(msg, {})
        view = build_spot_ui_view(msg, out.result, 0)
        identity = self.assert_bond_info(out.result)
        self.assertEqual(view['batch_quotes'], [])
        self.assertEqual(out.state['quotes'], [])
        self.assertFalse(out.result['current_results'])

        msg = {**msg, 'message_direction': 'received'}
        out = driver.parse(msg, {})
        view = build_spot_ui_view(msg, out.result, 0)
        fields = out.result['quote_results'][0]['fields']
        self.assertEqual(identity, {k: fields.get(k) for k in identity})
        self.assertEqual(len(view['batch_quotes']), 1)
        self.assertEqual(view['batch_quotes'][0]['net_price'], 101)
        self.assertEqual(view['batch_quotes'][0]['ofr_volume_wan'], 1200)
        self.assertFalse(out.result['current_results'])

    def test_sent_inquiry_does_not_start_a_market_push(self):
        driver = build_bond_parser_driver({'LLM_POLICY_ALL': 'off'})
        self.addCleanup(driver.close)
        msg = {
            'message_id': 'ordinary-inquiry', 'conversation_id': 'inquiry-intent',
            'message_direction': 'sent', 'sender_id': 'sender',
            'raw_text': '102912101.IB 29青波MTN011 bid 2.52 600万',
        }
        out = driver.parse(msg, {})
        view = build_spot_ui_view(msg, out.result, 0)
        routes = ThreeRouteDownstreamPusher().build_route_payloads(
            'spot_bond', 'inquiry-intent', msg, out.result, view)
        self.assertTrue(out.result['current_results'])
        self.assertNotIn('batch_quote', [key for key, _ in routes])

    def _parse_rounds(self, *texts):
        driver = build_bond_parser_driver({'LLM_POLICY_ALL': 'off'})
        self.addCleanup(driver.close)
        state = {}
        for i, text in enumerate(texts):
            msg = {
                'message_id': 'steps-' + str(i), 'conversation_id': 'isolated-table',
                'sender_id': 'peer', 'message_direction': 'received', 'our_direction': 'bid',
                'raw_text': text,
            }
            out = driver.parse(msg, state)
            state = out.state
        return out

    def test_new_amount_only_row_does_not_reuse_last_net_price(self):
        header = '代码 简称 卖量(万) OFR\n'
        out = self._parse_rounds(
            header + '102912101.IB 29青波MTN011 600 净价102',
            header + '102912101.IB 29青波MTN011 800 --',
        )
        fields = out.result['quote_results'][0]['fields']
        self.assertIsNone(fields.get('net_price'))
        self.assertIsNone(fields.get('ofr_yield_pct'))
        self.assertEqual(fields['ofr_volume_wan'], 800)
        self.assertFalse([m for m in out.mq_messages if m['route'] == 'batch_quote'])

    def test_new_yield_row_clears_unspecified_yuan_price(self):
        header = '代码 简称 卖量(万) OFR\n'
        out = self._parse_rounds(
            header + '102912101.IB 29青波MTN011 600 101元',
            header + '102912101.IB 29青波MTN011 600 2.18',
        )
        fields = out.result['quote_results'][0]['fields']
        self.assertIsNone(fields.get('ofr_price_yuan'))
        self.assertEqual(fields['ofr_yield_pct'], 2.18)

    def test_multiple_updates_in_one_message_keep_distinct_quote_ids(self):
        header = '代码 简称 卖量(万) OFR\n'
        out = self._parse_rounds(
            header + '102912101.IB 29青波MTN011 600 2.31',
            header + '102912101.IB 29青波MTN011 500 2.26\n102912101.IB 29青波MTN011 800 2.28',
        )
        quotes = out.result['quote_results']
        self.assertEqual(len({q['quote_id'] for q in quotes}), 2)
        self.assertEqual([q['fields']['ofr_volume_wan'] for q in quotes], [500, 800])

    def test_note_and_clearing_options_remain_local_to_one_bond(self):
        out = self._parse_rounds(
            '2.6Y 102911101.IB 25云北MTN011 2.31(* OCO) 750 / 2.28 930\n'
            '2.7Y 102911102.IB 25云北MTN012 2.41 600 / 2.35(* +0 +1) 860'
        )
        first, second = (q['fields'] for q in out.result['quote_results'])
        self.assertEqual((first['oco_flag'], second['oco_flag']), ('1', '0'))
        self.assertEqual(second['settlement_raw'], '+0/+1')
        self.assertFalse(second.get('settl_date'))
        self.assertEqual(second['clear_speed'], '+0/+1')

    def test_rating_placeholder_is_not_an_empty_book(self):
        rows, _ = parse_market_quotes(
            'ofr:\n1.4Y 102912101.IB 29青波MTN011 AAA/-- 票面2.6 中债估值:2.43\n'
            '1.7Y 102912102.IB 29青波MTN012 AA+/-- 票面2.9 中债估值:2.53'
        )
        self.assertEqual([q['quote_side'] for q in rows], ['ofr', 'ofr'])
        self.assertTrue(all(q['yield_pct'] is None and q['volume_wan'] is None for q in rows))

    def test_multiple_short_bids_still_follow_the_inquiry_path(self):
        rows, tail = parse_market_quotes(
            '102912101.IB 29青波MTN011 2.50 bid 2k\n'
            '102912102.IB 29青波MTN012 2.60 bid 3k'
        )
        self.assertEqual(rows, [])
        self.assertEqual(len(tail.splitlines()), 2)

    def test_table_amount_unit_and_explicit_net_price(self):
        rows, tail = parse_market_quotes(
            '剩余期限 代码 简称 卖量(亿) OFR(%)\n'
            '3.52 102910111.IB 29海岚MTN001 0.63 净价101\n'
            '1.24 102910112.IB 29海岚MTN002 0.45 2.315'
        )
        self.assertEqual(len(rows), 2)
        self.assertFalse(tail)
        self.assertEqual(rows[0]['net_price'], 101)
        self.assertIsNone(rows[0]['ofr_yield_pct'])
        self.assertEqual(rows[0]['ofr_volume_wan'], 6300)
        self.assertEqual(rows[1]['ofr_yield_pct'], 2.315)
        self.assertEqual(rows[1]['ofr_volume_wan'], 4500)

    def test_explicit_missing_bids_keep_placeholders_and_sides(self):
        rows, tail = parse_market_quotes(
            '期限(年) 代码 简称 评级 估值 BID(%) OFR(%) 量(万)\n'
            '2.03 102910111.IB 29海岚MTN001 0 2.39 -- 2.30 760\n'
            '3.52 102910112.IB 29海岚MTN002 AA+ 2.49 2.56 - 930\n'
            '4.01 102910113.IB 29海岚MTN003 2 2.53 2.55 2.50 540'
        )
        self.assertEqual(len(rows), 3)
        self.assertFalse(tail)
        self.assertEqual([(q['bid_yield_pct'], q['ofr_yield_pct'], q['bid_volume_wan'],
                           q['ofr_volume_wan']) for q in rows],
                         [(None, 2.3, None, 760), (2.56, None, 930, None), (2.55, 2.5, 540, 540)])

    def test_code_in_parentheses_and_amount_only_do_not_invent_a_price(self):
        rows, _ = parse_market_quotes(
            '卖盘 ofr:\n29海岚MTN001(102910111)卖出0.7亿\n29海岚MTN002(102910112)卖出2k'
        )
        self.assertEqual([(q['quote_side'], q['ofr_yield_pct'], q['ofr_volume_wan']) for q in rows],
                         [('ofr', None, 7000), ('ofr', None, 2000)])

    def test_mixed_length_offer_rows_and_time_stamped_update(self):
        rows, tail = parse_market_quotes(
            'ofr\n25云北MTN001 700 2.21%\n'
            '1.6Y 102910102.IB 25云北MTN002 2.4/ofr* --/3000* AA/-- 中债估值:2.2 10:11:12 2.18 ofr 3k\n'
            '25云北MTN003 800 2.17%'
        )
        self.assertFalse(tail)
        self.assertEqual([(q['quote_side'], q['bid_yield_pct'], q['ofr_yield_pct'],
                           q['ofr_volume_wan']) for q in rows],
                         [('ofr', None, 2.21, 700), ('ofr', None, 2.18, 3000), ('ofr', None, 2.17, 800)])

    def test_trailing_update_on_bilateral_quote_keeps_the_other_side(self):
        rows, _ = parse_market_quotes(
            '2.6Y 102911101.IB 25云北MTN011 2.4/2.3 800/900 中债估值:2.2 11:12:13 2.27ofr\n'
            '2.7Y 102911102.IB 25云北MTN012 --/-- --/-- 中债估值:2.28'
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]['bid_yield_pct'], rows[0]['ofr_yield_pct'],
                          rows[0]['bid_volume_wan'], rows[0]['ofr_volume_wan']),
                         (2.4, 2.27, 800, 900))

    def test_one_sided_trailing_amount_and_maturity_prefix(self):
        rows, _ = parse_market_quotes(
            '2.6Y 102911101.IB 25云北MTN011 --/2.3* 800*+900*\n'
            '2.7Y 102911102.IB 25云北MTN012 2.4/2.2 400/--\n'
            '2.9Y 102911103.IB 25云北MTN013 到期2.27% ofr 4k'
        )
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0]['ofr_volume_parts_wan'], [800, 900])
        self.assertEqual(rows[0]['ofr_volume_wan'], 1700)
        self.assertIsNone(rows[0]['bid_volume_wan'])
        self.assertIsNone(rows[1]['ofr_volume_wan'])
        self.assertEqual(rows[2]['exercise_flag'], '到期')

    def test_offer_amount_less_than_100_after_the_yield(self):
        rows, _ = parse_market_quotes(
            'Ofr 2.5Y 102911101.IB 25云北MTN011 2.4* 票面3.0% 33\n'
            'Ofr 1.2Y 102911102.IB 25云北MTN012 2.3* 票面2.9% 67'
        )
        self.assertEqual([(q['ofr_yield_pct'], q['ofr_volume_wan']) for q in rows],
                         [(2.4, 33), (2.3, 67)])

    def test_bargain_flag_in_one_annotation_stays_on_its_side(self):
        flags = extract_bilateral_side_flags('2.6Y 102911101.IB 25云北MTN011 2.31(* OCO) 750 / 2.28 930')
        self.assertEqual((flags['bid_bargain_flag'], flags['ofr_bargain_flag']), ('1', '0'))

    def test_missing_bid_slot_in_tab_separated_table_preserves_column_order(self):
        rows, _ = parse_market_quotes(
            '代码\t简称\t评级\t估值\tBid\tOfr\t量\n'
            '102911101.IB\t25云北MTN011\tAAA\t2.50\t\t2.40\t700\n'
            '102911102.IB\t25云北MTN012\tAAA\t2.51\t2.60\t\t550'
        )
        self.assertEqual([(q['bid_yield_pct'], q['ofr_yield_pct']) for q in rows],
                         [(None, 2.4), (2.6, None)])

    def test_unlabeled_yuan_keeps_the_opposite_yield_and_emits_both_legs(self):
        driver = build_bond_parser_driver({'LLM_POLICY_ALL': 'off'})
        self.addCleanup(driver.close)
        msg = {
            'message_id': 'tabular-currency', 'conversation_id': 'bulk-isolation',
            'sender_id': 'test', 'message_direction': 'received', 'our_direction': 'bid',
            'raw_text': '代码 简称 估值 bid ofr 量\n102911101.IB 25云北MTN011 2.4 2.5 99.3元 750',
        }
        out = driver.parse(msg, {})
        builder = SpotBusinessSheetBuilder()
        builder.add_message(msg, out.result, state=out.state, session_key='bulk-isolation', session_seq=1)
        self.assertEqual(len(builder.quote_rows), 1)
        row = builder.quote_rows[0]
        self.assertEqual((row['bid_price'], row['ofr_price']), (2.5, 99.3))
        self.assertEqual(row['price_form'], '买收益率、卖净价')
        self.assertEqual((row['bid_price_form'], row['ofr_price_form']), ('收益率', '净价'))
        self.assertNotIn('卖价', row['risk_flags_text'])
        self.assertIsNone(row.get('full_price'))
        fields = out.result['quote_results'][0]['fields']
        self.assertEqual(fields['bid_yield_pct'], 2.5)
        self.assertIsNone(fields.get('ofr_yield_pct'))
        self.assertIsNone(fields.get('full_price'))
        sell = fields['market_prices']['ofr']
        self.assertEqual((sell['kind'], sell['value']), ('N', 99.3))
        self.assertIsNone(sell.get('risk'))
        messages = [m['payload']['data'] for m in out.mq_messages]
        self.assertEqual(
            [(m['quoteID'], m['priceType'], m['price']) for m in messages],
            [(row['quote_id'] + '-b', '3', '2.5'), (row['quote_id'] + '-o', '1', '99.3')],
        )
