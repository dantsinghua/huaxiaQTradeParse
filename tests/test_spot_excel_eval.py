"""现券评估表独立验收，仅用临时生成的匿名消息、标注和实测记录。"""

import io
import unittest
from contextlib import redirect_stdout
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import openpyxl

from scripts.spot_eval import dataset, project, workbook

COLUMNS = (
    '发送方', '接收方', '序号', '消息时间', '消息内容', '意图', '证券代码', '证券简称', '本方方向',
    '本方价格', '本方数量', '市场bid', '市场bid量', '市场ofr', '市场ofr量', '成交价', '清算日期', '对手方',
)
WHEN = datetime.fromisoformat('2026-11-12T09:30:00+08:00').replace(tzinfo=None)
QUOTE = {'intent': '行情', 'code': '968201.IB', 'bid': 2.39, 'bid_qty': 5400, 'ofr': 2.32, 'ofr_qty': 3500}
TAIL = {'intent': '询价', 'code': '968201.IB', 'side': 'bid', 'own_price': 2.25, 'own_qty': 1700}


def event(run, *records):
    return {'run': run, 'model': 'tokenplan', 'seconds': 0.125, 'tokens': 9, 'records': list(records)}


def message(*gold, text='合成消息'):
    payload = dataset.message('m1', 's1', '乙', '甲', '乙', 'received', WHEN.isoformat(), text, 1)
    item = dataset.wrap(payload, 0, 3, 1)
    item['gold'] = list(gold)
    return item


class WorkbookTest(unittest.TestCase):
    """每次保存后重新打开，校验最终单元格、批注和合并区域。"""

    def render(self, mode, item, actual=None, parts=None):
        with TemporaryDirectory() as folder:
            path = Path(folder) / 'synthetic.xlsx'
            with redirect_stdout(io.StringIO()):
                workbook.write(path, [item], mode, {item['mid']: actual}, {item['mid']: parts})
            book = openpyxl.load_workbook(path, data_only=False, keep_links=False)
            self.addCleanup(book.close)
            return book.active

    def test_split_quote_cannot_insert_a_formal_result_when_only_the_tail_was_measured(self):
        item = message(QUOTE, dict(QUOTE, ofr=2.25, ofr_qty=1700))
        measured = event('whole', dict(TAIL, tail=True))
        parts = (event('prefix-run', QUOTE), event('suffix-run', TAIL))
        sheet = self.render('compare', item, measured, parts)
        self.assertEqual(sheet.max_row, 4)
        self.assertEqual([sheet.cell(r, 24).value for r in (3, 4)], [None, '询价'])
        self.assertEqual([sheet.cell(r, 14).value for r in (3, 4)], [2.32, 2.25])
        self.assertEqual([sheet.cell(4, c).value for c in (27, 28, 29)], ['bid', 2.25, 1700])
        self.assertTrue(all(sheet.cell(r, c).value is None for r in (3, 4) for c in range(30, 34)))

    def test_split_tail_cannot_fill_a_missing_formal_detail(self):
        item = message(QUOTE, dict(QUOTE, ofr=2.25, ofr_qty=1700))
        parts = (event('prefix-run', QUOTE), event('suffix-run', TAIL))
        sheet = self.render('compare', item, event('whole', QUOTE), parts)
        self.assertEqual(sheet.max_row, 4)
        self.assertEqual([sheet.cell(r, 24).value for r in (3, 4)], ['行情', None])
        self.assertEqual([sheet.cell(3, c).value for c in range(30, 34)], [2.39, 5400, 2.32, 3500])
        self.assertTrue(all(sheet.cell(4, c).value is None for c in range(24, 37)))

    def test_split_executions_are_traceable_in_comments_when_the_whole_message_has_no_result(self):
        parts = (event('prefix-run', QUOTE), event('suffix-run', TAIL))
        sheet = self.render('compare', message(QUOTE), event('whole'), parts)
        self.assertEqual(sheet.max_row, 3)
        self.assertTrue(all(sheet.cell(3, c).value is None for c in range(24, 37)))
        notes = '\n'.join(cell.comment.text for row in sheet.iter_rows(min_row=3) for cell in row if cell.comment)
        self.assertIn('prefix-run', notes)
        self.assertIn('suffix-run', notes)
        self.assertIn('2.39', notes)
        self.assertIn('1700', notes)

    def test_parallel_sheet_preserves_both_sets_of_details_and_merges_only_message_columns(self):
        other = dict(QUOTE, code='968202.SH', bid=2.17)
        item = message(QUOTE, other)
        actual = event('whole', dict(other, bid=2.18), TAIL, QUOTE)
        sheet = self.render('compare', item, actual)
        self.assertEqual(tuple(c.value for c in sheet[2]), COLUMNS * 2)
        self.assertEqual(sheet.max_row, 5)
        self.assertEqual({str(area) for area in sheet.merged_cells.ranges if area.min_row > 2},
                         {f'{col}3:{col}5' for col in 'ABCDESTUVW'})
        self.assertEqual([sheet.cell(3, col).value for col in range(1, 6)], ['乙', item['payload']['our_trader_name'], 1, WHEN, item['text']])
        self.assertEqual([sheet.cell(3, col).value for col in range(19, 24)], ['乙', item['payload']['our_trader_name'], 1, WHEN, item['text']])
        self.assertEqual([(sheet.cell(r, 7).value, sheet.cell(r, 12).value) for r in (3, 4, 5)],
                         [('968201.IB', 2.39), ('968202.SH', 2.17), (None, None)])
        self.assertEqual([(sheet.cell(r, 24).value, sheet.cell(r, 30).value) for r in (3, 4, 5)],
                         [('行情', 2.39), ('行情', 2.18), ('询价', None)])
        self.assertEqual(sheet.cell(5, 28).value, 2.25)

    def test_single_tables_have_17_columns_and_keep_empty_business_rows(self):
        item = message(text='无业务内容')
        for mode in ('gold', 'result'):
            with self.subTest(mode=mode):
                sheet = self.render(mode, item, event('whole'))
                self.assertEqual(tuple(c.value for c in sheet[1]), COLUMNS)
                self.assertEqual(sheet.max_row, 2)
                self.assertEqual(sheet['E2'].value, item['text'])
                self.assertTrue(all(cell.value is None for cell in sheet[2][5:]))

    def test_formula_looking_text_is_preserved_as_text_on_both_sides(self):
        record = {'intent': '成交', 'name': '=1+2', 'counter': '@匿名对手'}
        sheet = self.render('compare', message(record, text='=2+3'), event('whole', record))
        for col, value in ((5, '=2+3'), (8, '=1+2'), (18, '@匿名对手')):
            for offset in (0, 18):
                cell = sheet.cell(3, col + offset)
                self.assertEqual(cell.value, value)
                self.assertEqual(cell.data_type, 's')
                self.assertIsNone(cell.hyperlink)

    def test_auxiliary_quote_cannot_push_a_measured_tail_into_an_extra_row(self):
        parts = (event('prefix-run', QUOTE), event('suffix-run', TAIL))
        measured = event('whole', dict(TAIL, tail=True))
        sheet = self.render('compare', message(QUOTE), measured, parts)
        self.assertEqual(sheet.max_row, 3)
        self.assertEqual([sheet.cell(3, c).value for c in (24, 27, 28, 29)], ['询价', 'bid', 2.25, 1700])

    def test_auxiliary_quote_cannot_displace_a_different_measured_price(self):
        item = message(QUOTE, dict(QUOTE, ofr=2.25, ofr_qty=1700))
        parts = (event('prefix-run', QUOTE), event('suffix-run', TAIL))
        measured = event('whole', dict(QUOTE, bid=2.46), dict(TAIL, tail=True))
        sheet = self.render('compare', item, measured, parts)
        self.assertEqual(sheet.max_row, 4)
        self.assertEqual([sheet.cell(r, 24).value for r in (3, 4)], ['行情', '询价'])
        self.assertEqual(sheet.cell(3, 30).value, 2.46)
        self.assertEqual(sheet.cell(4, 28).value, 2.25)


class StandardSourceTest(unittest.TestCase):
    """按源工作簿列位生成输入，独立检查消息顺序、原文和标注归属。"""

    def setUp(self):
        self.book = openpyxl.Workbook()
        self.addCleanup(self.book.close)
        self.chat = self.book.active
        self.chat.append(['组别'])
        self.chat.append(['序号'])
        for title in ('对话乙', '连续对话', '原行情', '分档', '成交明细'):
            self.book.create_sheet(title)
        self.book['成交明细'].append(['消息原文', None, None, '代码'] + [None] * 7 + ['对手方'])

    def standard(self):
        with TemporaryDirectory() as folder:
            path = Path(folder) / 'anonymous.xlsx'
            self.book.save(path)
            return dataset.standard(path)

    def test_clean_preserves_order_book_placeholders_but_drops_test_rewrites_and_notes(self):
        original = '匿名券 --/2.39 1k+2k/--'
        decorated = f'原始语料：{original}\r\n-- 备注：合成说明\r\n测试语句：替代句'
        self.assertEqual(dataset.clean(decorated), original)
        self.assertEqual(dataset.clean('原始语料：空\n测试方法：替代句'), '')

    def test_continuation_rows_do_not_duplicate_messages_or_inherit_empty_answers(self):
        self.chat.append([1, '接收', '甲', '机构甲', '单聊', '乙', WHEN, '原文语料：匿名消息\n测试语料：替代句',
                          '行情', '968201', 'ib', '合成甲', None, None, None, 2.39, 2.32, '1k', '2k'])
        self.chat.append([None] * 8 + [None, '968202', 'SH', '合成乙', None, None, None, None, 2.43])
        self.chat.append([2, '发送', '甲', None, None, '乙', WHEN, '原始语料：空\n测试语句：替代句'])
        items, skipped = self.standard()
        self.assertEqual(len(items), 1)
        self.assertEqual(len(skipped), 1)
        payload = items[0]['payload']
        self.assertEqual(payload['raw_text'], '匿名消息')
        self.assertTrue({'gold', 'reference_test_text', 'qa_note', 'raw_cell_text'}.isdisjoint(payload))
        self.assertNotIn('合成甲', payload.values())
        first, second = items[0]['gold']
        self.assertEqual((first['code'], first['bid'], first['bid_qty'], first['ofr'], first['ofr_qty']),
                         ('968201.IB', 2.39, 1000, 2.32, 2000))
        self.assertEqual((second['intent'], second['code'], second['ofr']), ('行情', '968202.SH', 2.43))
        self.assertIsNone(second.get('bid'))
        self.assertIsNone(second.get('ofr_qty'))

    def test_standard_session_uses_sequence_not_row_order_and_sender_follows_direction(self):
        self.chat.append([2, '接收', '甲', None, '单聊', '乙', WHEN, '乙答'])
        self.chat.append([1, '发送', None, None, '单聊', '乙', None, '甲问'])
        self.chat.append([2, '发送', '甲', None, '单聊', '丙', WHEN, '另一对话'])
        self.chat.append([None, '接收', None, None, '单聊', '丙', None, '续话'])
        items, _ = self.standard()
        self.assertEqual([(m['seq'], m['sender'], m['payload']['message_direction']) for m in items],
                         [(1, '甲', 'sent'), (2, '乙', 'received'), (2, '甲', 'sent'), (3, '丙', 'received')])
        self.assertEqual(items[0]['time'], '2026-11-12T09:30:00+08:00')
        self.assertEqual(items[0]['session'], items[1]['session'])
        self.assertNotEqual(items[1]['session'], items[2]['session'])
        self.assertEqual(items[2]['session'], items[3]['session'])

    def test_continuous_dialogue_uses_the_shorter_metadata_layout(self):
        chat = self.book['连续对话']
        chat.append(['序号'])
        chat.append([1, '接收', '甲', '单聊', '乙', WHEN, '短表消息', '询价', '000123', 'sz', '合成券', 'OFR', 2.8, '2k'])
        items, _ = self.standard()
        self.assertEqual(len(items), 1)
        self.assertEqual((items[0]['sender'], items[0]['text']), ('乙', '短表消息'))
        row, = items[0]['gold']
        self.assertEqual((row['code'], row['side'], row['own_price'], row['own_qty']), ('000123.SZ', 'ofr', 2.8, 2000))

    def test_deal_sheet_completes_a_placeholder_once_and_preserves_settlement_speed(self):
        text = '968201 合成甲 2.47 1700 11.13+1 机构乙'
        self.chat.append([1, '接收', '甲', None, '单聊', '乙', WHEN, text, '成交'])
        self.book['成交明细'].append([text, None, None, '968201', '合成甲', 2.47, None, '买入', 1700,
                                      '11.13', '+1', '机构乙', '机构乙'])
        items, _ = self.standard()
        row, = items[0]['gold']
        self.assertEqual((row['intent'], row['side'], row['own_qty'], row['price'], row['settle'], row['counter']),
                         ('成交', 'bid', 1700, 2.47, '11.13+1', '机构乙'))

    def test_vertical_levels_pair_each_side_once_and_keep_unpaired_market_separate(self):
        self.book['原行情'].append(['序号', '时间', '消息'])
        self.book['原行情'].append([1, WHEN, '混合盘口'])
        depth = self.book['分档']
        depth.cell(8, 1, '批量语料1')
        depth.append([None, '968201', 'IB', '合成甲', 'bid', '2.39%', '1k+2k', 3000])
        depth.append([None, '968201', 'IB', '合成甲', 'bid', 2.41, '0.2亿', 2000])
        depth.append([None, '968201', 'IB', '合成甲', 'ofr', 2.32, '4k', 4000])
        depth.append([None, '968201', 'SH', '合成甲', 'ofr', 2.31, '5k', 5000])
        depth.append([None, '968201', 'IB', '合成甲', 'ofr', 2.30, '6k', 6000])
        items, _ = self.standard()
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]['payload']['message_direction'], 'received')
        self.assertEqual([(r['code'], r.get('bid'), r.get('bid_qty'), r.get('ofr'), r.get('ofr_qty'))
                          for r in items[0]['gold']],
                         [('968201.IB', 2.39, 3000, 2.32, 4000), ('968201.IB', 2.41, 2000, 2.30, 6000),
                          ('968201.SH', None, None, 2.31, 5000)])

    def test_inconsistent_volume_total_is_reported_before_evaluation(self):
        self.book['原行情'].append(['序号', '时间', '消息'])
        self.book['原行情'].append([1, WHEN, '合成盘口'])
        self.book['分档'].cell(8, 1, '批量语料1')
        self.book['分档'].append([None, '968201', 'IB', '合成甲', 'bid', 2.39, '1k+2k', 2000])
        with self.assertRaises(ValueError):
            self.standard()


class FieldComparisonTest(unittest.TestCase):
    """用明确的业务预期检查一对一配对与字段等价，不约束具体的打分和排序算法。"""

    def test_empty_fields_and_intent_are_ignored_but_zero_is_not_empty(self):
        source = {'intent': '行情', 'code': '', 'name': ' ', 'own_qty': None, 'bid': '', 'ofr_qty': 0}
        measured = {'intent': '询价', 'name': '合成甲', 'own_qty': 4500, 'bid': 2.61}
        self.assertEqual(project.checked(source, measured), {'ofr_qty': False})
        self.assertEqual(project.checked(source, dict(measured, ofr_qty='0')), {'ofr_qty': True})

    def test_matching_either_name_or_code_is_enough_but_markets_are_not_interchangeable(self):
        source = {'code': '968201.IB', 'name': '合成甲'}
        for index, (candidate, expected) in enumerate((
            ({'code': '968201.ib', 'name': '其他'}, True),
            ({'code': '968201', 'name': '其他'}, True),
            ({'code': '968202.SH', 'name': '合成甲'}, True),
            ({'code': '968201.SH', 'name': '其他'}, False),
            ({}, False),
        )):
            with self.subTest(index=index):
                self.assertEqual(project.checked(source, candidate), {'code': expected})

    def test_numeric_formats_are_equivalent_but_settlement_speed_is_significant(self):
        source = {'price': '2.470%', 'own_qty': '1,700', 'settle': '11.13+1'}
        actual = {'price': 2.47, 'own_qty': 1700, 'settle': '2026-11-13+0'}
        self.assertEqual(project.checked(source, actual), {'price': True, 'own_qty': True, 'settle': False})
        self.assertTrue(project.checked(source, dict(actual, settle='11月13日+1'))['settle'])

    def test_market_tail_accepts_the_opposite_our_side_and_keeps_the_unchanged_leg(self):
        for our_side, changed, other in (('bid', 'ofr', 'bid'), ('ofr', 'bid', 'ofr')):
            with self.subTest(side=our_side):
                values = {changed: 2.25, changed + '_qty': 1700,
                          other: QUOTE[other], other + '_qty': QUOTE[other + '_qty']}
                measured = dict(TAIL, side=our_side, tail=True, prior=QUOTE)
                self.assertEqual(project.checked(values, measured), dict.fromkeys(values, True))
                self.assertEqual(project.checked({other: 2.25, other + '_qty': 1700}, measured),
                                 {other: False, other + '_qty': False})

    def test_a_changed_tail_price_cannot_borrow_the_previous_size_on_that_same_side(self):
        for side, changed in (('bid', 'ofr'), ('ofr', 'bid')):
            with self.subTest(side=side):
                qty = changed + '_qty'
                measured = dict(TAIL, side=side, tail=True, prior=QUOTE, own_qty=None)
                checks = project.checked({changed: 2.25, qty: QUOTE[qty]}, measured)
                self.assertEqual(checks, {changed: True, qty: False})

    def test_ordinary_inquiry_is_not_a_market_tail(self):
        source = {'ofr': 2.25, 'ofr_qty': 1700}
        self.assertEqual(project.checked(source, TAIL), {'ofr': False, 'ofr_qty': False})

    def test_tail_cannot_mix_a_price_from_one_party_with_the_other_partys_size(self):
        measured = dict(TAIL, tail=True, counter_price=2.29, counter_qty=1900)
        checks = project.checked({'ofr': 2.25, 'ofr_qty': 1900}, measured)
        self.assertEqual(sum(checks.values()), 1)

    def test_duplicate_bonds_are_matched_once_each_with_their_own_levels(self):
        second = dict(QUOTE, bid=2.41, bid_qty=2000)
        matches = project.assign([QUOTE, second], [second.copy(), QUOTE.copy()])
        self.assertCountEqual([(g['bid'], a['bid']) for g, a in matches], [(2.39, 2.39), (2.41, 2.41)])
        missing = project.assign([QUOTE, second], [second.copy()])
        self.assertCountEqual([(g['bid'], a['bid'] if a else None) for g, a in missing],
                              [(2.39, None), (2.41, 2.41)])

    def test_best_joint_assignment_reserves_the_exact_level_for_the_specific_annotation(self):
        broad = {'intent': '行情', 'code': '968201.IB'}
        other = dict(QUOTE, bid=2.41, bid_qty=2000)
        matches = project.assign([broad, QUOTE], [QUOTE.copy(), other])
        self.assertCountEqual([(g.get('bid'), a['bid']) for g, a in matches], [(None, 2.41), (2.39, 2.39)])


class TerminalSourceTest(unittest.TestCase):
    """终端月表用内存工作簿组装，校验跨文件时序、方向和文本保真。"""

    def test_cross_month_order_uses_message_time_and_preserves_sender_and_literal_formula(self):
        header = ['消息方向', '本方姓名', '对方类型', '对方姓名', '备注', '对方机构', '消息时间', '消息内容']
        with TemporaryDirectory() as folder:
            path = Path(folder) / 'synthetic.zip'
            with ZipFile(path, 'w') as bundle:
                for month, direction, value in ((12, '收', '=1+2'), (11, '发', '先发')):
                    book = openpyxl.Workbook()
                    book.active.append(header)
                    book.active.append([direction, '甲', '单聊', '乙', None, '匿名机构', WHEN.replace(month=month), value])
                    data = io.BytesIO()
                    book.save(data)
                    book.close()
                    bundle.writestr(f'{month}.xlsx', data.getvalue())
            items = dataset.terminal(path)
        self.assertEqual([(m['seq'], m['sender'], m['payload']['message_direction'], m['text']) for m in items],
                         [(1, '甲', 'sent', '先发'), (2, '乙', 'received', '=1+2')])
        self.assertEqual(items[0]['session'], items[1]['session'])
        self.assertNotEqual(items[0]['day_session'], items[1]['day_session'])
