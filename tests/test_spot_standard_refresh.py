"""只用合成工作簿覆盖旧式逐侧标注、新式同档双边及未能关联的成交。"""
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path

from openpyxl import Workbook

from scripts.spot_eval.dataset import batches, prepare, standard
from scripts.spot_eval.deals import read_deals


def make_book(*, horizontal=True):
    w = Workbook()
    w.remove(w.active)
    for name in ('对话一', '对话二', '对话三', '批次', '标注', '成交'):
        w.create_sheet(name)
    w.worksheets[3].append(['序号', '时间', '输入'])
    w.worksheets[3].append([1, None, '模拟报价'])
    ws = w.worksheets[4]
    for _ in range(7):
        ws.append([])
    columns = ['bid价格', 'bid量', 'ofr价格', 'ofr数量', '数量'] if horizontal else ['价格', '数量', '合计']
    ws.append(['批量语料1', '代码', '市场', '名称', '方向', *columns])
    w.worksheets[5].append(['消息原文', None, None, '代码', '名称', '价', None, '方向', '量',
                            '日期', '速度', '对手方', '卖方'])
    return w


class StandardRefresh(unittest.TestCase):
    def test_direction_layout_and_paired_layout_agree_on_price_and_volume(self):
        legacy, current = make_book(horizontal=False), make_book()
        bond = [None, '001234', 'IB', '模拟券']
        legacy.worksheets[4].append([*bond, 'bid', '1.95', '1k+2k', 3000])
        legacy.worksheets[4].append([*bond, 'ofr', '1.90', 1000, 1000])
        current.worksheets[4].append([*bond, '双边', '1.95', '1k+2k', '1.90', 1000, 3000])
        first, second = [batches(book)[0] for book in (legacy, current)]
        self.assertEqual(first['payload'], second['payload'])
        self.assertEqual(len(second['gold']), 1)
        actual = second['gold'][0]
        self.assertEqual(actual, {**first['gold'][0], 'source': [9]})
        self.assertEqual((actual['bid'], actual['bid_qty'], actual['ofr'], actual['ofr_qty']),
                         (1.95, 3000, 1.90, 1000))

    def test_new_rows_do_not_merge_or_fill_opposite_leg(self):
        book = make_book()
        ws = book.worksheets[4]
        common = [None, None, None, '同名多档']
        ws.append([*common, 'ofr', None, None, 2.0, 2000, 2000])
        ws.append([*common, 'bid', 2.1, None])
        ws.append([*common, '双边', None, 0, 2.2, None, 0])
        a, b, c = batches(book)[0]['gold']
        self.assertNotIn('bid', a)
        self.assertNotIn('ofr', b)
        self.assertEqual((a['ofr'], a['ofr_qty'], b['bid'], b['bid_qty']), (2.0, 2000, 2.1, None))
        self.assertEqual((c['bid'], c['bid_qty'], c['ofr'], c['ofr_qty']), (None, 0, 2.2, None))

    def test_group_remarks_do_not_create_a_quote_or_change_the_message(self):
        book = make_book()
        before = batches(book)[0]
        book.worksheets[4].append(['批量语料1', None, None, None, None, None, None, None, None, '仅供核对'])
        after = batches(book)[0]
        self.assertEqual(after['payload'], before['payload'])
        self.assertEqual(after['gold'], [])
        self.assertEqual(after['batch_notes'], [{'row': 9, 'value': '仅供核对'}])

    def test_column_shift_direction_conflict_and_quantity_disagreement_are_not_silent(self):
        for cell, bad, code in [('G8', 'ofr量', 'batch_header_changed'),
                                ('E9', 'ofr', 'batch_side_mismatch'), ('J9', 900, 'volume_total')]:
            with self.subTest(cell=cell):
                book = make_book()
                ws = book.worksheets[4]
                ws.append([None, '120001', 'IB', '模拟券', '双边', 2, 400, 1.99, 500])
                ws[cell] = bad
                with self.assertRaisesRegex(ValueError, code):
                    batches(book)

    def test_changed_bond_never_reuses_deal_fields_or_crosses_the_boundary(self):
        book = make_book()
        live = '120001 模拟甲 1.95 3000 12.10+0 模拟买方 模拟卖方'
        original = '120002 模拟乙 1.95 3000 12.10+0 模拟买方 模拟卖方'
        book.worksheets[1]['A2'] = '表头'
        book.worksheets[1].append([1, '接收', '甲', None, None, '乙', '2026-12-10 09:01:02', live])
        book.worksheets[5].append([original, None, None, '120002', '模拟乙', 1.95, None, '卖出',
                                   3000, '12.10', '+0', '模拟买方', '模拟卖方'])
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / 'test.xlsx'
            book.save(src)
            with self.assertRaisesRegex(ValueError, 'unlinked_deal'):
                standard(src)
            unresolved = []
            rows, _ = standard(src, unlinked_deals=unresolved)
            self.assertEqual([z['text'] for z in rows], [live, '模拟报价'])
            self.assertEqual(rows[0]['gold'], [])
            self.assertIsNone(unresolved[0]['row'])
            self.assertEqual(unresolved[0]['candidates'], [[1, 3]])
            for kind in ('standard', 'parts'):
                out = Path(tmp) / kind
                with redirect_stdout(StringIO()):
                    prepare(kind, src, out)
                warnings = json.loads((out / 'unlinked_deals.json').read_text(encoding='utf-8'))
                self.assertEqual(warnings, [{'sheet': 6, 'row': 2, 'reason': 'BOND_IDENTITY_CONFLICT',
                                             'candidates': [[2, 3]]}])
                self.assertNotIn('120002', (out / 'messages.jsonl').read_text(encoding='utf-8'))
                self.assertNotIn('120002', (out / 'data.jsonl').read_text(encoding='utf-8'))

    def test_two_equal_terms_or_partial_number_matches_remain_unlinked(self):
        book = make_book()
        book.worksheets[1]['A2'] = '表头'
        for seq, qty in enumerate(('3000', '3000', '30000'), 1):
            live = f'12000{seq} 模拟{seq} 1.95 {qty} 12.10+0 模拟买方 模拟卖方'
            book.worksheets[1].append([seq, '接收', '甲', None, None, '乙', None, live])
        book.worksheets[5].append(['120005 模拟五 1.95 3000 12.10+0 模拟买方 模拟卖方', None, None,
                                   '120005', '模拟五', 1.95, None, '卖出', 3000, '12.10', '+0', '模拟买方', '模拟卖方'])
        result = read_deals(book)[0]
        self.assertIsNone(result['row'])
        self.assertEqual(result['reason'], 'NO_UNIQUE_SOURCE')
        self.assertEqual(result['candidates'], [[1, 3], [1, 4]])


if __name__ == '__main__':
    unittest.main()
