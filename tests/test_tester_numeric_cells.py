"""Excel 数值序列化与人工文本分开处理，不得抹掉真实价格差。"""

import io
import unittest
from zipfile import ZIP_DEFLATED, ZipFile

from huaxia.tester_batch import _compare
from huaxia.tester_batch_io import import_workbook, template_bytes


def _row(price, *, as_text=False):
    s = io.BytesIO()
    cells = (
        '<c r="A2" t="inlineStr"><is><t>本方</t></is></c>'
        '<c r="B2"><v>1</v></c>'
        '<c r="D2" t="inlineStr"><is><t>券码&#9;简称&#9;ofr&#9;2.2475&#9;2000</t></is></c>'
        '<c r="E2" t="inlineStr"><is><t>询价</t></is></c>'
        '<c r="F2" t="inlineStr"><is><t>001234.SH</t></is></c>'
    )
    cells += (
        f'<c r="I2" t="inlineStr"><is><t>{price}</t></is></c>' if as_text else f'<c r="I2"><v>{price}</v></c>'
    )
    with ZipFile(io.BytesIO(template_bytes('gold'))) as src, ZipFile(s, 'w', ZIP_DEFLATED) as dst:
        for part in src.namelist():
            value = src.read(part)
            if part.endswith('/sheet1.xml'):
                value = value.replace(b'</sheetData>', f'<row r="2">{cells}</row></sheetData>'.encode())
            dst.writestr(part, value)
    return import_workbook('input.xlsx', s.getvalue())[1][0]


class WorkbookNumericTests(unittest.TestCase):
    def test_double_round_trip_normalizes_only_excel_storage_noise(self):
        for stored, price in (('2.2450000000000001', 2.245), ('2.4750000000000001', 2.475)):
            with self.subTest(price=price):
                msg = _row(stored)
                self.assertEqual(msg['text'].count('\t'), 4)
                self.assertEqual(msg['gold'][0]['code'], '001234.SH')
                self.assertEqual(msg['gold'][0]['own_price'], str(price))
                r = _compare(msg, msg['gold'], [{'code': '001234.SH', 'own_price': price, 'intent': '询价'}])
                self.assertEqual(r[0]['status'], 'passed')

    def test_different_price_is_not_equal(self):
        msg = _row('2.4750000000000001')
        r = _compare(msg, msg['gold'], [{'code': '001234.SH', 'own_price': 2.2475, 'intent': '询价'}])
        self.assertEqual(r[0]['bad'], ['本方价格'])

    def test_text_and_distinguishable_significant_digits_are_preserved(self):
        literal = '2.2450000000000001'
        self.assertEqual(_row(literal, as_text=True)['gold'][0]['own_price'], literal)
        precise = '2.245000000000001'
        self.assertEqual(_row(precise)['gold'][0]['own_price'], precise)
