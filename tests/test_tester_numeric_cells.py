"""Excel 数值序列化与人工文本分开处理，不得抹掉真实价格差。"""

import io
import unittest
from xml.etree import ElementTree as ET
from zipfile import ZIP_DEFLATED, ZipFile

from huaxia.tester_batch import _compare
from huaxia.tester_batch_io import import_workbook, template_bytes


def _legacy_sheet(content):
    """旧版现券标注表没有 B 列接收方，保留稀疏行中未填的时间等单元格。"""
    sheet = ET.fromstring(content)
    header, data = sheet.find('{*}sheetData')
    if len(header) != 18 or header[1].findtext('{*}is/{*}t') != '接收方':
        raise AssertionError('现券模板应在 B 列包含接收方')
    header.remove(header[1])
    for row in (header, data):
        for cell in row[1:]:
            ref = cell.attrib['r']
            cell.set('r', chr(ord(ref[0]) - 1) + ref[1:])
    return ET.tostring(sheet, encoding='utf-8')


def _row(price, *, as_text=False, legacy=False):
    s = io.BytesIO()
    cells = (
        '<c r="A2" t="inlineStr"><is><t>本方</t></is></c>'
        '<c r="C2"><v>1</v></c>'
        '<c r="E2" t="inlineStr"><is><t>券码&#9;简称&#9;ofr&#9;2.2475&#9;2000</t></is></c>'
        '<c r="F2" t="inlineStr"><is><t>询价</t></is></c>'
        '<c r="G2" t="inlineStr"><is><t>001234.SH</t></is></c>'
    )
    cells += (
        f'<c r="J2" t="inlineStr"><is><t>{price}</t></is></c>' if as_text else f'<c r="J2"><v>{price}</v></c>'
    )
    with ZipFile(io.BytesIO(template_bytes('gold'))) as src, ZipFile(s, 'w', ZIP_DEFLATED) as dst:
        for part in src.namelist():
            value = src.read(part)
            if part.endswith('/sheet1.xml'):
                value = value.replace(b'</sheetData>', f'<row r="2">{cells}</row></sheetData>'.encode())
                if legacy:
                    value = _legacy_sheet(value)
            dst.writestr(part, value)
    return import_workbook('input.xlsx', s.getvalue())[1][0]


class WorkbookNumericTests(unittest.TestCase):
    legacy = False

    def test_double_round_trip_normalizes_only_excel_storage_noise(self):
        for stored, price in (('2.2450000000000001', 2.245), ('2.4750000000000001', 2.475)):
            with self.subTest(price=price):
                msg = _row(stored, legacy=self.legacy)
                self.assertEqual(msg['text'].count('\t'), 4)
                self.assertEqual(msg['gold'][0]['code'], '001234.SH')
                self.assertEqual(msg['gold'][0]['own_price'], str(price))
                r = _compare(msg, msg['gold'], [{'code': '001234.SH', 'own_price': price, 'intent': '询价'}])
                self.assertEqual(r[0]['status'], 'passed')

    def test_different_price_is_not_equal(self):
        msg = _row('2.4750000000000001', legacy=self.legacy)
        r = _compare(msg, msg['gold'], [{'code': '001234.SH', 'own_price': 2.2475, 'intent': '询价'}])
        self.assertEqual(r[0]['bad'], ['本方价格'])

    def test_text_and_distinguishable_significant_digits_are_preserved(self):
        literal = '2.2450000000000001'
        self.assertEqual(_row(literal, as_text=True, legacy=self.legacy)['gold'][0]['own_price'], literal)
        precise = '2.245000000000001'
        self.assertEqual(_row(precise, legacy=self.legacy)['gold'][0]['own_price'], precise)


class LegacyWorkbookNumericTests(WorkbookNumericTests):
    legacy = True
