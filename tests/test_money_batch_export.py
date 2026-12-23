"""资金宽表的 Excel 显示和回读。只使用合成业务值。"""
from io import BytesIO
from types import SimpleNamespace
from unittest import TestCase
from xml.etree import ElementTree as ET
from zipfile import ZipFile

from huaxia.money_fields import MONEY_DOMAIN
from huaxia.money_scoring import money_compare
from huaxia.tester_batch import MoneyWorkflowParser, _MoneyLookup
from huaxia.tester_batch_export import export_batch
from huaxia.tester_batch_io import import_workbook, template_bytes
from huaxia.tester_xls import is_percent_format


class MoneyExportTests(TestCase):
    @staticmethod
    def _batch():
        row = dict(sender='我方', seq=1, time='10:02:30+08:00', text='=1+2', state='done',
                   seconds=0.03, error='', sheet='演练', row=2, verdict='fail')
        gold = dict(our_rate='1.625', counter_rate='2%', deal_rate='0', discount='91')
        actual = dict(our_rate=1.625, counter_rate=2, deal_rate=0, discount=93.75)
        return SimpleNamespace(domain=MONEY_DOMAIN, mode='gold', rows={'m': row},
                               details={'m': money_compare([gold], [actual])})

    def test_export_literal_percent_numeric_rows_keep_units_and_red_fills(self):
        data = export_batch(self._batch())
        with ZipFile(BytesIO(data)) as book:
            styles = ET.fromstring(book.read('xl/styles.xml'))
            sheet = ET.fromstring(book.read('xl/worksheets/sheet1.xml'))
        self.assertFalse(sheet.findall('.//{*}f'))
        formats = {n.get('numFmtId'): n.get('formatCode') for n in styles.find('{*}numFmts')}
        xfs = styles.find('{*}cellXfs')
        for ref, value in [('J2', 1.625), ('N2', 0), ('W2', 91), ('AC2', 1.625), ('AE2', 2),
                           ('AG2', 0), ('AP2', 93.75)]:
            cell = sheet.find(f'.//{{*}}c[@r="{ref}"]')
            self.assertEqual(cell.get('t'), 'n')
            self.assertEqual(float(cell.findtext('{*}v')), value)
            xf = xfs[int(cell.get('s'))]
            self.assertEqual(xf.get('fillId') == '7', ref in ('W2', 'AP2'))
            fmt = formats[xf.get('numFmtId')]
            self.assertIn('"%"', fmt)
            self.assertFalse(is_percent_format(fmt))
            self.assertEqual('.' in fmt, bool(value % 1))
        mode, rows = import_workbook('recheck.xlsx', data, domain=MONEY_DOMAIN)
        self.assertEqual(mode, 'gold')
        self.assertEqual(rows[0]['time'], '10:02:30+08:00')
        self.assertEqual(rows[0]['text'], '=1+2')
        self.assertEqual(rows[0]['gold'][0]['discount'], '91')
        self.assertEqual(rows[0]['gold'][0]['our_rate'], '1.625')

    def test_template_only_has_header_and_hints_for_original_and_labeled(self):
        for mode, count in (('raw', 5), ('gold', 23)):
            with ZipFile(BytesIO(template_bytes(mode, domain=MONEY_DOMAIN))) as book:
                sheet = ET.fromstring(book.read('xl/worksheets/sheet1.xml'))
                styles = ET.fromstring(book.read('xl/styles.xml'))
            self.assertEqual(len(sheet.findall('.//{*}row')), 1)
            cells = sheet.findall('.//{*}c')
            self.assertEqual(len(cells), count)
            xf = styles.find('{*}cellXfs')[int(cells[0].get('s', '0'))]
            self.assertGreater(int(xf.get('fillId')), 1)
            self.assertTrue(sheet.findall('.//{*}dataValidation'))
            self.assertFalse(sheet.findall('.//{*}f'))

    def test_failed_parse_does_not_carry_previous_match_warning(self):
        from unittest.mock import Mock

        def fail(*args, **kwargs):
            raise TimeoutError

        gateway = Mock(side_effect=fail)
        lookup = _MoneyLookup(SimpleNamespace(call=gateway))
        query = {'text': '查券'}
        self.assertEqual(lookup.fuzzy_match(query)['matches'], [])
        gateway.assert_not_called()
        self.assertFalse(lookup.unavailable)
        self.assertFalse(lookup.match_warning)

        lookup.fuzzy_match({**query, 'entity_types': ['bond']})
        gateway.assert_called_once()
        self.assertEqual(gateway.call_args.args[2]['entity_types'], ['bond'])
        self.assertTrue(lookup.match_warning)
        self.assertTrue(lookup.unavailable)
        parser = MoneyWorkflowParser(SimpleNamespace(parse=fail), fuzzy_service=lookup)
        # 2026-12-23 口径（tester_batch.py）：缺少幂等键 message_id 直接拒收 MESSAGE_ID_REQUIRED，且同样清除上一轮检索告警。
        from huaxia.context_client import DifyRunError
        with self.assertRaises(DifyRunError):
            parser({'message_time': '', 'conversation_id': 'sim'})
        self.assertFalse(lookup.unavailable)
        self.assertFalse(lookup.match_warning)

        lookup.unavailable = True
        lookup.match_warning = 'stale'
        with self.assertRaises(TimeoutError):
            parser({'message_id': 'm-fail-1', 'message_time': '', 'conversation_id': 'sim'})
        self.assertFalse(lookup.unavailable)
        self.assertFalse(lookup.match_warning)

    def test_tenor_and_haircut_follow_repo_normalization(self):
        actual = {'discount': 90, 'tenor': '1M', 'eligible': '通过'}
        gold = {'discount': '打折-10', 'tenor': '1个月', 'eligible': '合格'}
        self.assertEqual(money_compare([gold], [actual])[0]['status'], 'passed')
        self.assertEqual(money_compare([dict(discount='0.90')], [actual])[0]['status'], 'failed')
