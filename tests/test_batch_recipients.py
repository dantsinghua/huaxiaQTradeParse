"""收发身份和多档宽表。全部使用现场无关的合成测试。"""
from io import BytesIO
from unittest import TestCase
from xml.etree import ElementTree as ET
from zipfile import ZipFile

from huaxia.money_fields import MONEY_DOMAIN, MONEY_HEADERS, MONEY_KEYS, money_view_rows
from huaxia.tester_batch import BatchJob
from huaxia.tester_batch_export import export_batch
from huaxia.tester_batch_io import associate, import_workbook, template_bytes
from scripts.spot_eval.fields import (
    BATCH_FIELDS, BATCH_KEYS, FIELDS, MESSAGE_FIELDS, make_context_note, read_context_note,
)


def _book(rows):
    from openpyxl import Workbook
    book = Workbook()
    for row in rows:
        book.active.append(row)
    data = BytesIO()
    book.save(data)
    book.close()
    return data.getvalue()


def _header(data):
    with ZipFile(BytesIO(data)) as doc:
        sheet = ET.fromstring(doc.read('xl/worksheets/sheet1.xml'))
        cells = sheet.find('.//{*}row')
        return tuple(c.findtext('.//{*}t') for c in cells)


class RecipientContract(TestCase):
    def test_downloads_and_export_use_the_same_fields(self):
        self.assertEqual(tuple(MESSAGE_FIELDS), ('发送方', '接收方', '序号', '消息时间', '消息内容'))
        for domain, labels, n in ((MONEY_DOMAIN, MONEY_HEADERS, 23), ('spot_bond', BATCH_FIELDS, 18)):
            self.assertEqual(len(labels), n)
            for mode, expected in (('raw', MESSAGE_FIELDS), ('gold', labels)):
                self.assertEqual(_header(template_bytes(mode, domain=domain)), expected)
            _, items = import_workbook('in.xlsx', _book([MESSAGE_FIELDS, ('对方', '我方', 1, '', '合成')]),
                                       domain=domain)
            job = BatchJob('raw', items, domain=domain)
            row = job.rows['m1']
            self.assertEqual(row['receiver'], '我方')
            row['state'] = 'done'
            job.details['m1'] = [{'actual': {'意图': '询价'}}, {'actual': {'意图': '询价'}}]
            data = export_batch(job)
            self.assertEqual(_header(data)[:n], expected)
            restored_mode, restored = import_workbook('out.xlsx', data, domain=domain)
            self.assertEqual(restored_mode, 'raw')
            self.assertEqual(len(restored), 1)
            self.assertEqual(restored[0]['receiver'], '我方')
            self.assertEqual(len(restored[0]['gold']), 0)

    def test_new_label_uses_not_just_text_but_receiver(self):
        raw = [dict(mid='1', sender='甲', receiver='乙', text='好'), dict(mid='2', sender='甲', receiver='丙', text='好')]
        links, missing = associate(raw, [dict(raw[1]), dict(raw[1])])
        self.assertEqual(list(links), ['2'])
        self.assertEqual(len(missing), 1)
        links, missing = associate(raw, [dict(sender='甲', text='好')])
        self.assertFalse(links)
        self.assertEqual(len(missing), 1)

    def test_new_workbook_separates_peers_and_reuses_reverse_conversation(self):
        _, rows = import_workbook('f.xlsx', _book([
            MESSAGE_FIELDS, ('甲', '乙', 1, '', '问'), ('甲', '丙', 2, '', '问'), ('乙', '甲', 3, '', '答')
        ]), trader='甲')
        self.assertEqual([r['our'] for r in rows], ['甲'] * 3)
        self.assertEqual([r['peer'] for r in rows], ['乙', '丙', '乙'])
        self.assertEqual(rows[0]['session'], rows[2]['session'])
        self.assertNotEqual(rows[0]['session'], rows[1]['session'])

    def test_roles_and_empty_legacy_receivers(self):
        _, items = import_workbook('f.xlsx', _book([FIELDS[:4], ('张甲', 1, '', '原始')]))
        self.assertFalse(items[0]['receiver'])
        _, rows = import_workbook('f.xlsx', _book([FIELDS[:4], ('对方', 1, '', '原始')]),domain=MONEY_DOMAIN)
        self.assertEqual(rows[0]['receiver'], '我方')
        with self.assertRaises(ValueError):
            import_workbook('f.xlsx', _book([MESSAGE_FIELDS, ('对方', '对方', 1, '', '冲突')]),domain=MONEY_DOMAIN)
        now = money_view_rows({'message_direction':'sent'}, [{'intent':'询价'}], 2)[0]
        self.assertEqual(tuple(now), MONEY_HEADERS)
        self.assertEqual(now['接收方'], '对方')

    def test_context_note_invalidates_after_change_of_recipient(self):
        signed = make_context_note('g', 'sent', '甲', '1', '示例', receiver='乙')
        self.assertIsNotNone(read_context_note(signed, '甲', 1, '示例', receiver='乙'))
        self.assertIsNone(read_context_note(signed, '甲', 1, '示例', receiver='丙'))
        old = make_context_note('g', 'sent', '甲', 1, '示例')
        self.assertTrue(read_context_note(old, '甲', 1, '示例'))

    def test_chinese_columns_and_stable_business_key_counts(self):
        for labels, keys in ((MONEY_HEADERS, MONEY_KEYS), (BATCH_FIELDS, BATCH_KEYS)):
            self.assertEqual(len(labels), len(keys))
            self.assertEqual(len(keys), len(set(keys)))
            self.assertEqual(keys[:5], ('sender', 'receiver', 'seq', 'time', 'text'))
