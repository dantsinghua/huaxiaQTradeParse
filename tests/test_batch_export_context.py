"""原始与带标注结果下载后重导，身份、案例、引用均须与上次执行一致。"""
from io import BytesIO
from unittest import TestCase
from xml.etree import ElementTree as ET
from zipfile import ZipFile

from huaxia.money_fields import MONEY_DOMAIN
from huaxia.tester_batch import BatchJob
from huaxia.tester_batch_export import export_batch
from huaxia.tester_batch_io import import_workbook


class BatchContextRecovery(TestCase):
    def test_roundtrip_preserves_interleaved_sessions_and_both_speakers(self):
        for domain in (MONEY_DOMAIN, 'spot_bond'):
            for mode in ('raw', 'gold'):
                with self.subTest(domain=domain, mode=mode):
                    names = ('我方', '对方') if domain == MONEY_DOMAIN else ('发言甲', '发言乙')
                    items = [
                        {'mid': f'm{n}', 'sheet': '合成', 'row': n+1, 'session': f's{1+n%2}',
                         'sender': names[int(n > 2)], 'receiver': names[int(n <= 2)], 'time': '', 'seq': 1+(n-1)//2,
                         'text':'合成内容', 'direction': 'sent' if n<=2 else 'received', 'gold': []}
                        for n in range(1,5)
                    ]
                    if domain == MONEY_DOMAIN:
                        items[2].update(reply_seq=1, reply_mid='m1', reply_slot=2)
                    job = BatchJob(mode, items, domain=domain)
                    for key, row in job.rows.items():
                        row.update(state='done', seconds=.001)
                        job.details[key] = [{'actual': {'意图': '询价'}}] * 2
                    data = export_batch(job)
                    with ZipFile(BytesIO(data)) as book:
                        xml = ET.fromstring(book.read('xl/worksheets/sheet1.xml'))
                        self.assertEqual(len(xml.findall('.//{*}mergeCell')),20)
                        self.assertFalse(xml.findall('.//{*}f'))
                    _, back = import_workbook('复测.xlsx', data, domain=domain)
                    self.assertEqual([m['session'] for m in back],['s1','s2','s1','s2'])
                    self.assertEqual([m['direction'] for m in back],['sent','sent','received','received'])
                    self.assertEqual([m['receiver'] for m in back], [names[1]]*2+[names[0]]*2)
                    if domain == MONEY_DOMAIN:
                        self.assertEqual((back[2]['reply_mid'], back[2]['reply_slot']), ('m1', 2))
