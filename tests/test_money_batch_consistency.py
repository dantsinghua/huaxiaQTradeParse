"""资金后补标注、确认范围和导出顺序的合成边界。"""
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.money_fields import MONEY_DOMAIN
from huaxia.tester_batch import BatchJob, MoneyWorkflowParser, _LocalDslClient
from huaxia.tester_batch_export import export_batch
from huaxia.tester_batch_io import import_workbook
from scripts.spot_eval.fields import message


class MoneyRoundTrip(TestCase):
    def test_partial_duplicate_warns_and_exports_in_file_order(self):
        items = [
            dict(mid=f'm{n}', session='s1', sender='我方' if n % 2 else '对方', seq=n, time='',
                 text=str(n) if n % 2 else '通过', sheet='对话', row=n + 1, tab=0, gold=[])
            for n in range(1, 5)
        ]
        job = BatchJob('raw', items, domain=MONEY_DOMAIN)
        job.phase = 'completed'
        for key in job.rows:
            job.results[key] = [{'eligible': '通过'}]
            job.rows[key]['state'] = 'done'
        labels = [dict(items[3], gold=[{'eligible': '合格'}])]
        job.attach(labels)
        self.assertEqual(job.rows['m2']['verdict'], 'pass')  # 与现券一致，先按出现顺序关联
        self.assertIn('顺序', job.rows['m2'].get('label_warning', ''))
        data = export_batch(job)
        _, saved = import_workbook('out.xlsx', data, domain=MONEY_DOMAIN)
        self.assertEqual([i['seq'] for i in saved], [1, 2, 3, 4])
        self.assertEqual({i['session'] for i in saved}, {'s1'})
        job.attach(labels + labels)
        self.assertFalse(job.rows['m2'].get('label_warning'))


class MoneyGroupScope(TestCase):
    @classmethod
    def setUpClass(cls):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'hx_yingmi_bond_es_sync_20261215.txt').write_text(
                '合成测试甲第一期\t26示例甲01\t2120072\tIB\n合成测试乙第二期\t26示例乙02\t9900123\tSZ\n', encoding='utf-8')
            cls.service = EsFuzzyService(sync_dir=root, use_env_credentials=False)
        cls.client = _LocalDslClient(MONEY_DOMAIN)

    def run_text(self, text):
        parser = MoneyWorkflowParser(self.client, fuzzy_service=self.service)
        rows, _ = parser(message('m', 'c', '对方', '我方', '对方', 'received',
                                 '2026-12-15T10:00:00+08:00', text, 1))
        return [(r['bond_code'], r['eligible'], r['discount']) for r in rows]

    def test_distinct_name_and_code_are_not_one_conflicting_bond(self):
        self.assertEqual(self.run_text('验券 2120072、26示例乙02 均不通过'),
                         [('2120072.IB', '不通过', None), ('9900123.SZ', '不通过', None)])

    def test_matching_name_and_code_stay_together(self):
        self.assertEqual(self.run_text('验券 2120072、26示例甲01 通过'), [('2120072.IB', '通过', None)])

    def test_collective_conclusion_applies_only_to_uninterrupted_group(self):
        self.assertEqual(self.run_text('验券 2120072 9900123 均通过 95%'),
                         [('2120072.IB', '通过', 95), ('9900123.SZ', '通过', 95)])
        self.assertEqual(self.run_text('验券 2120072 不通过，9900123 均通过 95%'),
                         [('2120072.IB', '不通过', None), ('9900123.SZ', '通过', 95)])
        self.assertEqual(self.run_text('验券 2120072、9900123 通过 95%'),
                         [('2120072.IB', None, None), ('9900123.SZ', '通过', 95)])
