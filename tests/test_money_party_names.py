"""资金实名和角色兼容，全部使用合成姓名。"""

from io import BytesIO
from unittest import TestCase, skipIf

try:
    from openpyxl import Workbook
    from openpyxl.comments import Comment
except ImportError:
    Workbook = None

from huaxia.money_fields import MONEY_DOMAIN, MONEY_HEADERS
from huaxia.tester_batch import BatchJob
from huaxia.tester_batch_export import export_batch
from huaxia.tester_batch_io import import_workbook
from scripts.spot_eval.fields import MESSAGE_FIELDS, make_context_note


@skipIf(Workbook is None, 'requires openpyxl')
class MoneyPartyNames(TestCase):
    def parse(self, header, lines, notes=None):
        book = Workbook()
        sheet = book.active
        sheet.append(header)
        for i, line in enumerate(lines, 2):
            sheet.append(line)
            if notes and i in notes:
                sheet.cell(i, 3).comment = Comment(notes[i], '测试')
        buf = BytesIO()
        book.save(buf)
        book.close()
        return import_workbook('names.xlsx', buf.getvalue(), domain=MONEY_DOMAIN)[1]

    def test_signed_direction_and_names_survive_export_and_restore(self):
        lines = [
            ('甲方甲', '乙方乙', 1, '', '出隔夜 1e 1.4 出7D 2e 1.5'),
            ('乙方乙', '甲方甲', 2, '', '7D借1e'),
        ]
        notes = {
            i: make_context_note('pair', 'sent' if i == 2 else 'received', x[0], x[2], x[4], x[1])
            for i, x in enumerate(lines, 2)
        }
        items = self.parse(MESSAGE_FIELDS, lines, notes)
        self.assertEqual([x['direction'] for x in items], ['sent', 'received'])
        self.assertEqual({(x['our'], x['peer']) for x in items}, {('甲方甲', '乙方乙')})
        self.assertEqual(len({x['session'] for x in items}), 1)
        job = BatchJob('raw', items, domain=MONEY_DOMAIN)
        for key, row in job.rows.items():
            row.update(state='done', seconds=0.1)
            job.details[key] = [{'actual': {'意图': '询价'}}]
        _, back = import_workbook('back.xlsx', export_batch(job), domain=MONEY_DOMAIN)
        for field in ('sender', 'receiver', 'our', 'peer', 'direction', 'session', 'seq', 'text'):
            self.assertEqual([x[field] for x in items], [x[field] for x in back])

    def test_roles_and_organizations_preserve_interleaved_parties(self):
        rows = [
            ('交易甲', '对手乙', 1, '', '询价', '我方', '对方', '甲机构', '乙机构'),
            ('交易甲', '对手乙', 2, '', '询价', '我方', '对方', '甲机构', '丙机构'),
            ('对手乙', '交易甲', 2, '', '回复', '对方', '我方', '乙机构', '甲机构'),
        ]
        items = self.parse([*MESSAGE_FIELDS, '发送方角色', '接收方角色', '发送方机构', '接收方机构'], rows)
        self.assertEqual([x['session'] for x in items], ['s1', 's2', 's1'])
        self.assertEqual(items[-1]['our'], '交易甲')
        self.assertEqual(items[-1]['peer'], '对手乙')

    def test_no_default_direction_for_real_people(self):
        row = ('姓名甲', '昵称乙', 1, '', '测试')
        valid = make_context_note('s', 'sent', row[0], 1, row[4], row[1])
        for h, a, note in [
            (MESSAGE_FIELDS, row, None),
            (MESSAGE_FIELDS, ('姓名甲', '另一人', *row[2:]), {2: valid}),
            ([*MESSAGE_FIELDS, '收发方向'], (*row, '接收'), {2: valid}),
            ([*MESSAGE_FIELDS, '发送方角色', '接收方角色'], (*row, '我方', '我方'), None),
            ([*MESSAGE_FIELDS, '收发方向'], ('姓名甲', '', *row[2:], '发送'), None),
            ([*MESSAGE_FIELDS, '收发方向'], ('姓名甲', '姓名甲', *row[2:], '发送'), None),
        ]:
            with self.assertRaises(ValueError):
                self.parse(h, [a], note)

    def test_quoted_roles_and_metadata_after_business_columns(self):
        row = ['昵称乙', '姓名甲', 1, '', '测试', '询价'] + [None] * 17
        items = self.parse([*MONEY_HEADERS, '收发方向'], [[*row, '接收']])
        self.assertEqual((items[0]['direction'], items[0]['our']), ('received', '姓名甲'))
        self.assertEqual(len(items[0]['gold']), 1)
        self.assertNotIn('receiver', items[0]['gold'][0])

    def test_receiver_role_names_without_a_hint_stay_eligible(self):
        data = self.parse(MESSAGE_FIELDS, [('我方', None, 1, '', '测试'), ('对方', '我方', 2, '', '答')])
        self.assertEqual([r['receiver'] for r in data], ['对方', '我方'])
        self.assertEqual(data[0]['session'], data[1]['session'])
