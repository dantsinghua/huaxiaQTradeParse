"""现券行方反馈只参与核对。仅使用合成消息和合成表格。"""

from io import BytesIO
from unittest import TestCase

from openpyxl import Workbook, load_workbook
from openpyxl.comments import Comment

from huaxia.money_fields import MONEY_DOMAIN, MONEY_HEADERS
from huaxia.tester_batch import BatchError, BatchService
from huaxia.tester_batch_export import export_batch
from huaxia.tester_batch_io import import_workbook
from scripts.spot_eval.fields import BATCH_FIELDS, make_context_note

FEEDBACK = '行方反馈（三类核对）'
OWN = '本方交易员发送的，均不能识别市场行情，只识别券信息即可'
PREVIOUS = '上一句已给价格，应该解析'
PRICE = '需识别该价格'
HEADERS = (*BATCH_FIELDS, '行方标注复核', FEEDBACK)


def book(rows, headers=HEADERS, *, dedicated=False):
    wb = Workbook()
    sheet = wb.active
    if dedicated:
        sheet.append(['历史统计', '=1+1'])
        sheet = wb.create_sheet('行方跑批输入')
    sheet.append(headers)
    for row in rows:
        sheet.append(row)
    data = BytesIO()
    wb.save(data)
    return data.getvalue()


def example(index, text, note='', *, sender='我方', code='998001.IB', price=None, ofr=None):
    parties = [sender, '对方' if sender == '我方' else '我方']
    values = {'证券代码': code, '本方价格': price, '市场ofr': ofr, FEEDBACK: note}
    return [*parties, index, '10:00:00', text, *(values.get(k) for k in HEADERS[5:])]


def run(data, response):
    service = BatchService(lambda: response)
    job = service.get(service.load('input.xlsx', data)['id'])
    service.start(job.id)
    assert job.finished_event.wait(10)
    assert job.phase == 'completed'
    return job


def answer(msg):
    assert 'bank_feedback' not in msg and 'gold' not in msg and 'reason' not in msg
    if msg['raw_text'] == '解析中断':
        raise ValueError('synthetic')
    return [{'intent': '行情', 'code': '998001.IB', 'bid': 2.3, 'ofr_qty': 2000}], 'run'


class TestBankFeedback(TestCase):
    def test_dedicated_input_and_message_scoring(self):
        rows = [
            example(1, '转发格式化信息', OWN),
            example(2, '补量', PREVIOUS, sender='对方', ofr=2.31),
            example(3, '改报', PRICE, price=2.32),
            [None] * 5 + example(3, '', PRICE, code='998002.IB', price=2.33)[5:],
            example(4, '仅保留原始差异', '需核对其他情况', price=2.34),
            example(5, '无文字反馈', code=None),
            example(6, '解析中断', code=None),
        ]
        job = run(book(rows, dedicated=True), answer)
        metrics = job.snapshot()['metrics']
        self.assertEqual((metrics['bank_counted'], metrics['bank_passed'], metrics['bank_failed']), (6, 3, 3))
        self.assertEqual(metrics['bank_technical_failures'], 1)
        self.assertEqual((metrics['bank_recovered'], metrics['bank_remaining']), (0, 3))
        self.assertEqual(metrics['bank_accuracy'], 3 / 6)
        self.assertEqual(job.rows['m1']['verdict'], 'pass')
        self.assertEqual(job.rows['m1']['bank_review']['status'], 'failed')
        self.assertEqual(job.rows['m4']['verdict'], 'fail')
        self.assertEqual(job.rows['m4']['bank_review']['status'], 'passed')
        self.assertEqual(job.rows['m6']['bank_review']['status'], 'passed')
        self.assertEqual(job.rows['m6']['bank_review']['observed_bad'], ['解析失败'])
        self.assertFalse(job.rows['m6']['bank_review']['recovered'])
        self.assertEqual(len(job.details['m3']), 2)
        self.assertNotIn('bank_feedback', job.results['m1'][0])

        raw = export_batch(job)
        sheet = load_workbook(BytesIO(raw), data_only=True).active
        columns = {c.value: c.column for c in sheet[1]}
        self.assertEqual(sheet.cell(2, columns[FEEDBACK]).value, OWN)
        self.assertEqual(sheet.cell(4, columns['行方判定']).value, '计错')
        self.assertIsNone(sheet.cell(5, columns['行方判定']).value)
        self.assertEqual(sheet.cell(5, columns[FEEDBACK]).value, PRICE)
        again = run(raw, answer)
        self.assertEqual(again.snapshot()['metrics']['bank_accuracy'], 3 / 6)
        self.assertEqual(len(again.items), 6)

    def test_legacy_review_column_and_unrelated_workbooks(self):
        flagged = example(1, '旧格式标注', OWN)
        other = example(2, '旧格式普通', '需确认')
        job = run(book([flagged[:18] + [OWN], other[:18] + ['需确认']], HEADERS[:-1]), answer)
        self.assertEqual(job.snapshot()['metrics']['bank_counted'], 1)
        self.assertEqual(job.details['m1'][0]['status'], 'passed')
        self.assertEqual(job.details['m2'][0]['status'], 'excluded')
        self.assertNotIn('bank_review', job.rows['m2'])
        self.assertEqual(run(export_batch(job), answer).snapshot()['metrics']['bank_counted'], 1)
        plain = run(book([other[:18]], BATCH_FIELDS), answer)
        self.assertNotIn('bank_accuracy', plain.snapshot()['metrics'])
        self.assertNotIn('bank_review', plain.rows['m1'])
        with self.assertRaises(ValueError):
            import_workbook('x.xlsx', book([other[:18]], BATCH_FIELDS, dedicated=True))

    def test_attach_does_not_reparse_or_retain_stale_verdict(self):
        examples = [example(1, '甲', OWN), example(2, '乙', PRICE, price=2.17)]
        job = run(book([x[:5] for x in examples], HEADERS[:5]), answer)
        before = job.run_ids.copy()
        _, labels = import_workbook('x.xlsx', book(examples, dedicated=True))
        first = job.attach(labels)
        self.assertEqual(first['metrics']['bank_failed'], 2)
        self.assertEqual(job.run_ids, before)
        wrong = example(3, '甲', OWN)
        with self.assertRaises(BatchError):
            job.attach(import_workbook('x.xlsx', book([wrong]))[1])
        self.assertEqual(job.snapshot(), first)

        missing = example(3, '另一个工作簿的消息', PRICE, price=2.17)
        partial = job.attach(import_workbook('x.xlsx', book([examples[0], missing]))[1])
        self.assertEqual(partial['metrics']['bank_unparsed'], 1)
        self.assertEqual(partial['metrics']['bank_counted'], 1)
        self.assertNotIn('bank_review', job.rows['m2'])
        self.assertEqual(job.rows['u1']['state'], 'missing')
        self.assertEqual(job.details['u1'][0]['bank_feedback'], PRICE)
        # 导出的空白单元格须区分未关联和原本就在三类范围内的空反馈。
        reread = import_workbook('x.xlsx', export_batch(job))[1]
        self.assertFalse(reread[1].get('bank_input'))
        self.assertTrue(reread[0]['bank_input'])
        self.assertEqual(reread[2]['gold'][0]['bank_feedback'], PRICE)
        after = job.attach(reread)
        self.assertEqual(after['metrics']['bank_counted'], 1)
        self.assertEqual(after['metrics']['bank_unparsed'], 1)
        plain = job.attach(import_workbook('x.xlsx', book([examples[0][:18]], BATCH_FIELDS))[1])
        self.assertNotIn('bank_accuracy', plain['metrics'])
        self.assertFalse(any('bank_review' in row for row in plain['rows']))

    def test_money_import_ignores_spot_only_feedback(self):
        data = book([['我方', '对方', 1, '10:02:00', '合成资金消息', '询价'] + [None] * 17 + [PRICE]],
                    (*MONEY_HEADERS, FEEDBACK))
        mode, items = import_workbook('test.xlsx', data, domain=MONEY_DOMAIN)
        self.assertEqual(mode, 'gold')
        self.assertNotIn('bank_feedback', items[0]['gold'][0])

    def test_review_reads_original_business_snapshot_not_fields_or_feedback(self):
        class Parser:
            def __call__(self, msg):
                assert 'bank_input' not in msg and 'bank_feedback' not in msg
                self.last_business_rows = [{'intent': '询价', 'code': '998001.IB', 'ofr': 2.31, 'ofr_qty': 2000}]
                return [{'intent': '询价', 'code': '998001.IB'}], 'run'

        source = example(1, '仅补数量', PREVIOUS, sender='对方', ofr=2.31)
        job = run(book([source]), Parser())
        self.assertEqual(job.rows['m1']['bank_review']['status'], 'failed')
        self.assertTrue(job.rows['m1']['bank_review']['recovered'])
        self.assertEqual(job.snapshot()['metrics']['bank_accuracy'], 0)
        self.assertEqual(job.snapshot()['metrics']['bank_recovered'], 1)
        self.assertEqual(job.rows['m1']['verdict'], 'fail')
        self.assertNotIn('ofr', job.results['m1'][0])
        # 变更预期只重算复跑差异，历史行方判定保持原样。
        changed = example(1, '仅补数量', PREVIOUS, sender='对方', ofr=2.32)
        score = job.attach(import_workbook('x.xlsx', book([changed]))[1])
        self.assertEqual(score['metrics']['bank_accuracy'], 0)
        self.assertEqual((score['metrics']['bank_recovered'], score['metrics']['bank_remaining']), (0, 1))
        self.assertEqual(job.rows['m1']['bank_review']['observed_bad'], ['市场ofr'])

    def test_feedback_is_fixed_after_all_three_predictions_recover(self):
        def recovered(msg):
            slot = {
                '1': {'intent': '券信息'},
                '2': {'intent': '询价', 'ofr': 2.31},
                '3': {'intent': '询价', 'own_price': 2.32},
                '4': {'intent': '询价', 'own_price': 1.9},
                '5': {'intent': '询价', 'own_price': 2.0},
            }[msg['step_no']]
            return [dict(slot, code='998001.IB')], 'run'

        rows = [
            example(1, '只留券', OWN),
            example(2, '恢复前价', PREVIOUS, sender='对方', ofr=2.31),
            example(3, '恢复尾数', PRICE, price=2.32),
            example(4, '原错误保留', '无需识别该价格', price=2.34),
            example(5, '空白意见', price=2.35),
        ]
        job = run(book(rows), recovered)
        metrics = job.snapshot()['metrics']
        self.assertEqual((metrics['bank_passed'], metrics['bank_failed'], metrics['bank_accuracy']), (2, 3, 0.4))
        self.assertEqual((metrics['bank_recovered'], metrics['bank_remaining']), (3, 0))
        for key in ('m1', 'm2', 'm3'):
            self.assertEqual(job.rows[key]['verdict'], 'pass')
            self.assertEqual(job.rows[key]['bank_review']['status'], 'failed')
            self.assertTrue(job.rows[key]['bank_review']['recovered'])
        for key in ('m4', 'm5'):
            self.assertEqual(job.rows[key]['verdict'], 'fail')
            self.assertEqual(job.rows[key]['bank_review']['status'], 'passed')
        data = export_batch(job)
        sheet = load_workbook(BytesIO(data), data_only=True).active
        cols = {cell.value: cell.column for cell in sheet[1]}
        self.assertEqual(sheet.cell(2, cols['行方判定']).value, '计错')
        self.assertEqual(sheet.cell(2, cols['复跑结论']).value, '已符合')
        self.assertEqual(sheet.cell(5, cols['行方判定']).value, '计正确')
        again = run(data, answer).snapshot()['metrics']
        self.assertEqual((again['bank_accuracy'], again['bank_recovered'], again['bank_remaining']), (0.4, 0, 3))

    def test_technical_failure_is_separate_from_original_feedback(self):
        job = run(book([example(1, '解析中断', PRICE, price=2.32), example(2, '解析中断', code=None)]), answer)
        stats = job.snapshot()['metrics']
        self.assertEqual((stats['bank_failed'], stats['bank_passed'], stats['bank_technical_failures']), (1, 1, 2))
        self.assertEqual((stats['bank_recovered'], stats['bank_remaining']), (0, 0))
        self.assertEqual((job.rows['m1']['state'], job.rows['m2']['state']), ('failed', 'failed'))
        self.assertEqual(job.rows['m1']['bank_review']['status'], 'failed')
        self.assertEqual(job.rows['m2']['bank_review']['status'], 'passed')

    def test_signed_session_and_non_dedicated_pages(self):
        wb = load_workbook(BytesIO(book([example(1, '转发', OWN, sender='参与甲')], dedicated=True)))
        sheet = wb['行方跑批输入']
        sheet['S2'].comment = Comment(make_context_note('scope1', 'sent', '参与甲', 1, '转发', '我方'), 'test')
        stream = BytesIO()
        wb.save(stream)
        data = import_workbook('x.xlsx', stream.getvalue())[1]
        self.assertEqual(data[0]['direction'], 'sent')
        self.assertEqual(data[0]['gold'][0]['bank_feedback'], OWN)
        sheet.title = '其他标签'
        stream = BytesIO()
        wb.save(stream)
        with self.assertRaisesRegex(ValueError, '含公式'):
            import_workbook('x.xlsx', stream.getvalue())

    def test_title_without_feedback_column_cannot_hide_other_input_pages(self):
        wb = Workbook()
        for i, title in enumerate(('原表', '行方跑批输入'), 1):
            tab = wb.active if i == 1 else wb.create_sheet()
            tab.title = title
            tab.append(BATCH_FIELDS)
            tab.append(example(i, '本轮' + str(i))[:18])
        stream = BytesIO()
        wb.save(stream)
        _, data = import_workbook('x.xlsx', stream.getvalue())
        self.assertEqual([item['text'] for item in data], ['本轮1', '本轮2'])
        self.assertFalse(any(item.get('bank_input') for item in data))

    def test_ambiguous_duplicate_or_role_change_rejected_before_replacing_view(self):
        rows = [example(i, '同文同人', OWN) for i in (1, 2)]
        job = run(book(rows), answer)
        baseline = job.snapshot()
        with self.assertRaises(BatchError):
            job.attach(import_workbook('x.xlsx', book(rows[:1]))[1])
        changed = [r + ['接收'] for r in rows]
        with self.assertRaises(BatchError):
            job.attach(import_workbook('x.xlsx', book(changed, (*HEADERS, '收发方向')))[1])
        self.assertEqual(job.snapshot(), baseline)

