"""资金 Kafka 二次导出的合成顺序、等价性和生命周期回归。"""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import export_money_kafka_excel as kafka


def _turn(i):
    mid, session = f'm{i}', 's'
    msg = {
        'conversation_id': session, 'message_id': mid, 'source_account_id': 'a',
        'sender_id': 'u', 'message_direction': 'sent', 'raw_text': 'x' * 2000,
        'message_time': '2026-12-18T10:30:00+08:00',
    }
    events = [
        ('quote.updated', {'quoteId': 'QT-20261218-ABCDEF-0001', 'version': 4 - i, 'status': 'active'}),
        ('inquiry.created' if i != 2 else 'deal.created',
         {'inquiryId': 'INQ-20261218-ABCDEF-0002', 'version': i, 'status': 'open' if i != 2 else 'confirmed',
          **({'dealId': 'DL-20261218-ABCDEF-0003', 'tradeDate': '20261218'} if i == 2 else {})}),
        ('collateral.match.created', {'matchId': 'CM-20261218-ABCDEF-0001', 'version': i,
                                      'bonds': [{'bondCode': '000001.IB', 'extra': i}]}),
        ('collateral.verify.created', {'verifyId': 'CV-20261218-ABCDEF-0002', 'version': i,
                                       'bonds': [{'bondCode': '000002.IB', 'eligible': False}]}),
        ('unknown.created', {}),
    ]
    stored = [{'eventId': f'mq-20261218-ABCDEF-{i:04}-{j:06}', 'eventType': typ,
               'messageId': mid, 'sessionId': session, 'data': data} for j, (typ, data) in enumerate(events)]
    return {'suite': 'repo_context', 'case_id': 'case', 'turn_index': i, 'session_key': session,
            'execution': 'succeeded', 'message': msg, 'result': {'repo_mq_messages': stored}}


class KafkaStreamTests(unittest.TestCase):
    @patch('huaxia.repo_parser.mq_format._now_iso8601_cn', new=lambda: '2026-12-18T10:30:01+08:00')
    def test_disk_rows_match_public_rows_and_keep_version_errors_in_input_order(self):
        turns = [_turn(i) for i in range(1, 4)]
        collected = kafka.collect_records(turns, mq_source='stored')
        sheets = kafka.build_sheet_rows(collected['records'])
        expected = {s['spec']['name']: s['rows'] for s in sheets.values()}
        expected['对券验券 券明细'] = kafka.build_bond_rows(sheets)
        expected['报文校验'] = kafka.validate_records(sheets)
        self.assertEqual([r['turn_index'] for r in sheets['quote']['rows']], [3, 2, 1])
        self.assertEqual([r['turn_index'] for r in expected['报文校验']], [1, 3])
        save = kafka.Workbook.save

        def checked_save(book, path):
            for sh in book.sheets:
                if sh['name'] in expected:
                    self.assertNotIsInstance(sh['rows'], list)
                    self.assertEqual(list(sh['rows']), expected[sh['name']])
            save(book, path)

        with tempfile.TemporaryDirectory() as folder, patch.object(kafka.Workbook, 'save', checked_save):
            summary = kafka.export_money_kafka_workbook(turns, Path(folder) / 'out.xlsx', mq_source='stored')
            self.assertEqual(summary['validation_issue_samples'], expected['报文校验'])
            self.assertEqual(summary['xlsx_verification']['validation'], 'passed')
            self.assertTrue(all(s['match'] for s in summary['row_reconciliation'].values()))
            self.assertEqual(summary['bond_rows'], 6)

    def test_rebuild_happens_once_and_temporary_files_close_on_export_failure(self):
        turns = [_turn(i) for i in range(1, 5)]
        turns[2]['execution'] = 'failed'
        rebuilt = []
        opened = []
        original = tempfile.TemporaryFile

        def capture(*args, **kwargs):
            opened.append(original(*args, **kwargs))
            return opened[-1]

        def rebuild(turn, session, fuzzy):
            rebuilt.append(turn['turn_index'])
            return turn['result']['repo_mq_messages']

        with (tempfile.TemporaryDirectory() as folder,
              patch.object(kafka, '_rebuild_turn_messages', rebuild),
              patch.object(tempfile, 'TemporaryFile', capture),
              patch.object(kafka.Workbook, 'save', side_effect=OSError('write'))):
            with self.assertRaises(OSError):
                kafka.export_money_kafka_workbook(turns, Path(folder) / 'out.xlsx', mq_source='rebuild', fuzzy='none')
        self.assertEqual(rebuilt, [1, 2, 4])
        self.assertTrue(opened)
        self.assertTrue(all(f.closed for f in opened))

    def test_cli_reads_lines_without_retaining_whole_jsonl(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            runs = root / 'runs.jsonl'
            runs.write_text('\n'.join(json.dumps(_turn(i)) for i in (1, 2)) + '\n\n', encoding='utf-8')
            self.assertEqual(len(kafka.load_runs(root)), 2)
            with patch.object(kafka, 'load_runs', side_effect=AssertionError('full list')), patch('builtins.print'):
                self.assertEqual(kafka.main(['--runs-dir', folder, '--file-name', 'export.xlsx']), 0)
            self.assertTrue((root / 'export.xlsx').is_file())
