"""独立评分反例；仅伪客户端和临时文件，不运行Dify或修改gold。"""
from contextlib import redirect_stdout
from copy import deepcopy
import io
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET
import zipfile

from scripts import test_context_dify as runner
from scripts import load_context_dify as load
from tests import public_scoring_audit as audit

load_audit = audit


def message(mid, day=14, account='a', conversation='c', text='收到'):
    return dict(message_id=mid, source_account_id=account, conversation_id=conversation,
                sender_id=account, message_direction='sent',
                message_time=f'2026-11-{day}T09:00:00+08:00', raw_text=text)


def record(status='confirmed', amount=5000):
    return dict(inquiry_id='same-id-across-scopes', status=status,
                fields=dict(our_account_raw='甲户', counterparty_account_raw='乙户',
                            funding_direction='出', huaxia_repo_direction='逆回购',
                            tenor='7D', amount_wan=amount, rate_pct=1.5))


def response(msg, public='needs_clarification', internal='confirmed', day=None, amount=5000):
    state = dict(source_account_id=msg['source_account_id'], conversation_id=msg['conversation_id'],
                 business_date=day or msg['message_time'][:10], inquiries=[record(internal, amount)],
                 blocked_inquiries={'same-id-across-scopes': msg['message_id']})
    return dict(message_id=msg['message_id'], state=state,
                current_results=[record(public, amount)], processing_status='needs_clarification')


def proof(mid):
    return dict(workflow_run_id=mid, workflow_id='offline-workflow',
                attempts=[dict(attempt=1, workflow_run_id=mid, workflow_id='offline-workflow', status='succeeded')])


class PublicScoringAcceptance(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.meta = self.root / 'meta.json'
        self.meta.write_text(json.dumps(dict(app_id='offline', dsl_sha256='offline')))

    def run_case(self, messages, responses, expected, name='run'):
        output = self.root / name
        output.mkdir()
        calls = []

        class Client:
            def __init__(self, *args, **kwargs):
                pass

            def parse(self, **request):
                calls.append(deepcopy(request))
                return deepcopy(responses[len(calls)-1]), proof(request['message']['message_id'])

        case = dict(case_id='offline-case', messages=messages, expectation_available=True,
                    checkpoints=[dict(after_message_id=m['message_id'], expected=e)
                                 for m, e in zip(messages, expected)], expected_final=expected[-1])
        with patch.object(runner, 'DifyContextClient', Client), redirect_stdout(io.StringIO()):
            result = runner.run_case(case, dict(base_url='unused', key_file='unused'), self.meta, output, 1)
        return case, result, calls

    def source(self, case, result, name='source'):
        source = self.root / name
        (source / 'case-001').mkdir(parents=True)
        runner.write_json(source/'case-001/case.json', result)
        runner.write_json(source/'gold-snapshot.json', [case])
        runner.write_json(source/'manifest.json', dict(dataset_snapshot_sha256='fake-gold',
                          publication=dict(app_id='offline', dsl_sha256='offline'), changed_files=[]))
        runner.write_json(source/'summary.json', dict(same_version_all_green=True,
                          messages=len(result['messages']), checkpoints_matched=len(result['messages']),
                          final_cases_matched=1, **runner.attempt_summary(result['messages'])))
        return source

    def make_load_row(self, snapshot, result):
        class Client:
            def parse(self, **request):
                if request != snapshot['request']:
                    raise AssertionError('request changed')
                return deepcopy(result), proof(request['message']['message_id'])
        now = time.monotonic()
        return load.call_snapshot(snapshot, Client(), now, now, time.time(), self.meta,
                                  {'current': 0, 'peak': 0}, threading.Lock())

    def test_blocked_internal_confirmed_returned_needsclarification_fails_checkpoint_and_final(self):
        for internal in ('confirmed', 'draft'):
            with self.subTest(internal=internal):
                msgs = [message('first'), message('ack')]
                responses = [response(m, internal=internal) for m in msgs]
                _, result, calls = self.run_case(msgs, responses,
                    [[record(internal)], [record(internal)]], name=internal)
                self.assertTrue(all(r['execution'] == 'succeeded' for r in result['messages']))
                self.assertTrue(all(r['comparison']['full_match'] is False for r in result['messages']))
                self.assertFalse(result['final']['full_match'])
                self.assertEqual(calls[1]['state'], responses[0]['state'])
                self.assertEqual(calls[1]['state']['inquiries'][0]['status'], internal)
                self.assertEqual(set(calls[1]), {'message', 'state', 'history'})
                self.assertEqual(result['messages'][0]['actual'][0]['status'], 'needs_clarification')

    def test_multiscope_view_and_yesterday_routing_do_not_use_id_or_gold(self):
        msgs = [message('old', 13), message('today'), message('other-account', account='b'),
                message('other-chat', conversation='d'), message('correction', text='更正昨天金额')]
        # 原输入及预期完整保留。只有指向原消息，才可将改量路由回该私聊的旧日账本。
        msgs[-1]['reply_to_message_id'] = msgs[0]['message_id']
        responses = [response(m, 'needs_clarification', day='2026-11-13' if i in (0, 4) else None,
                              amount=8000 if i == 4 else 5000) for i, m in enumerate(msgs)]
        expected = [[record('needs_clarification')] * n for n in (1, 2, 3, 4)]
        expected.append([record('needs_clarification', 8000)] + [record('needs_clarification')] * 3)
        case, result, calls = self.run_case(msgs, responses, expected)
        self.assertTrue(result['final']['full_match'])
        self.assertEqual(calls[4]['state'], responses[0]['state'])
        self.assertEqual([m['message_id'] for m in calls[4]['history']], ['old'])
        self.assertEqual(len(result['messages'][4]['actual']), 4)
        # Poison legacy actual and comparison: source views must still come from result.
        legacy = deepcopy(result)
        for row in legacy['messages']:
            row['actual'] = [record('confirmed')] * len(row['actual'])
        snapshots, _, _ = load.load_snapshots(self.source(case, legacy))
        self.assertEqual(len(snapshots[1]['other_scope_actual']), 1)
        self.assertEqual(len(snapshots[4]['other_scope_actual']), 3)
        self.assertTrue(all(r['status'] == 'needs_clarification' for r in snapshots[4]['other_scope_actual']))
        self.assertEqual(snapshots[4]['request'], calls[4])
        self.assertEqual(calls[4]['message']['reply_to_message_id'], calls[0]['message']['message_id'])

        # 无引用的旧归档仍可查阅，不能按新口径判为合格或拿去做绿色并发样本。
        archived = deepcopy(legacy)
        archived['messages'][4]['request']['message'].pop('reply_to_message_id')
        before = deepcopy(archived)
        rescored = runner.rescore_case_views(archived)
        self.assertEqual(archived, before)
        self.assertFalse(rescored['messages'][4]['comparison']['full_match'])
        self.assertFalse(rescored['final']['full_match'])
        with self.assertRaisesRegex(ValueError, 'SOURCE_RETURNED_VIEW_NOT_GREEN'):
            load.load_snapshots(self.source(case, archived, 'unsupported-archive'))

    @staticmethod
    def reference_notice(msg, previous=None):
        state = deepcopy(previous['state']) if previous else {
            'source_account_id': msg['source_account_id'], 'conversation_id': msg['conversation_id'],
            'business_date': runner.scope(msg)[2], 'inquiries': [],
        }
        return dict(message_id=msg['message_id'], state=state, processing_status='needs_clarification',
                    issues=[dict(code='HISTORICAL_REFERENCE_REQUIRED', message_id=msg['message_id'])],
                    message_analysis=dict(observation_only=True, fact_kind='HISTORICAL_REFERENCE_REQUIRED'),
                    current_results=deepcopy(previous['current_results']) if previous else [])

    def test_unreferenced_correction_uses_today_without_touching_either_day(self):
        yesterday = message('prior-day', day=15)
        today = message('new-day', day=16)
        correction = message('revision', day=16, text='昨天那笔量改为九千万')
        first = response(yesterday, 'needs_clarification', amount=1100)
        second = response(today, 'needs_clarification', amount=3200)
        held = self.reference_notice(correction, second)
        seen = [first['current_results'][0], second['current_results'][0]]
        case, result, calls = self.run_case(
            [yesterday, today, correction], [first, second, held], [seen[:1], seen, seen],
        )
        self.assertTrue(result['final']['full_match'])
        self.assertEqual(runner.scope(correction), runner.scope(today))
        self.assertNotEqual(runner.scope(correction), runner.scope(yesterday))
        self.assertEqual(calls[2]['state'], second['state'])
        self.assertEqual(calls[2]['history'], [today])
        self.assertEqual(result['messages'][2]['actual'], seen)
        snapshots, _, _ = load.load_snapshots(self.source(case, result))
        self.assertEqual(snapshots[2]['other_scope_actual'], seen[:1])
        self.assertTrue(self.make_load_row(snapshots[2], held)['comparison']['full_match'])
        for key in ('inquiries', 'quotes', 'deals'):
            with self.subTest(key=key):
                altered = deepcopy(held)
                altered['state'][key] = [{'fields': {'amount_wan': 9000}}]
                self.assertEqual(self.make_load_row(snapshots[2], altered)['execution'], 'failed')

    def test_unreferenced_correction_without_today_state_still_requests_reference(self):
        correction = message('standalone', day=16, text='昨日那笔请修改金额')
        notice = self.reference_notice(correction)
        case, result, calls = self.run_case([correction], [notice], [[]])
        self.assertEqual(len(calls), 1)
        self.assertEqual((calls[0]['state'], calls[0]['history']), ({}, []))
        self.assertEqual(result['messages'][0]['execution'], 'succeeded')
        self.assertTrue(result['final']['full_match'])
        bad = deepcopy(notice)
        bad.pop('issues')
        bad.pop('message_analysis')
        self.assertEqual(self.make_load_row(load.load_snapshots(self.source(case, result))[0][0], bad)['execution'], 'failed')

    def test_nested_reference_uses_confirmed_prior_message_even_beyond_yesterday(self):
        previous = message('proof-original', day=12)
        other = message('unrelated', day=15)
        update = message('proof-change', day=16, text='更正金额为两千三百万')
        reference = {k: previous[k] for k in ('message_id', 'source_account_id', 'conversation_id')}
        update['reply_reference'] = dict(reference, status='resolved', expected='must never reach candidate input')
        first = response(previous, 'needs_clarification', amount=1000)
        second = response(other, 'needs_clarification', amount=4900)
        revised = response(update, 'needs_clarification', amount=2300, day=first['state']['business_date'])
        old, current, changed = [d['current_results'][0] for d in (first, second, revised)]
        case, result, calls = self.run_case(
            [previous, other, update], [first, second, revised], [[old], [old, current], [changed, current]],
        )
        self.assertEqual(len(calls), 3)
        self.assertEqual(calls[2]['message']['reply_reference'], dict(reference, status='resolved'))
        self.assertEqual(calls[2]['state'], first['state'])
        self.assertEqual(calls[2]['history'], [previous])
        self.assertTrue(result['final']['full_match'])
        snapshots, _, _ = load.load_snapshots(self.source(case, result))
        self.assertEqual(snapshots[2]['request'], calls[2])
        self.assertEqual(snapshots[2]['other_scope_actual'], [current])
        self.assertTrue(self.make_load_row(snapshots[2], revised)['comparison']['full_match'])
        poisoned = deepcopy(result)
        poisoned['messages'][2]['request']['state'] = {}
        self.assertFalse(runner.rescore_case_views(poisoned)['final']['full_match'])
        foreign = deepcopy(result)
        foreign['messages'][2]['request']['history'][0]['conversation_id'] = 'foreign'
        self.assertFalse(runner.rescore_case_views(foreign)['final']['full_match'])
        not_bound = deepcopy(snapshots[2])
        not_bound.pop('reference_scopes')
        self.assertEqual(self.make_load_row(not_bound, revised)['execution'], 'failed')

    def test_cross_scope_unknown_and_conflicting_replies_cannot_route_by_date(self):
        previous = message('known', day=12)
        today = message('active', day=16)
        first = response(previous, 'needs_clarification', amount=1400)
        second = response(today, 'needs_clarification', amount=2800)
        old, current = [d['current_results'][0] for d in (first, second)]
        invalid = (
            dict(reply_to_message_id='missing'),
            dict(reply_reference={}),
            dict(reply_reference={'message_id': 'missing'}),
            dict(reply_reference={'unknown_key': 'unknown'}),
            dict(reply_reference={'message_id': 'change'}),
            dict(reply_to_message_id='known', reply_reference={'source_account_id': 'wrong'}),
            dict(reply_to_message_id='known', reference_conversation_id='wrong'),
            dict(reply_to_message_id='known', conversation_id='another-private-room'),
            dict(reply_to_message_id='known', source_account_id='another-account'),
            dict(reply_reference={'message_id': 'known', 'conversation_id': 'elsewhere'}),
            dict(reply_to_message_id='known', reference_source_account_id='elsewhere'),
            dict(reply_to_message_id='known', reply_reference={'message_id': 'active'}),
            dict(reply_reference={'message_id': 'known', 'status': 'unresolved'}),
        )
        for index, overrides in enumerate(invalid):
            with self.subTest(index=index):
                update = dict(message('change', day=16, text='昨天的单改量'), **overrides)
                _, result, calls = self.run_case(
                    [previous, today, update], [first, second], [[old], [old, current], [old, current]],
                    'bad-ref-' + str(index),
                )
                self.assertEqual(len(calls), 2)
                last = result['messages'][-1]
                self.assertEqual(last['execution'], 'failed')
                self.assertEqual(last['actual'], [old, current])
                self.assertFalse(last['comparison']['full_match'])
                self.assertFalse(result['final']['full_match'])

    def test_negated_old_amendment_and_fresh_funding_are_today_only(self):
        old = message('negated-origin', day=11)
        fresh = message('new-request', day=12, text='昨日那笔不用改，今天新借三天两千万')
        first = response(old, 'needs_clarification', amount=1100)
        second = response(fresh, 'needs_clarification', amount=2000)
        expected = [first['current_results'][0], second['current_results'][0]]
        _, result, calls = self.run_case([old, fresh], [first, second], [expected[:1], expected])
        self.assertFalse(runner.historical_correction(fresh))
        self.assertEqual(calls[1]['state'], {})
        self.assertEqual(calls[1]['history'], [])
        self.assertTrue(result['final']['full_match'])
        self.assertEqual(runner.returned_view(fresh, second), second['current_results'])

    def test_read_only_scoring_does_not_infer_prior_day_from_text(self):
        same_day = message('actual', day=16)
        current = response(same_day, 'needs_clarification', amount=2800)
        message_only = message('later', day=16, text='昨日的数量改为两千万元')
        actual = self.reference_notice(message_only, current)
        self.assertEqual(runner.scope(message_only), runner.scope(same_day))
        self.assertEqual(runner.returned_view(message_only, actual), actual['current_results'])
        old_response = deepcopy(actual)
        old_response['state']['business_date'] = runner.scope(message('earlier', day=15))[2]
        with self.assertRaisesRegex(ValueError, 'RESPONSE_SCOPE_MISMATCH'):
            runner.returned_view(message_only, old_response)

    def test_missing_public_view_is_execution_failure_not_empty_success(self):
        msg = message('missing')
        result = response(msg)
        del result['current_results']
        _, saved, _ = self.run_case([msg], [result], [[]])
        self.assertEqual(saved['messages'][0]['execution'], 'failed')
        self.assertFalse(saved['messages'][0]['comparison']['full_match'])
        self.assertFalse(saved['final']['full_match'])

    def test_empty_public_view_replaces_old_scope_even_with_internal_records(self):
        msgs = [message('first'), message('empty')]
        first, empty = response(msgs[0]), response(msgs[1])
        empty['current_results'] = []
        _, result, _ = self.run_case(msgs, [first, empty], [[record('needs_clarification')], []])
        self.assertEqual(result['messages'][-1]['actual'], [])
        self.assertTrue(result['final']['full_match'])

    def test_old_false_green_source_is_rejected_and_independent_audit_reports_difference(self):
        msg = message('blocked')
        case, result, _ = self.run_case([msg], [response(msg)], [[record()]])
        legacy = deepcopy(result)
        legacy['messages'][0]['actual'] = [record()]
        legacy['messages'][0]['comparison'] = runner.compare([record()], [record()])
        legacy['final'] = runner.compare([record()], [record()])
        source = self.source(case, legacy)
        with self.assertRaisesRegex(ValueError, 'SOURCE_RETURNED_VIEW_NOT_GREEN'):
            load.load_snapshots(source)
        with patch.object(runner, 'compare', side_effect=AssertionError('audit must be independent')):
            report, _ = audit.rescore_saved_run(source)
        self.assertEqual(report['rescored_checkpoint_matches'], 0)
        self.assertEqual(report['rescored_final_matches'], 0)
        self.assertFalse(report['saved_scoring_consistent'])
        self.assertFalse(report['public_results_all_match'])
        self.assertEqual(len(report['scoring_differences']), 1)
        self.assertEqual(json.loads((source/'case-001/case.json').read_text()), legacy)
        # Offline audit must not contact the server or silently overwrite old reports.
        with patch.object(audit, 'request', side_effect=AssertionError('network forbidden')), redirect_stdout(io.StringIO()):
            self.assertEqual(audit.audit_saved_main(source, self.root/'correction.json', offline=True), 1)
            with self.assertRaises(FileExistsError):
                audit.audit_saved_main(source, self.root/'correction.json', offline=True)

    def test_missing_saved_public_view_is_reported_as_gap(self):
        msg = message('gap')
        case, result, _ = self.run_case([msg], [response(msg, 'confirmed')], [[record()]])
        del result['messages'][0]['result']['current_results']
        report, _ = audit.rescore_saved_run(self.source(case, result))
        self.assertFalse(report['public_results_all_match'])
        self.assertEqual(len(report['returned_view_gaps']), 1)

    def test_load_and_legacy_load_audit_use_current_and_other_scope_public_views(self):
        msgs = [message('old', 13), message('current')]
        responses = [response(msgs[0]), response(msgs[1], 'confirmed')]
        expected = [[record('needs_clarification')], [record('needs_clarification'), record()]]
        case, saved, _ = self.run_case(msgs, responses, expected)
        source = self.source(case, saved)
        snapshots, _, _ = load.load_snapshots(source)
        returned = response(msgs[1])
        row = self.make_load_row(snapshots[1], returned)
        self.assertFalse(row['comparison']['full_match'])
        self.assertEqual([r['status'] for r in row['actual']], ['needs_clarification'] * 2)
        # Both historic other_scope_actual and actual are wrong in an old load file.
        row['actual'] = deepcopy(expected[-1])
        row['other_scope_actual'] = [record()]
        row['comparison'] = runner.compare(expected[-1], expected[-1])
        snapshots[1]['other_scope_actual'] = [record()]
        target = self.root/'load-audit'
        target.mkdir()
        runner.write_json(target/'snapshots.json', [snapshots[1]])
        (target/'results.jsonl').write_text(json.dumps(row)+'\n')
        with patch.object(runner, 'compare', side_effect=AssertionError('audit must be independent')):
            report, _, _ = load_audit.rescore_load_rows(target)
        self.assertEqual(report['matched'], 0)
        self.assertFalse(report['saved_scoring_consistent'])
        self.assertTrue(report['scoring_differences'][0]['saved_other_scope_actual_differs'])
        self.load_row, self.load_output = row, target

    def test_load_missing_view_cannot_score_raw_state(self):
        msg = message('missing')
        case, saved, _ = self.run_case([msg], [response(msg, 'confirmed')], [[record()]])
        snapshots, _, _ = load.load_snapshots(self.source(case, saved))
        result = response(msg, 'confirmed')
        del result['current_results']
        row = self.make_load_row(snapshots[0], result)
        self.assertEqual(row['execution'], 'failed')
        self.assertFalse(row['comparison']['full_match'])

    def xlsx_rows(self, path, sheet_number):
        with zipfile.ZipFile(path) as z:
            tree = ET.fromstring(z.read(f'xl/worksheets/sheet{sheet_number}.xml'))
        rows = tree.findall(f'{{{runner.NS}}}sheetData/{{{runner.NS}}}row')
        def values(row):
            return [''.join(c.itertext()) for c in row]
        headers = [value.rsplit('\n', 1)[-1] for value in values(rows[3])]
        return [dict(zip(headers, values(row))) for row in rows[4:]]

    def test_functional_excel_rescores_legacy_actual_and_status_cells(self):
        msg = message('blocked')
        case, saved, _ = self.run_case([msg], [response(msg)], [[record()]])
        saved['messages'][0]['actual'] = [record()]
        saved['messages'][0]['comparison'] = runner.compare([record()], [record()])
        saved['final'] = runner.compare([record()], [record()])
        result = runner.export_excel([saved], {'same_version_all_green': True}, self.root)
        rows = self.xlsx_rows(self.root/result['path'], 2)
        self.assertEqual(json.loads(rows[0]['actual'])[0]['status'], 'needs_clarification')
        checks = self.xlsx_rows(self.root/result['path'], 3)
        self.assertTrue(all(r['actual'] == 'needs_clarification' for r in checks if r['field'] == 'status'))

    def test_load_excel_rebuilds_legacy_other_scope_and_current_status(self):
        self.test_load_and_legacy_load_audit_use_current_and_other_scope_public_views()
        result = load.export_book([self.load_row], {'acceptance_passed': True}, self.load_output)
        rows = self.xlsx_rows(self.load_output/result['path'], 2)
        self.assertEqual([r['status'] for r in json.loads(rows[0]['actual'])], ['needs_clarification'] * 2)
        checks = self.xlsx_rows(self.load_output/result['path'], 3)
        self.assertTrue(all(r['actual'] == 'needs_clarification' for r in checks if r['field'] == 'status'))


if __name__ == '__main__':
    unittest.main(verbosity=2)
