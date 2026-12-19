"""合成输入验证检查点代次、回调故障和批次留存上界。"""
from __future__ import annotations

import json
import tempfile
import unittest
import weakref
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from huaxia.session_dispatcher import SessionParallelDispatcher, _make_error_spot_result
from scripts import export_money_kafka_excel as kafka
from scripts import run_money_batch as money
from scripts import run_spot_bond_batch as spot


class _Marker(dict):
    pass


def _message(i, session='A'):
    return dict(message_id=str(i), conversation_id=session, source_account_id='X', sender_id='U',
                message_direction='received', message_time='2026-12-01T10:00:00+08:00', raw_text=str(i))


def _write(path, rows):
    path.write_text(''.join(json.dumps(row) + '\n' for row in rows), encoding='utf-8')


class CheckpointTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.out = self.root / 'out'
        self.calls = []
        self.messages = [_message(1), _message(2)]
        self.repo = dict(case_id='C', messages=self.messages, checkpoints=[], expectation_available=True,
                         expected_final=[])
        self.col = dict(case_id='D', steps=[dict(input=_message(3), expected={})])
        self.dsl = self.root / 'flow'
        self.dsl.write_text('v1', encoding='utf-8')

    def _spot(self, *, interrupt=False, resume=True, driver_options=None):
        def parse(msg, prev, history):
            self.calls.append(msg['message_id'])
            if interrupt and len(self.calls) == 2:
                raise KeyboardInterrupt
            result = _make_error_spot_result(msg, '')
            result.update(processing_status='ok', state={'counter': prev.get('counter', '') + msg['raw_text']})
            result['counter'] = result['state']['counter']
            result['payload'] = getattr(self, 'payload', '')
            return SimpleNamespace(engine_out=result, parser_trace={}, review_flags=[])
        path = self.root / 'input'
        _write(path, self.messages)
        driver = SimpleNamespace(parse=parse, close=lambda: None, **(driver_options or {'mode': 'embedded'}))
        self.calls.clear()
        with patch.object(spot, 'ROOT', self.root), patch.object(spot, 'build_bond_parser_driver', return_value=driver):
            return spot.run_batch(self.out, max_workers=1, mode='bond_parser', dsl_file=self.dsl,
                                  messages_file=path, run_multi_quote_eval=False, resume=resume)

    def _money(self, *, interrupt=False, driver_options=None):
        def parse(msg, prev, history):
            self.calls.append(msg['message_id'])
            if interrupt and len(self.calls) == 2:
                raise KeyboardInterrupt
            return SimpleNamespace(result=dict(processing_status='ok', current_results=[], collateral_results=[],
                                               repo_mq_messages=[], payload=getattr(self, 'payload', '')),
                                   state={}, parser_trace={}, review_flags=[],
                                   business_rows=[])
        path, col = self.root / 'input', self.root / 'col'
        _write(path, [self.repo])
        _write(col, [self.col])
        driver = SimpleNamespace(parse=parse, close=lambda: None, **(driver_options or {'mode': 'embedded'}))
        self.calls.clear()
        with patch.object(money, 'build_repo_parser_driver', return_value=driver):
            return money.run_batch(self.out, max_workers=1, mode='repo_parser', dsl_file=self.dsl,
                                   context_dataset=path, collateral_dataset=col, resume=True)

    def test_spot_interrupted_changed_prefix_cannot_borrow_old_suffix(self):
        self._spot()
        self.assertEqual(self._spot()['resumed_messages'], 2)
        self.messages[0]['raw_text'] = '9'
        with self.assertRaises(KeyboardInterrupt):
            self._spot(interrupt=True)
        self.assertEqual(self._spot()['resumed_messages'], 0)
        self.assertEqual(self.calls, ['1', '2'])
        doc = json.loads((self.out / 'resume_state.json').read_bytes())
        self.assertEqual(doc['sessions']['X-A']['end_state']['counter'], '92')
        self.assertEqual(self._spot()['resumed_messages'], 2)

    def test_spot_failure_keeps_last_committed_state(self):
        self._spot()
        path = self.out / 'resume_state.json'
        before = path.read_bytes()
        with self.assertRaises(KeyboardInterrupt):
            self._spot(interrupt=True, resume=False)
        self.assertEqual(path.read_bytes(), before)
        self.assertEqual(self._spot()['resumed_messages'], 0)

    def test_spot_interleaved_order_and_selective_recovery(self):
        self.messages.insert(1, _message(3, 'B'))
        self._spot()
        self.messages[0]['raw_text'] = '4'
        self.assertEqual(self._spot()['resumed_messages'], 1)
        self.assertEqual(self.calls, ['1', '2'])
        records = [json.loads(line) for line in (self.out / 'runs.jsonl').read_bytes().splitlines()]
        self.assertEqual([r['message_id'] for r in records], ['1', '3', '2'])
        self.assertEqual([r['result']['counter'] for r in records], ['4', '3', '42'])

    def test_money_input_session_workflow_and_gold(self):
        self._money()
        self.assertEqual(self._money()['resumed_messages'], 3)
        self.messages[0]['raw_text'] = '9'
        self.assertEqual(self._money()['resumed_messages'], 1)
        self.assertEqual(self.calls, ['1', '2'])
        self.messages[1]['conversation_id'] = 'B'
        self.assertEqual(self._money()['resumed_messages'], 1)
        self.col['steps'][0]['expected'] = {'review_required': True}
        self.repo['checkpoints'] = [{'after_message_id': '1', 'expected': [{'status': 'Z'}]}]
        summary = self._money()
        self.assertEqual(summary['resumed_messages'], 0)
        self.assertEqual(summary['accuracy_summary']['collateral_turns_passed'], 0)
        self.assertEqual(summary['accuracy_summary']['repo_checkpoints_total'], 1)
        self.dsl.write_text('v2', encoding='utf-8')
        self.assertEqual(self._money()['resumed_messages'], 0)
        self.assertEqual(self._money()['resumed_messages'], 3)
        self.messages.reverse()
        self.assertEqual(self._money()['resumed_messages'], 1)
        self.assertEqual(self.calls, ['2', '1'])

    def test_money_rejects_interrupted_generation(self):
        self._money()
        self.messages[0]['raw_text'] = '4'
        with self.assertRaises(KeyboardInterrupt):
            self._money(interrupt=True)
        self._money()
        self.assertEqual(self.calls[:2], ['1', '2'])

    def test_persistence_errors_propagate_without_advancing_state(self):
        for failing_execution in ('succeeded', 'failed', 'blocked_after_failed_message'):
            def handler(msg, prev, target=failing_execution):
                if target != 'succeeded':
                    raise ValueError('parser')
                return {}, '{"n":1}'

            def persist(step, target=failing_execution):
                if step['execution'] == target:
                    raise OSError('disk')

            with self.subTest(execution=failing_execution), SessionParallelDispatcher(
                handler, halt_session_on_error=True, retain_state_json=False, on_step_done=persist,
            ) as dispatcher:
                if failing_execution == 'blocked_after_failed_message':
                    dispatcher.submit(_message(1)).result()
                with self.assertRaisesRegex(OSError, 'disk'):
                    dispatcher.submit(_message(2)).result()
                self.assertEqual(dispatcher.get_session_state('X-A'), '{}')
                self.assertGreater(dispatcher.stats()['failed_messages'], 0)

    def test_release_after_persist(self):
        refs = []
        high_water = []

        def parse(msg, state):
            result = _Marker()
            refs.append(weakref.ref(result))
            high_water.append(sum(ref() is not None for ref in refs))
            return result, '{}'

        out, audit = spot.run_spot_bond_sessions(
            [_message(i) for i in range(80)], max_workers=1, step_handler=parse,
            on_step_done=lambda step: None, collect_outputs=False,
        )
        self.assertEqual(out, [])
        self.assertLess(max(high_water), 6)
        self.assertEqual(audit['evicted_sessions'], 1)

    def test_mq_counts_and_sources(self):
        rows = [dict(suite='repo_context', execution='succeeded', result={'repo_mq_messages': []},
                     expected=[], comparison={'full_match': True}),
                dict(suite='collateral_context', execution='failed', passed=False)]
        self.assertEqual(kafka.decide_mq_source(rows)[0], 'stored')
        self.assertEqual(kafka.decide_mq_source([])[0], 'rebuild')
        self.assertEqual([row['value'] for row in kafka._accuracy_rows(rows, {})],
                         ['1/1 (100.0%)', '0/1 (0.0%)'])

    def test_missing_projection_or_io_error_preserves_published_files(self):
        self._spot()
        original = {name: (self.out / name).read_bytes() for name in ('runs.jsonl', 'resume_state.json')}
        self.messages[0]['raw_text'] = 'Z'
        with patch.object(spot, 'append_row', side_effect=OSError('disk')):
            with self.assertRaisesRegex(OSError, 'disk'):
                self._spot()
        self.assertEqual(self.calls, ['1'])
        real_read = spot.read_row

        def drop_projection(fp, loc):
            row = real_read(fp, loc)
            row.pop('projection_state')
            return row

        with patch.object(spot, 'read_row', side_effect=drop_projection):
            with self.assertRaisesRegex(ValueError, 'INVALID_SPOT_CHECKPOINT'):
                self._spot()
        for name, contents in original.items():
            self.assertEqual((self.out / name).read_bytes(), contents)
        self.assertEqual(self._spot()['resumed_messages'], 2)

    def test_money_write_error_recovery_and_tamper(self):
        self._money()
        old = (self.out / 'runs.jsonl').read_bytes()
        self.messages[0]['raw_text'] = 'Y'
        with patch.object(money, 'append_row', side_effect=OSError('disk')):
            with self.assertRaisesRegex(OSError, 'disk'):
                self._money()
        self.assertEqual((self.out / 'runs.jsonl').read_bytes(), old)
        self.assertEqual(self._money()['resumed_messages'], 1)
        rows = [json.loads(line) for line in (self.out / 'runs.jsonl').read_bytes().splitlines()]
        self.assertTrue(all('_checkpoint' not in row for row in rows))
        rows[2]['passed'] = not rows[2]['passed']
        _write(self.out / 'runs.jsonl', rows)
        self.assertEqual(self._money()['resumed_messages'], 2)
        self.assertEqual(self.calls, ['3'])

    def test_spot_tail_truncation_preserves_complete_other_session(self):
        self.messages.insert(0, _message(3, 'B'))
        with self.assertRaises(KeyboardInterrupt):
            self._spot(interrupt=True)
        with (self.out / 'resume_state.partial.jsonl').open('ab') as fp:
            fp.write(b'{"session')
        self.assertEqual(self._spot()['resumed_messages'], 1)
        self.assertEqual(self.calls, ['1', '2'])

    def test_money_and_spot_restore_archived_workflow_outputs(self):
        from huaxia.session_dispatcher import (
            make_money_market_step_handler,
            make_spot_bond_step_handler,
        )
        from huaxia.workflow_wire import pack_workflow_object

        state = {'sources': {'x': {'body': 's' * 8000}}}
        result = {'current_results': [{'fields': {'x': 'p' * 8000}}]}
        output = dict(fast='yes', state_json=pack_workflow_object(state, 'state', 1000),
                      result_json=pack_workflow_object(result, 'result', 1000))
        for build in (make_money_market_step_handler, make_spot_bond_step_handler):
            step = build(dsl_pre_fn=lambda *args: output)
            res, next_state = step(_message(1), '{}')
            self.assertEqual(res, result)
            self.assertEqual(json.loads(next_state), state)
            with patch.dict(output, state_json={'_hx_archive_v1': 'invalid'}):
                with self.assertRaisesRegex(ValueError, 'WORKFLOW_ARCHIVE_INVALID'):
                    step(_message(1), '{}')
            with patch.dict(output, result_json={'_hx_archive_v1': 'invalid'}):
                with self.assertRaisesRegex(ValueError, 'WORKFLOW_ARCHIVE_INVALID'):
                    step(_message(1), '{}')

    def test_money_slow_path_restores_before_prompt_and_final(self):
        from huaxia.session_dispatcher import make_money_market_step_handler
        from huaxia.workflow_wire import pack_workflow_object

        state = {'sources': {'q': {'body': 'z' * 8000}}}
        result = {'current_results': [{'fields': {'x': 'r' * 8000}}]}
        output = dict(fast='no', message_json='{}', state_json=pack_workflow_object(state, 'state', 1000),
                      result_json=pack_workflow_object(result, 'result', 1000))
        output['security_base_state_json'] = output['state_json']
        with patch('huaxia.context_workflow.prepare_prompt', return_value={'message_json': '{}', 'payload_json': '{}'}) as prep, \
             patch('huaxia.context_workflow.contextual_result', return_value=output) as final:
            step = make_money_market_step_handler(dsl_pre_fn=lambda *args: output)
            res, next_state = step(_message(1), '{}')
            self.assertEqual(res, result)
            self.assertEqual(json.loads(next_state), state)
            for arg in (prep.call_args.args[1], prep.call_args.args[4], final.call_args.args[2], final.call_args.args[4]):
                self.assertEqual(json.loads(arg), state)

    @patch('huaxia.repo_parser.mq_format._now_iso8601_cn', new=lambda: '2026-12-18T12:00:00+08:00')
    def test_kafka_compact_locator_equivalent(self):
        self._money()
        turns = [json.loads(line) for line in (self.out / 'runs.jsonl').read_bytes().splitlines()]
        for mode in ('stored', 'rebuild'):
            original = kafka.collect_records(turns, mq_source=mode, fuzzy='off')
            compact = kafka.collect_records(turns, mq_source=mode, fuzzy='off', _compact=True)
            self.assertTrue(compact['records'])
            self.assertEqual([kafka._locator(r) for r in original['records']],
                             [kafka._locator(r) for r in compact['records']])
            self.assertEqual([r['payload'] for r in original['records']], [r['payload'] for r in compact['records']])
            self.assertTrue(all('result' not in r['turn'] for r in compact['records']))

    def test_money_parallel_completion_preserves_input_order_and_releases_objects(self):
        import threading

        entered = threading.Barrier(2)
        refs, peak = [], []

        def parse(msg, prev, history):
            if msg['message_id'] in ('0', '1'):
                entered.wait(timeout=4)
            marker = _Marker()
            refs.append(weakref.ref(marker))
            peak.append(sum(ref() is not None for ref in refs))
            return SimpleNamespace(result={'processing_status': 'ok', 'repo_mq_messages': [], 'marker': marker},
                                   state={}, parser_trace={}, review_flags=[], business_rows=[])

        path = self.root / 'cases'
        _write(path, [dict(self.repo, case_id=str(i), messages=[_message(i, str(i))]) for i in range(40)])
        driver = SimpleNamespace(mode='embedded', parse=parse, close=lambda: None)
        with patch.object(money, 'build_repo_parser_driver', return_value=driver):
            summary = money.run_batch(self.out, max_workers=2, mode='repo_parser', dsl_file=self.dsl,
                                      context_dataset=path, skip_collateral=True)
        self.assertEqual(summary['succeeded_messages'], 40)
        self.assertEqual(summary['concurrency_audit']['peak_parallel_sessions'], 2)
        self.assertLess(max(peak), 8)
        self.assertEqual([json.loads(line)['case_id'] for line in (self.out / 'runs.jsonl').read_bytes().splitlines()],
                         [str(i) for i in range(40)])

    def test_money_dify_workflow_change_requires_new_execution(self):
        path = self.root / 'cases'
        _write(path, [self.repo])
        info = {'name': 'workflow', 'workflow_id': 'a'}

        def parse(msg, **kwargs):
            return {'processing_status': 'security_blocked'}, {'workflow_id': info['workflow_id']}

        client = SimpleNamespace(verify_app=lambda: info, parse=parse)
        with patch.object(money, 'MoneyMarketDifyClient', return_value=client), \
             patch.object(money, 'build_local_fuzzy_service', return_value=None):
            params = dict(max_workers=1, dify_base_url='http://unused.invalid', dify_api_key='synthetic',
                          context_dataset=path, skip_collateral=True, dsl_file=self.dsl, resume=True)
            self.assertEqual(money.run_batch(self.out, **params)['succeeded_messages'], 2)
            self.assertEqual(money.run_batch(self.out, **params)['resumed_messages'], 2)
            info['workflow_id'] = 'b'
            self.assertEqual(money.run_batch(self.out, **params)['resumed_messages'], 0)
            params['dify_api_key'] = 'other-synthetic'
            self.assertEqual(money.run_batch(self.out, **params)['resumed_messages'], 0)

    def test_money_final_io_failure_does_not_replace_published_pair(self):
        self._money()
        names = ('runs.jsonl', 'runs.resume.jsonl')
        before = {name: (self.out / name).read_bytes() for name in names}
        real_replace = money.os.replace
        for name in names:
            self.messages[0]['raw_text'] = name

            def replace(src, dst, fault=name):
                if Path(dst).name == fault and Path(src).name.endswith('.tmp'):
                    raise OSError('publish')
                return real_replace(src, dst)

            with patch.object(money.os, 'replace', side_effect=replace), self.assertRaisesRegex(OSError, 'publish'):
                self._money()
            for path, data in before.items():
                self.assertEqual((self.out / path).read_bytes(), data)
        self.assertEqual(self._money()['resumed_messages'], 3)

    def _dify_pair(self, suite, versions, *, app=None, configured=None, change=None):
        import os

        self.calls.clear()
        path = self.root / 'input'
        _write(path, self.messages if suite == 'spot' else [self.repo])

        def parse(message, *args, **kwargs):
            version = versions[len(self.calls)]
            self.calls.append(message['message_id'])
            res = _make_error_spot_result(message, '')
            res.update(processing_status='ok', state={'conversation_id': message['conversation_id'],
                                                      'source_account_id': message['source_account_id']},
                       targets_reconciled=True, deals_synced=True, repo_mq_messages=[])
            if change is not None:
                change(res)
            return res, {'workflow_id': version, 'workflow_run_id': 'run-' + message['message_id']}

        client = SimpleNamespace(verify_app=lambda: app or {'name': 'workflow'}, parse=parse)
        args = dict(max_workers=1, dify_base_url='http://unused.invalid', dify_api_key='synthetic',
                    dsl_file=self.dsl, resume=True)
        if suite == 'spot':
            with patch.object(spot, 'ROOT', self.root), patch.object(spot, 'SpotBondDifyClient', return_value=client):
                return spot.run_batch(self.out, messages_file=path, run_multi_quote_eval=False,
                                      dify_workflow_id=configured, **args)
        with patch.object(money, 'MoneyMarketDifyClient', return_value=client), \
             patch.object(money, 'build_local_fuzzy_service', return_value=None), \
             patch.dict(os.environ, {'DIFY_MONEY_WORKFLOW_ID': configured or ''}):
            return money.run_batch(self.out, context_dataset=path, skip_collateral=True, **args)

    def test_dify_mixed_missing_or_unexpected_workflow_never_resumed(self):
        for suite in ('spot', 'money'):
            # 前两组在第二轮拒绝，随后三组从第一轮起拒绝，末组在调度前拒绝。
            for case_no, (versions, args, expected_ok) in enumerate((
                (['A', 'B'], {}, 1),
                (['A', None], {}, 1),
                ([None, None], {'configured': 'A'}, 0),
                (['B', 'B'], {'configured': 'A'}, 0),
                (['B', 'B'], {'app': {'workflow_id': 'A'}}, 0),
                (['B', 'B'], {'app': {'workflow_id': 'B'}, 'configured': 'A'}, None),
            )):
                self.out = self.root / (suite + str(case_no))
                with self.subTest(suite=suite, case_no=case_no):
                    if expected_ok is None:
                        with self.assertRaisesRegex(ValueError, 'DIFY_WORKFLOW_ID_MISMATCH'):
                            self._dify_pair(suite, versions, **args)
                        self.assertEqual(self.calls, [])
                        self.assertFalse((self.out / 'runs.jsonl').exists())
                        continue
                    for attempt in range(2):
                        result = self._dify_pair(suite, versions, **args)
                        self.assertEqual(result['resumed_messages'], 0)
                        self.assertEqual(result['succeeded_messages'], expected_ok)
                        self.assertEqual(result['failed_messages'], 2 - expected_ok)
                        self.assertEqual(result['blocked_messages'], 1 - expected_ok)
                        attempted = self.messages[:expected_ok + 1]
                        self.assertEqual(self.calls, [m['message_id'] for m in attempted], attempt)

                    # 失败会话必须从首轮重新执行，修复后才允许完整复用。
                    actual = args.get('configured') or args.get('app', {}).get('workflow_id') or versions[0]
                    stable = dict(args, versions=[actual, actual])
                    recovered = self._dify_pair(suite, **stable)
                    self.assertEqual(recovered['resumed_messages'], 0)
                    self.assertEqual(recovered['succeeded_messages'], 2)
                    self.assertEqual(recovered['failed_messages'], 0)
                    self.assertEqual(self.calls, [m['message_id'] for m in self.messages])
                    resumed = self._dify_pair(suite, **stable)
                    self.assertEqual(resumed['resumed_messages'], 2 if args else 0)
                    self.assertEqual(resumed['failed_messages'], 0)
                    self.assertEqual(self.calls, [] if args else [m['message_id'] for m in self.messages])

    def test_dify_app_id_is_not_workflow_id(self):
        for suite in ('spot', 'money'):
            self.out = self.root / suite
            params = dict(app={'id': 'app-a'}, versions=['W', 'W'])
            ids = [m['message_id'] for m in self.messages]
            # 仅有应用编号，不能凭前次响应的实际版本复用。两次均须完整执行。
            for _ in range(2):
                result = self._dify_pair(suite, **params)
                self.assertEqual(result['succeeded_messages'], 2)
                self.assertEqual(result['resumed_messages'], 0)
                self.assertEqual(self.calls, ids)
            # 当前版本已经核实时，应用编号仍构成执行身份的一部分。
            params['app']['workflow_id'] = params['versions'][0]
            self.assertEqual(self._dify_pair(suite, **params)['resumed_messages'], 0)
            self.assertEqual(self.calls, ids)
            self.assertEqual(self._dify_pair(suite, **params)['resumed_messages'], 2)
            self.assertEqual(self.calls, [])
            params['app']['id'] = 'app-b'
            self.assertEqual(self._dify_pair(suite, **params)['resumed_messages'], 0)
            self.assertEqual(self.calls, ids)
            self.assertEqual(self._dify_pair(suite, **params)['resumed_messages'], 2)
            self.assertEqual(self.calls, [])

    def test_dify_rejects_explicit_cross_scope_output(self):
        for suite in ('spot', 'money'):
            for location, key in (('result', 'message_id'), ('result', 'conversation_id'),
                                  ('state', 'conversation_id'), ('state', 'source_account_id')):
                self.out = self.root / (suite + location + key)

                def conflict(res, target=location, field=key):
                    (res if target == 'result' else res['state'])[field] = 'other'

                with self.subTest(suite=suite, location=location, key=key):
                    summary = self._dify_pair(suite, ['A', 'A'], change=conflict)
                    self.assertEqual(summary['succeeded_messages'], 0)
                    self.assertEqual(summary['blocked_messages'], 1)
                    self.assertEqual(self._dify_pair(suite, ['A', 'A'])['resumed_messages'], 0)

    def test_checkpoint_scope_checked_even_with_recomputed_row_digest(self):
        from scripts.batch_checkpoint import digest

        self._spot()
        path = self.out / 'resume_state.json'
        lines = path.read_bytes().splitlines(keepends=True)
        first = json.loads(lines[2])
        first['result']['message_id'] = 'other'
        first.pop('record_digest')
        first['record_digest'] = digest(first)
        lines[2] = (json.dumps(first) + '\n').encode()
        path.write_bytes(b''.join(lines))
        self.assertEqual(self._spot()['resumed_messages'], 0)
        self.out = self.root / 'm'
        self._money()
        path = self.out / 'runs.jsonl'
        rows = [json.loads(line) for line in path.read_bytes().splitlines()]
        rows[0]['result']['conversation_id'] = 'other'
        _write(path, rows)
        index = self.out / 'runs.resume.jsonl'
        meta = [json.loads(line) for line in index.read_bytes().splitlines()]
        m = meta[0]
        meta[0] = money._money_checkpoint(rows[0], m['generation'], m['case_index'], m['case_digest'])
        _write(index, meta)
        self.assertEqual(self._money()['resumed_messages'], 1)
        self.assertEqual(self.calls, ['1', '2'])

    def test_output_lock_survives_abrupt_exit_and_guards_both_clis(self):
        import subprocess
        import sys

        child = """
from pathlib import Path
import sys
from scripts import run_money_batch as money, run_spot_bond_batch as spot
for mod in (money, spot):
    try:
        mod.run_batch(Path(sys.argv[1]), mode='invalid')
    except RuntimeError as exc:
        assert str(exc) == 'BATCH_OUTPUT_BUSY'
    else:
        raise AssertionError()
"""

        def probe(out):
            run = subprocess.run([sys.executable, '-c', child, str(out)], capture_output=True, timeout=30)
            self.assertEqual(run.returncode, 0)
            raise RuntimeError('context-exit')

        with patch.object(spot, '_setup_batch_logger', side_effect=probe), self.assertRaisesRegex(RuntimeError, 'context-exit'):
            self._spot()
        crash = """
from pathlib import Path
import os, sys
from scripts import run_money_batch as money
money._setup_batch_logger = lambda out: os._exit(17)
money.run_batch(Path(sys.argv[1]), mode='invalid')
"""
        run = subprocess.run([sys.executable, '-c', crash, str(self.out)], capture_output=True, timeout=30)
        self.assertEqual(run.returncode, 17)
        self.assertEqual(self._spot()['succeeded_messages'], 2)

    def test_driver_endpoint_and_fallback_bind_checkpoint(self):
        for suite in ('spot', 'money'):
            self.out = self.root / suite
            run = self._spot if suite == 'spot' else self._money
            fields = dict(mode='http', base_url='http://one.invalid', endpoint_path='/a', fallback='rules')
            run(driver_options=fields)
            self.assertGreater(run(driver_options=fields)['resumed_messages'], 0)
            for key, new in (('base_url', 'http://two.invalid'), ('endpoint_path', '/b'),
                             ('fallback', 'error'), ('fallback_embedded', SimpleNamespace(mode='embedded'))):
                fields[key] = new
                with self.subTest(suite=suite, field=key):
                    self.assertEqual(run(driver_options=fields)['resumed_messages'], 0)

    def test_large_report_rows_replay_in_order_with_matching_digest(self):
        import hashlib

        self.payload = '多' * 90301
        normal_save = money.Workbook.save
        verified = []

        def inspect(book, path):
            for sheet in book.sheets:
                keys = [key for key, _ in sheet['columns']]
                if 'fragment_id' in keys or 'result_json' in keys:
                    rows = sheet['rows']
                    self.assertNotIsInstance(rows, list)
                    self.assertEqual(next(iter(rows)), rows[0])
                    self.assertEqual(len(rows), sum(1 for _ in rows))
                    if 'fragment_id' in keys:
                        fragments = [r for r in rows if r['message_id'] == '1' and r['field'] == 'result_json']
                        self.assertGreater(len(fragments), 3)
                        self.assertEqual([r['part'] for r in fragments], list(range(1, len(fragments) + 1)))
                        full = ''.join(r['text'] for r in fragments)
                        self.assertEqual(hashlib.sha256(full.encode()).hexdigest(), fragments[0]['sha256'])
                        self.assertEqual(json.loads(full)['payload'], self.payload)
                        verified.append(True)
            return normal_save(book, path)

        with patch.object(money.Workbook, 'save', inspect):
            self._spot()
            self.out = self.root / 'm'
            self._money()
        self.assertEqual(len(verified), 2)

    def test_workbook_validation_does_not_expand_whole_sheet(self):
        import zipfile

        path = self.root / 'report.xlsx'
        book = money.Workbook('synthetic')
        book.sheet('S', [('key', 'K')], [{'key': str(i)} for i in range(16)])
        book.save(path)
        original = zipfile.ZipFile.read

        def read(archive, name, *args, **kwargs):
            if str(name).startswith('xl/worksheets/'):
                raise AssertionError('SHEET_MATERIALIZED')
            return original(archive, name, *args, **kwargs)

        with patch.object(zipfile.ZipFile, 'read', read):
            self.assertEqual(money._verify_workbook_cells(path, book)['total_cells'], 16)
            self.assertEqual(spot.verify_xlsx(path)['total_cells'], 20)

    def test_skipped_flow_is_not_a_model_call(self):
        from scripts.batch_checkpoint import bind_checkpoint_version

        slot = {}
        trace = {'driver': 'embedded', 'llm_calls': [{'status': 'skipped_policy', 'attempts': 0},
                                                     {'status': 'skipped_deadline', 'attempts': 0}]}
        self.assertTrue(bind_checkpoint_version(slot, 'bond_parser', {}, trace, ()))
        self.assertTrue(bind_checkpoint_version(slot, 'bond_parser', {}, {'driver': 'embedded'}, ()))
        trace['llm_calls'].append({'status': 'ok', 'run_id': 'run'})
        self.assertFalse(bind_checkpoint_version(slot, 'bond_parser', {}, trace, ()))

    def test_partial_mixed_workflow_and_projection_reader_failures(self):
        for suite, module, hook in (('spot', spot, '_write_resume_state_atomic'),
                                    ('money', money, '_publish_money_turns')):
            self.out = self.root / suite
            mixed = ['A', 'B']
            ids = [m['message_id'] for m in self.messages]
            with patch.object(module, hook, side_effect=OSError('stop')), self.assertRaisesRegex(OSError, 'stop'):
                self._dify_pair(suite, mixed, configured=mixed[0])
            self.assertEqual(self.calls, ids)
            partial = spot._RESUME_PARTIAL_FILENAME if suite == 'spot' else 'runs.partial.jsonl'
            with (self.out / partial).open('rb') as fp:
                self.assertEqual([json.loads(row)['execution'] for row in fp], ['succeeded', 'failed'])
            # 相同配置下，上一轮中断留下的混版记录也不能续用。
            valid = dict(versions=[mixed[0], mixed[0]], configured=mixed[0])
            repaired = self._dify_pair(suite, **valid)
            self.assertEqual(repaired['resumed_messages'], 0)
            self.assertEqual(repaired['failed_messages'], 0)
            self.assertEqual(self.calls, ids)
            self.assertEqual(self._dify_pair(suite, **valid)['resumed_messages'], 2)
            self.assertEqual(self.calls, [])
            # 换至第二版后，首批重跑，完整落盘后才能续跑。
            replacement = ['C', 'C']
            switched = dict(versions=replacement, configured=replacement[0])
            current = self._dify_pair(suite, **switched)
            self.assertEqual(current['resumed_messages'], 0)
            self.assertEqual(current['succeeded_messages'], 2)
            self.assertEqual(current['failed_messages'], 0)
            self.assertEqual(self.calls, ids)
            self.assertEqual(self._dify_pair(suite, **switched)['resumed_messages'], 2)
            self.assertEqual(self.calls, [])
        self.out = self.root / 'broken'
        with patch.object(spot, 'read_row', side_effect=OSError('read')), self.assertRaisesRegex(OSError, 'read'):
            self._spot()
        self.assertFalse((self.out / 'runs.jsonl').exists())
        self.assertFalse((self.out / 'summary.json').exists())
        self.out = self.root / 'missing'
        with patch.object(spot, '_extract_projection_state', return_value=None), self.assertRaisesRegex(
            ValueError, 'INVALID_SPOT_CHECKPOINT'
        ):
            self._spot()
        self.assertFalse((self.out / 'summary.json').exists())

    def test_disk_backed_spot_annotation_reuses_result_in_order(self):
        import xml.etree.ElementTree as ET
        import zipfile

        path = self.root / 'datasets' / 'spot_bond' / 'spot_bond_validation_cases.xlsx'
        path.parent.mkdir(parents=True)
        book = spot.Workbook('synthetic')
        book.sheet('S', [('key', 'K')], [{'key': 'x'}])
        book.save(path)
        for msg in self.messages:
            msg.update(source_sheet='S', source_row=5)
        self._spot()
        rows = [json.loads(line) for line in (self.out / 'runs.jsonl').read_bytes().splitlines()]
        expected = '\n---\n'.join(
            f'({i}) ' + json.dumps(row['result'], ensure_ascii=False, separators=(',', ':'))
            for i, row in enumerate(rows, 1)
        )
        with zipfile.ZipFile(self.out / 'spot_bond_validation_cases_annotated.xlsx') as report:
            sheet = ET.fromstring(report.read('xl/worksheets/sheet1.xml'))
            row = sheet.find(f".//{{{spot.NS}}}row[@r='5']")
            self.assertEqual(''.join(row[-1].itertext()), expected)

    def test_live_handlers_reject_foreign_state_before_history_update(self):
        from huaxia.session_dispatcher import (
            make_money_market_step_handler,
            make_spot_bond_step_handler,
        )

        def parse(msg, state, history, *args, **kwargs):
            self.assertEqual(history, [])
            return {'state': {'source_account_id': 'other'}}, {}

        for build in (make_money_market_step_handler, make_spot_bond_step_handler):
            step = build(dify_client=SimpleNamespace(parse=parse))
            for n in (1, 2):
                with self.assertRaisesRegex(ValueError, 'WORKFLOW_IDENTITY_MISMATCH'):
                    step(_message(n), '{}')

    def test_real_driver_url_changes_identity_without_invocation(self):
        from huaxia.bond_parser.driver import build_bond_parser_driver
        from huaxia.repo_parser.driver import build_repo_parser_driver
        from scripts.batch_checkpoint import parser_identity

        for suite, build in (('BOND', build_bond_parser_driver), ('REPO', build_repo_parser_driver)):
            identities = []
            for url in ('http://one.invalid', 'http://two.invalid'):
                driver = build({f'{suite}_PARSER_MODE': 'http', f'{suite}_PARSER_URL': url,
                                f'{suite}_PARSER_HTTP_FALLBACK': 'false'})
                try:
                    identities.append(parser_identity(driver))
                finally:
                    driver.close()
            self.assertNotEqual(*identities)
