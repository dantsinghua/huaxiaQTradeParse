"""长会话、历史关联、批次隔离的合成回归。"""
import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

from huaxia import context_workflow, workflow_wire
from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.circuit_permit import CircuitPermits
from huaxia.repo_parser.mq_format import build_repo_mq_messages
from huaxia.session_dispatcher import SessionParallelDispatcher
from scripts import batch_checkpoint
from scripts.export_spot_business_excel import run_batch_corpus


class DeliveryBoundaryTests(unittest.TestCase):
    def test_active_quote_ids_survive_a_full_ledger(self):
        msg = {'message_id': 'm', 'message_time': '2026-12-18T08:00:00+08:00'}
        for source in ('quotes', 'business_quotes', 'inquiries'):
            entries = {f'QT{i}': {'quote_id': f'QT{i}', 'internal_quote_ids': [f'q{i}'], 'last_snapshot': {'status': 'active'}}
                       for i in range(213)}
            state = {'_repo_mq_ledger': {'quotes': entries}}
            if source == 'quotes':
                state[source] = [{'quote_id': f'q{i}', 'status': 'active'} for i in range(210)]
            elif source == 'inquiries':
                state[source] = [{'inquiry_id': f'i{i}', 'source_quote_id': f'q{i}'} for i in range(210)]
            else:
                state[source] = {f'q{i}': {'entity_type': 'quote', 'active': True} for i in range(105)}
                state[source].update({f'card{i}': {'entity_type': 'quote', 'entity_id': f'q{i}', 'active': True}
                                      for i in range(105, 210)})
            build_repo_mq_messages({'state': state, 'processing_status': 'ok'}, message=msg, session_id='s')
            self.assertEqual(set(state['_repo_mq_ledger']['quotes']), {f'QT{i}' for i in range(210)})
            if source == 'inquiries':
                self.assertEqual(state['_repo_mq_ledger']['inquiries']['i0']['source_quote_id'], 'QT0')

    def test_boolean_callback_cannot_settle_later_probe(self):
        permits = CircuitPermits()
        self.assertFalse(permits.remember(permits.issue()))
        permits.invalidate()
        self.assertTrue(permits.remember(permits.issue(probe=True)))
        self.assertFalse(permits.settle(None, closed=False))
        self.assertTrue(permits.settle(None, closed=False))
        self.assertFalse(permits.settle(None, closed=False))

    def test_prompt_budget_keeps_reference_focus_and_tail_without_mutation(self):
        rows = [{'quote_id': f'q{i}', 'entity_id': f'i{i}', 'fields': {'note': 'a' * 680}} for i in range(160)]
        payload = {'business_records': rows, 'recent_messages': [{'message_id': 'first'}]}
        state = {'focus_id': 'i3', 'message_quote_links': {'first': ['q1']}, 'pending_question': {'target_id': 'i5'}}
        for message in ({'target_quote_id': 'q1'}, {'reply_to_message_id': 'first'},
                        {'reply_reference': {'message_id': 'first'}}):
            text = context_workflow._money_prompt_json(payload, state, message)
            self.assertLess(len(text), 75000)
            ids = {row['quote_id'] for row in json.loads(text)['business_records']}
            self.assertTrue({'q1', 'q3', 'q5', 'q159'} <= ids)
        self.assertEqual(len(payload['business_records']), 160)
        with self.assertRaisesRegex(ValueError, 'WORKFLOW_PROMPT_TOO_LARGE'):
            context_workflow._money_prompt_json(payload, state, {}, limit=100)

    def test_transport_restores_large_fields_and_rejects_wrong_kind(self):
        for kind, value in [('history', [{'message_id': str(i), 'raw_text': 'x' * 5400} for i in range(16)]),
                            ('master', [{'id': str(i), 'name': 'a' * 70} for i in range(1200)]),
                            ('message', {'message_id': 'm', 'raw_text': 'b' * 80001})]:
            packed = workflow_wire.pack_workflow_field(value, kind)
            self.assertLess(len(packed), 75000)
            self.assertEqual(workflow_wire.loads_workflow_field(packed, kind), value)
            with self.assertRaisesRegex(ValueError, 'WORKFLOW_ARCHIVE_INVALID'):
                workflow_wire.loads_workflow_field(packed, 'state')

    def test_unverifiable_workflow_is_never_resumed(self):
        check = batch_checkpoint.bind_checkpoint_version
        for proof in ('A', 'B'):
            self.assertFalse(check({}, 'dify', {'workflow_id': proof}, {}, (None, None)))
            self.assertTrue(check({}, 'dify', {'workflow_id': proof}, {}, (None, proof)))
        self.assertFalse(check({}, 'repo_parser', {}, {'exec_tag': 'dify-http:x', 'workflow_id': 'A'}, (None, None)))
        self.assertTrue(check({}, 'repo_parser', {}, {'driver': 'embedded'}, (None, None)))

    def test_batch_version_atomic_across_sessions(self):
        with self.assertRaisesRegex(ValueError, 'WORKFLOW_ID_MISMATCH'):
            batch_checkpoint.BatchWorkflowVersion('A', 'B')
        fixed = batch_checkpoint.BatchWorkflowVersion('A', None)
        for actual in ('B', None):
            with self.assertRaisesRegex(ValueError, 'WORKFLOW_ID'):
                fixed.check({'workflow_id': actual})
        binding = batch_checkpoint.BatchWorkflowVersion(None, None)

        def run(actual):
            try:
                binding.check({'workflow_id': actual})
                return actual
            except ValueError:
                return None

        with ThreadPoolExecutor(max_workers=8) as pool:
            passed = [v for v in pool.map(run, ('A', 'B') * 20) if v]
        self.assertEqual(len(passed), 20)
        self.assertEqual(set(passed), {binding.workflow_id})

    def test_resume_without_published_id_needs_fresh_corresponding_proof(self):
        def slots(*versions):
            return {i: {'version': ('dify', v)} for i, v in enumerate(versions)}

        for prior, total in [(('A', 'B'), 3), (('A', 'A'), 2), (('A',), 1)]:
            saved = slots(*prior)
            self.assertEqual(batch_checkpoint.BatchWorkflowVersion(None, None).defer(saved, total), {})
            self.assertFalse(saved)
        for actual in ('A', 'B'):
            binding = batch_checkpoint.BatchWorkflowVersion(None, None)
            saved = slots('A', 'A')
            pending = binding.defer(saved, 3)
            self.assertFalse(saved)
            self.assertEqual(len(pending), 2)
            self.assertFalse(binding.confirms(pending))
            binding.check({'workflow_id': actual})
            self.assertEqual(binding.confirms(pending), actual == 'A')

    def test_conflicting_scope_rejected_before_dispatch(self):
        calls = []

        def step(message, state):
            calls.append(message['message_id'])
            return {}, '{}'

        one = dict(session_id='s', conversation_id='c', source_account_id='a', message_id='1')
        for other in (dict(one, source_account_id='b', message_id='2'), dict(one, conversation_id='d', message_id='2')):
            with SessionParallelDispatcher(step) as driver:
                with self.assertRaisesRegex(ValueError, 'SESSION_SCOPE_MISMATCH'):
                    driver.run_batch([one, other])
                self.assertEqual(calls, [])
                driver.submit(one).result()
                with self.assertRaisesRegex(ValueError, 'SESSION_SCOPE_MISMATCH'):
                    driver.submit(other)
                self.assertEqual(calls, ['1'])
                calls.clear()

    def test_additional_corpus_errors_are_distinct(self):
        def step(message, state):
            if message['message_id'].endswith('1'):
                raise RuntimeError('FAKE_UNAVAILABLE')
            return {}, '{}'
        _, stats = run_batch_corpus([(1, 'a'), (2, 'b')], step, engine_label='isolated', fuzzy_service=None)
        self.assertEqual((stats['failed_rows'], stats['unparsed_rows'], stats['quote_rows']), (1, 1, 0))

    def test_disk_business_rows_are_equivalent_after_late_account(self):
        with ExitStack() as stack:
            def rows():
                return batch_checkpoint.ReportRows(stack.enter_context(tempfile.TemporaryFile()))

            def build(factory):
                builder = SpotBusinessSheetBuilder(row_factory=factory)
                builder.deal_rows.extend([
                    {'_session_key': 's', 'deal_id': 'd1', 'deal_event': 'new', 'counted_in_deals': '是'},
                    {'_session_key': 's', 'deal_id': 'd2', 'deal_event': 'new', 'inquiry_id': 'i2', 'counted_in_deals': '是'},
                ])
                builder._latest_deal_account[('s', 'd1')] = ('account1', '', 'm3')
                builder._latest_inq[('s', 'i2')] = {'fields': {'our_account_raw': 'account2'}}
                builder.coverage_rows.extend([{'coverage_note': 'empty', 'quote_rows': 0}] * 4)
                builder._quote_hist['s']['q'] = []
                builder.finish_session('s')
                self.assertNotIn('s', builder._quote_hist)
                result = builder.finalize()
                return result['stats'], result['deal_rows'][:], list(result['coverage_rows'])

            disk = build(rows)
            self.assertEqual(disk, build(list))
            self.assertEqual([row['our_account_raw'] for row in disk[1]], ['account1', 'account2'])

    def test_old_workbook_survives_failed_write_or_verification(self):
        def incomplete(path):
            path.write_bytes(b'partial')
            raise OSError('DISK_FULL')

        def reject(path):
            self.assertEqual(path.read_bytes(), b'new')
            raise OSError('DAMAGED_REPORT')

        with tempfile.TemporaryDirectory() as td:
            dst = Path(td) / 'batch.xlsx'
            dst.write_bytes(b'previous')
            for write, error in ((incomplete, 'DISK_FULL'), (lambda p: p.write_bytes(b'new'), 'DAMAGED_REPORT')):
                with self.assertRaisesRegex(OSError, error):
                    batch_checkpoint.publish_workbook(dst, write, reject)
                self.assertEqual(dst.read_bytes(), b'previous')
                self.assertEqual(list(dst.parent.iterdir()), [dst])

    def test_occupied_workbook_uses_next_free_name(self):
        with tempfile.TemporaryDirectory() as td:
            dst = Path(td) / 'result.xlsx'
            dst.write_bytes(b'old')
            other = dst.with_name('result_v2.xlsx')
            other.write_bytes(b'keep')

            def replace(source, target):
                if target == dst:
                    raise PermissionError
                Path(source).rename(target)

            with patch('scripts.batch_checkpoint.os.replace', side_effect=replace):
                path, verified = batch_checkpoint.publish_workbook(dst, lambda p: p.write_bytes(b'new'), Path.read_bytes)
            self.assertEqual((path.name, verified, path.read_bytes()), ('result_v3.xlsx', b'new', b'new'))
            self.assertEqual((dst.read_bytes(), other.read_bytes()), (b'old', b'keep'))
