"""可复验的状态传递、身份核对与长会话引用测试。只使用合成输入。"""
import copy
import json
import unittest
from unittest.mock import Mock

from huaxia import context_workflow as money
from huaxia.context_client import DifyContextClient, DifyRunError
from huaxia.spot_bond_context import initial_spot_state, process_spot_message
from huaxia.workflow_wire import (
    loads_workflow_object, pack_workflow_object, restore_workflow_object, workflow_state_input,
)


def message(i, text, **values):
    return dict(message_id=f'm{i}', conversation_id='qa', source_account_id='src', sender_id='s',
                message_time='2026-12-18T09:00:00+08:00', conversation_type='private',
                message_direction='received', content_type='text', raw_text=text, **values)


class WorkflowStateTests(unittest.TestCase):
    def test_all_open_inquiries_and_quotes_still_refer_to_the_first_turn(self):
        for kind, prefix in [('inquiries', '新询价 借7D '), ('quotes', '另开一笔出7D ')]:
            with self.subTest(kind=kind):
                wire = '{}'
                for i in range(1, 68):
                    m = message(i, f'{prefix}{1000 + 100*i}万')
                    reply = money.prepare_context(json.dumps(m), wire)
                    self.assertEqual(reply['processing_status'], 'ok')
                    self.assertLess(max(map(len, reply.values())), 75000)
                    wire = reply['state_json']
                    state = loads_workflow_object(wire, 'state')
                    self.assertEqual(len(state[kind]), i)
                    self.assertIn('m1', state['message_quote_links'])
                edit = message(68, '金额改为4000万', reply_to_message_id='m1')
                changed = money.prepare_context(json.dumps(edit), wire)
                after = loads_workflow_object(changed['state_json'], 'state')[kind]
                self.assertEqual(len(after), 67)
                self.assertEqual(after[0]['fields']['amount_wan'], 4000)
                self.assertEqual(after[0]['updated_message_id'], 'm68')
                self.assertEqual(after[1:], state[kind][1:])

    def test_40_quotes_keep_all_identifiers_in_both_json_views(self):
        text = '\n'.join(f'借{i}D {900 + 100*i}万 1.5%' for i in range(1, 41))
        reply = money.prepare_context(json.dumps(message(1, text)))
        self.assertLess(max(map(len, reply.values())), 75000)
        full = loads_workflow_object(reply['result_json'], 'result')
        state = loads_workflow_object(reply['state_json'], 'state')
        ids = {q['quote_id'] for q in state['quotes']}
        self.assertEqual(len(ids), 40)
        self.assertEqual({q['entity_id'] for q in full['business_records']}, ids)
        self.assertEqual({q['quote_id'] for q in json.loads(reply['quote_results_json'])}, ids)
        self.assertEqual(len(json.loads(reply['business_records_json'])), 40)
        self.assertEqual(len(json.loads(reply['result_json'])['business_records']), 40)

    def test_quote_withdrawal_only_changes_the_referenced_active_quote(self):
        original = initial_spot_state(message(1, ''))
        for i in (1, 2):
            original['quotes'].append(dict(quote_id=f'sq-{i}', status='active', version=1,
                                           source_message_id=f'm{i}', source_message_ids=[f'm{i}'],
                                           fields=dict(bond_code=str(240010 + i), yield_pct=1.5)))
            original['message_quote_links'][f'm{i}'] = [f'sq-{i}']
        for verb in ('撤销报价', '报价撤销', '取消这笔报价', '不要撤销报价', '撤销报价吗？'):
            with self.subTest(negated=verb.startswith('不要'), question='？' in verb):
                m = message(3, verb, target_quote_id='sq-1')
                out = process_spot_message(m, original)
                new = {q['quote_id']: q['status'] for q in out['state']['quotes']}
                self.assertEqual(new['sq-2'], 'active')
                self.assertEqual(new['sq-1'], 'active' if verb.startswith('不要') or '？' in verb else 'cancelled')
        self.assertEqual(original['quotes'][0]['status'], 'active')

    def test_historical_link_survives_seen_window_and_replay(self):
        m = message(1, 'QA')
        state = initial_spot_state(m)
        state['seen_message_ids'] = [f'm{i}' for i in range(2, 153)]
        state['message_quote_links']['m1'] = ['sq-1']
        state['quotes'].append(dict(quote_id='sq-1', version=1, status='active',
                                    fields=dict(bond_code='240001'), source_message_id='m1'))
        output = process_spot_message(m, state)
        self.assertEqual(output['state']['version'], state['version'])
        self.assertIn('DUPLICATE_IGNORED', output['message_intents'])

    def test_large_input_roundtrip_never_transmits_the_private_ledger(self):
        state = dict(conversation_id='qa', inquiries=[
            dict(inquiry_id=str(i), status='draft', history=[dict(detail='z' * 1500)]) for i in range(750)
        ], quotes=[], _repo_mq_ledger={'private': True})
        packed = workflow_state_input(state)
        self.assertLessEqual(len(packed), 1_000_000)
        self.assertIn('_repo_mq_ledger', state)
        expected = {k: v for k, v in state.items() if k != '_repo_mq_ledger'}
        self.assertTrue(loads_workflow_object(packed, 'state') == expected)

    def test_invalid_archive_and_mixed_identity_cannot_commit_state(self):
        state = dict(conversation_id='qa', inquiries=[dict(inquiry_id='i', history=['x' * 32000])], quotes=[])
        saved = copy.deepcopy(state)
        wire = json.loads(pack_workflow_object(state, 'state', 5000))
        self.assertEqual(restore_workflow_object(wire, 'state'), saved)
        for bad in (dict(wire, conversation_id='changed'), dict(wire, _hx_archive_v1='bad')):
            with self.assertRaisesRegex(ValueError, 'WORKFLOW_ARCHIVE_INVALID'):
                restore_workflow_object(bad, 'state')
        with self.assertRaisesRegex(ValueError, 'WORKFLOW_STATE_TOO_LARGE'):
            pack_workflow_object(state, 'state', 10)
        self.assertEqual(state, saved)
        client = DifyContextClient('http://localhost', api_key='unused')
        self.addCleanup(client.close)
        for location, key in [('result', 'message_id'), ('result', 'conversation_id'), ('state', 'conversation_id'),
                              ('state', 'source_account_id')]:
            output = {'result_json': '{}', 'state_json': '{}'}
            output[location + '_json'] = json.dumps({key: 'other'})
            client._request = Mock(return_value={'data': {'id': 'r', 'status': 'succeeded', 'outputs': output}})
            with self.assertRaisesRegex(DifyRunError, 'WORKFLOW_IDENTITY_MISMATCH'):
                client.parse(message(1, 'QA'))
            self.assertEqual(client._request.call_count, 1)
