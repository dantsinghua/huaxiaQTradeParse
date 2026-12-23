"""资金成交回执必须能用本轮编号和提交后的原单验证。"""
import copy
import json
import unittest

from huaxia.context_client import DifyRunError, _workflow_result
from huaxia.repo_parser.money_rows import validate_money_workflow_rows
from huaxia.tester_batch import _classify_batch_exception
from huaxia.tester_replay import WORKFLOW_RESULT_ERRORS


def contract():
    deal = {
        'inquiry_id': 'i01', 'deal_id': 'd01', 'version': 2,
        'updated_message_id': 'm2', 'source_message_id': 'm1', 'status': 'confirmed',
        'fields': {'funding_direction': '借', 'tenor': '7D', 'amount_wan': 1300, 'rate_pct': 1.49},
    }
    return {
        'schema_version': 'context-1.0', 'message_id': 'm2', 'processing_status': 'ok',
        'state': {'schema_version': 'context-1.0', 'deals': [copy.deepcopy(deal)]},
        'deal_results': [deal], 'business_rows': [{}], 'money_rows': [{}],
        'money_row_links': [{'inquiry_id': 'i01', 'deal_id': 'd01'}],
    }


def decode(result):
    output = {k: v for k, v in result.items() if k != 'state'}
    data = {'workflow_id': 'wf-test', 'outputs': {
        'result_json': json.dumps(output), 'state_json': json.dumps(result['state']),
    }}
    return _workflow_result({'message_id': 'm2'}, data, 'run-002', True)


class TurnProof(unittest.TestCase):
    def invalid(self, result):
        before = copy.deepcopy(result)
        with self.assertRaisesRegex(RuntimeError, 'MONEY_DEAL_PROOF_INVALID'):
            validate_money_workflow_rows(result)
        with self.assertRaises(DifyRunError) as exc:
            decode(result)
        self.assertEqual(str(exc.exception), 'MONEY_DEAL_PROOF_INVALID')
        self.assertEqual(exc.exception.run_id, 'run-002')
        self.assertEqual(exc.exception.workflow_id, 'wf-test')
        self.assertIn(str(exc.exception), WORKFLOW_RESULT_ERRORS)
        self.assertEqual(result, before)

    def test_changes_and_state_have_one_shared_record(self):
        for defect in ('repeated', 'missing', 'stale', 'other_id', 'event_twice', 'unannounced',
                       'wrong_type', 'bad_historical_key', 'wrong_shape'):
            with self.subTest(defect=defect):
                r = contract()
                current = r['state']['deals']
                if defect == 'repeated':
                    current.append(copy.deepcopy(current[0]))
                elif defect == 'missing':
                    current.clear()
                elif defect == 'stale':
                    current[0]['fields']['amount_wan'] = 2000
                elif defect == 'other_id':
                    current[0]['deal_id'] = 'd02'
                elif defect == 'unannounced':
                    r['deal_results'].clear()
                elif defect == 'wrong_type':
                    current[0] = None
                elif defect == 'bad_historical_key':
                    current.append(dict(inquiry_id=['i02'], deal_id='d03', updated_message_id='m1'))
                elif defect == 'wrong_shape':
                    r['deal_results'] = {}
                else:
                    r['deal_results'].append(copy.deepcopy(current[0]))
                self.invalid(r)

    def test_agreeing_but_incomplete_payload_does_not_authorize_a_deal(self):
        for key, bad in [('version', None), ('version', True), ('version', 0),
                         ('updated_message_id', 'm1'), ('deal_id', ''), ('inquiry_id', []),
                         ('fields', {}), ('fields', None), ('status', 'pending'),
                         ('amount_wan', None), ('tenor', ''), ('rate_pct', None),
                         ('funding_direction', None), ('amount_wan', []), ('rate_pct', True),
                         ('tenor', ' '), ('rate_pct', float('inf'))]:
            with self.subTest(key=key, value=bad):
                r = contract()
                deal = r['deal_results'][0]
                (deal if key in deal else deal['fields'])[key] = bad
                r['state']['deals'] = [copy.deepcopy(deal)]
                self.invalid(r)

    def test_verified_changes_and_unrelated_history_still_pass(self):
        for status in ('confirmed', 'withdrawn', 'cancelled'):
            r = contract()
            d = r['deal_results'][0]
            d['status'] = status
            if status != 'confirmed':
                d['fields'] = {}
            r['state']['deals'][0] = copy.deepcopy(d)
            validate_money_workflow_rows(r)
            self.assertEqual(decode(r), r)
        r = contract()
        r['deal_results'] = []
        r['state']['deals'][0]['updated_message_id'] = 'm1'
        validate_money_workflow_rows(r)
        self.assertEqual(decode(r), r)
        r['state']['deals'][0]['updated_message_id'] = 'm2'
        r.update(processing_status='duplicate', money_rows=[], money_row_links=[], business_rows=[])
        validate_money_workflow_rows(r)
        self.assertEqual(decode(r), r)

    def test_spot_is_not_subject_to_funding_shape(self):
        r = contract()
        r['state']['schema_version'] = r['schema_version'] = 'spot-bond-context-1.0'
        del r['money_rows'], r['money_row_links']
        del r['state']['deals'][0]['fields']['funding_direction']
        self.assertEqual(decode(r), r)

    def test_failure_is_explained_on_the_batch_page_without_echoing_payloads(self):
        for exc in (DifyRunError('MONEY_DEAL_PROOF_INVALID', 'run-02'), ValueError('MONEY_DEAL_PROOF_INVALID')):
            exc.output_field = 'untrusted-raw'
            report = _classify_batch_exception(exc)
            self.assertEqual(report[3], 'money_deal_proof_invalid')
            self.assertIn('成交回执', report[4])
            self.assertNotIn('untrusted', report[4])

    def test_blocked_repeat_is_an_observation_not_a_new_commit(self):
        r = contract()
        r['state'].update(seen_message_ids=['m2', 'm3'], last_message_id='m3')
        r.update(processing_status='needs_clarification', message_analysis={
            'money_effect_blocked': True, 'observation_only': True,
        })
        self.invalid(r)
        r['deal_results'].clear()
        original = copy.deepcopy(r)
        validate_money_workflow_rows(r)
        self.assertEqual(decode(r), original)
        self.assertEqual(r, original)
        r['state']['seen_message_ids'] = ['m3']
        self.invalid(r)
