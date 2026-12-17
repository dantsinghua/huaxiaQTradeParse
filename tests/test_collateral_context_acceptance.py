"""独立券业务验收：原文金标与公开输出比对，不调用模型或真实验券接口。

慢路径的 model_stub 只验证适配器，不能当作真实模型准确率。
来源账号、会话、时间及边界变体均为测试夹具，不冒充生产采集。
"""
import copy
import hashlib
import json
from pathlib import Path
import unittest

from huaxia.context_workflow import (
    contextual_result,
    prepare_context,
    prepare_prompt,
)


ROOT = Path(__file__).resolve().parents[1]
DATASET = ROOT / 'datasets/collateral-context-20261116.jsonl'
CASES = [json.loads(line) for line in DATASET.read_text().splitlines()]
CONTRACT = json.loads((ROOT / 'schemas/contract.json').read_text())
PROTECTED_SHA256 = {
    'datasets/source-extract.json': '50142e0ad0197ee71b9a3818a247c65ebc8ea7c6f93122a3d2b766c874f9d023',
    'datasets/original_messages.jsonl': 'ab770962e1a9f16d6685dfae47a75286f72d392d10dccb1c293ab52b9ea7a2c9',
    'datasets/gold.jsonl': '701cc6d72c0eebd1160ae83680132102dc66c53fa06558f4f3c2edf1cb47641b',
    'schemas/contract.json': 'b6a6e7677fe331c197013ba8fb3526d5a8a2cd9f4629e6bf80ac8c80b2c48c00',
}


def execute_step(step, state='{}', force_model=False, proposal=None):
    prepared = prepare_context(json.dumps(step['input'], ensure_ascii=False), state,
                               images_present=step.get('images_present', False))
    if prepared['fast'] == 'yes' and not force_model:
        output = prepared
    else:
        # Deliberately fixed events; never call a live model and never score these
        # events as proof that the model independently understood the message.
        output = contextual_result(
            json.dumps(proposal if proposal is not None else step['model_stub'], ensure_ascii=False),
            prepared['message_json'], state if force_model else prepared['state_json'])
    return json.loads(output['result_json']), output['state_json']


def business_view(record):
    """Only declared business facts, excluding transport/provenance metadata."""
    keys = set(CONTRACT['request_defaults']) | set(CONTRACT['bond_group_defaults'])
    value = {k: record.get(k) for k in keys if k != 'bond_items'}
    value['kind'] = record['kind']
    value['bond_items'] = [
        {k: bond.get(k) for k in CONTRACT['bond_defaults']}
        for bond in record.get('bond_items', [])
    ]
    return value


class CollateralFixtureIntegrity(unittest.TestCase):
    def test_protected_sources_and_existing_gold_are_unchanged(self):
        for path, expected in PROTECTED_SHA256.items():
            with self.subTest(path=path):
                self.assertEqual(hashlib.sha256((ROOT / path).read_bytes()).hexdigest(), expected)

    def test_every_source_reference_matches_original_and_extract(self):
        originals = {r['case_id']: r for r in map(json.loads,
                     (ROOT / 'datasets/original_messages.jsonl').read_text().splitlines())}
        cells = {(sheet['sheet']['name'], cell['cell']): cell['value']
                 for sheet in json.loads((ROOT / 'datasets/source-extract.json').read_text())
                 for row in sheet['rows'] for cell in row['cells']}
        self.assertGreaterEqual(len(CASES), 8)
        self.assertEqual(len(CASES), len({c['case_id'] for c in CASES}))
        for case in CASES:
            for step in case['steps']:
                with self.subTest(case=case['case_id'], message=step['input']['message_id']):
                    src = step['provenance']
                    original = originals[src['original_case_id']]
                    self.assertEqual(src['source_text'], original['raw_text'])
                    self.assertEqual(src['source_text'], cells[src['source_sheet'], src['source_cell']])
                    self.assertTrue(case['independent_counterexample'])
                    self.assertFalse(step['expected']['external_validation_executed'])
                    if src['transformation'] == '原文完整保留':
                        self.assertEqual(step['input']['raw_text'], src['source_text'])
                    elif src['transformation'].startswith('只保留原文指定行'):
                        self.assertEqual(step['input']['raw_text'], '\n'.join(
                            src['source_text'].splitlines()[i] for i in src['selected_line_indices']))

    def test_expected_bond_facts_have_visible_source_text(self):
        for case in CASES:
            evidence = ''
            for step in case['steps']:
                evidence += '\n' + step['input']['raw_text']
                for item in step['expected']['collateral_results']:
                    for bond in item.get('bond_items', []):
                        with self.subTest(case=case['case_id'], bond=bond['bond_code']):
                            self.assertIn(bond['bond_code'], evidence)
                            self.assertIn(bond['bond_name_raw'], evidence)
                            if bond.get('discount_raw'):
                                self.assertIn(bond['discount_raw'], evidence)


class CollateralPublicAcceptance(unittest.TestCase):
    def assert_metadata(self, records, known_ids):
        self.assertIsInstance(records, list)
        ids = []
        for record in records:
            self.assertIsInstance(record['record_id'], str)
            self.assertTrue(record['record_id'])
            ids.append(record['record_id'])
            self.assertIsInstance(record['source_message_ids'], list)
            self.assertTrue(record['source_message_ids'])
            self.assertLessEqual(set(record['source_message_ids']), known_ids)
            self.assertEqual(record['verification_status'], 'not_executed')
            self.assertIn(record['extraction_status'], ('parsed', 'needs_review'))
            self.assertIsInstance(record['issues'], list)
            if record['extraction_status'] == 'needs_review':
                self.assertTrue(record['issues'])
        self.assertEqual(len(ids), len(set(ids)))

    def assert_items(self, actual, expected):
        self.assertEqual(len(actual), len(expected))
        for got, wanted in zip(actual, expected):
            for key, value in wanted.items():
                if key != 'bond_items':
                    self.assertEqual(got.get(key), value, key)
            self.assertEqual(len(got.get('bond_items', [])), len(wanted.get('bond_items', [])))
            for got_bond, wanted_bond in zip(got.get('bond_items', []), wanted.get('bond_items', [])):
                # Every omitted contract field is unknown; the parser may not add
                # invented rating, reason, market, approval, discount or quantity.
                for field, default in CONTRACT['bond_defaults'].items():
                    self.assertEqual(got_bond.get(field, default), wanted_bond.get(field, default), field)
            for field in ('borrower_account_raw', 'lender_account_raw', 'tenor', 'counterparty_grade_raw'):
                self.assertEqual(got.get(field), wanted.get(field), field)

    def _check_same_side_report(self, step, state_before, state_after, previous, output, expected):
        from huaxia.repo_parser.mq_format import build_repo_mq_messages

        self.assertEqual(output['collateral_results'], previous)
        self.assertEqual(json.loads(state_after)['collateral_records'], previous)
        self.assertEqual(output['processing_status'], 'needs_clarification')
        self.assertIn('COLLATERAL_SAME_SIDE_REVIEW', [issue['code'] for issue in output['issues']])
        self.assertEqual(len(output['message_items']), 1)
        report = output['message_items'][0]
        self.assertEqual(report['extraction_status'], 'needs_review')
        self.assertFalse(report.get('record_id'))
        self.assertFalse(any(bond.get('eligibility') for bond in report['bond_items']))
        self.assertEqual(build_repo_mq_messages(
            dict(output, state=json.loads(state_after)), message=step['input'],
            session_id=step['input']['conversation_id'],
        ), [])
        targets = expected['collateral_results']
        self.assertEqual(len(targets[0]['bond_items']), len(previous[0]['bond_items']))
        for item in targets[0]['bond_items']:
            self.assertEqual(report['reported_eligibility'], item['eligibility'])

        # 从相同初态交由另一侧明确答复。逐券沿用旧金标，验证授权后仍能完整落单。
        authorized = copy.deepcopy(step)
        source = authorized['input']
        source['sender_id'] = 'opposite-side-reviewer'
        self.assertNotEqual(source['sender_id'], step['input']['sender_id'])
        source['message_direction'] = 'received' if step['input']['message_direction'] == 'sent' else 'sent'
        accepted, accepted_state = execute_step(authorized, state_before)
        records = accepted['collateral_results']
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]['record_id'], previous[0]['record_id'])
        self.assertEqual(records[0]['extraction_status'], expected['extraction_status'])
        self.assertEqual(
            set(records[0]['source_message_ids']),
            set(previous[0]['source_message_ids']) | {source['message_id']},
        )
        self.assertEqual(json.loads(accepted_state)['collateral_records'], records)
        self.assert_items(records, targets)
        self.assert_items(accepted['message_items'], targets)

    def check_case(self, case):
        state = '{}'
        previous = []
        known_ids = set()
        prior_input = None
        for step in case['steps']:
            with self.subTest(message=step['input']['message_id']):
                known_ids.add(step['input']['message_id'])
                state_before = state
                public, state = execute_step(step, state)
                self.assertIn('collateral_results', public)
                records = public['collateral_results']
                self.assert_metadata(records, known_ids)
                expectation = step['expected']
                source = step['input']
                targets = expectation['collateral_results']
                same_side_report = (
                    prior_input is not None
                    and len(previous) == len(targets) == 1
                    and previous[0]['kind'] == 'COLLATERAL_REQUEST'
                    and prior_input['sender_id'] == source['sender_id']
                    and prior_input['message_direction'] == source['message_direction']
                    and not source.get('reply_to_message_id')
                    and source.get('source_text_complete') is True
                    and not any(b.get('eligibility') for b in previous[0]['bond_items'])
                    and not any(
                        value and value in source['raw_text']
                        for bond in previous[0]['bond_items']
                        for value in (bond.get('bond_code'), bond.get('bond_name_raw'))
                    )
                    and targets[0]['kind'] == 'COLLATERAL_RESULT'
                    and bool(targets[0]['bond_items'])
                    and all(b.get('eligibility') for b in targets[0]['bond_items'])
                )
                if same_side_report:
                    self._check_same_side_report(step, state_before, state, previous, public, expectation)
                elif expectation.get('preserve_prior_business_facts'):
                    # Public history may be retained, but a bare acknowledgement
                    # must not create or alter any bond/business fact.
                    self.assertEqual([business_view(x) for x in records],
                                     [business_view(x) for x in previous])
                    for before, after in zip(previous, records):
                        if before['extraction_status'] == 'needs_review':
                            self.assertEqual(after['extraction_status'], 'needs_review')
                    current = []
                else:
                    current = [r for r in records if step['input']['message_id'] in r['source_message_ids']]
                    self.assert_items(current, expectation['collateral_results'])
                    for record in current:
                        self.assertEqual(record['extraction_status'], expectation['extraction_status'])
                        self.assertLessEqual(set(expectation.get('required_context_message_ids', [])),
                                             set(record['source_message_ids']))
                # Legacy fields describe this message, and must retain its facts.
                if not same_side_report and (expectation['collateral_results'] and not expectation.get('required_context_message_ids')):
                    self.assert_items(public.get('message_items', []), expectation['collateral_results'])
                if expectation['no_repo_output']:
                    self.assertEqual(public['current_results'], [])
                    self.assertEqual(public['final_results'], [])
                    self.assertEqual(public.get('quote_results', []), [])
                if expectation['review_required'] and not current:
                    self.assertTrue(public.get('issues') or public.get('processing_status') in
                                    ('needs_review', 'needs_clarification', 'blocked'))
                previous = copy.deepcopy(records)
                prior_input = source

    def test_unique_request_reply_cannot_cross_scope_or_group_sender(self):
        source = CASES[12]
        for field, value in [('conversation_id', 'other-room'), ('source_account_id', 'other-account'),
                             ('message_time', '2026-11-17T09:01:00+08:00'), ('sender_id', 'other-peer')]:
            with self.subTest(field=field):
                request = copy.deepcopy(source['steps'][0])
                reply = copy.deepcopy(source['steps'][1])
                request['input'].update(conversation_type='group', sender_id='peer', message_direction='received')
                reply['input'].update(conversation_type='group', sender_id='peer', message_direction='received')
                _, state = execute_step(request)
                reply['input'][field] = value
                try:
                    public, _ = execute_step(reply, state)
                except ValueError as exc:
                    # Exact scope rejection is valid. Arbitrary errors are failures.
                    self.assertRegex(str(exc), r'SCOPE|CONVERSATION|ACCOUNT|BUSINESS_DATE')
                    continue
                records = public['collateral_results']
                for record in records:
                    if reply['input']['message_id'] in record['source_message_ids']:
                        self.assertFalse(any(b.get('eligibility') == '通过' for b in record.get('bond_items', [])))
                        self.assertNotIn(request['input']['message_id'], record['source_message_ids'])

    def test_negation_and_question_cannot_become_all_passed(self):
        for raw in ('券都没过', '券都过了吗？', '不是都通过', '都通过？'):
            with self.subTest(raw=raw):
                request, reply = copy.deepcopy(CASES[12]['steps'])
                _, state = execute_step(request)
                reply['input']['raw_text'] = raw
                # Deliberately hostile proposal challenges evidence checks. This
                # is an offline validator probe, not a model-generated answer.
                proposal = {'events': [{'event_type': 'collateral'}],
                            'collateral_items': copy.deepcopy(reply['expected']['collateral_results'])}
                public, _ = execute_step(reply, state, force_model=True, proposal=proposal)
                for record in public['collateral_results']:
                    self.assertFalse(any(b.get('eligibility') == '通过' for b in record.get('bond_items', [])))

    def test_model_proposal_cannot_invent_bond_code_or_approval(self):
        step = copy.deepcopy(CASES[0]['steps'][0])
        proposal = {'events': [{'event_type': 'collateral'}], 'collateral_items': [{
            'kind': 'COLLATERAL_RESULT', 'bond_items': [{
                'bond_code': '999999999', 'eligibility': '通过',
                'discount_raw': '95折', 'discount_ratio': 0.95}]}]}
        public, _ = execute_step(step, force_model=True, proposal=proposal)
        self.assert_items(public['collateral_results'], step['expected']['collateral_results'])
        self.assert_metadata(public['collateral_results'], {step['input']['message_id']})

    def test_ocr_adapter_retains_transcription_and_source_without_claiming_live_ocr(self):
        # No original image is available in the corpus. This checks only the
        # adapter after a fixed transcription, using verbatim visible B5 text.
        image_step = copy.deepcopy(CASES[7]['steps'][0])
        image_step['images_present'] = True
        prepared = prepare_context(json.dumps(image_step['input']), images_present=True)
        transcription = CASES[1]['steps'][0]['input']['raw_text']
        prompt = prepare_prompt(prepared['message_json'], prepared['state_json'],
                                ocr_output=json.dumps({'transcription': transcription}))
        output = contextual_result(json.dumps({'events': [{'event_type': 'collateral'}]}),
                                   prompt['message_json'], prepared['state_json'])
        public = json.loads(output['result_json'])
        self.assertIn('collateral_results', public)
        self.assert_items(public['collateral_results'], CASES[1]['steps'][0]['expected']['collateral_results'])
        self.assert_metadata(public['collateral_results'], {image_step['input']['message_id']})
        transcribed_message = json.loads(prompt['message_json'])
        self.assertEqual(transcribed_message['transcription'], transcription)
        self.assertEqual(transcribed_message['source_raw_text'], image_step['input']['raw_text'])


def _case_test(case):
    def run(self):
        self.check_case(case)
    run.__doc__ = case['title'] + '：' + case['independent_counterexample']
    return run


for _case in CASES:
    setattr(CollateralPublicAcceptance, 'test_' + _case['case_id'], _case_test(_case))


if __name__ == '__main__':
    unittest.main()
