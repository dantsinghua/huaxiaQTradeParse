"""Consolidated core, collateral, source-evidence, matching, and model-output regressions (merged from 5 micro files; all assertions preserved)."""
import json
import tempfile
import unittest

from huaxia.context_collateral import cc_validator
from huaxia.context_engine import _amounts, _rates
from huaxia.context_workflow import contextual_result, prepare_context
from huaxia.entity_resolution import match_item_entities, resolve_entity
from huaxia.guard import parse_model_json, validate
from huaxia.master_data import MasterData
from huaxia.pipeline import prepare
from tests.test_source_evidence_acceptance import quote


class CollateralGuards(unittest.TestCase):
    @staticmethod
    def _msg(mid, text, sender='local', direction='sent'):
        return dict(message_id=mid, raw_text=text, source_account_id='local', conversation_id='room',
                    conversation_type='group', sender_id=sender, message_direction=direction,
                    message_time='2026-11-16T09:00:00+08:00')

    @staticmethod
    def _run(m, state='{}'):
        p = prepare_context(json.dumps(m), state)
        if p['fast'] != 'yes':
            p = contextual_result('{"events":[{"event_type":"collateral"}]}', p['message_json'], p['state_json'])
        return json.loads(p['result_json']), p['state_json']

    def test_first_group_respondent_is_bound(self):
        from huaxia.repo_parser.mq_format import build_repo_mq_messages

        request = self._msg('request', '对券\n240205.IB 24国开05')
        first_reply = self._msg('b', '240205.IB 24国开05 通过 95折', 'B', 'received')
        third_party = self._msg('c', '240205.IB 24国开05 不通过', 'C', 'received')
        result, state = self._run(request)
        original = result['collateral_results']
        self.assertEqual(len(original), 1)
        self.assertIsNone(original[0]['counterparty_sender_id'])

        # 群内仅凭首位发言者和券码不能确认授权。保留本轮待核事实，原请求不变。
        pending, pending_state = self._run(first_reply, state)
        self.assertEqual(pending['processing_status'], 'needs_clarification')
        self.assertTrue(pending['issues'])
        self.assertEqual(json.loads(pending_state)['collateral_records'], original)
        self.assertEqual(pending['collateral_results'][0], original[0])
        self.assertTrue(pending['message_items'])
        self.assertEqual(build_repo_mq_messages(
            dict(pending, state=json.loads(pending_state)), message=first_reply,
            session_id=request['conversation_id'],
        ), [])
        for item in pending['message_items']:
            self.assertEqual(item['extraction_status'], 'needs_review')
            self.assertFalse(item.get('record_id'))
            self.assertFalse(any(bond.get('eligibility') for bond in item['bond_items']))

        # 同一答复明确引用请求后，可将独立、唯一的券单与发言人绑定。
        referenced = dict(first_reply, reply_to_message_id=request['message_id'])
        confirmed, bound_state = self._run(referenced, state)
        bound = confirmed['collateral_results']
        self.assertEqual(len(bound), 1)
        self.assertEqual(bound[0]['record_id'], original[0]['record_id'])
        self.assertEqual(bound[0]['counterparty_sender_id'], first_reply['sender_id'])
        self.assertEqual(bound[0]['bond_items'][0]['eligibility'], '通过')
        self.assertEqual(json.loads(bound_state)['collateral_records'], bound)

        # 其他群成员的相反结论只能另列为待核，先前结论及其版本保持不变。
        other, next_state = self._run(third_party, bound_state)
        self.assertEqual(len(other['collateral_results']), 2)
        self.assertEqual(other['collateral_results'][0], bound[0])
        self.assertEqual(other['collateral_results'][0]['bond_items'][0]['eligibility'], '通过')
        self.assertEqual(other['collateral_results'][1]['extraction_status'], 'needs_review')
        self.assertEqual(other['processing_status'], 'needs_clarification')
        self.assertEqual(json.loads(next_state)['collateral_records'], bound)
        self.assertEqual(build_repo_mq_messages(
            dict(other, state=json.loads(next_state)), message=third_party,
            session_id=request['conversation_id'],
        ), [])

    def test_other_market_does_not_update_requested_bond(self):
        _, s = self._run(self._msg('request', '对券\n123456.SH 24示例债'))
        r, _ = self._run(self._msg('response', '123456.SZ 24另一债 通过', 'B', 'received'), s)
        self.assertEqual(len(r['collateral_results']), 2)
        self.assertEqual(r['collateral_results'][0]['kind'], 'COLLATERAL_REQUEST')

    def test_model_cannot_calculate_unstated_discounted_amount(self):
        m = self._msg('amount', '240205.IB 24国开05 面额1000万 95折')
        items = [{'kind': 'COLLATERAL_RESULT', 'bond_items': [
            {'bond_code': '240205', 'bond_name_raw': '24国开05', 'market': 'IB',
             'face_amount_wan': 1000, 'discount_raw': '95折', 'discount_ratio': 0.95, 'discounted_amount_wan': 950}
        ]}]
        values, errors = cc_validator(items, m)
        self.assertIsNone(values)
        self.assertTrue(errors)


class SourceReviewRegressions(unittest.TestCase):
    def test_invented_condition_is_blocked(self):
        text = '出隔夜3000万1.5% 押存单'
        result = validate(quote(text, pricing_conditions=[{'amount_lt_wan': 8000, 'rate_pct': 9.9, 'add_bp': 50, 'collateral_types': ['信用债']}]), 'm', text, 'sent')
        self.assertEqual(result['processing_status'], 'parse_error')

    def test_rate_label_is_not_interest_bond_keyword(self):
        text = '出隔夜3000万，利率1.5%'
        r = validate(quote(text, collateral_types=['利率债']), 'm', text, 'sent')
        self.assertEqual(r['processing_status'], 'parse_error')

    def test_coupon_connector_is_excluded(self):
        text = '甲户出隔夜3000万，票息为2.5%'
        self.assertNotIn(2.5, _rates(text))
        self.assertEqual(validate(quote(text, rate_pct=2.5), 'm', text, 'sent')['processing_status'], 'parse_error')

    def test_segmented_phone_cannot_be_principal(self):
        text = '甲户出隔夜，电话010-12345678，利率1.5%'
        self.assertNotIn(12345678, _amounts(text))
        self.assertEqual(validate(quote(text, amount_wan=12345678), 'm', text, 'sent')['processing_status'], 'parse_error')


class ProductionReviewRegressions(unittest.TestCase):
    def test_disabled_top_level_state_survives_store_roundtrip(self):
        for patch in [{'active': False}, {'status': 'disabled'}]:
            with self.subTest(patch=patch), tempfile.TemporaryDirectory() as tmp:
                db = MasterData(tmp + '/m.sqlite')
                try:
                    base = {'entity_id': 'a', 'entity_type': 'account', 'name': '青林3号'}
                    db.upsert_many([base], True)
                    db.upsert_many([dict(base, **patch)], True)
                    self.assertEqual(db.snapshot()['records'][0]['version'], 2)
                    self.assertNotEqual(resolve_entity('青林3号', 'account', db.snapshot())['match_status'], 'matched')
                    with self.assertRaisesRegex(ValueError, 'ENTITY_NOT_ACTIVE'):
                        db.propose_alias('a', '新别名', 'maker', 'm1')
                finally:
                    db.close()

    def test_counterparty_institution_conflict_cannot_be_matched(self):
        records = [
            {'entity_id': 'org-c', 'entity_type': 'institution', 'name': '丙方机构', 'reviewed': True},
            {'entity_id': 'acct-b', 'entity_type': 'account', 'name': '乙方户', 'reviewed': True, 'metadata': {'institution_id': 'org-b'}},
        ]
        matches, _ = match_item_entities([{'counterparty_institution_raw': '丙方机构', 'counterparty_account_raw': '乙方户'}], records)
        account = next(m for m in matches if m['field'] == 'counterparty_account_raw')
        self.assertNotEqual(account['match_status'], 'matched')
        self.assertIsNone(account['entity_id'])

    def test_invalid_master_is_invalid_even_when_no_entity_name_present(self):
        m = dict(message_id='m', raw_text='3000万 7D', source_account_id='a', conversation_id='c',
                 sender_id='a', message_direction='sent', message_time='2026-11-24T09:00:00+08:00')
        out = prepare_context(json.dumps(m), master_data_json=json.dumps({'records': [None], 'version': 'broken'}))
        r = json.loads(out['result_json'])
        self.assertEqual(r['master_data_status'], 'invalid')
        self.assertEqual(r['entity_resolution_status'], 'needs_clarification')
        self.assertFalse(r['release_decision']['business_checks_passed'])


class PipelineRulesTests(unittest.TestCase):
    def parse(self, text, direction='received'):
        result = prepare('unseen', text, 'text', direction)
        return result, json.loads(result['result_json']) if result['fast'] == 'yes' else None

    def test_unseen_mixed_implicit_units_are_out_of_scope(self):
        _, out = self.parse('出隔夜 4500+2+7亿 1.8%')
        self.assertEqual(out['processing_status'], 'unsupported')

    def test_explicit_parts_are_not_unsupported(self):
        _, out = self.parse('出7D 1.2e+0.6e 1.73%')
        self.assertEqual(out['items'][0]['amount_parts_wan'], [12000, 6000])

    def test_unseen_compound_quote_and_request(self):
        _, out = self.parse('出14D 4300万 1.76%。麻烦帮我对券。')
        self.assertEqual(out['intents'], ['REPO_QUOTE', 'COLLATERAL_REQUEST'])
        self.assertEqual(out['items'][0]['amount_wan'], 4300)
        self.assertEqual(out['items'][0]['huaxia_repo_direction'], '正回购')

    def test_no_value_banter_is_chat(self):
        _, out = self.parse('辛苦你啦，等会儿再聊～')
        self.assertEqual(out['intents'], ['CHAT'])

    def test_unknown_financial_entity_not_filtered_as_chatter(self):
        out, parsed = self.parse('华夏某某基金账户')
        self.assertEqual(out['fast'], 'no')
        self.assertIsNone(parsed)

    def test_unknown_extra_clause_not_dropped(self):
        out, _ = self.parse('出7D 2300万 1.6%；另按未说明的新条款交收')
        self.assertEqual(out['fast'], 'no')


class LiveModelOutputTests(unittest.TestCase):
    def test_dify015_reasoning_wrapper_removed(self):
        raw = '<details style="color:gray" open> <summary> Thinking... </summary>reasoning</details>{"intents":["CHAT"],"items":[]}'
        self.assertEqual(parse_model_json(raw), {'intents': ['CHAT'], 'items': []})

    def test_details_inside_json_preserved(self):
        raw = '{"evidence_text":"<details>example</details>"}'
        self.assertEqual(parse_model_json(raw)['evidence_text'], '<details>example</details>')

    def test_incomplete_wrapper_is_not_silently_accepted(self):
        with self.assertRaises(ValueError):
            parse_model_json('<details><summary> Thinking... </summary>{"items":[]}')

    def test_short_collect_funds_direction_evidence(self):
        text = '收  整量国股隔夜'
        output = {'intents': ['REPO_QUOTE'], 'items': [{'kind': 'REPO_QUOTE', 'evidence_text': text, 'funding_direction': '借', 'direction_evidence': '收', 'tenor': '1D'}]}
        result = validate(output, 'case', text, 'received')
        self.assertEqual(result['processing_status'], 'success')
        self.assertEqual(result['items'][0]['huaxia_repo_direction'], '逆回购')


if __name__ == '__main__':
    unittest.main()
