"""Consolidated amendment domain regressions (merged from 3 micro regression modules; all assertions preserved)."""
import json
from pathlib import Path
import unittest

from huaxia.context_amendments import am_intent
from huaxia.context_engine import apply_events
from huaxia.context_workflow import contextual_result, prepare_context


class AmendmentIntentDisambiguation(unittest.TestCase):
    @staticmethod
    def _m(mid, text):
        return dict(message_id=mid, raw_text=text, source_account_id='a', conversation_id='c',
                    sender_id='a', message_direction='sent', message_time='2026-11-25T09:00:00+08:00')

    def test_negated_repeated_increase_is_not_applied(self):
        a = prepare_context(json.dumps(self._m('a', '出3D1.18亿1.29%')))
        b = prepare_context(json.dumps(dict(self._m('b', '这笔不要再增加0.03e本金，价格先不变'), reply_to_message_id='a')), a['state_json'])
        r = json.loads(b['result_json'])
        self.assertEqual(r['business_records'][0]['fields']['amount_wan'], 11800)
        self.assertFalse(any(p['applied_to_candidate'] for p in r['amendment_results']))

    def test_price_negation_does_not_swallow_principal_change(self):
        a = prepare_context(json.dumps(self._m('a', '出3D1.18亿1.29%')))
        b = prepare_context(json.dumps(dict(self._m('b', '这笔增加0.03e本金但价格不要改'), reply_to_message_id='a')), a['state_json'])
        r = json.loads(b['result_json'])
        f = r['amendment_results'][0]['candidate_fields']
        self.assertEqual(f['amount_wan'], 12100)
        self.assertEqual(f['rate_pct'], 1.29)
        self.assertEqual(r['processing_status'], 'needs_clarification')

    def test_negative_name_constraint_is_not_modification_request(self):
        self.assertIsNone(am_intent(self._m('x', '我方户名甲户，借入8100万7天1.45%；双方名称暂时不要改。')))

    def test_unit_conversion_explanation_is_not_modification(self):
        self.assertIsNone(am_intent(self._m('x', '甲户借0.24kw，换成万元就是240万，期限2天，利率1.24%。')))

    def test_amount_unit_can_be_followed_by_principal_noun(self):
        a = prepare_context(json.dumps(self._m('a', '出3D1.18亿1.29%')))
        b = prepare_context(json.dumps(dict(self._m('b', '这笔增加0.03e本金，价格先不变'), reply_to_message_id='a')), a['state_json'])
        r = json.loads(b['result_json'])
        self.assertEqual(r['amendment_results'][0]['candidate_fields']['amount_wan'], 12100)
        self.assertEqual(r['processing_status'], 'needs_clarification')

    def test_amount_change_does_not_also_become_rate_change(self):
        a = prepare_context(json.dumps(self._m('a', '出3D1亿1.29%')))
        b = prepare_context(json.dumps(dict(self._m('b', '这笔改成1.2亿元'), reply_to_message_id='a')), a['state_json'])
        r = json.loads(b['result_json'])
        f = r['amendment_results'][0]['candidate_fields']
        self.assertEqual(f['amount_wan'], 12000)
        self.assertEqual(f['rate_pct'], 1.29)


class AmendmentIntegration(unittest.TestCase):
    @staticmethod
    def _m(mid, text, **extra):
        return dict(message_id=mid, source_account_id='local', conversation_id='integration',
                    sender_id='local', message_direction='sent', message_time='2026-11-17T09:00:00+08:00',
                    raw_text=text, **extra)

    def quote(self):
        x = prepare_context(json.dumps(self._m('q', '出7D 1.11亿 1.54%')))
        return json.loads(x['state_json'])

    def test_inquiry_delta_unique_target_applies_directly(self):
        """M4（2026-12-11）：明确、带数值、目标唯一的修改直接生效并保留审计；目标不唯一时仍需复核。

        增量修改（“我加300w”）直接生效——业务已确认 2026-12-11。
        原名 test_inquiry_delta_updates_public_fields_but_never_final。
        """
        # 2026-12-11 口径 M4：明确、带数值、目标唯一的修改直接生效（保留审计）。
        # 旧断言“修改后一律 needs_clarification、永不进 final”按 M4 作废；目标不唯一时仍需复核（见下半段）。
        first = self._m('loan', '甲产品出7D 1.11亿 1.54%')
        s = apply_events(first, None, [{'event_type': 'open', 'fields': {'our_account_raw': '甲产品', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 11100, 'rate_pct': 1.54}}])['state']
        out = prepare_context(json.dumps(self._m('delta', '我加300w')), json.dumps(s))
        r = json.loads(out['result_json'])
        # 增量修改直接生效：业务已确认 2026-12-11
        self.assertEqual(r['current_results'][0]['fields']['amount_wan'], 11400)
        self.assertEqual(r['current_results'][0]['status'], 'confirmed')
        self.assertEqual(r['processing_status'], 'ok')
        self.assertEqual([x['fields']['amount_wan'] for x in r['final_results']], [11400])
        qid = r['current_results'][0]['quote_id']
        self.assertEqual(qid, r['amendment_results'][0]['quote_id'])
        # 审计保留：amendment_results 记录本次修改，标明已直接生效、无需复核
        self.assertEqual(r['amendment_results'][0]['processing_status'], 'applied')
        self.assertIs(r['amendment_results'][0].get('review_required'), False)
        self.assertEqual(r['amendment_results'][0]['operations'][0]['field'], 'amount_wan')
        ack = prepare_context(json.dumps(self._m('ack', '好')), out['state_json'])
        a = json.loads(ack['result_json'])
        self.assertEqual(a['current_results'][0]['fields']['amount_wan'], 11400)
        self.assertEqual([x['fields']['amount_wan'] for x in a['final_results']], [11400])
        # 目标不唯一（两张在谈询价、未点名/未引用）：不生效、不进 final，仍需复核
        s2 = apply_events(self._m('loan2', '乙产品出14D 5000万 1.6%'), s, [{'event_type': 'open', 'fields': {'our_account_raw': '乙产品', 'funding_direction': '出', 'tenor': '14D', 'amount_wan': 5000, 'rate_pct': 1.6}}])['state']
        amb = json.loads(prepare_context(json.dumps(self._m('delta2', '我加300w')), json.dumps(s2))['result_json'])
        self.assertEqual(amb['processing_status'], 'needs_clarification')
        self.assertEqual(amb['final_results'], [])
        self.assertEqual(sorted(x['fields']['amount_wan'] for x in amb['current_results']), [5000, 11100])
        self.assertFalse(amb['amendment_results'][0]['applied_to_candidate'])
        self.assertIn('TARGET_AMBIGUOUS', amb['amendment_results'][0]['issues'])

    def test_collateral_discount_change_does_not_change_principal_or_repo_rate(self):
        out = prepare_context(json.dumps(self._m('discount', '032380941折扣改成90', reply_to_message_id='q')), json.dumps(self.quote()))
        r = json.loads(out['result_json'])
        f = r['amendment_results'][0]['candidate_fields']
        self.assertEqual(f['amount_wan'], 11100)
        self.assertEqual(f['rate_pct'], 1.54)
        self.assertEqual(f['collateral_conditions']['discount_ratio'], 0.9)
        self.assertEqual(f['collateral_conditions']['bond_code'], '032380941')
        self.assertEqual(r['processing_status'], 'needs_clarification')

    def test_rate_integer_label_is_not_amount(self):
        out = prepare_context(json.dumps(self._m('rate', '利率改为2', reply_to_message_id='q')), json.dumps(self.quote()))
        r = json.loads(out['result_json'])
        f = r['amendment_results'][0]['candidate_fields']
        self.assertEqual(f['amount_wan'], 11100)
        self.assertEqual(f['rate_pct'], 2)

    def test_duplicate_id_changed_body_does_not_apply_or_return_stale_success(self):
        out = prepare_context(json.dumps(self._m('delta', '+100w', reply_to_message_id='q')), json.dumps(self.quote()))
        changed = prepare_context(json.dumps(self._m('delta', '+900w', reply_to_message_id='q')), out['state_json'])
        r = json.loads(changed['result_json'])
        self.assertEqual(r['business_records'][0]['fields']['amount_wan'], 11200)
        self.assertEqual(r['message_analysis']['target_resolution'], 'MESSAGE_ID_CONTENT_CONFLICT')
        self.assertEqual(r['processing_status'], 'needs_clarification')

    def test_model_update_with_grounded_value_applies_directly(self):
        """M4（2026-12-11）：模型给出的修改与词法修改同一口径——数值在原文里、目标唯一时直接生效；
        数值不在原文时仍需复核。原名 test_normal_model_update_also_requires_review。
        """
        first = self._m('loan', '甲产品出7D 1亿 1.5%')
        s = apply_events(first, None, [{'event_type': 'open', 'fields': {'our_account_raw': '甲产品', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 10000, 'rate_pct': 1.5}}])['state']
        seeded = prepare_context(json.dumps(self._m('ack', '好')), json.dumps(s))
        s = json.loads(seeded['state_json'])
        iid = s['inquiries'][0]['inquiry_id']
        msg = self._m('newterms', '金额1.2亿')
        result = contextual_result({'events': [{'event_type': 'update', 'target_id': iid, 'fields': {'amount_wan': 12000}}]}, json.dumps(msg), json.dumps(s))
        r = json.loads(result['result_json'])
        # 2026-12-11 口径 M4：模型给出的修改与词法修改同一口径——数值在原文里明示、目标唯一时直接生效。
        # 旧断言“模型修改也一律复核”按 M4 作废；“与词法修改同一策略”的语义保留（数值不在原文时仍需复核，见下）。
        self.assertEqual(r['processing_status'], 'ok')
        self.assertEqual(r['current_results'][0]['fields']['amount_wan'], 12000)
        self.assertEqual(r['current_results'][0]['status'], 'confirmed')
        self.assertEqual([x['fields']['amount_wan'] for x in r['final_results']], [12000])
        upd = [c for c in r['changes'] if c.get('event_type') == 'update']
        self.assertEqual(upd[0]['revision']['changed_fields']['amount_wan'], {'old': 10000, 'new': 12000})
        # 模型给出原文没有的数值：不得直接生效
        vague = json.loads(contextual_result({'events': [{'event_type': 'update', 'target_id': iid, 'fields': {'amount_wan': 12000}}]},
                                             json.dumps(self._m('newterms2', '那就按新的来')), json.dumps(s))['result_json'])
        self.assertEqual(vague['processing_status'], 'needs_clarification')
        self.assertEqual(vague['current_results'][0]['fields']['amount_wan'], 10000)
        self.assertEqual(vague['final_results'], [])

    def test_embedded_dsl_pre_node_has_identical_result_and_declared_outputs(self):
        import yaml
        doc = yaml.safe_load((Path(__file__).parents[1] / 'dify/huaxia-context.yml').read_text())
        pre = next(n['data'] for n in doc['workflow']['graph']['nodes'] if n['id'] == 'pre')
        ns = {}
        exec(compile(pre['code'], '<dify-pre>', 'exec'), ns)
        one = ns['main'](json.dumps(self._m('q', '出7D 1亿 1.5%')))
        two = ns['main'](json.dumps(self._m('delta', '+100w', reply_to_message_id='q')), one['state_json'])
        self.assertEqual(set(two), set(pre['outputs']))
        r = json.loads(two['result_json'])
        self.assertEqual(r['amendment_results'][0]['candidate_fields']['amount_wan'], 10100)
        self.assertEqual(json.loads(two['amendment_results_json']), r['amendment_results'])
        self.assertEqual(json.loads(two['business_records_json']), r['business_records'])

    def test_context_after_many_messages_keeps_reference_evidence(self):
        s = self.quote()
        x = prepare_context(json.dumps(self._m('reminder', '提醒张三处理', reply_to_message_id='q')), json.dumps(s))
        for i in range(35):
            x = prepare_context(json.dumps(self._m('chat' + str(i), '好')), x['state_json'])
        y = prepare_context(json.dumps(self._m('delta', '+100w', reply_to_message_id='reminder')), x['state_json'])
        r = json.loads(y['result_json'])
        self.assertEqual(r['amendment_results'][0]['candidate_fields']['amount_wan'], 11200)


class AmendmentReviewRegressions(unittest.TestCase):
    @staticmethod
    def _m(mid, text, **extra):
        return dict(message_id=mid, raw_text=text, source_account_id='a', conversation_id='c',
                    sender_id='a', message_direction='sent', message_time='2026-11-17T10:00:00+08:00', **extra)

    def seed(self, text='出7D 1亿 1.5%'):
        return prepare_context(json.dumps(self._m('q', text)))

    def test_conditional_bp_never_changes_base_rate(self):
        x = prepare_context(json.dumps(self._m('condition', '小于5000万加2bp')), self.seed()['state_json'])
        r = json.loads(x['result_json'])
        self.assertEqual(r['business_records'][0]['fields']['rate_pct'], 1.5)
        rule = r['business_records'][0]['fields']['pricing_conditions'][0]
        self.assertEqual(rule['effective_rate_pct'], 1.52)
        self.assertEqual(rule['amount_lt_wan'], 5000)

    def test_negated_amount_and_discount_delta_never_change_principal(self):
        for text in ['不加100w', '不要加100w', '折扣减5']:
            with self.subTest(text=text):
                x = prepare_context(json.dumps(self._m('change', text, reply_to_message_id='q')), self.seed()['state_json'])
                r = json.loads(x['result_json'])
                self.assertEqual(r['business_records'][0]['fields']['amount_wan'], 10000)

    def test_id_conflict_after_window_never_overwrites_original(self):
        x = self.seed()
        for i in range(201):
            x = prepare_context(json.dumps(self._m('ack' + str(i), '好')), x['state_json'])
        y = prepare_context(json.dumps(self._m('q', '出7D 9亿 9.5%')), x['state_json'])
        r = json.loads(y['result_json'])
        self.assertEqual(r['processing_status'], 'needs_clarification')
        self.assertEqual(r['business_records'][0]['fields']['amount_wan'], 10000)
        self.assertEqual(len({q['quote_id'] for q in r['quote_results']}), len(r['quote_results']))

    def test_empty_list_reference_is_not_no_reference(self):
        x = prepare_context(json.dumps(self._m('change', '+100w', reply_reference=[])), self.seed()['state_json'])
        r = json.loads(x['result_json'])
        self.assertEqual(r['processing_status'], 'needs_clarification')
        self.assertIsNone(r['message_analysis']['target_quote_id'])
        self.assertEqual(r['business_records'][0]['fields']['amount_wan'], 10000)

    def amended_inquiry(self):
        x = self.seed('7天3000万，出不？')
        return prepare_context(json.dumps(self._m('change', '+100w', reply_to_message_id='q')), x['state_json'])

    def test_pending_review_does_not_resurrect_cancelled_inquiry(self):
        x = self.amended_inquiry()
        s = json.loads(x['state_json'])
        iid = s['inquiries'][0]['inquiry_id']
        y = contextual_result({'events': [{'event_type': 'cancel', 'target_id': iid}]}, json.dumps(self._m('cancel', '取消')), x['state_json'])
        r = json.loads(y['result_json'])
        self.assertEqual(r['current_results'][0]['status'], 'cancelled')
        self.assertFalse(r['business_records'][0]['active'])

    def test_direction_change_recomputes_repo_direction(self):
        x = self.amended_inquiry()
        s = json.loads(x['state_json'])
        iid = s['inquiries'][0]['inquiry_id']
        y = contextual_result({'events': [{'event_type': 'update', 'target_id': iid, 'fields': {'funding_direction': '出'}}]},
                              json.dumps(self._m('direction', '出')), x['state_json'])
        r = json.loads(y['result_json'])
        f = r['business_records'][0]['fields']
        self.assertEqual((f['funding_direction'], f['huaxia_repo_direction']), ('出', '逆回购'))


if __name__ == '__main__':
    unittest.main()
