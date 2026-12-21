"""业务动作、快路与持久化展示的联测。只用本地生成的虚构数据。"""
from __future__ import annotations

import copy
import json
import unittest

from huaxia.context_workflow import contextual_result, prepare_context
from huaxia.context_engine import apply_events
from huaxia.context_amendments import am_finalize
from huaxia.repo_parser.money_rows import project_money_rows
from huaxia.repo_parser.rules import sync_repo_deals
from huaxia.repo_parser.mq_format import build_repo_mq_messages
from huaxia.repo_parser.targets import reconcile_money_target


class FundingScopeTests(unittest.TestCase):
    def history_fill(self, *, amount_now=False, reference=False, same_source=False):
        def msg(n, sent, raw):
            return dict(message_id=f'h{n}', conversation_id='synthetic', source_account_id='desk',
                        message_time=f'2026-10-06T09:0{n}:00+08:00', sender_id='ours' if sent else 'peer',
                        message_direction='sent' if sent else 'received', raw_text=raw)

        old = msg(1, False, '湖舟银行 4600万 1.62%')
        s = am_finalize(apply_events(old, {}, [{'event_type': 'noop'}]), old)['state']
        request = msg(2, True, '高石1号借7D' + (' 4600万' if same_source else ''))
        event = dict(event_type='open', fields=dict(tenor='7D', funding_direction='借', our_account_raw='高石1号'))
        s = am_finalize(apply_events(request, s, [event]), request)['state']
        item = s['inquiries'][0]
        self.assertIsNone(item['fields'].get('amount_wan'))
        next_msg = msg(3, False, '4600万' if amount_now else '稍等片刻')
        if reference:
            next_msg['reply_to_message_id'] = old['message_id']
        additions = dict(amount_wan=4600, rate_pct=1.62, counterparty_account_raw='湖舟银行')
        sources = {key: ['h1'] for key in additions}
        sources['amount_wan'] = ['h3' if amount_now else 'h2' if same_source else 'h1']
        update = dict(event_type='update', target_id=item['inquiry_id'], fields=additions,
                      field_sources=sources)
        proposed = am_finalize(apply_events(next_msg, s, [update]), next_msg)
        self.assertEqual(proposed['state']['inquiries'][0]['status'], 'confirmed')
        return next_msg, s, proposed

    def test_unbound_history_cannot_complete_an_inquiry_or_publish_a_deal(self):
        message, prior, proposed = self.history_fill()
        snapshot = copy.deepcopy(prior)
        result = reconcile_money_target(message, prior, proposed)
        sync_repo_deals(result['state'], result, message, prev_deals=prior.get('deals') or [])
        self.assertEqual(prior, snapshot)
        self.assertEqual(result['processing_status'], 'needs_clarification')
        self.assertEqual(result['state']['inquiries'], prior['inquiries'])
        self.assertEqual(result['state']['business_quotes'], prior['business_quotes'])
        self.assertEqual(result['state']['last_message_id'], message['message_id'])
        self.assertFalse(result.get('changes'))
        self.assertFalse(result.get('deal_results'))
        self.assertFalse(result['state'].get('deals'))
        self.assertTrue(project_money_rows(message, result)[0]['_risk'])
        self.assertFalse(build_repo_mq_messages(result, message=message, session_id='synthetic'))

    def test_grounded_amount_and_existing_links_are_not_held_as_detached_history(self):
        for option in ('amount_now', 'reference', 'same_source'):
            with self.subTest(option=option):
                message, prior, proposed = self.history_fill(**{option: True})
                result = reconcile_money_target(message, prior, proposed)
                self.assertNotEqual(result['message_analysis'].get('target_resolution'), 'UNLINKED_AMOUNT_SOURCE')
                if option != 'reference':
                    self.assertEqual(result['state']['inquiries'][0]['fields']['amount_wan'], 4600)

    def test_only_the_bound_quote_can_supply_a_link_to_previous_volume(self):
        for linked in (True, False):
            with self.subTest(linked=linked):
                msg, before, proposed = self.history_fill()
                before['inquiries'][0]['source_quote_id'] = 'original-offer'
                before['message_quote_links']['h1'] = ['original-offer' if linked else 'other-offer']
                result = reconcile_money_target(msg, before, proposed)
                self.assertEqual(result['message_analysis'].get('target_resolution') == 'UNLINKED_AMOUNT_SOURCE',
                                 not linked)

    def test_current_price_or_account_is_not_evidence_for_an_unrelated_amount(self):
        for key, value in (('rate_pct', '1.62%'), ('counterparty_account_raw', '湖舟银行')):
            with self.subTest(key=key):
                msg, prior, result = self.history_fill()
                msg['raw_text'] = value
                revision = result['changes'][0]['revision']
                revision['field_sources'][key] = {'kind': 'explicit', 'message_ids': [msg['message_id']]}
                checked = reconcile_money_target(msg, prior, result)
                self.assertTrue(checked['message_analysis'].get('target_warning'))
                self.assertEqual(checked['state']['inquiries'], prior['inquiries'])

    def test_missing_mismatched_and_incomplete_references_cannot_use_old_amount(self):
        for target in ('missing', 'h2', 'h1'):
            with self.subTest(target=target):
                msg, prior, result = self.history_fill(reference=True)
                msg['reply_to_message_id'] = target
                if target == 'h1':
                    prior['sources'][target]['source_text_complete'] = False
                checked = reconcile_money_target(msg, prior, result)
                self.assertTrue(checked['message_analysis'].get('target_warning'))
                self.assertEqual(checked['state']['inquiries'], prior['inquiries'])

    def test_listing_the_target_next_to_an_unrelated_source_does_not_bind_its_amount(self):
        msg, prior, result = self.history_fill()
        result['changes'][0]['revision']['field_sources']['amount_wan']['message_ids'].append('h2')
        checked = reconcile_money_target(msg, prior, result)
        self.assertEqual(checked['message_analysis'].get('target_resolution'), 'UNLINKED_AMOUNT_SOURCE')
        self.assertEqual(checked['state']['inquiries'], prior['inquiries'])

    def test_rejected_history_is_not_resurrected_by_an_unrelated_reply(self):
        msg, before, proposed = self.history_fill()
        result = reconcile_money_target(msg, before, proposed)
        answer = dict(msg, message_id='h4', message_time='2026-10-06T09:04:00+08:00',
                      message_direction='sent', sender_id='ours', raw_text='好的')
        raw = prepare_context(json.dumps(answer), json.dumps(result['state']))
        self.assertEqual(raw['fast'], 'yes')
        reply = json.loads(raw['result_json'])
        reply['state'] = json.loads(raw['state_json'])
        sync_repo_deals(reply['state'], reply, answer)
        self.assertFalse(reply.get('deal_results'))
        self.assertIsNone(reply['state']['inquiries'][0]['fields'].get('amount_wan'))

    def payment_draft(self):
        src = dict(message_id='payment', conversation_id='funding', source_account_id='desk',
                   sender_id='ours', message_direction='sent', message_time='2026-09-02T08:59:00+08:00',
                   raw_text='远峰1号借隔夜6000万 1.84%')
        terms = dict(funding_direction='借', tenor='1D', amount_wan=6000,
                     rate_pct=1.84, our_account_raw='远峰1号')
        initial = am_finalize(apply_events(src, {}, [{'event_type': 'open', 'fields': terms}]), src)
        self.assertEqual(initial['state']['inquiries'][0]['status'], 'draft')
        return initial['state']

    def apply_payment_candidate(self, state, text, name='秋晴2号', slot='counterparty_account_raw'):
        m = dict(message_id='payment-next', conversation_id='funding', source_account_id='desk',
                 sender_id='ours', message_direction='sent', message_time='2026-09-02T09:00:10+08:00',
                 raw_text=text)
        event = dict(event_type='update', target_id=state['inquiries'][0]['inquiry_id'],
                     fields={slot: name}, field_sources={slot: [m['message_id']]})
        out = contextual_result({'events': [event]}, json.dumps(m), json.dumps(state))
        ans = json.loads(out['result_json'])
        ans['state'] = json.loads(out['state_json'])
        ans = reconcile_money_target(m, state, ans)
        sync_repo_deals(ans['state'], ans, m)
        return ans

    def test_explicit_amount_on_transfer_line_survives_model_account_only(self):
        for prefix in ('发给秋晴2号 3500万', '3500万 发到秋晴2号'):
            result = self.apply_payment_candidate(self.payment_draft(), prefix + '\n911222.IB 2.01 1.98')
            inquiry, = result['state']['inquiries']
            self.assertEqual(inquiry['fields']['amount_wan'], 3500)
            self.assertEqual(inquiry['field_sources']['amount_wan']['message_ids'], ['payment-next'])
            self.assertEqual(inquiry['fields']['rate_pct'], 1.84)
            deal, = result['deal_results']
            self.assertEqual(deal['fields']['amount_wan'], 3500)

    def test_prior_amount_question_does_not_survive_hold_or_intervening_refusal(self):
        from huaxia.context_workflow import _engine, _guard_handler
        from huaxia.funding_blocks import fb_structured_turn

        self.advance('出7天 1.86% 1000万起', sent=False)
        self.advance('来3000万', reply_to_message_id='m1')
        item, = self.state['inquiries']
        iid = item['inquiry_id']
        question = dict(message_id='ask', conversation_id='funding', source_account_id='desk',
                        sender_id='ours', raw_text='不够，还能拿多少万？', message_direction='sent',
                        message_time='2026-09-02T09:03:00+08:00')
        answer = dict(question, sender_id='theirs', message_id='answer', raw_text='来2000万',
                      message_time='2026-09-02T09:06:00+08:00', message_direction='received')
        request = dict(event_type='question', question_field='amount_wan', target_id=iid)
        state = apply_events(question, self.state, [request])['state']
        self.assertIsNone(fb_structured_turn(answer, state, _engine(), _guard_handler))
        for case in ('blocked', 'changed_topic', 'same_speaker'):
            with self.subTest(case=case):
                st = copy.deepcopy(state)
                if case == 'blocked':
                    st.setdefault('blocked_inquiries', {})[iid] = 'waiting'
                elif case == 'changed_topic':
                    pause = dict(question, message_id='wait', raw_text='稍等，我问问', message_time='2026-09-02T09:04:00+08:00')
                    st = apply_events(pause, st, [{'event_type': 'noop'}])['state']
                else:
                    st['pending_question']['asked_by'] = 'received'
                response = prepare_context(json.dumps(answer), json.dumps(st))
                self.assertEqual(response['fast'], 'yes')
                result = json.loads(response['result_json'])
                result['state'] = json.loads(response['state_json'])
                row, = project_money_rows(answer, result)
                self.assertEqual(row['counter_amount'], 2000)
                self.assertIsNone(row['our_direction'])
                self.assertIsNone(row['repo_direction'])
                self.assertTrue(row.get('_risk'))
                self.assertEqual(result['state']['inquiries'], st['inquiries'])
                self.assertIsNone(result['state'].get('pending_question'))

    def test_asking_for_payment_instructions_does_not_confirm_an_account(self):
        for text, account in [('发你那边2吗', '你那边2'), ('发到秋晴2号吗？', '秋晴2号'),
                              ('发给\n你那边2可以吗', '你那边2'),
                              ('发给秋晴2号还是春雨6号？', '秋晴2号')]:
            result = self.apply_payment_candidate(self.payment_draft(), text, account, slot='our_account_raw')
            self.assertIsNone(result['state']['inquiries'][0]['fields']['counterparty_account_raw'])
            self.assertFalse(result.get('deal_results'))
        result = self.apply_payment_candidate(self.payment_draft(), '发到秋晴2号')
        self.assertEqual(result['deal_results'][0]['fields']['amount_wan'], 6000)
        result = self.apply_payment_candidate(self.payment_draft(), '发给\n秋晴2号')
        self.assertEqual(result['deal_results'][0]['fields']['amount_wan'], 6000)

    def test_transfer_amount_must_have_unique_unconditional_scope(self):
        for suffix in (' 3000万起', ' 3000万左右', ' 不超过3000万', ' 3000万或4000万', ' -3000万', ' 0万'):
            result = self.apply_payment_candidate(self.payment_draft(), '发给秋晴2号' + suffix)
            self.assertFalse(result.get('deal_results'))
            self.assertEqual(result['state']['inquiries'][0]['fields']['amount_wan'], 6000)
        result = self.apply_payment_candidate(self.payment_draft(), '发给秋晴2号\n质押面额3000万')
        self.assertEqual(result['state']['inquiries'][0]['fields']['amount_wan'], 6000)

    def test_duplicate_workflow_documents_require_exact_business_payload(self):
        msg = json.dumps(dict(message_id='event', conversation_id='repeat', source_account_id='desk',
                              sender_id='owner', message_direction='sent', message_time='2026-09-02T08:50:00+08:00',
                              raw_text='我想借7天 3000万'))
        event = {'event_type': 'open', 'fields': {'funding_direction': '借', 'tenor': '7D', 'amount_wan': 3000}}
        encoded = json.dumps({'events': [event]}, ensure_ascii=False)
        second = json.dumps({'events': [event]}, indent=2, sort_keys=True)
        base = contextual_result(encoded, msg, '{}')
        self.assertEqual(len(json.loads(base['state_json'])['inquiries']), 1)
        for pair in (encoded + '\n' + second, second + encoded):
            actual = contextual_result(pair, msg, '{}')
            self.assertEqual(json.loads(actual['state_json']), json.loads(base['state_json']))
            answer = json.loads(actual['result_json'])
            self.assertEqual(len(answer['changes']), 1)
            self.assertIn('REPEATED_EVENT_DOCUMENT', answer['message_analysis']['model_guard_actions'])
        for leftover in ('{"events":[]}', second[:-1], 'explanation', '[]', '{"events":[],' + encoded[1:],
                         encoded.replace('3000', '4000'), encoded.replace('3000', 'true')):
            with self.subTest(suffix_length=len(leftover)):
                actual = contextual_result(encoded + '\n' + leftover, msg, '{}')
                self.assertEqual(actual['processing_status'], 'needs_clarification')
                self.assertFalse(json.loads(actual['state_json'])['inquiries'])
                self.assertFalse(json.loads(actual['result_json'])['changes'])

    def test_optional_master_input_matches_local_default_without_weakening_validation(self):
        msg = json.dumps(dict(message_id='optional', conversation_id='master', source_account_id='desk',
                              sender_id='owner', message_direction='sent', message_time='2026-09-02T08:50:00+08:00',
                              raw_text='海云7号 借隔夜 3000万\n青峰2号 借7D 2000万'))
        original = prepare_context(msg)
        self.assertEqual(original['fast'], 'yes')
        default_result = json.loads(original['result_json'])
        self.assertEqual(default_result['master_data_status'], 'not_configured')
        self.assertFalse(default_result['release_decision']['business_checks_passed'])
        for absent in (None, ''):
            candidate = prepare_context(msg, master_data_json=absent)
            self.assertEqual(candidate['master_data_json'], '[]')
            self.assertEqual(json.loads(candidate['result_json']), default_result)
        for invalid in ('not-json', 'null', '{"records":123}'):
            result = json.loads(prepare_context(msg, master_data_json=invalid)['result_json'])
            self.assertEqual(result['master_data_status'], 'invalid')
            self.assertIn('MASTER_DATA_INVALID', result['master_data_errors'])
            self.assertFalse(result['release_decision']['business_checks_passed'])

    def setUp(self):
        self.state = {}
        self.n = 0

    def advance(self, text, *, sent=True, **extra):
        self.n += 1
        m = dict(message_id=f'm{self.n}', conversation_id='funding', source_account_id='desk',
                 sender_id='ours' if sent else 'theirs', raw_text=text, message_direction='sent' if sent else 'received',
                 message_time=f'2026-09-02T09:{self.n:02}:00+08:00')
        m.update(extra)
        before = copy.deepcopy(self.state)
        out = prepare_context(json.dumps(m), json.dumps(before))
        self.assertEqual(out['fast'], 'yes')
        result = json.loads(out['result_json'])
        result['state'] = json.loads(out['state_json'])
        result = reconcile_money_target(m, before, result)
        sync_repo_deals(result['state'], result, m, prev_deals=before.get('deals') or [],
                        prev_deal_seq=before.get('deal_seq', 0))
        self.state = result['state']
        self.result = result
        return project_money_rows(m, result)

    def test_two_terms_same_amount_survive_active_inquiry(self):
        self.advance('凌峰5号 借14D 3000万\n凌峰5号 借7D 3000万')
        rows = self.advance('海屿1号 借7D 1400万\n海屿1号 借14D 1400万')
        self.assertEqual([(r['tenor'], r['our_amount'], r['our_account']) for r in rows],
                         [('7D', 1400, '海屿1号'), ('14D', 1400, '海屿1号')])
        self.assertEqual(len(self.state['inquiries']), 4)
        self.advance('海屿1号 借7D 1400万\n海屿1号 借14D 1400万')
        self.assertEqual(len(self.state['inquiries']), 4)

    def test_relisted_split_does_not_overwrite(self):
        old = '清星2号 借隔夜 0.4亿\n清星3号 借7D 0.6亿'
        self.advance(old)
        values = copy.deepcopy(self.state['inquiries'])
        rows = self.advance(old.replace('0.4亿', '0.5亿'))
        self.assertEqual([r['our_amount'] for r in rows], [5000, 6000])
        self.assertEqual(self.state['inquiries'], values)
        self.assertTrue(any(r.get('_risk') for r in rows))

    def test_missing_picture_does_not_republish(self):
        self.advance('清星2号 借隔夜 0.4亿\n清星3号 借7D 0.6亿')
        prev = copy.deepcopy(self.state['inquiries'])
        self.assertEqual(self.advance('[/pic/demo.png]', sent=False), [])
        self.assertEqual(prev, self.state['inquiries'])
        self.assertFalse(self.state.get('blocked_inquiries'))
        self.assertEqual(self.result['message_analysis']['ignored_reason'], 'MEDIA_CAPTION')
        self.assertFalse(self.result.get('collateral_results'))
        self.assertFalse(self.result.get('deal_results'))

    def test_funding_allocation_no_made_up_deal(self):
        rows = self.advance('远航5号 借 7D 0.8亿\n发 明谷2号 0.3亿 1.65%\n发 云间7号 0.5亿 1.65%')
        self.assertEqual([(r['our_amount'], r['counter_account']) for r in rows],
                         [(3000, '明谷2号'), (5000, '云间7号')])
        self.assertFalse(self.state.get('deals'))
        self.assertEqual(self.result['allocation']['total_wan'], 8000)
        self.assertEqual({r['our_rate'] for r in rows}, {1.65})

    def test_total_mismatch_does_not_mint_orders(self):
        rows = self.advance('远航5号 借7D 1亿\n发 明谷2号 0.3亿 1.65%\n发 云间7号 0.5亿 1.65%')
        self.assertFalse(self.state['inquiries'])
        self.assertTrue(rows[0].get('_risk'))
        self.assertFalse(self.state.get('deals'))

    def test_conditional_not_an_offer(self):
        self.assertFalse(self.advance('AA+信用债限额500万以内', sent=False))
        self.assertFalse(self.state['inquiries'])
        self.assertEqual(self.result['message_analysis']['no_amount_reason'], 'collateral_condition')

    def test_pledge_does_not_cross_lots(self):
        rows = self.advance('出7D 1.55 AAA 500万起\n出14D 1.60 AA+ 2000万起', sent=False)
        self.assertEqual([r['collateral'] for r in rows], ['AAA 500万起', 'AA+ 2000万起'])
        self.assertEqual([r['counter_amount'] for r in rows], [None, None])

    def test_price_board_without_supply_does_not_amend(self):
        self.advance('清星2号 借隔夜 0.4亿\n清星3号 借7D 0.6亿')
        orig = copy.deepcopy(self.state['inquiries'])
        rows = self.advance('今日利率：\n押利率债 隔夜1.45% 7D1.5%\n押存单 隔夜1.48% 7D1.54%')
        self.assertEqual([r['intent'] for r in rows], ['行情'] * 4)
        self.assertEqual(self.state['inquiries'], orig)
        self.assertFalse(self.state.get('deals'))

    def test_missing_direction_with_negated_terms_must_not_confirm(self):
        rows = self.advance('出一点隔夜 1.51%', sent=False)
        self.assertEqual(rows[0]['our_direction'], '借')
        self.assertEqual(rows[0]['intent'], '行情')
        self.assertFalse(self.state.get('deals'))

    def test_uncommitted_or_imprecise_rows_do_not_become_orders(self):
        for suffix in ('吗', '再议', '暂缓', '待确认', '不执行', '不成交', '起', '以上', '以内', '上下', '多'):
            with self.subTest(category=suffix):
                self.state = {}
                self.advance(f'清星1号 出7D 1.65% 3100万{suffix}\n清星2号 出14D 1.71% 2000万{suffix}')
                self.assertFalse(self.state['inquiries'])
                self.assertFalse(self.state.get('deals'))

    def test_indistinguishable_duplicates_require_review(self):
        leg = '清星1号 出7D 1.65% 3100万'
        records = self.advance(leg + '\n' + leg)
        self.assertTrue(records and records[0].get('_risk'))
        self.assertFalse(self.state['inquiries'])
        self.assertFalse(self.state.get('deals'))

    def seed_group(self):
        src = dict(message_id='root', conversation_id='funding', source_account_id='desk',
                   conversation_type='group', sender_id='peer1', message_direction='received',
                   message_time='2026-09-02T08:59:00+08:00', raw_text='出7D 3000万 1.68%')
        fields = dict(funding_direction='借', tenor='7D', amount_wan=3000, rate_pct=1.68)
        record = am_finalize(apply_events(src, {}, [{'event_type': 'open', 'fields': fields}]), src)
        self.state = record['state']
        self.assertEqual(len(self.state['inquiries']), 1)

    def test_term_recheck_is_not_a_deal(self):
        for phrase in ('1.68%可以吗', '3000万行吗'):
            self.seed_group()
            self.advance(phrase, sent=False, conversation_type='group', sender_id='peer1')
            self.advance('好', conversation_type='group')
            self.assertFalse(self.state.get('deals'))

    def test_proposal_reference_and_group_scope(self):
        for caller, reference in [('peer2', None), ('peer1', 'not-there')]:
            for phrase in ('1.68%可以吗', '1.78%可以吗'):
                self.seed_group()
                self.advance(phrase, sent=False, conversation_type='group', sender_id=caller,
                             reply_to_message_id=reference)
                self.advance('好', conversation_type='group')
                self.assertEqual(self.state['inquiries'][0]['fields']['rate_pct'], 1.68)
                self.assertFalse(self.state.get('deals'))

    def test_right_participant_can_confirm_the_whole_trade(self):
        self.seed_group()
        self.advance('7D 3000万 1.68%可以吗', sent=False, conversation_type='group', sender_id='peer1')
        self.advance('好', conversation_type='group')
        self.assertEqual(len(self.state['deals']), 1)

    def seed_booked(self):
        self.n = 0
        src = dict(message_id='start', conversation_id='funding', source_account_id='desk',
                   sender_id='ours', message_direction='sent', message_time='2026-09-02T08:59:00+08:00',
                   raw_text='银春1出隔夜5000万 1.84%')
        f = dict(our_account_raw='银春1', funding_direction='出', tenor='1D',
                 amount_wan=5000, rate_pct=1.84)
        out = am_finalize(apply_events(src, {}, [{'event_type': 'open', 'fields': f}]), src)
        self.state = out['state']
        sync_repo_deals(self.state, out, src)
        build_repo_mq_messages(out, message=src, session_id='funding')
        self.assertEqual(len(self.state['deals']), 1)
        return copy.deepcopy(self.state['deals'])

    def test_proposal_cannot_promote_invalid_or_approximate_values(self):
        for marker in ('0万', '利率101.5%', '利率-1.91%', '利率负1.91%', '大概3000万',
                       '3000万起', '3000万以内', '3000万左右', '3000-6000万', '不少于3000万'):
            with self.subTest(marker=marker):
                original = self.seed_booked()
                self.advance(marker + '可以吗？')
                self.assertFalse(self.result.get('message_analysis', {}).get('pending_proposal'))
                self.advance('好', sent=False)
                self.assertEqual(self.state['deals'], original)
                self.assertFalse(self.result.get('deal_results'))
        self.seed_booked()
        self.advance('利率1.91%可以吗？')
        self.advance('好', sent=False)
        self.assertEqual(self.state['deals'][0]['fields']['rate_pct'], 1.91)

    def test_only_source_complete_and_uninterrupted_confirmation_can_apply(self):
        for first, second in ((False, True), (True, False), (False, False)):
            original = self.seed_booked()
            self.advance('3000万可以吗？', source_text_complete=first)
            self.advance('好', sent=False, source_text_complete=second)
            self.assertEqual(self.state['deals'], original)
        for partial in ('利率OK', '量没问题', '金额OK', '价可以'):
            original = self.seed_booked()
            self.advance('3000万可以吗？')
            self.advance(partial, sent=False)
            self.advance('好', sent=False)
            self.assertEqual(self.state['deals'], original)
        self.seed_booked()
        self.advance('3000万可以吗？')
        self.advance('你看看')
        self.advance('好', sent=False)
        self.assertEqual(self.state['deals'][0]['fields']['amount_wan'], 3000)

    def test_stored_unsafe_proposal_cannot_be_reactivated(self):
        for value in (0, -1, True):
            original = self.seed_booked()
            self.advance('3000万可以吗？')
            self.state['last_content']['terms']['amount_wan'] = value
            self.advance('好', sent=False)
            self.assertEqual(self.state['deals'], original)

    def test_short_acceptance_cannot_release_a_stack_of_older_candidates(self):
        from huaxia.context_amendments import am_apply_candidate, am_sync
        from huaxia.context_engine import _record_source

        for count in (1, 2):
            self.seed_booked()
            state = self.state
            item = state['inquiries'][0]
            qid = item['business_quote_id']
            record = am_sync(state)[qid]
            for j in range(count):
                source = dict(state['sources']['start'], message_id=f'p{j}', message_time=f'2026-09-02T09:00:0{j}+08:00')
                values = dict(record['fields'])
                if j == count - 1:
                    source['raw_text'] = '对手机构改为云帆银行'
                    values['counterparty_institution_raw'] = '云帆银行'
                else:
                    source['raw_text'] = '金额改为2400万'
                    values['amount_wan'] = 2400
                _record_source(state, source)
                am_apply_candidate(state, record, values, source)
            state['last_content'] = dict(kind='modification', message_id=source['message_id'], quote_id=qid)
            old_deals = copy.deepcopy(state['deals'])
            old_version = item['version']
            rows = self.advance('1', sent=False)
            ack = self.result['message_analysis']['ack_resolution']
            if count == 1:
                self.assertEqual(ack['effect'], 'modification_applied')
                self.assertEqual(self.state['inquiries'][0]['version'], old_version + 1)
            else:
                self.assertEqual(ack['effect'], 'target_held')
                self.assertEqual(ack['acknowledged_fields'], ['counterparty_institution_raw'])
                self.assertEqual(ack['pending_fields'], ['amount_wan'])
                self.assertEqual(self.state['inquiries'][0]['version'], old_version)
                self.assertEqual(self.state['deals'], old_deals)
                self.assertFalse(self.result.get('deal_results'))
                self.assertTrue(rows[0].get('_risk'))
                self.advance('谢谢')
                self.assertEqual(self.state['deals'], old_deals)
                self.assertIn(item['inquiry_id'], self.state['blocked_inquiries'])

    def test_retransmission_or_filtered_ack_cannot_mutate_a_later_turn(self):
        for kind in ('replayed', 'conflicting', 'late', 'private'):
            with self.subTest(kind=kind):
                original = self.seed_booked()
                self.advance('好', sent=False)
                self.advance('3000万可以吗？')
                original_inquiry = copy.deepcopy(self.state['inquiries'])
                prior = {'message_time': '2026-09-02T09:01:00+08:00'}
                if kind in ('conflicting', 'replayed'):
                    prior['message_id'] = 'm1'
                if kind == 'private':
                    prior = {'privacy_filtered': True}
                self.advance('好的' if kind == 'conflicting' else '好', sent=False, **prior)
                self.assertEqual(self.state['inquiries'], original_inquiry)
                self.advance('谢谢')
                self.assertEqual(self.state['deals'], original)
                self.assertFalse(self.result.get('deal_results'))

    def test_ack_keeps_amount_and_rate_on_proposing_side(self):
        for phrase, key, expected in [('3000万可以吗？', 'amount', 3000), ('利率1.91%可以吗？', 'rate', 1.91)]:
            self.seed_booked()
            self.advance(phrase, sent=False)
            rows = self.advance('好')
            self.assertEqual(rows[0]['counter_' + key], expected)
            self.assertNotEqual(rows[0]['our_' + key], expected)
            self.assertEqual(self.state['inquiries'][0]['field_sources'],
                             self.result['current_results'][0]['field_sources'])

    def test_mixed_offer_minimum_ticket_is_per_term(self):
        for price in ('1.84', '1.91'):
            self.setUp()
            self.advance(f'出隔夜1.84% 5000万起 7天{price}% 3000万起\n宽松对券', sent=False)
            self.assertEqual([q.get('min_ticket_wan') for q in self.state['quotes']], [5000, 3000])
            self.advance('第二档拿4000万', reply_to_message_id='m1')
            self.assertEqual(self.state['inquiries'][-1]['fields']['rate_pct'], float(price))

    def test_explicit_offer_with_products_is_bound_before_inheriting_price(self):
        for text, accepted in [
            ('银春1借隔夜6000万 发给甲方一号', True), ('银春1借隔夜3000万 发给甲方一号', False),
            ('银春1出隔夜6000万 1.91%', False), ('银春1借7天6000万 发给甲方一号', False),
            ('银春1借隔夜6000万起 发给甲方一号', False),
        ]:
            with self.subTest(text=text):
                self.setUp()
                self.advance('出隔夜 1.84% 5000万起', sent=False)
                first = self.state['quotes'][0]['quote_id']
                self.advance('出隔夜 1.93% 2000万起', sent=False)
                self.advance(text, reply_to_message_id='m1')
                self.assertEqual(self.state['sources']['m3']['reply_to_message_id'], 'm1')
                if accepted:
                    inq, = self.state['inquiries']
                    self.assertEqual(inq['source_quote_id'], first)
                    self.assertEqual(inq['fields']['our_account_raw'], '银春1')
                    self.assertEqual(self.state['deals'][0]['fields']['rate_pct'], 1.84)
                else:
                    self.assertFalse(self.state.get('deals'))
                    self.assertFalse(self.state['inquiries'])
                    self.assertEqual(self.result['processing_status'], 'needs_clarification')

    def test_product_reply_can_open_without_amount_but_cannot_assume_price(self):
        self.advance('出隔夜 1.84% 5000万起', sent=False)
        self.advance('出隔夜 1.93%', sent=False)
        self.advance('银春1借隔夜', reply_to_message_id='m1')
        inq, = self.state['inquiries']
        self.assertEqual(inq['source_quote_id'], self.state['quotes'][0]['quote_id'])
        self.assertIsNone(inq['fields']['amount_wan'])
        self.assertIsNone(inq['fields']['rate_pct'])
        self.assertIn('QUOTE_CONDITIONS_UNMET', inq['issues'])
        self.assertFalse(self.state['deals'])
        self.advance('这笔金额改为6000万')
        self.assertEqual(self.state['inquiries'][0]['fields']['rate_pct'], 1.84)

    def test_assist_cannot_replace_guarded_noop_or_choose_between_amounts(self):
        from huaxia.repo_parser.pipeline import RepoPipeline
        from huaxia.repo_parser.rules import RepoRuleEngine
        from huaxia.msg_receiver_service import get_or_compile_dsl_executor
        from huaxia.es_sync_fuzzy import EsFuzzyService

        def propose_one(message, state, history):
            return {'events': [{'event_type': 'update', 'target_id': state['inquiries'][0]['inquiry_id'],
                                'fields': {'amount_wan': 3000}}]}

        executor = get_or_compile_dsl_executor('dify/huaxia-context.yml', domain='money_market')
        pipe = RepoPipeline(rule_engine=RepoRuleEngine(dsl_executor=executor),
                            llm_client=propose_one, policy_mode='assist', money_mode='dsl',
                            fuzzy_service=EsFuzzyService(use_env_credentials=False))
        src = dict(message_id='start', conversation_id='funding', source_account_id='desk',
                   sender_id='ours', message_direction='sent', message_time='2026-09-02T08:59:00+08:00',
                   raw_text='银春1借隔夜1.84% 发给甲方一号')
        f = dict(our_account_raw='银春1', counterparty_account_raw='甲方一号',
                 funding_direction='借', tenor='1D', rate_pct=1.84)
        initial = am_finalize(apply_events(src, {}, [{'event_type': 'open', 'fields': f}]), src)['state']
        for text in ('3000万还是5000万？', 'AAA每户限3000万', '验券\n901234.IB 面额3000万'):
            with self.subTest(text=text):
                message = dict(src, message_id='next', raw_text=text, message_time='2026-09-02T09:01:00+08:00')
                out = pipe.parse(dict(message=message, state=copy.deepcopy(initial), options={'force_llm': True}))
                self.assertIsNone(out.state['inquiries'][0]['fields']['amount_wan'])
                self.assertFalse(out.state.get('deals'))
                self.assertFalse(any(e['payload']['data'].get('dealId') for e in out.mq_messages))

    def test_discount_terminal_punctuation_and_incomplete_numbers(self):
        from huaxia.collateral_rules import _discount
        for text in ('91%。', '91.5%！', '91.5；', '91.5%。', '91.5%.', '91、'):
            self.assertEqual(_discount(text)['discount_ratio'], .915 if '91.5' in text else .91)
        for text in ('91.5?', '91.5%左右', '91.', '91.5%/92%', '91、92'):
            with self.assertRaises(ValueError):
                _discount(text)

    def test_administrative_deal_fields_are_not_counterparty_accounts(self):
        self.seed_group()
        for note in ('请发成交编号', '麻烦发下成交编号', '发成交回报', '核对成交金额'):
            self.advance(note)
            self.assertFalse(self.result.get('changes'))
            self.assertFalse(self.state.get('deals'))
            self.assertFalse(self.state['inquiries'][0]['fields']['counterparty_account_raw'])

    def test_list_cannot_settle_signed_or_ranged_value_as_exact(self):
        for value in ('-5000万 1.84%', '5000万 -1.84%', '5000万 101.5%', '3000-5000万 1.84%',
                      '3000至5000万 1.84%', '3000万起 1.84%', '5000万 1.84%或1.85%'):
            with self.subTest(value=value):
                self.setUp()
                rows = self.advance('银春1出隔夜' + value + '\n云福2出7天4000万 1.88%')
                self.assertFalse(self.state['inquiries'])
                self.assertFalse(self.state.get('deals'))
                self.assertTrue(rows and rows[0].get('_risk'))

    def test_confirmed_allocation_requires_complete_unambiguous_instructions(self):
        child = '3000万发给甲方一号\n2000万发给乙方二号'
        head = '银春1出隔夜5000万 1.84%'
        for block in [head + add + '\n' + child for add in ['吗', ' 或 1.91%']] + [
            head + '\n' + child + '\n' + line for line in (
                '1000万发给', '发给丙方三号', '1000万', '乙方不做了', '出7天5000万 1.88%')
        ] + [head + '\n' + child.replace('3000万', '3000万 1.91%')]:
            original = self.seed_booked()
            rows = self.advance(block)
            self.assertFalse(self.result.get('allocation', {}).get('confirmed'))
            self.assertEqual(self.result['processing_status'], 'needs_clarification')
            self.assertTrue(any(row.get('_risk') for row in rows))
            self.assertFalse(any(row.get('intent') == '成交' for row in rows))
            self.assertEqual(self.state['deals'], original)
        original = self.seed_booked()
        rows = self.advance(head + '\n' + child)
        self.assertEqual(len(rows), 2)
        self.assertTrue(self.result['allocation']['confirmed'])
        self.assertEqual(self.state['deals'], original)

    def test_allocation_does_not_swallow_separately_requested_bond(self):
        original = self.seed_booked()
        rows = self.advance('银春1出隔夜5000万 1.84%\n3000万发给甲方一号\n2000万发给乙方二号\n验券 901234.IB')
        self.assertEqual(self.state['deals'], original)
        self.assertTrue(any(r.get('bond_code') == '901234.IB' for r in rows))
        self.assertFalse(any(r.get('intent') == '成交' for r in rows))
        self.assertTrue(any(r.get('_risk') for r in rows))

    def test_third_party_cannot_confirm_a_rate_change(self):
        self.seed_group()
        self.advance('1.88%可以吗', conversation_type='group')
        self.advance('好', sent=False, conversation_type='group', sender_id='peer2')
        self.assertEqual(self.state['inquiries'][0]['fields']['rate_pct'], 1.68)
        self.assertFalse(self.state.get('deals'))

    def test_conditional_questions_never_confirm(self):
        for marker in ('如果', '再议', '不要了', '不拿'):
            self.seed_group()
            self.advance(marker + '7D 3000万 1.68%可以吗', sent=False, conversation_type='group', sender_id='peer1')
            self.advance('好', conversation_type='group')
            self.assertFalse(self.state.get('deals'))

    def test_ignored_caption_does_not_reopen_or_block_prior_confirmations(self):
        self.advance('清星1号 出7D 1.65% 3100万\n清星2号 出14D 1.71% 2000万')
        before = copy.deepcopy(self.state['inquiries'])
        original_deals = copy.deepcopy(self.state['deals'])
        self.advance('[/pic/example.png]', sent=False)
        self.assertEqual(self.result['message_analysis']['ignored_reason'], 'MEDIA_CAPTION')
        self.assertEqual(self.state['inquiries'], before)
        self.assertFalse(self.state.get('blocked_inquiries'))
        self.advance('清星1号 出7D 1.71% 2000万\n清星2号 出14D 1.65% 3100万')
        self.assertFalse(self.state.get('blocked_inquiries'))
        self.assertFalse(self.result.get('deal_results'))
        self.assertEqual(self.state['inquiries'], before)
        self.assertEqual(self.state['deals'], original_deals)
        # 累计终态仍保留原有两笔确认，不得重复生成本轮成交。
        self.assertEqual(len(self.result['final_results']), 2)
        self.assertEqual([r['inquiry_id'] for r in self.result['final_results']], [i['inquiry_id'] for i in before])
        self.assertFalse(self.result.get('restatement_confirmed_inquiry_ids'))

    def test_per_tenor_purchase_threshold(self):
        self.advance('出7D 1.55 AAA 5000万起\n出14D 1.60 AA+ 3000万起', sent=False)
        self.assertEqual([q['min_ticket_wan'] for q in self.state['quotes']], [5000, 3000])

    def test_verified_offer_supersedes_neither_agreement_nor_condition(self):
        self.advance('名川2号 出7D 1.65% 3100万\n清星3号 出14D 1.71% 2000万')
        before = copy.deepcopy(self.state['deals'])
        rows = self.advance('出7D 1.80% 押AAA存单\n出14D 1.85% 押AA信用债', sent=False)
        self.assertEqual(len(rows), 2)
        self.assertEqual([r['intent'] for r in rows], ['行情','行情'])
        self.assertEqual(before, self.state['deals'])
        self.assertFalse(self.result['deal_results'])

    def test_recall_copy_keeps_active_quote_available_to_explicit_reply(self):
        self.advance('出7D 1.55% 5000万起', sent=False)
        original_quotes = copy.deepcopy(self.state['quotes'])
        self.advance('[withdraw msg]', reply_to_message_id='m1')
        self.assertEqual(self.result['message_analysis']['ignored_reason'], 'WITHDRAWN_COPY')
        self.assertEqual(self.state['quotes'], original_quotes)
        self.advance('[withdraw msg]', sent=False, reply_to_message_id='m1')
        self.assertEqual(self.result['message_analysis']['ignored_reason'], 'WITHDRAWN_COPY')
        self.assertEqual(self.state['quotes'], original_quotes)
        self.assertTrue(self.state['business_quotes'][original_quotes[0]['quote_id']]['active'])
        self.assertFalse(self.result.get('quote_results'))
        self.assertFalse(self.result.get('withdrawn_results'))
        self.advance('来6000万', reply_to_message_id='m1')
        self.assertFalse(self.state.get('deals'))
        # 正常的明确引用仍可承接这笔有效报价，不能跨过被忽略消息自动成交。
        inquiry, = self.state['inquiries']
        self.assertEqual(inquiry['source_quote_id'], original_quotes[0]['quote_id'])
        self.assertIsNotNone(inquiry['fields']['rate_pct'])
        self.assertEqual(inquiry['fields']['rate_pct'], original_quotes[0]['fields']['rate_pct'])

    def test_declared_price_after_loss_of_volume_qualification(self):
        self.advance('出7D 1.55% 5000万起', sent=False)
        self.advance('来6000万', reply_to_message_id='m1')
        self.assertEqual(self.state['inquiries'][0]['fields']['rate_pct'], 1.55)
        self.advance('这笔金额改为3000万')
        self.assertIsNone(self.state['inquiries'][0]['fields']['rate_pct'])
        self.advance('这笔金额改为5000万')
        self.assertEqual(self.state['inquiries'][0]['fields']['rate_pct'], 1.55)
        self.advance('这笔金额改为3000万，利率1.55%')
        item = self.state['inquiries'][0]
        self.assertEqual(item['fields']['rate_pct'], 1.55)
        self.assertNotEqual(item['field_sources']['rate_pct']['kind'], 'matched_quote')

    def test_no_replay_of_expired_price_in_outbox(self):
        for existing in (False, True):
            self.seed_group()
            item = self.state['inquiries'][0]
            iid = item['inquiry_id']
            item['fields']['rate_pct'] = None
            item['issues'] = ['QUOTE_CONDITIONS_UNMET']
            item['inherited_price_invalid'] = True
            item['updated_message_id'] = 'n2'
            entry = {'inquiry_id': 'INQ-1', 'deal_id': 'DL-2' if existing else '',
                     'last_snapshot': {'amountWan': 6000, 'ratePct': 1.66},
                     'source_quote_id': 'QT-3'}
            self.state['_repo_mq_ledger'] = {'inquiries': {iid: entry}}
            res = {'state': self.state, 'current_results': [item], 'message_id': 'n2'}
            msg = dict(self.state['sources']['root'], message_id='n2')
            out = build_repo_mq_messages(res, message=msg, session_id='funding')
            if existing:
                self.assertFalse(out)
                self.assertEqual(entry['last_snapshot']['ratePct'], 1.66)
            else:
                self.assertEqual(len(out), 1)
                self.assertIsNone(out[0]['payload']['data']['ratePct'])
                self.assertFalse(entry['source_quote_id'])
