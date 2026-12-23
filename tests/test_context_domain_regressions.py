"""Consolidated context domain regressions (merged from 11 micro regression modules; all assertions preserved)."""
import json
import unittest

from huaxia.context_engine import _amounts, _direction_from_source, _rates, apply_events
from huaxia.context_workflow import prepare_context
from huaxia.guard import _detect_directions


class IsolatedAccount(unittest.TestCase):
    @staticmethod
    def _msg(text):
        return dict(message_id='account', raw_text=text, source_account_id='local', conversation_id='isolated',
                    sender_id='peer', message_direction='received', message_time='2026-11-14T09:00:00+08:00')

    def test_bare_account_without_context_has_no_inquiry_role(self):
        for key in ('our_account_raw', 'counterparty_account_raw'):
            out = apply_events(self._msg('示例信托锦程9号'), None, [{'event_type': 'open', 'fields': {key: '示例信托锦程9号'}}])
            self.assertEqual(out['processing_status'], 'ok')
            self.assertEqual(out['current_results'], [])

    def test_explicit_account_label_keeps_single_field_inquiry(self):
        out = apply_events(self._msg('对手户：示例信托锦程9号'), None,
                           [{'event_type': 'open', 'fields': {'counterparty_account_raw': '示例信托锦程9号'}}])
        self.assertEqual(out['processing_status'], 'ok')
        self.assertEqual(len(out['current_results']), 1)
        self.assertEqual(out['current_results'][0]['fields']['counterparty_account_raw'], '示例信托锦程9号')


class MissingImageState(unittest.TestCase):
    @staticmethod
    def _msg(mid, text, kind='text'):
        return dict(message_id=mid, raw_text=text, content_type=kind, source_account_id='local',
                    conversation_id='missing-image', sender_id='local', message_direction='sent',
                    message_time='2026-11-14T09:00:00+08:00')

    def test_missing_image_stays_blocked_but_placeholder_only_interrupts_ack(self):
        for kind, text in [('image', ''), ('text', '户和价格见图：[/pic/missing.png]')]:
            with self.subTest(kind=kind):
                s = apply_events(
                    self._msg('first', '甲产品借7天3000万'), None,
                    [{'event_type': 'open', 'fields': {'our_account_raw': '甲产品', 'funding_direction': '借', 'tenor': '7D', 'amount_wan': 3000}}]
                )['state']
                out = prepare_context(json.dumps(self._msg('image', text, kind)), json.dumps(s))
                # 缺少原图的纯图仍待核。带占位的文案只隔断应答，不冻结既有询价。
                result = json.loads(out['result_json'])
                state = json.loads(out['state_json'])
                if kind == 'image':
                    expected_status = 'needs_clarification'
                else:
                    expected_status = s['inquiries'][0]['status']
                    self.assertEqual(result['message_analysis']['ignored_reason'], 'MEDIA_CAPTION')
                    self.assertFalse(result['message_analysis'].get('needs_llm_fallback'))
                    self.assertEqual(state['inquiries'], s['inquiries'])
                    self.assertFalse(state.get('blocked_inquiries'))
                    self.assertFalse(result.get('business_rows'))
                    self.assertFalse(result.get('collateral_results'))
                self.assertEqual(result['current_results'][0]['status'], expected_status)
                self.assertEqual(state['inquiries'][0]['status'], expected_status)
                with_original = prepare_context(json.dumps(self._msg('image', text, kind)), json.dumps(s), images_present=True)
                self.assertEqual((with_original['fast'], with_original['image_mode']), ('no', 'yes'))
                ack = prepare_context(json.dumps(self._msg('ack', '收到')), out['state_json'])
                self.assertEqual(json.loads(ack['result_json'])['current_results'][0]['status'], expected_status)
                self.assertEqual(json.loads(ack['result_json'])['final_results'], [])

    def test_explicit_cancel_still_works_after_platform_recall_copy(self):
        original = {
            'message_id': 'fund-1', 'conversation_id': 'fund-cancel-check',
            'source_account_id': 'own', 'sender_id': 'own', 'message_direction': 'sent',
            'raw_text': '本方借7D 1亿', 'message_time': '2026-12-21T10:00:00+08:00',
        }
        initial = apply_events(original, None, [{
            'event_type': 'open', 'fields': {'funding_direction': '借', 'tenor': '7D', 'amount_wan': 10000},
        }])['state']
        recall = dict(original, message_id='fund-2', message_time='2026-12-21T10:00:01+08:00',
                      raw_text='[withdraw msg] ' + original['raw_text'])
        kept = prepare_context(json.dumps(recall), json.dumps(initial))
        self.assertEqual(json.loads(kept['result_json'])['message_analysis']['ignored_reason'], 'WITHDRAWN_COPY')
        self.assertEqual(json.loads(kept['state_json'])['inquiries'], initial['inquiries'])
        cancel = dict(original, message_id='fund-3', message_time='2026-12-21T10:00:02+08:00', raw_text='请撤单')
        result = prepare_context(json.dumps(cancel), kept['state_json'])
        self.assertEqual(json.loads(result['result_json'])['message_analysis']['intent'], 'CANCEL')
        inquiry, = json.loads(result['state_json'])['inquiries']
        self.assertEqual(inquiry['inquiry_id'], initial['inquiries'][0]['inquiry_id'])
        self.assertEqual(inquiry['status'], 'cancelled')


class PendingPriceResolution(unittest.TestCase):
    @staticmethod
    def _msg(mid, text, minute=0):
        return dict(message_id=mid, raw_text=text, source_account_id='local', conversation_id='resolution',
                    sender_id='local', message_direction='sent', message_time=f'2026-11-14T09:{minute:02d}:00+08:00')

    def test_explicit_target_recovers_price_from_its_own_ambiguity(self):
        out = apply_events(
            self._msg('open', '甲产品出7天3000万1.51%'), None,
            [{'event_type': 'open', 'fields': {'our_account_raw': '甲产品', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.51}}]
        )
        target = out['state']['inquiries'][0]['inquiry_id']
        out = apply_events(self._msg('proposal', '价格改1.53%，先别猜是哪笔', 1), out['state'],
                           [{'event_type': 'ambiguous', 'target_id': target, 'reason': 'target unclear'}])
        result = apply_events(self._msg('resolve', '刚才只改第一笔甲产品', 2), out['state'],
                              [{'event_type': 'update', 'target_id': target, 'resolve_issues': True, 'fields': {'rate_pct': 1.53}}])
        self.assertEqual(result['processing_status'], 'ok')
        self.assertEqual(result['current_results'][0]['fields']['rate_pct'], 1.53)
        self.assertEqual(result['current_results'][0]['status'], 'confirmed')
        self.assertIn('proposal', result['current_results'][0]['field_sources']['rate_pct']['message_ids'])


class PublicResultRegressions(unittest.TestCase):
    @staticmethod
    def _msg(mid, text, direction='sent'):
        return dict(message_id=mid, raw_text=text, source_account_id='local', conversation_id='public-view',
                    sender_id='local' if direction == 'sent' else 'peer', message_direction=direction,
                    message_time='2026-11-14T09:00:00+08:00')

    def test_optional_institution_question_preserves_confirmed_result(self):
        out = apply_events(
            self._msg('open', '甲产品出7天3000万1.51%'), None,
            [{'event_type': 'open', 'fields': {'our_account_raw': '甲产品', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.51}}]
        )
        iid = out['current_results'][0]['inquiry_id']
        out = apply_events(self._msg('question', '上家是哪家啊'), out['state'],
                           [{'event_type': 'question', 'target_id': iid, 'question_field': 'counterparty_institution_raw'}])
        self.assertEqual(out['processing_status'], 'ok')
        self.assertEqual(out['current_results'][0]['status'], 'confirmed')
        self.assertEqual(out['state']['pending_question']['question_field'], 'counterparty_institution_raw')

    def test_explanation_does_not_accept_earlier_shorthand_price(self):
        out = apply_events(self._msg('quote', '出1D 1.47%'), None,
                           [{'event_type': 'quote', 'fields': {'funding_direction': '出', 'tenor': '1D', 'rate_pct': 1.47}}])
        out = apply_events(self._msg('request', '46来5e？', 'received'), out['state'],
                           [{'event_type': 'open', 'fields': {'funding_direction': '出', 'tenor': '1D', 'amount_wan': 50000},
                             'field_sources': {'funding_direction': ['quote'], 'tenor': ['quote']}}])
        iid = out['current_results'][0]['inquiry_id']
        out = apply_events(self._msg('explain', '45一堆人塞我好券的'), out['state'],
                           [{'event_type': 'update', 'target_id': iid, 'fields': {'rate_pct': 1.46}, 'field_sources': {'rate_pct': ['request']}}])
        self.assertEqual(out['processing_status'], 'ok')
        self.assertEqual(out['current_results'][0]['status'], 'draft')
        self.assertIsNone(out['current_results'][0]['fields']['rate_pct'])


class QuoteReprice(unittest.TestCase):
    @staticmethod
    def _message(mid, text, sender='peer', minute=0):
        return dict(message_id=mid, raw_text=text, message_direction='received', sender_id=sender,
                    source_account_id='local', conversation_id='group', conversation_type='group',
                    message_time=f'2026-11-14T09:{minute:02d}:00+08:00')

    def seed(self):
        return apply_events(self._message('q', '出7天 1.51% 5000万起'), None,
                            [{'event_type': 'quote', 'fields': {'funding_direction': '借', 'tenor': '7D', 'rate_pct': 1.51}}])['state']

    def event(self):
        return {'event_type': 'quote', 'fields': {'funding_direction': '借', 'tenor': '7D', 'rate_pct': 1.62}}

    def test_same_issuer_can_reprice_with_prior_direction_and_minimum(self):
        out = apply_events(self._message('update', '7d涨1.62', minute=1), self.seed(), [self.event()])
        self.assertEqual(out['processing_status'], 'ok')
        quote = out['state']['quotes'][-1]
        self.assertEqual(quote['fields']['rate_pct'], 1.62)
        self.assertEqual(quote['fields']['funding_direction'], '借')
        self.assertEqual(quote['min_ticket_wan'], 5000)
        self.assertIn('q', quote['field_sources']['funding_direction']['message_ids'])

    def test_other_group_issuer_cannot_borrow_direction(self):
        out = apply_events(self._message('update', '7d涨1.62', sender='stranger', minute=1), self.seed(), [self.event()])
        self.assertEqual(out['processing_status'], 'needs_clarification')
        self.assertEqual(len(out['state']['quotes']), 1)


class QuoteSourceReference(unittest.TestCase):
    @staticmethod
    def _msg(mid, text, direction='sent'):
        return dict(message_id=mid, raw_text=text, source_account_id='local', conversation_id='quote-ref',
                    sender_id='local' if direction == 'sent' else 'peer', message_direction=direction,
                    message_time='2026-11-14T09:00:00+08:00')

    def test_known_quote_reference_resolves_to_field_source(self):
        out = apply_events(self._msg('quote', '出7天1.57%'), None,
                           [{'event_type': 'quote', 'fields': {'funding_direction': '出', 'tenor': '7D', 'rate_pct': 1.57}}])
        qid = out['state']['quotes'][0]['quote_id']
        out = apply_events(self._msg('request', '57给我点不', 'received'), out['state'],
                           [{'event_type': 'open', 'fields': {'funding_direction': '借', 'tenor': '7D'}, 'field_sources': {'tenor': [qid]}}])
        self.assertEqual(out['processing_status'], 'ok')
        item = out['current_results'][0]
        self.assertEqual(item['fields']['funding_direction'], '出')
        self.assertEqual(item['fields']['tenor'], '7D')
        self.assertIsNone(item['fields']['rate_pct'])
        self.assertIn('quote', item['field_sources']['tenor']['message_ids'])

    def test_unknown_quote_reference_remains_rejected(self):
        out = apply_events(self._msg('request', '57给我点不', 'received'), None,
                           [{'event_type': 'open', 'fields': {'tenor': '7D'}, 'field_sources': {'tenor': ['q-unknown']}}])
        self.assertEqual(out['processing_status'], 'needs_clarification')
        self.assertEqual(out['current_results'], [])


class WaitingStatus(unittest.TestCase):
    @staticmethod
    def _msg(mid, text):
        return dict(message_id=mid, raw_text=text, source_account_id='local', conversation_id='waiting',
                    sender_id='local', message_direction='sent', message_time='2026-11-14T09:00:00+08:00')

    def test_waiting_institution_keeps_confirmed_accounts(self):
        state = apply_events(
            self._msg('first', '青禾2号出7天3000万1.5% 对手户丰裕3号'), None,
            [{'event_type': 'open', 'fields': {'our_account_raw': '青禾2号', 'counterparty_account_raw': '丰裕3号',
                                               'funding_direction': '出', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5}}]
        )['state']
        out = prepare_context(json.dumps(self._msg('status', '青禾2 等示例理财')), json.dumps(state))
        self.assertEqual(out['fast'], 'yes')
        result = json.loads(out['result_json'])
        row = result['current_results'][0]
        self.assertEqual(row['fields']['counterparty_account_raw'], '丰裕3号')
        self.assertEqual(row['status'], 'confirmed')
        self.assertEqual(result['changes'], [])

    def test_explicit_change_is_not_discarded_as_waiting(self):
        state = apply_events(
            self._msg('first', '青禾2号出7天3000万1.5%'), None,
            [{'event_type': 'open', 'fields': {'our_account_raw': '青禾2号', 'funding_direction': '出',
                                               'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5}}]
        )['state']
        out = prepare_context(json.dumps(self._msg('status', '金额改4000万 等示例理财')), json.dumps(state))
        self.assertEqual(out['fast'], 'yes')
        result = json.loads(out['result_json'])
        # 2026-12-11 口径 M4：明确、带数值、目标唯一的修改直接生效，不再置 needs_clarification。
        # 本用例原意（明确修改不被当成“等待/状态句”丢弃）保留。
        self.assertEqual(result['processing_status'], 'ok')
        self.assertEqual(result['message_analysis']['intent'], 'MODIFY')
        self.assertEqual(len(result['business_records']), 1)
        record = result['business_records'][0]
        self.assertEqual(result['message_analysis']['target_quote_id'], record['quote_id'])
        self.assertEqual(record['review_status'], 'not_required')
        self.assertEqual(result['amendment_results'][0]['processing_status'], 'applied')
        self.assertEqual(result['current_results'][0]['fields']['amount_wan'], 4000)
        self.assertEqual(result['current_results'][0]['status'], 'confirmed')
        self.assertEqual(record['fields']['amount_wan'], 4000)
        self.assertEqual(record['fields']['our_account_raw'], '青禾2号')
        self.assertIsNone(record['fields']['counterparty_account_raw'])
        self.assertIsNone(record['fields']['counterparty_institution_raw'])
        self.assertEqual(record['fields']['tenor'], '7D')
        self.assertEqual(record['fields']['rate_pct'], 1.5)
        self.assertEqual(len(result['amendment_results']), 1)
        amendment = result['amendment_results'][0]
        self.assertEqual(amendment['quote_id'], record['quote_id'])
        self.assertEqual(amendment['processing_status'], 'applied')  # M4：直接生效（旧值 needs_clarification）
        self.assertIs(amendment['applied_to_candidate'], True)
        self.assertEqual(amendment['candidate_fields'], record['fields'])
        self.assertEqual(len(amendment['operations']), 1)
        operation = amendment['operations'][0]
        self.assertEqual(operation['field'], 'amount_wan')
        self.assertEqual(operation['old_value'], 3000)
        self.assertEqual(operation['new_value'], 4000)
        self.assertEqual(len(result['current_results']), 1)
        row = result['current_results'][0]
        self.assertEqual(row['fields'], record['fields'])
        self.assertEqual(row['status'], 'confirmed')  # M4（旧值 needs_clarification）
        self.assertEqual([x['fields']['amount_wan'] for x in result['final_results']], [4000])  # M4（旧值 []）


class WaitingStatusAcceptance(unittest.TestCase):
    @staticmethod
    def _message(mid, text, minute=0):
        return dict(message_id=mid, raw_text=text, source_account_id='review-local',
                    conversation_id='review-waiting', sender_id='review-local',
                    message_direction='sent', source_text_complete=True,
                    message_time=f'2026-11-14T09:{minute:02d}:00+08:00')

    def setUp(self):
        fields = dict(our_account_raw='广盈7号', counterparty_account_raw='金穗9',
                      funding_direction='出', tenor='1D', amount_wan=5000, rate_pct=1.5)
        seed = apply_events(self._message('seed', '广盈7号出隔夜5000万1.5% 对手户金穗9'),
                            None, [dict(event_type='open', fields=fields)])
        self.assertEqual(seed['processing_status'], 'ok')
        self.assertEqual(seed['current_results'][0]['status'], 'confirmed')
        self.state = seed['state']
        self.fields = seed['current_results'][0]['fields']

    def prepare(self, text):
        return prepare_context(json.dumps(self._message('waiting', text, 1)), json.dumps(self.state))

    def test_tenor_before_waiting_is_not_name_only_noop(self):
        result = self.prepare('7天 等示例理财')
        self.assertEqual(result['fast'], 'no', '带期限的消息不得当作纯名称等待直接完成')

    def test_unitless_number_before_waiting_is_not_name_only_noop(self):
        result = self.prepare('3000 等示例理财')
        self.assertEqual(result['fast'], 'no', '数字开头的消息不得当作纯名称等待直接完成')

    def test_k552_name_waiting_still_preserves_all_terms(self):
        result = self.prepare('广盈7 等光大理财')
        self.assertEqual(result['fast'], 'yes')
        out = json.loads(result['result_json'])
        self.assertEqual(out['processing_status'], 'ok')
        self.assertEqual(out['changes'], [])
        self.assertEqual(len(out['current_results']), 1)
        self.assertEqual(out['current_results'][0]['fields'], self.fields)
        self.assertEqual(out['current_results'][0]['status'], 'confirmed')


class EvidenceRepairs(unittest.TestCase):
    @staticmethod
    def _msg(ident, text, minute=0, direction='sent'):
        return dict(message_id=ident, source_account_id='local', conversation_id='private-test',
                    sender_id='local' if direction == 'sent' else 'peer', message_direction=direction,
                    message_time=f'2026-11-14T09:{minute:02d}:00+08:00', raw_text=text)

    def test_lending_word_is_not_misread_as_borrowing(self):
        self.assertEqual(_direction_from_source(self._msg('out', '借出隔夜2000万'), 'sender'), '出')
        self.assertEqual(_direction_from_source(self._msg('in', '借出隔夜2000万', direction='received'), 'sender'), '借')

    def quote(self, state=None, ident='q1', tenor='1D', minute=0):
        m = self._msg(ident, '出' + tenor + ' 1.5%', minute)
        return apply_events(m, state, [{'event_type': 'quote', 'fields': {'funding_direction': '出', 'tenor': tenor, 'rate_pct': 1.5}}])['state']

    def test_unique_quote_supplies_omitted_tenor_evidence(self):
        state = self.quote()
        current = self._msg('request', '46来5000w？', 2, 'received')
        out = apply_events(current, state, [{'event_type': 'open', 'fields': {'funding_direction': '出', 'tenor': '1D', 'amount_wan': 5000, 'rate_pct': 1.46}}])
        self.assertEqual(out['processing_status'], 'ok')
        trade = out['current_results'][0]
        self.assertEqual(trade['fields']['tenor'], '1D')
        self.assertEqual(trade['fields']['amount_wan'], 5000)
        self.assertIsNone(trade['fields']['rate_pct'])
        self.assertIn('q1', trade['field_sources']['tenor']['message_ids'])

    def test_multiple_quote_tenors_do_not_justify_model_guess(self):
        state = self.quote(self.quote(), ident='q2', tenor='7D', minute=1)
        out = apply_events(self._msg('request', '来5000w', 2, 'received'), state,
                           [{'event_type': 'open', 'fields': {'funding_direction': '出', 'tenor': '1D', 'amount_wan': 5000}}])
        self.assertEqual(out['processing_status'], 'needs_clarification')
        self.assertEqual(out['current_results'], [])

    def test_follow_on_is_new_amount_and_does_not_copy_accounts(self):
        parent = apply_events(
            self._msg('parent', '甲产品一号出4D 6050万 1.6%'), None,
            [{'event_type': 'open', 'fields': {'our_account_raw': '甲产品一号', 'funding_direction': '出', 'tenor': '4D', 'amount_wan': 6050, 'rate_pct': 1.6}}]
        )
        target = parent['current_results'][0]['inquiry_id']
        out = apply_events(
            self._msg('follow', '再来3K可以不', 1, 'received'), parent['state'],
            [{'event_type': 'update', 'target_id': target,
              'fields': {'our_account_raw': '甲产品一号', 'amount_wan': 3000, 'tenor': '4D', 'funding_direction': '出', 'rate_pct': 1.6}}]
        )
        self.assertEqual(out['processing_status'], 'ok')
        self.assertEqual(len(out['current_results']), 2)
        old, new = out['current_results']
        self.assertEqual(old['fields']['amount_wan'], 6050)
        self.assertEqual(old['status'], 'confirmed')
        self.assertEqual(new['fields']['amount_wan'], 3000)
        self.assertEqual(new['fields']['tenor'], '4D')
        self.assertEqual(new['fields']['rate_pct'], 1.6)
        self.assertIsNone(new['fields']['our_account_raw'])
        self.assertIsNone(new['fields']['counterparty_account_raw'])
        self.assertEqual(new['status'], 'draft')
        self.assertIn('parent', new['field_sources']['tenor']['message_ids'])

    def test_true_addition_is_not_follow_on(self):
        parent = apply_events(
            self._msg('parent', '甲产品一号出4D 6050万 1.6%'), None,
            [{'event_type': 'open', 'fields': {'our_account_raw': '甲产品一号', 'funding_direction': '出', 'tenor': '4D', 'amount_wan': 6050, 'rate_pct': 1.6}}]
        )
        target = parent['current_results'][0]['inquiry_id']
        out = apply_events(self._msg('add', '这笔再加3k', 1), parent['state'],
                           [{'event_type': 'update', 'target_id': target, 'amount_delta_wan': 3000, 'fields': {}}])
        self.assertEqual(len(out['current_results']), 1)
        self.assertEqual(out['current_results'][0]['fields']['amount_wan'], 9050)

    def test_answered_amount_question_does_not_consume_later_numeric_ack(self):
        parent = apply_events(
            self._msg('parent', '甲产品一号出4D 1.6%'), None,
            [{'event_type': 'open', 'fields': {'our_account_raw': '甲产品一号', 'funding_direction': '出', 'tenor': '4D', 'rate_pct': 1.6}}]
        )
        target = parent['current_results'][0]['inquiry_id']
        asked = apply_events(self._msg('question', '这笔多少万？', 1), parent['state'],
                             [{'event_type': 'question', 'question_field': 'amount_wan', 'target_id': target}])
        answered = apply_events(self._msg('answer', '3000', 2, 'received'), asked['state'],
                                [{'event_type': 'update', 'target_id': target, 'fields': {'amount_wan': 3000}}])
        self.assertIsNone(answered['state']['pending_question'])
        out = prepare_context(json.dumps(self._msg('ack', '1', 3, 'received')), json.dumps(answered['state']))
        self.assertEqual(out['fast'], 'yes')
        self.assertEqual(json.loads(out['result_json'])['current_results'][0]['fields']['amount_wan'], 3000)


class FinancialLanguageBoundaries(unittest.TestCase):
    def test_lend_synonyms_do_not_contain_borrow_intent(self):
        for text in ['出借3000万', '借出3000万']:
            self.assertEqual(_detect_directions(text), {'出'})
            self.assertEqual(_direction_from_source({'raw_text': text, 'message_direction': 'sent'}, 'sender'), '出')
        self.assertEqual(_detect_directions('不出借3000万'), set())

    def test_borrow_period_label_is_not_borrow_direction(self):
        text = '今天可以出1.04e，借期7D，报价1.39%'
        self.assertEqual(_detect_directions(text), {'出'})
        self.assertEqual(_direction_from_source({'raw_text': text, 'message_direction': 'sent'}, 'sender'), '出')

    def test_negative_clause_preserves_other_field_change(self):
        def m(i, t):
            return dict(message_id=i, raw_text=t, source_account_id='a', conversation_id='c',
                        sender_id='a', message_direction='sent', message_time='2026-11-25T09:00:00+08:00')
        a = prepare_context(json.dumps(m('a', '出7D1亿1.52%')))
        b = prepare_context(json.dumps(dict(m('b', '价格下调2bp，金额别改'), reply_to_message_id='a')), a['state_json'])
        r = json.loads(b['result_json'])
        f = r['amendment_results'][0]['candidate_fields']
        self.assertEqual(f['rate_pct'], 1.5)
        self.assertEqual(f['amount_wan'], 10000)

    def test_url_path_financial_tokens_do_not_become_evidence(self):
        text = '借款操作说明 https://example.invalid/7D/8500w/1.5%'
        self.assertEqual(_amounts(text), [])
        self.assertEqual(_rates(text), [])


class QuoteIntentBoundaries(unittest.TestCase):
    @staticmethod
    def _m(mid, text, direction='sent', minute=0):
        return dict(message_id=mid, raw_text=text, source_account_id='local', conversation_id='intent',
                    sender_id='local' if direction == 'sent' else 'peer', message_direction=direction,
                    message_time=f'2026-11-16T09:{minute:02d}:00+08:00')

    def test_fractional_basis_points_are_not_absolute_rates(self):
        self.assertEqual(_rates('1.55%，小于6000w +0.5bp'), [1.55])

    def test_price_question_cannot_open_an_inquiry_using_only_old_quotes(self):
        q = apply_events(self._m('q', '出隔夜1.45%'), None,
                         [{'event_type': 'quote', 'fields': {'funding_direction': '出', 'tenor': '1D', 'rate_pct': 1.45}}])
        proposal = {'event_type': 'open', 'fields': {'funding_direction': '出', 'tenor': '1D', 'rate_pct': 1.45},
                    'field_sources': {k: ['q'] for k in ('funding_direction', 'tenor', 'rate_pct')}}
        out = apply_events(self._m('question', '能便宜不', 'received', 1), q['state'], [proposal])
        self.assertEqual(out['current_results'], [])
        self.assertEqual(out['processing_status'], 'ok')

    def test_personal_lot_preference_is_a_condition_not_an_inquiry(self):
        out = prepare_context(json.dumps(self._m('preference', '我整量', 'received')))
        self.assertEqual(out['fast'], 'yes')
        r = json.loads(out['result_json'])
        self.assertEqual(r['current_results'], [])
        self.assertEqual(r['quote_results'][0]['fields']['additional_conditions']['lot']['mode'], 'whole')


if __name__ == '__main__':
    unittest.main()
