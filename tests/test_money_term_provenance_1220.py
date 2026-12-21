"""资金工作流的合成会话。只在原始消息能选定某一档时承接期限。"""

import json
import unittest

from huaxia import context_workflow
from huaxia.workflow_wire import loads_workflow_object


_MARKET = '今日可出 10天 18天 24天 2亿 1.73%'
_ASK = '10天还有吗？你们能出吗？'
_SIZE = '3700万，能出吗？'
_QUESTION = {'event_type': 'question', 'question_field': 'acceptance'}
_ACK = {'event_type': 'ack'}


def _message(n, text, direction='received', **extra):
    return {
        'conversation_id': 'synthetic-tenor-selection',
        'source_account_id': 'local-desk',
        'message_id': f'm{n}',
        'message_time': f'2026-12-17 10:01:{n:02d}',
        'sender_id': 'local-trader' if direction == 'sent' else 'external-client',
        'message_direction': direction,
        'raw_text': text,
        'deal_condition_rule': 'oral_required',
        **extra,
    }


def _turn(message, state=None, *events):
    prepared = context_workflow.prepare_context(
        json.dumps(message, ensure_ascii=False), json.dumps(state or {}, ensure_ascii=False),
    )
    if prepared['fast'] == 'yes':
        output = prepared
    else:
        output = context_workflow.contextual_result(
            json.dumps({'events': events}, ensure_ascii=False),
            prepared['message_json'], prepared['state_json'],
            security_base_state_json=prepared['security_base_state_json'],
        )
    result = loads_workflow_object(output['result_json'], 'result')
    result['state'] = loads_workflow_object(output['state_json'], 'state')
    return result


def _open(sources, tenor='10D', **terms):
    return {
        'event_type': 'open',
        'fields': {'tenor': tenor, 'funding_direction': '出', 'amount_wan': 3700, **terms},
        'field_sources': {'tenor': list(sources)},
    }


class MoneyTermProvenanceTests(unittest.TestCase):
    def _market(self, **extra):
        state = _turn(_message(1, _MARKET, 'sent', **extra))['state']
        quotes = state['quotes']
        self.assertEqual([q['fields']['tenor'] for q in quotes], ['10D', '18D', '24D'])
        self.assertEqual({q['source_message_id'] for q in quotes}, {'m1'})
        self.assertEqual({q['fields']['amount_wan'] for q in quotes}, {20000})
        self.assertEqual({q['split_from_quote_id'] for q in quotes[1:]}, {quotes[0]['quote_id']})
        self.assertFalse(state['inquiries'])
        return state

    def _asked(self, **extra):
        return _turn(_message(2, _ASK, **extra), self._market(**extra), _QUESTION)['state']

    def _assert_same_turn(self, left, right):
        # 比较完整的持久化状态，尤其是证据、询价历史、待答问题、错误标志和版本。
        for key in ('state', 'processing_status', 'issues', 'business_rows', 'money_rows',
                    'money_row_links', 'current_results', 'deal_results'):
            self.assertEqual(left.get(key), right.get(key), key)

    def test_availability_question_is_stable_across_model_interpretations(self):
        market = self._market()
        events = (
            _QUESTION,
            {'event_type': 'question', 'question_field': 'collateral'},
            {'event_type': 'collateral'},
            {'event_type': 'open', 'fields': {'tenor': '10D', 'funding_direction': '出'}},
        )
        for text in (_ASK, '10D有吗？能出么？'):
            reference = _turn(_message(2, text), market, _QUESTION)
            for event in events:
                with self.subTest(text=text, interpretation=event.get('question_field', event['event_type'])):
                    result = _turn(_message(2, text), market, event)
                    state = result['state']
                    self.assertEqual(result['processing_status'], 'ok')
                    self.assertEqual(state['quotes'], market['quotes'])
                    self.assertFalse(state['inquiries'])
                    self.assertFalse(state.get('deals'))
                    self.assertFalse(state.get('issues'))
                    self.assertEqual(state['version'], market['version'] + 1)
                    self.assertEqual(state['seen_message_ids'], ['m1', 'm2'])
                    pending = state.get('pending_question')
                    if pending:
                        self.assertNotEqual(pending['question_field'], 'collateral')
                        self.assertEqual((pending['asked_by'], pending['message_id']), ('received', 'm2'))
                        self.assertIsNone(pending.get('target_id'))
                    self._assert_same_turn(result, reference)

    def _check_follow_up(self, text, selection, allowed):
        state = self._asked()
        reference = _turn(_message(3, text), state, _open([selection]))
        for ids in (['m3'], ['m1'], ['m2'], ['m3', 'm2'], ['m2', 'm3'], ['m1', 'm2', 'm3', 'm2']):
            with self.subTest(sources=ids):
                result = _turn(_message(3, text), state, _open(ids))
                after = result['state']
                self.assertEqual(result['processing_status'], 'ok')
                inquiry, = after['inquiries']
                self.assertEqual(inquiry['status'], 'draft')
                fields = inquiry['fields']
                self.assertEqual((fields['funding_direction'], fields['tenor'], fields['amount_wan']), ('出', '10D', 3700))
                self.assertEqual(fields['rate_pct'], 1.73)
                proof = inquiry['field_sources']
                self.assertEqual(proof['amount_wan']['message_ids'], ['m3'])
                self.assertEqual(proof['rate_pct']['quote_id'], state['quotes'][0]['quote_id'])
                self.assertIn(selection, proof['tenor']['message_ids'])
                self.assertLessEqual(set(proof['tenor']['message_ids']), allowed)
                self.assertEqual(inquiry['history'][-1]['field_sources']['tenor'], proof['tenor'])
                self.assertFalse(after.get('deals'))
                self._assert_same_turn(result, reference)

    def test_current_single_tenor_is_direct_evidence(self):
        self._check_follow_up('10天 3700万，能出吗？', 'm3', {'m1', 'm2', 'm3'})

    def test_implicit_tenor_requires_the_selection_and_excludes_the_amount_only_message(self):
        self._check_follow_up(_SIZE, 'm2', {'m1', 'm2'})

    def test_a_single_availability_question_then_an_amount_has_one_consistent_history(self):
        market = self._market()
        reference = None
        variants = (
            (_QUESTION, ['m2']),
            ({'event_type': 'question', 'question_field': 'collateral'}, ['m1']),
            ({'event_type': 'open', 'fields': {'tenor': '10D', 'funding_direction': '出'}}, ['m3', 'm2', 'm1']),
        )
        for event, ids in variants:
            with self.subTest(sources=ids):
                selection = _turn(_message(2, '10天还能出吗？'), market, event)
                self.assertFalse(selection['state']['inquiries'])
                result = _turn(_message(3, '我拿3700万行吗？'), selection['state'], _open(ids))
                inquiry, = result['state']['inquiries']
                self.assertEqual(inquiry['fields']['tenor'], '10D')
                self.assertEqual(inquiry['fields']['amount_wan'], 3700)
                proof = inquiry['field_sources']['tenor']['message_ids']
                self.assertIn('m2', proof)
                self.assertNotIn('m3', proof)
                if reference is None:
                    reference = selection, result
                self._assert_same_turn(selection, reference[0])
                self._assert_same_turn(result, reference[1])

    def test_a_new_explicit_tenor_excludes_the_previous_question_on_a_different_tenor(self):
        state = self._asked()
        request = _message(3, '18天 3700万，能出吗？')
        reference = _turn(request, state, _open(['m3'], '18D'))
        for ids in (['m1'], ['m1', 'm2', 'm3']):
            with self.subTest(sources=ids):
                result = _turn(request, state, _open(ids, '18D'))
                inquiry, = result['state']['inquiries']
                self.assertEqual(inquiry['fields']['tenor'], '18D')
                proof = inquiry['field_sources']
                self.assertIn('m3', proof['tenor']['message_ids'])
                self.assertNotIn('m2', proof['tenor']['message_ids'])
                self.assertEqual(proof['rate_pct']['quote_id'], state['quotes'][1]['quote_id'])
                self._assert_same_turn(result, reference)

    def _assert_no_selected_term(self, result):
        self.assertFalse(result.get('deal_results'))
        self.assertFalse(result['state'].get('deals'))
        for inquiry in result['state']['inquiries']:
            self.assertIsNone(inquiry['fields'].get('tenor'))
            self.assertIsNone(inquiry['fields'].get('rate_pct'))
            self.assertNotIn('tenor', inquiry.get('field_sources', {}))

    def test_a_shared_publication_cannot_pick_its_own_tenor(self):
        state = self._market()
        for source in ('m1', state['quotes'][0]['quote_id']):
            with self.subTest(source=source):
                self._assert_no_selected_term(_turn(_message(2, _SIZE), state, _open([source])))

    def test_structured_quote_selection_beats_an_earlier_question_on_another_tenor(self):
        state = self._asked()
        selected = state['quotes'][1]['quote_id']
        result = _turn(_message(3, _SIZE, target_quote_id=selected), state, _open(['m1'], '18D'))
        inquiry, = result['state']['inquiries']
        self.assertEqual((inquiry['fields']['tenor'], inquiry['fields']['amount_wan']), ('18D', 3700))
        self.assertEqual(inquiry['field_sources']['rate_pct']['quote_id'], selected)
        self.assertEqual(inquiry['field_sources']['tenor']['message_ids'], ['m1'])
        self.assertFalse(result['state'].get('deals'))

    def test_another_group_participant_cannot_use_the_first_clients_selection(self):
        state = self._asked(conversation_type='group')
        other = _message(3, _SIZE, conversation_type='group', sender_id='another-client')
        for source in ('m2', 'm1'):
            with self.subTest(source=source):
                self._assert_no_selected_term(_turn(other, state, _open([source])))

    def test_explicit_bid_and_size_survive_and_only_the_opposite_party_can_accept(self):
        state = self._asked()
        question = _message(3, '10天 3700万 1.91%，你们能出吗？')
        priced = _turn(question, state, _open(['m3'], rate_pct=1.91))['state']
        inquiry, = priced['inquiries']
        self.assertEqual((inquiry['fields']['rate_pct'], inquiry['fields']['amount_wan']), (1.91, 3700))
        self.assertEqual(inquiry['field_sources']['rate_pct']['message_ids'], ['m3'])
        self.assertFalse(priced.get('deals'))
        proposal = _turn(_message(4, '我要'), priced, _ACK)['state']
        self.assertFalse(proposal.get('deals'))
        same = _turn(_message(5, '好'), proposal, _ACK)
        self.assertFalse(same['state'].get('deals'))
        self.assertEqual(same['state']['inquiries'], proposal['inquiries'])
        opposite = _turn(_message(5, '好', 'sent'), proposal, _ACK)
        trade, = opposite['state']['deals']
        self.assertEqual(trade['inquiry_id'], inquiry['inquiry_id'])
        self.assertEqual((trade['fields']['tenor'], trade['fields']['amount_wan'], trade['fields']['rate_pct']),
                         ('10D', 3700, 1.91))
