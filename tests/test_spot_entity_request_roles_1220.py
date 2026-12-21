"""独立合成会话验证现券主查询与候选查询的边界。"""

import json
import unittest
from unittest.mock import Mock, patch

from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.spot_bond_workflow import finalize_spot_context, prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


_BOND = '259926.SH 25栖舟07'
_BOOK = f'{_BOND} 2.48/2.39 1400/2200'
_TICKET = f'【国利】1) {_BOND} 2.39 2200 12.17+0 青屿稳盈11号 出给 华夏理财合盈38号'


def _prepare(n, text, direction='received', state=None):
    message = {
        'conversation_id': 'synthetic-lookup-roles',
        'counterparty_name': '模拟联系人',
        'message_time': f'2026-12-17 09:34:{n:02d}',
        'message_id': f'q{n}',
        'message_direction': direction,
        'raw_text': text,
    }
    return prepare_spot_context(json.dumps(message, ensure_ascii=False), json.dumps(state or {}, ensure_ascii=False))


def _finish(prepared, *hints):
    return finalize_spot_context(
        json.dumps({'events': [], 'entity_type_hints': hints}, ensure_ascii=False),
        prepared['message_json'], prepared['state_json'],
        security_base_state_json=prepared['security_base_state_json'],
    )


def _hint(text, kind='bond'):
    return {'text': text, 'entity_types': [kind]}


class SpotEntityRequestRoleTests(unittest.TestCase):
    def _unpack(self, output):
        result = loads_workflow_object(output['result_json'], 'result')
        self.assertEqual(result['processing_status'], 'ok')
        self.assertIn('entity_lookup_requests', result)
        self.assertIsInstance(result['entity_lookup_requests'], list)
        return result, loads_workflow_object(output['state_json'], 'state')

    def _stable(self, prepared, *hints):
        plain, original = self._unpack(_finish(prepared))
        varied, after = self._unpack(_finish(prepared, *hints))
        self.assertEqual(after, original)
        for key in ('quote_results', 'current_results', 'deal_results', 'business_rows', 'entity_lookup_requests'):
            self.assertEqual(varied[key], plain[key], key)
        return varied, after

    def test_no_business_request_is_an_explicit_empty_list_with_or_without_hints(self):
        prepared = _prepare(1, '今天辛苦了')
        for output in (prepared, _finish(prepared), _finish(prepared, _hint('辛苦', 'plan'))):
            result, _ = self._unpack(output)
            self.assertEqual(result['entity_lookup_requests'], [])

    def test_received_book_and_forwarded_bond_keep_their_distinct_roles(self):
        for direction, role in (('received', 'quote_bond'), ('sent', 'mentioned_bond')):
            with self.subTest(direction=direction):
                prepared = _prepare(1, _BOOK, direction)
                initial, _ = self._unpack(prepared)
                request, = initial['entity_lookup_requests']
                self.assertEqual(request['role'], role)
                self.assertEqual((request['code'], request['market']), ('259926', 'SH'))
                self.assertEqual(request['entity_types'], ['bond'])
                if direction == 'received':
                    self.assertEqual(request['ref'], initial['quote_results'][0]['quote_id'])
                else:
                    self.assertFalse(initial['quote_results'])
                final, _ = self._stable(prepared, _hint('25栖舟07'), _hint('259926.SH'))
                self.assertEqual(final['entity_lookup_requests'], [request])

    def test_inquiry_counter_volume_and_oral_deal_are_identical_across_hint_variants(self):
        first = _prepare(1, f'{_BOND} 2.39 bid 2200', 'sent')
        inquiry, state = self._stable(first, _hint('25栖舟07'), _hint('259926.SH'))
        order, = state['inquiries']
        ref, = inquiry['entity_lookup_requests']
        self.assertEqual((ref['role'], ref['ref']), ('inquiry_bond', order['inquiry_id']))
        self.assertEqual(order['fields']['volume_wan'], 2200)

        second = _prepare(2, '栖舟 2.38 ofr 1600', state=state)
        revised, state = self._stable(second, _hint('栖舟'))
        self.assertEqual(revised['entity_lookup_requests'], [ref])
        fields = state['inquiries'][0]['fields']
        self.assertEqual((fields['volume_wan'], fields['counter_volume_wan']), (2200, 1600))
        self.assertFalse(state['deals'])

        third = _prepare(3, 'done', 'sent', state)
        confirmed, state = self._stable(third, _hint('done', 'product'))
        trade, = state['deals']
        self.assertEqual(trade['inquiry_id'], order['inquiry_id'])
        self.assertEqual(trade['confirmation_stage'], 'oral_done')
        self.assertEqual((trade['fields']['yield_pct'], trade['fields']['volume_wan']), (2.38, 1600))
        by_role = {q['role']: q['ref'] for q in confirmed['entity_lookup_requests']}
        self.assertEqual(by_role['inquiry_bond'], order['inquiry_id'])
        self.assertEqual(by_role['deal_bond'], trade['deal_id'])
        self.assertNotIn('llm_hint', by_role)

    def test_ticket_roles_are_preserved_even_when_model_suggests_the_same_entities(self):
        prepared = _prepare(1, _TICKET)
        result, state = self._stable(prepared, _hint('青屿稳盈11号', 'product'), _hint('华夏理财合盈38号', 'plan'))
        trade, = state['deals']
        requests = result['entity_lookup_requests']
        self.assertCountEqual([q['role'] for q in requests],
                              ['deal_bond', 'our_account'])
        by_role = {q['role']: q for q in requests}
        self.assertEqual(by_role['deal_bond']['ref'], trade['deal_id'])
        self.assertEqual(by_role['our_account']['raw_text'], '华夏理财合盈38号')
        self.assertNotIn('counterparty_account', by_role)
        self.assertEqual(trade['fields']['counterparty_account_raw'], '青屿稳盈11号')
        self.assertEqual(trade['fields']['counterparty_name'], trade['fields']['counterparty_account_raw'])
        self.assertNotIn('counterparty_institution', by_role)

    def test_optional_sidecar_candidates_are_grounded_deduplicated_and_separate(self):
        prepared = _prepare(1, _TICKET)
        candidate = _hint('259926.SH')
        output = _finish(prepared, candidate, candidate, _hint('国利', 'institution'),
                         _hint('合成未提及机构', 'institution'), _hint('青屿稳盈11号', 'unsupported'))
        result, _ = self._unpack(output)
        side = json.loads(output['entity_lookup_requests_json'])
        self.assertEqual([q for q in side if q['role'] != 'llm_hint'], result['entity_lookup_requests'])
        hints = [q for q in side if q['role'] == 'llm_hint']
        self.assertLessEqual(len(hints), 1)
        for hint in hints:
            self.assertEqual((hint['raw_text'], hint['entity_types']), ('259926.SH', ['bond']))

    def test_legacy_explicit_hints_do_not_preempt_spot_queries_or_focus(self):
        def request(code, role):
            return {'code': code, 'market': 'SH', 'raw_text': f'{code}.SH', 'entity_types': ['bond'], 'role': role}

        def resolved(service, code, market, name, **kwargs):
            return {'entity_id': code, 'entity_type': 'bond', 'code': code, 'match_status': 'matched'}, None

        def resolve(requests, domain='spot_bond'):
            service = Mock(spec=EsFuzzyService)
            service._can_use_remote_prefetch.return_value = True
            with patch('huaxia.es_sync_fuzzy.resolve_bond_identity', side_effect=resolved) as lookup:
                output = EsFuzzyService.resolve_corpus_entities(
                    service, domain, {'raw_text': ''}, {}, entity_lookup_requests=requests, turn_budget_s=-1,
                )
            prefetched = [key for call in service._prefetch_mentions_msearch.call_args_list for key in call.args[0]]
            return prefetched, [call.args[1] for call in lookup.call_args_list], output['slots']['focus_bond'], output['items']

        formal = [request('259926', 'inquiry_bond'), request('259929', 'quote_bond')]
        optional = request('259923', 'llm_hint')
        plain = resolve(formal)
        self.assertEqual(plain[1], ['259926', '259929'])
        self.assertEqual(plain[2]['entity_id'], '259926')
        self.assertEqual(resolve([optional, *formal]), plain)
        self.assertEqual(resolve([optional]), resolve([]))
        self.assertEqual(resolve([optional], 'money_market')[1], ['259923'])
