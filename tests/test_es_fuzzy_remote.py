"""远程模糊匹配的请求边界，使用内存传输和可控时钟。"""
import io
import json
import unittest
from unittest.mock import patch

from huaxia.es_sync_fuzzy import EsFuzzyService


class RecordingTransport:
    def __init__(self):
        self.calls = []
        self.clock = 0.0
        self.delay = 0.0
        self.response = None
        self.has_grams = False
        self.codes = []

    def open(self, request, timeout):
        bodies = [json.loads(line) for line in (request.data or b'').splitlines()[1::2]]
        self.calls.append((request.selector, bodies, timeout))
        self.clock += self.delay
        payload = self.response
        if payload is None:
            rows = []
            for body in bodies:
                hits = []
                query = body['query']['bool']
                for clause in query['filter']:
                    check = clause.get('exists', {})
                    if self.has_grams and check.get('field') == 'name.gram':
                        hits.append({'matched_queries': [check['_name']]})
                    et = clause.get('term', {}).get('entity_type')
                    for doc in self.codes:
                        if et != doc['entity_type'] or any(
                            doc.get(key) == val for c in query.get('must_not', []) for key, val in c['term'].items()
                        ):
                            continue
                        if any(
                            c.get('term', {}).get('code') == doc['code']
                            or ('code' in c.get('wildcard', {}) and c['wildcard']['code']['value'].strip('*') in doc['code'])
                            for c in query['should']
                        ):
                            hits.append({'_source': doc})
                rows.append({'hits': {'hits': hits[:body['size']]}})
            payload = {'responses': rows}
        return io.BytesIO(json.dumps(payload).encode())


class RemoteSearchTest(unittest.TestCase):
    def setUp(self):
        self.transport = RecordingTransport()
        self.service = EsFuzzyService(es_base_url='http://example.invalid', es_timeout=5)
        self.service._opener = lambda: self.transport

    def test_shared_time_budget_and_no_leak_into_non_search_requests(self):
        transport = self.transport
        transport.delay = 3
        with patch('huaxia.es_sync_fuzzy.time.monotonic', side_effect=lambda: transport.clock):
            with self.assertRaises(TimeoutError):
                self.service.fuzzy_match({'text': '云鹭示范银行', 'entity_types': ['institution']})
            self.assertEqual([t for _, _, t in transport.calls], [5, 2])
            self.assertEqual(self.service.es_timeout, 5)
            self.service._es_request('/_count')
            self.assertEqual(transport.calls[-1][2], 5)

    def test_identical_search_bodies_are_sent_only_once_per_turn(self):
        self.service.fuzzy_match({'text': '云鹭示范银行，云鹭示范银行'})
        bodies = [json.dumps(b, sort_keys=True) for _, batch, _ in self.transport.calls for b in batch]
        self.assertTrue(bodies)
        self.assertEqual(len(bodies), len(set(bodies)))

    def test_bad_hit_container_cannot_trigger_more_searches(self):
        self.transport.response = {'responses': [{'status': 200, 'hits': {}}]}
        with self.assertRaisesRegex(RuntimeError, 'ELASTICSEARCH_MSEARCH_INVALID'):
            self.service.fuzzy_match({'text': '云鹭示范银行', 'entity_types': ['institution']})
        self.assertEqual(len(self.transport.calls), 1)

    def test_inactive_and_unreviewed_cannot_fill_the_candidate_window(self):
        self.transport.codes = [
            {'entity_type': 'bond', 'entity_id': str(i), 'code': f'653821{i:02}',
             'active': bool(i % 2), 'reviewed': not bool(i % 2)}
            for i in range(40)
        ]
        self.transport.codes.append({'entity_type': 'bond', 'entity_id': 'live', 'code': '65382141'})
        result = self.service.fuzzy_match({'text': '653821', 'entity_types': ['bond'], 'size': 5})
        self.assertEqual([m['entity_id'] for m in result['matches']], ['live'])

    def test_exact_code_does_not_hide_other_requested_type(self):
        token = '654321098765432'
        self.transport.codes = [
            {'entity_type': 'institution', 'entity_id': 'a', 'code': token},
            {'entity_type': 'bond', 'entity_id': 'b', 'code': token + '8'},
        ]
        result = self.service.fuzzy_match({'text': token, 'entity_types': ['institution', 'bond']})
        self.assertEqual({m['entity_id'] for m in result['matches']}, {'a', 'b'})

    def test_compound_code_list_shares_exact_searches_and_preserves_positions(self):
        codes = [f'{641000 + i}.IB' for i in range(12)]
        self.transport.codes = [
            {'entity_type': 'bond', 'entity_id': code, 'code': code} for code in codes
        ]
        text = '，'.join(codes)
        result = self.service.fuzzy_match({'text': text, 'entity_types': ['bond']})
        self.assertEqual([m['code'] for m in result['matches']], codes)
        self.assertTrue(all(text[m['start']:m['end']] == m['code'] for m in result['matches']))
        self.assertEqual(len(self.transport.calls), 1)

    def test_saturated_exact_group_is_rechecked_before_deciding_uniqueness(self):
        codes = [f'{643000 + i}.IB' for i in range(9)]
        self.transport.codes = [
            {'entity_type': 'bond', 'entity_id': f'tie{i}', 'code': codes[0]} for i in range(60)
        ] + [{'entity_type': 'bond', 'entity_id': code, 'code': code} for code in codes[1:]]
        result = self.service.fuzzy_match({'text': '，'.join(codes), 'entity_types': ['bond'], 'size': 80})
        self.assertEqual(len(result['matches']), 68)
        self.assertEqual({m['code'] for m in result['matches']}, set(codes))
        self.assertFalse(any(
            'wildcard' in c for _, batch, _ in self.transport.calls for body in batch
            for c in body['query']['bool'].get('should', [])
        ))

    def test_scoring_time_is_included_in_remote_search_budget(self):
        self.transport.codes = [{'entity_type': 'bond', 'entity_id': 'a', 'code': '653821.IB'}]
        score = self.service._parse_es_row_hits

        def slow_score(*args):
            self.transport.clock += 6
            return score(*args)

        with (
            patch('huaxia.es_sync_fuzzy.time.monotonic', side_effect=lambda: self.transport.clock),
            patch.object(self.service, '_parse_es_row_hits', side_effect=slow_score),
            self.assertRaises(TimeoutError),
        ):
            self.service.fuzzy_match({'text': '653821.IB', 'entity_types': ['bond']})

    def test_local_index_never_uses_remote_transport(self):
        self.service.es_base_url = ''
        result = self.service.fuzzy_match({'text': '云鹭示范银行'})
        self.assertEqual(result['driver'], 'es-local-index')
        self.assertEqual(self.transport.calls, [])

    def test_gram_field_avoids_name_scans_without_changing_legacy_fallback(self):
        for has_grams in (True, False):
            with self.subTest(indexed=has_grams):
                self.transport.calls.clear()
                self.transport.has_grams = has_grams
                self.service.fuzzy_match({'text': '云鹭示范银行'})
                self.assertLessEqual(len(self.transport.calls), 3)
                conditions = [
                    item for _, batch, _ in self.transport.calls for body in batch
                    for item in body['query']['bool'].get('should', [])
                ]
                self.assertTrue(any('name.gram' in c.get('multi_match', {}).get('fields', []) for c in conditions))
                leading = [
                    opt for c in conditions for opt in c.get('wildcard', {}).values()
                    if opt['value'].startswith(('*', '?'))
                ]
                self.assertEqual(bool(leading), not has_grams)
                if has_grams:
                    self.assertFalse(any(c.get('multi_match', {}).get('prefix_length') == 0 for c in conditions))

    def test_plan_grams_skip_common_boilerplate_but_preserve_issue_and_full_span(self):
        self.transport.has_grams = True
        name = '云鹭示范合集合资产管理计划第37号'
        result = self.service.fuzzy_match({'text': name})
        gram_inputs = {
            c['multi_match']['query'] for _, batch, _ in self.transport.calls for body in batch
            for c in body['query']['bool'].get('should', [])
            if 'name.gram' in c.get('multi_match', {}).get('fields', [])
        }
        self.assertIn('云鹭示范合第37号', gram_inputs)
        self.assertNotIn(name, gram_inputs)
        self.assertTrue(any(t['text'] == name for t in result['tokens']))

    def test_untyped_fragment_needs_stronger_evidence_than_standalone_name(self):
        self.transport.has_grams = True
        fragment = '皓月松岚清泉'

        def required_percent(text):
            self.transport.calls.clear()
            self.service.fuzzy_match({'text': text})
            return {
                int(q['minimum_should_match'].rstrip('%')) for _, batch, _ in self.transport.calls for body in batch
                for c in body['query']['bool'].get('should', []) for q in [c.get('multi_match', {})]
                if 'name.gram' in q.get('fields', []) and q['query'] == fragment
            }

        standalone = required_percent(fragment)
        partial = required_percent(fragment + '，云鹭示范银行')
        self.assertTrue(standalone and partial)
        self.assertGreater(min(partial), max(standalone))

    def test_single_typed_name_has_two_round_trips_including_scoped_gram_check(self):
        self.transport.has_grams = True
        for selected in (['institution'], ['plan', 'product']):
            with self.subTest(count=len(selected)):
                self.transport.calls.clear()
                self.service.fuzzy_match({'text': '皓月松岚清泉', 'entity_types': selected})
                self.assertEqual(len(self.transport.calls), 2)
                for _, batch, _ in self.transport.calls:
                    for body in batch:
                        allowed = set()
                        for item in body['query']['bool']['filter']:
                            if 'term' in item:
                                allowed.add(item['term']['entity_type'])
                            if 'terms' in item:
                                allowed.update(item['terms']['entity_type'])
                        self.assertTrue(allowed and allowed.issubset(selected))

    def test_unused_fallback_failure_cannot_hide_a_successful_prefix_result(self):
        empty = {'hits': {'hits': []}}
        index = {'hits': {'hits': [{'matched_queries': ['hx_gram']}]}}
        failed = {'timed_out': True, 'hits': {'hits': []}}
        doc = {'entity_type': 'institution', 'entity_id': 'bank', 'name': '云鹭示范银行股份有限公司'}
        match = {'hits': {'hits': [{'_source': doc}]}}
        payload = {'text': '云鹭示范银行', 'entity_types': ['institution']}
        first = {'responses': [empty, index]}
        with patch.object(self.service, '_es_request', side_effect=[first, {'responses': [match, failed]}]):
            result = self.service.fuzzy_match(payload)
            self.assertEqual([m['entity_id'] for m in result['matches']], ['bank'])
        with (
            patch.object(self.service, '_es_request', side_effect=[first, {'responses': [empty, failed]}]),
            self.assertRaisesRegex(RuntimeError, 'MSEARCH_TIMEOUT'),
        ):
            self.service.fuzzy_match(payload)

    def test_failed_gram_check_is_irrelevant_for_an_exact_name(self):
        doc = {'entity_type': 'institution', 'entity_id': 'bank', 'name': '云鹭示范银行'}
        self.transport.response = {'responses': [{'hits': {'hits': [{'_source': doc}]}}, {'status': 503, 'error': {}}]}
        result = self.service.fuzzy_match({'text': doc['name'], 'entity_types': ['institution']})
        self.assertEqual([m['entity_id'] for m in result['matches']], ['bank'])

    def test_an_ocr_hit_is_not_replaced_by_a_generic_inner_plan_suffix(self):
        suffix = '集合资产管理计划第25号'
        text = '桦岚青和泉' + suffix
        target = {'entity_type': 'plan', 'entity_id': 'first', 'name': '水' + text[1:]}
        other = {'entity_type': 'plan', 'entity_id': 'second', 'name': '鹭岛示范泉' + suffix}

        def reply(path, body, **kwargs):
            rows = []
            for line in body.splitlines()[1::2]:
                q = json.loads(line)['query']['bool']
                hits = []
                if any('exists' in c for c in q['filter']):
                    hits = [{'matched_queries': ['hx_gram']}]
                for clause in q.get('should', []):
                    match = clause.get('multi_match', {})
                    if 'name.gram' in match.get('fields', []):
                        if match['query'].startswith('桦岚'):
                            hits = [{'_source': target}]
                        elif match['query'].startswith('泉'):
                            hits = [{'_source': other}]
                rows.append({'hits': {'hits': hits}})
            return {'responses': rows}

        with patch.object(self.service, '_es_request', side_effect=reply):
            result = self.service.fuzzy_match({'text': text, 'entity_types': ['plan']})
        self.assertEqual([(m['entity_id'], m['start'], m['end']) for m in result['matches']], [('first', 0, len(text))])
