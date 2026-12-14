"""远端模糊查询的独立验收。只在内存里生成数据，检查实际发出的 NDJSON。"""

import json
import unittest
from fnmatch import fnmatchcase

from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.master_db_source import MasterDataDbSource


def _doc(key, kind, name, **fields):
    return dict(entity_id=key, primary_key='pk-' + key, entity_type=kind,
                name=name, active=True, reviewed=True, **fields)


def _leaves(node):
    """只识别这些合成文档用到的 ES 查询条件，不模拟分词器和相关性排序。"""
    if isinstance(node, list):
        for item in node:
            yield from _leaves(item)
    elif isinstance(node, dict):
        for op, spec in node.items():
            if op in ('term', 'terms', 'prefix', 'wildcard', 'match', 'multi_match', 'fuzzy'):
                yield op, spec
            else:
                yield from _leaves(spec)


def _types(query):
    found = set()
    for op, spec in _leaves(query):
        if op in ('term', 'terms') and 'entity_type' in spec:
            value = spec['entity_type']
            if isinstance(value, dict):
                value = value['value']
            found.update(value if isinstance(value, list) else [value])
    return found


def _matches(op, condition, field_value):
    if op == 'terms':
        return field_value in condition
    spec = condition if isinstance(condition, dict) else {'value': condition}
    value = spec.get('value', spec.get('query', ''))
    if op == 'wildcard':
        return fnmatchcase(field_value, value)
    if op == 'prefix':
        return field_value.startswith(value)
    if value == field_value:
        return True
    # 错字样例只有一个等长替换。设定前缀不能覆盖替换位置时才有资格召回。
    if op == 'fuzzy' or spec.get('fuzziness') not in (None, 0, '0'):
        prefix = spec.get('prefix_length', 0)
        return (len(value) == len(field_value) and value[:prefix] == field_value[:prefix]
                and sum(a != b for a, b in zip(value, field_value)) == 1)
    return False


def _recalls(query, doc):
    types = _types(query)
    if types and doc['entity_type'] not in types:
        return False
    for op, spec in _leaves(query):
        fields = ((field, spec) for field in spec['fields']) if op == 'multi_match' else spec.items()
        for field, condition in fields:
            field = field.split('^')[0].removesuffix('.keyword')
            if field not in ('name', 'short_name', 'aliases', 'code', 'codes'):
                continue
            values = doc.get(field, [])
            for value in values if isinstance(values, list) else [values]:
                if _matches(op, condition, value):
                    return True
    return False


class _Remote(EsFuzzyService):
    def __init__(self, *docs, fault=None):
        super().__init__(es_base_url='https://es.invalid', es_api_key='synthetic',
                         db_source=MasterDataDbSource(), preserve_existing=False)
        self.docs = docs
        self.batches = []
        self.fault = fault

    def _es_request(self, path, body=None, method=None, content_type=None):
        if (path.split('?')[0].split('/')[-1] != '_msearch' or method != 'POST'
                or not content_type.startswith('application/x-ndjson') or not body.endswith(b'\n')):
            raise AssertionError('ES_NDJSON_REQUIRED')
        records = [json.loads(line) for line in body.splitlines()]
        if not records or len(records) % 2:
            raise AssertionError('ES_NDJSON_PAIR_INVALID')
        batch = [item['query'] for item in records[1::2]]
        self.batches.append(batch)
        rows = []
        for query in batch:
            hits = [{'_source': doc, '_score': 1.0} for doc in self.docs if _recalls(query, doc)]
            rows.append({
                'status': 200, 'timed_out': False,
                '_shards': {'failed': 0, 'successful': 2, 'total': 2},
                'hits': {'hits': hits},
            })
        if self.fault is not None:
            rows[-1].update(self.fault)
        return {'responses': rows}

    @property
    def queries(self):
        return [query for batch in self.batches for query in batch]


def _leading_wildcards(queries):
    count = 0
    for op, spec in _leaves(queries):
        if op == 'wildcard':
            for cond in spec.values():
                pattern = cond['value'] if isinstance(cond, dict) else cond
                count += pattern.startswith(('*', '?'))
    return count


class RemoteFuzzyAcceptance(unittest.TestCase):
    def test_es01_unique_exact_alias_finishes_in_first_round(self):
        alias = '沄玥证券'
        remote = _Remote(_doc('A', 'institution', '沄玥金融服务有限公司', aliases=['星岛', alias]))
        result = remote.fuzzy_match({'text': alias})
        self.assertEqual(result['driver'], 'es-http')
        self.assertEqual([(h['primary_key'], h['matched_on'], h['match_stage']) for h in result['matches']],
                         [('pk-A', 'alias', 'exact')])
        self.assertEqual(len(remote.batches), 1)
        self.assertEqual(_leading_wildcards(remote.queries), 0)

    def test_es02_bounded_batches_keep_all_distinct_codes(self):
        docs = [_doc(str(i), 'bond', '墨岭', code=f'ZX{8310+i}.IB') for i in range(10)]
        remote = _Remote(*docs)
        result = remote.fuzzy_match({'text': '，'.join(doc['code'] for doc in docs)})
        self.assertCountEqual([(h['entity_id'], h['matched_on'], h['text']) for h in result['matches']],
                              [(d['entity_id'], 'code', d['code']) for d in docs])
        self.assertLessEqual(max(map(len, remote.batches)), 8)

    def _empty_institution(self):
        remote = _Remote()
        result = remote.fuzzy_match({'text': '潋泉银行'})
        self.assertEqual(result['matches'], [])
        self.assertGreater(len(remote.queries), 0)
        return remote

    def test_es03_empty_short_name_halves_total_queries(self):
        # 同一合成输入在旧版 09ad38d1 上为 4 + 20 条，分批本身不能算降载。
        remote = self._empty_institution()
        self.assertLessEqual(len(remote.queries), 12)

    def test_es04_empty_short_name_halves_leading_wildcards(self):
        # 同一旧版实测 180 个前导通配条件，防止将开销合并进少数大查询。
        self.assertLessEqual(_leading_wildcards(self._empty_institution().queries), 90)

    def test_es05_exact_hit_does_not_hide_typo_in_another_entity(self):
        remote = _Remote(_doc('A', 'institution', '沄玥证券'), _doc('B', 'bond', '蔚岚', code='ZX8542.IB'),
                         _doc('C', 'institution', '沄玥银行'))
        result = remote.fuzzy_match({'text': 'ZX8542.IB，芸玥证券'})
        # 旧版短名称首字错写时可能选择其无错字后缀。先确认两处实体均正确且未串牌照。
        self.assertCountEqual([(h['entity_id'], h['match_stage'], h['end']) for h in result['matches']],
                              [('B', 'exact', 9), ('A', 'fuzzy', 14)])

    def test_es06_repeated_mentions_retain_each_original_offset(self):
        name = '沄玥证券'
        remote = _Remote(_doc('A', 'institution', name))
        result = remote.fuzzy_match({'text': name + '，  ' + name + '、' + name})
        self.assertCountEqual([(h['text'], h['start'], h['end']) for h in result['matches']],
                              [(name, 0, 4), (name, 7, 11), (name, 12, 16)])

    def test_es07_manual_type_restricts_queries_and_output(self):
        alias = '羽虹晓岚'
        remote = _Remote(_doc('P', 'product', alias), _doc('S', 'plan', alias))
        result = remote.fuzzy_match({'text': alias, 'entity_types': ['prod']})
        self.assertEqual(result['searched_types'], ['product'])
        self.assertEqual([h['primary_key'] for h in result['matches']], ['pk-P'])
        self.assertTrue(remote.queries and all(_types(q) == {'product'} for q in remote.queries))

    def _assert_rejected(self, fault):
        remote = _Remote(_doc('A', 'institution', '沄玥证券'), _doc('B', 'institution', '潋泉银行'),
                         fault=fault)
        with self.assertRaises(RuntimeError):
            remote.fuzzy_match({'text': '沄玥证券，潋泉银行', 'entity_types': ['institution']})
        self.assertTrue(remote.batches)

    def test_es08_one_item_error_cannot_be_silently_ignored(self):
        self._assert_rejected({'status': 503, 'error': {'type': 'unavailable_shards_exception'}, 'hits': None})

    def test_es09_timed_out_row_with_hits_is_incomplete(self):
        self._assert_rejected({'timed_out': True})

    def test_es10_partially_failed_shards_with_hits_are_incomplete(self):
        self._assert_rejected({'_shards': {'total': 2, 'successful': 1, 'failed': 1}})

    def test_es11_same_alias_in_two_categories_preserves_both_exact_hits(self):
        alias = '珑岚晓汀'
        remote = _Remote(_doc('P', 'product', '珑岚基金', aliases=[alias]),
                         _doc('S', 'plan', '晓汀集合计划', aliases=[alias]))
        result = remote.fuzzy_match({'text': alias})
        self.assertCountEqual([(h['entity_type'], h['primary_key']) for h in result['matches']],
                              [('product', 'pk-P'), ('plan', 'pk-S')])

    def test_es12_first_character_typo_keeps_full_mention_and_correct_license(self):
        remote = _Remote(_doc('A', 'institution', '雾星云河银行'), _doc('B', 'institution', '雾星云河证券'))
        result = remote.fuzzy_match({'text': '鹜星云河银行'})
        self.assertEqual([(h['primary_key'], h['match_stage'], h['start'], h['end']) for h in result['matches']],
                         [('pk-A', 'fuzzy', 0, 6)])

    def test_es13_fallback_batches_also_stay_bounded(self):
        remote = self._empty_institution()
        self.assertLessEqual(max(map(len, remote.batches)), 8)


if __name__ == '__main__':
    unittest.main()
