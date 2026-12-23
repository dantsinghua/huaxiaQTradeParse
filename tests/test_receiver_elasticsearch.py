"""模糊匹配接口按请求中的类型分别查 ES，同一片段的多种命中都保留。"""
import hashlib
import json
import os
import sys
import threading
import unittest
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'deploy' / 'intranet'))

from runtime.es_search import load_es  # noqa: E402
from runtime.feed import BatchServer, BatchHandler, ContractError  # noqa: E402


def source(entity_id, entity_type, name, aliases=(), codes=None):
    return {
        'entity_id': entity_id, 'entity_type': entity_type, 'name': name, 'aliases': list(aliases),
        'version': 1, 'reviewed': True, 'metadata': codes or {'active': True}, 'status': 'active', 'active': True,
    }


HITS = {
    'institution': source('org-1', 'institution', '中信证券股份有限公司', ['中信'], {'institution_code': 'ORG001', 'active': True}),
    'bond': source('bond-1', 'bond', '中信转债', ['中信'], {'bond_code': '010203', 'active': True}),
    'plan': source('plan-1', 'plan', '海岳国际信托锦程8号集合资金资产管理计划', ['海岳信托锦程8号'], {'plan_code': 'PLAN008', 'active': True}),
    'product': source('prod-1', 'product', '华夏理财固收纯债汇盈2号理财产品', ['汇盈2号'], {'product_code': 'PROD002', 'active': True}),
}


class Elasticsearch(BaseHTTPRequestHandler):
    seen = []
    codes = {}

    def do_POST(self):
        length = int(self.headers.get('Content-Length', '0'))
        lines = self.rfile.read(length).decode('utf-8').splitlines()
        queries = [json.loads(lines[index]) for index in range(1, len(lines), 2)]
        self.seen.extend(queries)
        rows = []
        for query in queries:
            hits = [{'_score': 2.5, '_source': hit} for hit in resolve_hits(query)]
            rows.append({'hits': {'hits': hits}})
        payload = json.dumps({'responses': rows}).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, fmt, *args):
        return


class FuzzyMatchTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(('127.0.0.1', 0), Elasticsearch)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        host, port = cls.server.server_address
        cls.base = f'http://{host}:{port}'

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        Elasticsearch.seen = []
        Elasticsearch.codes = {}

    def catalog(self, **env):
        values = {
            'ES_BASE_URL': self.base,
            'ES_INDEX': 'huaxia-master',
            'ES_API_KEY': 'es-token',
            'ES_ENTITY_TYPES': 'institution,bond,account,product',
            'ES_FIELDS_INSTITUTION': 'name,alias,code',
            'ES_FIELDS_BOND': 'name,alias,code',
            'ES_FIELDS_ACCOUNT': 'name,alias',
            'ES_FIELDS_PRODUCT': 'name,alias',
        }
        values.update(env)
        return catalog_from(values)

    def test_one_span_keeps_institution_and_bond(self):
        text = '前缀中信后缀'
        result = self.catalog().match({'entity_types': ['机构', '债券'], 'text': text})
        self.assertEqual([(item['entity_type'], item['text']) for item in result['matches']], [
            ('institution', '中信'), ('bond', '中信')])
        for item in result['matches']:
            self.assertEqual(text[item['start']:item['end']], '中信')
            self.assertEqual(item['matched_on'], 'alias')
            self.assertLessEqual(item['score'], 1)
        self.assertEqual(result['matches'][0]['entity_id'], 'org-1')
        self.assertEqual(result['matches'][1]['entity_id'], 'bond-1')
        self.assertEqual(result['matches'][0]['entity_type_label'], '机构')
        self.assertFalse(result['truncated'])

    def test_code_only_bond_does_not_reuse_the_alias(self):
        text = '前缀中信，010203'
        result = self.catalog(ES_FIELDS_BOND='code').match({'entity_types': ['institution', 'bond'], 'text': text})
        self.assertEqual([(item['entity_type'], item['text'], item['matched_on']) for item in result['matches']], [
            ('institution', '中信', 'alias'), ('bond', '010203', 'code')])
        bond_queries = [query for query in Elasticsearch.seen if query_type(query) == 'bond']
        self.assertTrue(bond_queries)
        for query in bond_queries:
            self.assertNotIn('must', query['query']['bool'])
            fields = [field for clause in query['query']['bool']['should'] for field in clause['term']]
            self.assertTrue(fields)
            self.assertFalse(any(field.startswith('name') or field.startswith('aliases') for field in fields))

    def test_exact_name_alias_or_code_each_returns(self):
        catalog = self.catalog()
        by_name = catalog.match({'entity_types': ['institution'], 'text': '中信证券股份有限公司'})
        self.assertEqual(by_name['matches'][0]['matched_on'], 'name')
        self.assertEqual(by_name['matches'][0]['match_stage'], 'exact')
        by_alias = catalog.match({'entity_types': ['institution'], 'text': '见中信'})
        alias_hit = next(item for item in by_alias['matches'] if item['text'] == '中信')
        self.assertEqual(alias_hit['matched_on'], 'alias')
        self.assertEqual(alias_hit['match_stage'], 'exact')
        by_code = catalog.match({'entity_types': ['bond'], 'text': '代码010203'})
        code_hit = next(item for item in by_code['matches'] if item['text'] == '010203')
        self.assertEqual(code_hit['matched_on'], 'code')
        self.assertEqual(code_hit['match_stage'], 'exact')
        self.assertEqual(code_hit['entity_id'], 'bond-1')

    def test_exact_code_suppresses_contains(self):
        Elasticsearch.codes = _code_book(include_exact=True)
        result = self.catalog(ES_FIELDS_BOND='code').match({'entity_types': ['bond'], 'text': '1121'})
        self.assertEqual([item['entity_id'] for item in result['matches']], ['bond-exact'])
        self.assertEqual(result['matches'][0]['match_stage'], 'exact')
        self.assertEqual(result['matches'][0]['text'], '1121')
        self.assertFalse(any('wildcard' in json.dumps(query, ensure_ascii=False) for query in Elasticsearch.seen))

    def test_code_contains_keeps_contiguous_substring_only(self):
        Elasticsearch.codes = _code_book(include_exact=False)
        result = self.catalog(ES_FIELDS_BOND='code').match({'entity_types': ['bond'], 'text': '买入1121'})
        self.assertEqual(
            [item['entity_id'] for item in result['matches']],
            ['bond-11121', 'bond-11211', 'bond-111211'])
        for item in result['matches']:
            self.assertEqual(item['text'], '1121')
            self.assertEqual(item['matched_on'], 'code')
            self.assertEqual(item['match_stage'], 'contains')
            self.assertLess(item['score'], 1)
        needles = []
        for query in Elasticsearch.seen:
            for clause in query['query']['bool'].get('should', []):
                if 'wildcard' in clause:
                    needles.append(next(iter(clause['wildcard'].values()))['value'])
        self.assertIn('*1121*', needles)

    def test_fuzzy_runs_only_after_exact_miss(self):
        result = self.catalog().match({'entity_types': ['institution'], 'text': '中讯'})
        exact = [query for query in Elasticsearch.seen if any('term' in clause for clause in query['query']['bool'].get('should', []))]
        fuzzy = [query for query in Elasticsearch.seen if _multi_match(query)]
        self.assertTrue(any(clause['term'].get('aliases.keyword') == '中讯' for query in exact
                            for clause in query['query']['bool']['should'] if 'term' in clause))
        self.assertTrue(any(_multi_match(query)['query'] == '中讯' for query in fuzzy))
        self.assertEqual(result['matches'][0]['match_stage'], 'fuzzy')
        self.assertLess(result['matches'][0]['score'], 1)
        self.assertEqual(result['matches'][0]['entity_id'], 'org-1')

    def test_ocr_typo_matches_name_and_inner_span(self):
        catalog = self.catalog()
        full = catalog.match({'entity_types': ['institution'], 'text': '中讯证券股份有限公司'})
        self.assertEqual(full['matches'][0]['text'], '中讯证券股份有限公司')
        self.assertEqual(full['matches'][0]['matched_on'], 'name')
        self.assertEqual(full['matches'][0]['match_stage'], 'fuzzy')
        self.assertEqual(full['matches'][0]['entity_id'], 'org-1')
        self.assertLess(full['matches'][0]['score'], 1)
        inner = catalog.match({'entity_types': ['institution'], 'text': '见中讯证券'})
        hit = next(item for item in inner['matches'] if item['text'] == '中讯证券')
        self.assertEqual(hit['entity_id'], 'org-1')
        self.assertEqual(hit['match_stage'], 'fuzzy')
        self.assertEqual(hit['matched_on'], 'name')
        wildcards = [next(iter(clause['wildcard'].values()))['value'] for query in Elasticsearch.seen
                     for clause in query['query']['bool'].get('should', []) if 'wildcard' in clause]
        self.assertIn('*中?证券股份有限公司*', wildcards)
        self.assertTrue(all('.*' not in value for value in wildcards))

    def test_code_typo_does_not_match(self):
        Elasticsearch.codes = _code_book(include_exact=True)
        result = self.catalog(ES_FIELDS_BOND='code').match({'entity_types': ['bond'], 'text': '1122'})
        self.assertEqual(result['matches'], [])

    def test_disabled_type_is_rejected(self):
        with self.assertRaises(ContractError) as caught:
            self.catalog(ES_ENTITY_TYPES='institution').match({'entity_types': ['institution', 'bond'], 'text': '中信证券'})
        self.assertEqual(str(caught.exception), 'ENTITY_TYPE_NOT_ENABLED')

    def test_api_key_uses_the_717_scheme(self):
        from runtime.es_search import es_authorization
        self.assertEqual(es_authorization('secret-key'), 'ApiKey secret-key')
        self.assertEqual(es_authorization('Bearer secret-key'), 'Bearer secret-key')

    def test_unset_address_disables_the_catalog(self):
        self.assertIsNone(catalog_from({}))

    def test_http_endpoint_returns_both_types(self):
        catalog = self.catalog()
        token = hashlib.sha256(b'Bearer secret').digest()
        config = type('Config', (), {'tokens': {token: 'source-1'}})()
        server = BatchServer(('127.0.0.1', 0), BatchHandler)
        server.config = config
        server.es = catalog
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            host, port = server.server_address
            request = urllib.request.Request(
                f'http://{host}:{port}/v1/entities/fuzzy-match',
                data=json.dumps({'entity_types': ['institution', 'bond'], 'text': '前缀中信后缀'}).encode(),
                headers={'Authorization': 'Bearer secret', 'Content-Type': 'application/json'})
            with urllib.request.urlopen(request, timeout=5) as response:
                body = json.loads(response.read().decode())
            self.assertEqual([item['entity_type'] for item in body['matches']], ['institution', 'bond'])
            self.assertEqual(body['protocol'], 'huaxia.entity-fuzzy.v1')
        finally:
            server.shutdown()
            server.server_close()

    def test_default_four_types_auto_detected_with_full_name_short_name_and_code_over_http(self):
        """核验默认启用 4 类（机构/债券/资管计划/产品），且省略 entity_types 时自动识别分词命中类别及全称/简称/代码。"""
        catalog = catalog_from({
            'ES_BASE_URL': self.base,
            'ES_INDEX': 'huaxia-master',
            'ES_API_KEY': 'es-token',
        })
        self.assertEqual(list(catalog.types.keys()), ['institution', 'bond', 'plan', 'product'])
        Elasticsearch.codes = {
            '110066.IB': {
                **source('bond-110066.IB', 'bond', '1999年度上海市城市建设债券', ['99上海城建债'], {'bond_code': '110066.IB', 'active': True}),
                'short_name': '99上海城建债',
                'code': '110066.IB',
                'codes': ['110066.IB'],
            }
        }
        try:
            body = catalog.match({'text': '中信的汇盈2号发海岳信托锦程8号买110066.IB'})
            self.assertEqual(body['searched_types'], ['institution', 'bond', 'plan', 'product'])
            by_id = {m['entity_id']: m for m in body['matches']}
            self.assertIn('org-1', by_id)
            self.assertEqual(by_id['org-1']['full_name'], '中信证券股份有限公司')
            self.assertEqual(by_id['org-1']['short_name'], '中信')
            self.assertEqual(by_id['org-1']['code'], 'ORG001')
            self.assertEqual(by_id['org-1']['matched_field_label'], '简称')

            self.assertIn('prod-1', by_id)
            self.assertEqual(by_id['prod-1']['entity_type_label'], '产品')
            self.assertEqual(by_id['prod-1']['short_name'], '汇盈2号')
            self.assertEqual(by_id['prod-1']['code'], 'PROD002')

            self.assertIn('plan-1', by_id)
            self.assertEqual(by_id['plan-1']['entity_type_label'], '资管计划')
            self.assertEqual(by_id['plan-1']['short_name'], '海岳信托锦程8号')
            self.assertEqual(by_id['plan-1']['code'], 'PLAN008')

            self.assertIn('bond-110066.IB', by_id)
            self.assertEqual(by_id['bond-110066.IB']['entity_type_label'], '债券')
            self.assertEqual(by_id['bond-110066.IB']['full_name'], '1999年度上海市城市建设债券')
            self.assertEqual(by_id['bond-110066.IB']['short_name'], '99上海城建债')
            self.assertEqual(by_id['bond-110066.IB']['code'], '110066.IB')
            self.assertEqual(by_id['bond-110066.IB']['matched_field_label'], '代码')
        finally:
            Elasticsearch.codes = {}


def query_type(query):
    flt = query['query']['bool']['filter'][0]
    if 'term' in flt:
        return flt['term']['entity_type']
    return flt['bool']['should'][0]['term']['entity_type']


def _code_book(include_exact):
    codes = ['111211', '11211', '11121', '1211']
    if include_exact:
        codes.append('1121')
    return {
        code: source(
            'bond-exact' if code == '1121' else 'bond-' + code,
            'bond', '债' + code, codes={'bond_code': code, 'active': True})
        for code in codes
    }


def _multi_match(query):
    clause = query['query']['bool']
    for key in ('must', 'should'):
        for item in clause.get(key, []):
            if 'multi_match' in item:
                return item['multi_match']
    return None


def resolve_hits(query):
    entity_type = query_type(query)
    record = HITS.get(entity_type)
    clause = query['query']['bool']
    multi = _multi_match(query)
    if multi is not None:
        return _fuzzy_hit(entity_type, record, multi)
    if 'should' in clause:
        found = []
        for item in clause['should']:
            if 'wildcard' in item:
                if entity_type == 'bond':
                    found.extend(Elasticsearch.codes.values())
                continue
            if 'term' not in item or record is None and entity_type != 'bond':
                continue
            field, value = next(iter(item['term'].items()))
            if record is not None:
                if field == 'name.keyword' and value == record['name']:
                    found.append(record)
                elif field == 'aliases.keyword' and value in record.get('aliases', []):
                    found.append(record)
                elif entity_type == 'bond' and value == '010203' and (field == 'codes' or 'bond_code' in field):
                    found.append(record)
            if entity_type == 'bond' and (field == 'codes' or 'bond_code' in field or field.endswith('.code')):
                found.extend(item_record for code, item_record in Elasticsearch.codes.items() if code.casefold() == value.casefold())
        unique = []
        seen = set()
        for item in found:
            if item['entity_id'] not in seen:
                seen.add(item['entity_id'])
                unique.append(item)
        return unique
    return []


def _fuzzy_hit(entity_type, record, multi):
    if record is None:
        return []
    from runtime.es_search import _align
    text = multi['query']
    fields = multi['fields']
    pairs = []
    if any(field.startswith('name') for field in fields):
        pairs.append(('name', record.get('name')))
    if any(field.startswith('aliases') for field in fields):
        pairs.extend(('alias', item) for item in record.get('aliases', []))
    for kind, label in pairs:
        score = _align(text, label, kind, entity_type)
        if score is not None and score < 1:
            return [record]
    return []


def catalog_from(environ):
    keys = [key for key in os.environ if key.startswith('ES_')]
    saved = {key: os.environ.get(key) for key in keys}
    try:
        for key in keys:
            os.environ.pop(key, None)
        os.environ.update(environ)
        from urllib.request import build_opener
        return load_es(build_opener())
    finally:
        for key in list(os.environ):
            if key.startswith('ES_'):
                os.environ.pop(key, None)
        os.environ.update({key: value for key, value in saved.items() if value is not None})
