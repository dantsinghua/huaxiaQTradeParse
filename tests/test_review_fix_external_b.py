"""外部审计 Wave B 缺口修复回归套件（F08 / F09 / F10 / F14-client / F17-keepalive / T01-T02）。

纯离线、仅使用内存替身与本地回环 ThreadingHTTPServer，不访问外网、真实 ES 或真实 Dify。
"""
from __future__ import annotations

import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
from pathlib import Path
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / 'deploy' / 'intranet') not in sys.path:
    sys.path.insert(0, str(ROOT / 'deploy' / 'intranet'))

from huaxia import context_client as cc  # noqa: E402
from huaxia import es_sync_fuzzy as fz  # noqa: E402
from huaxia.fuzzy_errors import EsResponseError, MatchDeadline  # noqa: E402
from huaxia.fuzzy_http import SearchBudget, SearchHandler  # noqa: E402
from runtime import entity_sync as es_sync_mod  # noqa: E402


def _http_error(url: str, code: int, body: bytes | str, reason: str = 'Error') -> urllib.error.HTTPError:
    raw = body.encode('utf-8') if isinstance(body, str) else body
    return urllib.error.HTTPError(url, code, reason, {}, io.BytesIO(raw))


def _msearch_bodies(raw_body: bytes) -> list[dict]:
    return [json.loads(line) for line in raw_body.splitlines()[1::2]]


def _body_types(body: dict) -> list[str]:
    q = (body.get('query') or {}).get('bool') or {}
    out: list[str] = []
    for flt in q.get('filter') or []:
        if not isinstance(flt, dict):
            continue
        if 'term' in flt and 'entity_type' in flt['term']:
            out.append(flt['term']['entity_type'])
        elif 'terms' in flt and 'entity_type' in flt['terms']:
            out.extend(flt['terms']['entity_type'])
    return out


# =============================================================================
# 1. F08: ES 存量映射冲突核验 + preserve_existing 本地文档合并保留
# =============================================================================
class F08MappingAndPreserveTests(unittest.TestCase):
    def test_f08_mapping_400_type_conflict_body_raises_not_masked(self):
        srv = fz.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False)
        conflict_json = json.dumps({
            'error': {
                'type': 'illegal_argument_exception',
                'reason': 'mapper [primary_key] cannot be changed from type [long] to [keyword]',
            },
            'status': 400,
        })

        def fake_es(path, body=None, method=None, content_type='application/json'):
            if path.endswith('/_mapping') and method == 'PUT':
                raise _http_error(path, 400, conflict_json, 'Bad Request')
            raise AssertionError(f'unexpected call: {method} {path}')

        with patch.object(srv, '_ensure_remote_index_raw', return_value='exists'), \
                patch.object(srv, '_es_request', side_effect=fake_es):
            with self.assertRaises(EsResponseError) as ctx:
                srv.ensure_remote_mapping_additive()
        self.assertEqual(ctx.exception.status, 400)
        self.assertTrue(getattr(ctx.exception, 'mapping_conflict', False))

        # 同步入口 _push_docs_to_remote_es 也绝不能静默吞掉真实类型冲突
        srv2 = fz.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False)
        with patch.object(srv2, '_ensure_remote_index_raw', return_value='exists'), \
                patch.object(srv2, '_es_request', side_effect=fake_es):
            with self.assertRaises(EsResponseError):
                srv2._push_docs_to_remote_es([{'entity_id': 'e1', 'name': 'x'}])

    def test_f08_mapping_400_wrong_type_in_get_mapping_rejected(self):
        srv = fz.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False)

        def fake_es(path, body=None, method=None, content_type='application/json'):
            if path.endswith('/_mapping') and method == 'PUT':
                raise _http_error(path, 400, '{"error":{"reason":"bad mapping request"}}', 'Bad Request')
            if path.endswith('/_mapping') and method == 'GET':
                return {
                    srv.es_index: {
                        'mappings': {
                            'properties': {
                                'entity_id': {'type': 'keyword'},
                                'primary_key': {'type': 'long'},
                                'business_id': {'type': 'keyword'},
                            }
                        }
                    }
                }
            raise AssertionError(f'unexpected call: {method} {path}')

        with patch.object(srv, '_ensure_remote_index_raw', return_value='exists'), \
                patch.object(srv, '_es_request', side_effect=fake_es):
            with self.assertRaises(EsResponseError) as ctx:
                srv.ensure_remote_mapping_additive()
        self.assertTrue(getattr(ctx.exception, 'mapping_conflict', False))

    def test_f08_mapping_400_compatible_fields_verified_via_get(self):
        srv = fz.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False)
        calls: list[tuple[str, str]] = []

        def fake_es(path, body=None, method=None, content_type='application/json'):
            calls.append((method or 'GET', path))
            if path.endswith('/_mapping') and method == 'PUT':
                raise _http_error(
                    path, 400,
                    '{"error":{"type":"mapper_parsing_exception","reason":"analyzer [hx_gram] has not been configured"}}',
                )
            if path.endswith('/_mapping') and method == 'GET':
                return {
                    'huaxia_entity_master_v1': {
                        'mappings': {
                            'properties': {
                                'entity_id': {'type': 'keyword'},
                                'primary_key': {'type': 'keyword'},
                                'business_id': {'type': 'keyword'},
                                'entity_type': {'type': 'keyword'},
                                'name': {'type': 'text'},
                                'metadata': {
                                    'properties': {
                                        'primary_key': {'type': 'keyword'},
                                        'business_id': {'type': 'keyword'},
                                    }
                                },
                            }
                        }
                    }
                }
            raise AssertionError(f'unexpected call: {method} {path}')

        with patch.object(srv, '_ensure_remote_index_raw', return_value='exists'), \
                patch.object(srv, '_es_request', side_effect=fake_es):
            res = srv.ensure_remote_mapping_additive()
        self.assertTrue(res['ok'])
        self.assertEqual(res['mapping_status'], 'kept_existing_compatible')
        self.assertEqual(calls, [('PUT', f'/{srv.es_index}/_mapping'), ('GET', f'/{srv.es_index}/_mapping')])

    def test_f08_mapping_400_missing_required_fields_uses_targeted_put(self):
        srv = fz.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False)
        put_bodies: list[dict] = []

        def fake_es(path, body=None, method=None, content_type='application/json'):
            if path.endswith('/_mapping') and method == 'PUT':
                put_bodies.append(body)
                if len(put_bodies) == 1:
                    raise _http_error(path, 400, '{"error":{"reason":"analyzer [hx_gram] has not been configured"}}')
                return {'acknowledged': True}
            if path.endswith('/_mapping') and method == 'GET':
                return {
                    srv.es_index: {
                        'mappings': {
                            'properties': {
                                'entity_id': {'type': 'keyword'},
                                'name': {'type': 'text'},
                                'metadata': {'properties': {'code': {'type': 'keyword'}}},
                            }
                        }
                    }
                }
            raise AssertionError(f'unexpected call: {method} {path}')

        with patch.object(srv, '_ensure_remote_index_raw', return_value='exists'), \
                patch.object(srv, '_es_request', side_effect=fake_es):
            res = srv.ensure_remote_mapping_additive()
        self.assertTrue(res['ok'])
        self.assertEqual(res['mapping_status'], 'updated_additive')
        self.assertEqual(len(put_bodies), 2)
        targeted_props = put_bodies[1]['properties']
        self.assertEqual(targeted_props['primary_key'], {'type': 'keyword'})
        self.assertEqual(targeted_props['business_id'], {'type': 'keyword'})
        self.assertIn('primary_key', targeted_props['metadata']['properties'])
        self.assertIn('business_id', targeted_props['metadata']['properties'])
        self.assertNotIn('name', targeted_props)

    def test_f08_entity_sync_rejects_conflict_and_accepts_verified_compatible(self):
        class _ConflictIdx(es_sync_mod.ElasticIndex):
            def _open(self, url, data=None, method=None, content_type=None):
                if method == 'PUT' and url.endswith('/_mapping'):
                    err = es_sync_mod.SyncError('ELASTICSEARCH_HTTP_400')
                    err.http_body = 'mapper [primary_key] cannot be changed from type [long] to [keyword]'
                    raise err
                return {}

        idx_bad = _ConflictIdx(None, 'http://es.invalid:9200', 'hx_idx', None, 5)
        with self.assertRaises(es_sync_mod.SyncError) as ctx:
            idx_bad.ensure_mapping_additive()
        self.assertEqual(str(ctx.exception), 'ELASTICSEARCH_MAPPING_CONFLICT')
        with self.assertRaises(es_sync_mod.SyncError) as ctx2:
            idx_bad._ensure_mapping_additive_tolerant()
        self.assertEqual(str(ctx2.exception), 'ELASTICSEARCH_MAPPING_CONFLICT')

        class _CompatIdx(es_sync_mod.ElasticIndex):
            def _open(self, url, data=None, method=None, content_type=None):
                if method == 'PUT' and url.endswith('/_mapping'):
                    err = es_sync_mod.SyncError('ELASTICSEARCH_HTTP_400')
                    err.http_body = 'analyzer [hx_gram] has not been configured'
                    raise err
                if method == 'GET' and url.endswith('/_mapping'):
                    return {
                        'hx_idx': {
                            'mappings': {
                                'properties': {
                                    'primary_key': {'type': 'keyword'},
                                    'business_id': {'type': 'keyword'},
                                    'metadata': {
                                        'properties': {
                                            'primary_key': {'type': 'keyword'},
                                            'business_id': {'type': 'keyword'},
                                        }
                                    },
                                }
                            }
                        }
                    }
                return {'acknowledged': True}

        idx_ok = _CompatIdx(None, 'http://es.invalid:9200', 'hx_idx', None, 5)
        self.assertEqual(idx_ok.ensure_mapping_additive(), 'kept_existing_compatible')

    def test_f08_preserve_existing_db_refresh_merges_and_keeps_local_docs_searchable(self):
        srv = fz.EsFuzzyService(use_env_credentials=False, preserve_existing=True)
        srv.sync_files_payload([
            {'filename': 'hx_yingmi_org_es_sync_20261218.txt', 'content': '华夏理财有限责任公司,华夏理财,ORG001\n'},
            {'filename': 'hx_yingmi_bond_es_sync_20261218.txt', 'content': '24国开10全称,24国开10,240210,IB\n'},
        ], push_remote=False)
        self.assertEqual(srv.fuzzy_match({'text': '华夏理财'})['match_count'], 1)
        self.assertEqual(srv.fuzzy_match({'text': '240210.IB'})['match_count'], 1)

        # 1) 空 DB 快照刷新：preserve_existing=True 时绝不能清空本地存量文档，且倒排索引可继续检索！
        empty_snap = {t: {} for t in fz.ENABLED_ENTITY_TYPES}
        with patch.object(srv.db_source, 'fetch_all_documents', return_value=empty_snap):
            res_empty = srv.sync_from_database(push_remote=False)
        self.assertEqual(res_empty['counts_by_type']['institution'], 1)
        self.assertEqual(res_empty['counts_by_type']['bond'], 1)
        self.assertEqual(srv.fuzzy_match({'text': '华夏理财'})['matches'][0]['code'], 'ORG001')
        self.assertEqual(srv.fuzzy_match({'text': '240210.IB'})['matches'][0]['code'], '240210.IB')

        # 2) 部分 DB 快照刷新：新文档合入、旧文档保留，两者均立即可检索
        partial_snap = {
            **empty_snap,
            'bond': {
                'bond:DB_NEW_01': {
                    'entity_id': 'bond:DB_NEW_01',
                    'primary_key': 'DB_NEW_01',
                    'entity_type': 'bond',
                    'name': '25农行永续01全称',
                    'short_name': '25农行永续01',
                    'aliases': ['25农行永续01'],
                    'code': '242580017.IB',
                    'codes': ['242580017.IB'],
                    'active': True,
                    'reviewed': True,
                    'metadata': {'primary_key': 'DB_NEW_01', 'bond_code': '242580017.IB'},
                }
            },
        }
        with patch.object(srv.db_source, 'fetch_all_documents', return_value=partial_snap):
            res_partial = srv.sync_from_database(push_remote=False)
        self.assertEqual(res_partial['counts_by_type']['institution'], 1)
        self.assertEqual(res_partial['counts_by_type']['bond'], 2)
        self.assertEqual(srv.fuzzy_match({'text': '240210.IB'})['match_count'], 1)
        self.assertEqual(srv.fuzzy_match({'text': '242580017.IB'})['match_count'], 1)

        # 3) 对照组：preserve_existing=False 时空快照会清空本地文档
        srv_replace = fz.EsFuzzyService(use_env_credentials=False, preserve_existing=False)
        srv_replace.sync_files_payload([
            {'filename': 'hx_yingmi_org_es_sync_20261218.txt', 'content': '华夏理财有限责任公司,华夏理财,ORG001\n'},
        ], push_remote=False)
        with patch.object(srv_replace.db_source, 'fetch_all_documents', return_value=empty_snap):
            res_clear = srv_replace.sync_from_database(push_remote=False)
        self.assertEqual(res_clear['counts_by_type']['institution'], 0)
        self.assertEqual(srv_replace.fuzzy_match({'text': '华夏理财'})['match_count'], 0)


# =============================================================================
# 2. F09: Pass 1 精确匹配全量覆盖调用方允许类型 + Pass 2/3 优先裁剪后零命中补查剩余类型
# =============================================================================
class F09TypeRoutingAndFallbackTests(unittest.TestCase):
    def test_f09_pass1_exact_match_in_institution_found_even_when_span_looks_like_plan(self):
        mention = '中粮信托128号'
        self.assertEqual(fz.classify_span_entity_routing(mention), ('product_or_plan', True))

        inst_doc = {
            'entity_id': 'inst-128',
            'primary_key': 'PK_INST_128',
            'entity_type': 'institution',
            'name': mention,
            'short_name': mention,
            'aliases': [mention],
            'code': 'INST128',
            'codes': ['INST128'],
            'active': True,
            'reviewed': True,
        }
        srv = fz.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False)
        batches: list[list[dict]] = []

        def fake_es(path, body=None, method=None, content_type='application/json'):
            rows = _msearch_bodies(body)
            batches.append(rows)
            responses = []
            for q in rows:
                q_str = json.dumps(q, ensure_ascii=False)
                if 'hx_gram' in q_str:
                    responses.append({'hits': {'hits': [{'matched_queries': ['hx_gram']}]}})
                    continue
                q_types = set(_body_types(q))
                if 'institution' in q_types and mention in q_str:
                    responses.append({'hits': {'hits': [{'_source': inst_doc, '_score': 10.0}]}})
                else:
                    responses.append({'hits': {'hits': []}})
            return {'responses': responses}

        with patch.object(srv, '_es_request', side_effect=fake_es):
            res_all = srv.fuzzy_match({'text': mention})
            batches_all = list(batches)
            batches.clear()
            res_inst = srv.fuzzy_match({'text': mention, 'entity_types': ['institution']})

        self.assertEqual(len(batches_all), 1, '精确匹配应在 Pass 1 一轮命中')
        self.assertEqual(len(res_all['matches']), 1)
        self.assertEqual(len(res_inst['matches']), 1)
        self.assertEqual(res_all['matches'][0]['entity_id'], res_inst['matches'][0]['entity_id'])
        self.assertEqual(res_all['matches'][0]['entity_type'], 'institution')
        self.assertEqual(res_all['matches'][0]['match_stage'], 'exact')

        # lookup_best_entity 同样不得把 institution 裁剪掉
        with patch.object(srv, '_es_request', side_effect=fake_es):
            best = srv.lookup_best_entity(mention, ('product', 'plan', 'institution'))
        self.assertIsNotNone(best)
        self.assertEqual(best['entity_id'], 'inst-128')
        self.assertEqual(best['entity_type'], 'institution')

    def test_f09_fuzzy_pass_narrows_to_preferred_first_and_falls_back_in_caller_priority_order(self):
        mention = '清岚松月7号'
        self.assertEqual(fz.classify_span_entity_routing(mention), ('product_or_plan', True))

        # Case A: 优先类型 plan 命中模糊 -> 不应补查 institution / bond 的模糊查询
        plan_doc = {
            'entity_id': 'plan-hit',
            'primary_key': 'PK_PLAN',
            'entity_type': 'plan',
            'name': '示范机构清岚松月7号集合计划',
            'short_name': '',
            'aliases': [],
            'code': 'PL07',
            'active': True,
            'reviewed': True,
        }
        srv_a = fz.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False)
        calls_a: list[list[dict]] = []

        def fake_a(path, body=None, method=None, content_type='application/json'):
            rows = _msearch_bodies(body)
            calls_a.append(rows)
            responses = []
            for q in rows:
                q_str = json.dumps(q, ensure_ascii=False)
                if 'hx_gram' in q_str:
                    responses.append({'hits': {'hits': [{'matched_queries': ['hx_gram']}]}})
                elif 'name.gram' in q_str and 'plan' in _body_types(q):
                    responses.append({'hits': {'hits': [{'_source': plan_doc, '_score': 4.0}]}})
                else:
                    responses.append({'hits': {'hits': []}})
            return {'responses': responses}

        with patch.object(srv_a, '_es_request', side_effect=fake_a):
            res_a = srv_a.fuzzy_match({'text': mention})
        self.assertEqual([m['entity_id'] for m in res_a['matches']], ['plan-hit'])
        self.assertEqual(len(calls_a), 2, '优先类型命中时不应发额外补查轮次')
        fuzzy_types_a = {
            t for batch in calls_a[1:] for q in batch
            if 'hx_gram' not in json.dumps(q) for t in _body_types(q)
        }
        self.assertEqual(fuzzy_types_a, {'plan', 'product'})

        # Case B: 优先类型 plan/product 零命中 -> 补查剩余允许类型，且保持调用方类型优先顺序
        inst_doc = {
            'entity_id': 'inst-fuzzy',
            'primary_key': 'PK_INST',
            'entity_type': 'institution',
            'name': '示范机构清岚松月7号',
            'short_name': '',
            'aliases': [],
            'code': 'IN07',
            'active': True,
            'reviewed': True,
        }
        srv_b = fz.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False)
        calls_b: list[list[dict]] = []

        def fake_b(path, body=None, method=None, content_type='application/json'):
            rows = _msearch_bodies(body)
            calls_b.append(rows)
            responses = []
            for q in rows:
                q_str = json.dumps(q, ensure_ascii=False)
                if 'hx_gram' in q_str:
                    responses.append({'hits': {'hits': [{'matched_queries': ['hx_gram']}]}})
                elif 'name.gram' in q_str and 'institution' in _body_types(q):
                    responses.append({'hits': {'hits': [{'_source': inst_doc, '_score': 4.0}]}})
                else:
                    responses.append({'hits': {'hits': []}})
            return {'responses': responses}

        custom_order = ['bond', 'institution', 'product', 'plan']
        with patch.object(srv_b, '_es_request', side_effect=fake_b):
            res_b = srv_b.fuzzy_match({'text': mention, 'entity_types': custom_order})
        self.assertEqual([m['entity_id'] for m in res_b['matches']], ['inst-fuzzy'])
        self.assertEqual(len(calls_b), 3, '优先类型零命中后必须触发剩余类型补查')
        # Pass 2 优先类型顺序应保持调用方的 product -> plan
        pass2_types = [t for q in calls_b[1][:2] for t in _body_types(q)]
        self.assertEqual(pass2_types, ['product', 'plan'])
        # Pass 3 剩余类型顺序应保持调用方的 bond -> institution
        pass3_types = [t for q in calls_b[2] for t in _body_types(q)]
        self.assertEqual(pass3_types, ['bond', 'institution'])


# =============================================================================
# 3. F10: 输出反序列化在 record_success 之前 + Bearer 前缀剥离 + 重试码不变
# =============================================================================
class F10DifyAccountingAndKeyTests(unittest.TestCase):
    def test_f10_corrupted_state_json_does_not_reset_cb_failures(self):
        cb = cc.DifyCircuitBreaker(failure_threshold=5, open_seconds=30.0)
        cb._failures = 4
        client = cc.DifyContextClient('http://dify.invalid/v1', api_key='app-k', circuit_breaker=cb)

        bad_resp = {
            'workflow_run_id': 'run-bad-state',
            'data': {
                'id': 'run-bad-state',
                'status': 'succeeded',
                'outputs': {
                    'result_json': json.dumps({'processing_status': 'ok'}),
                    'state_json': '{corrupted-json',
                },
            },
        }
        with patch.object(client, '_request', return_value=bad_resp), \
                patch.object(cc.time, 'sleep'):
            with self.assertRaises(json.JSONDecodeError):
                client.parse({'message_id': 'm1', 'raw_text': 'hi'})

        self.assertEqual(cb._failures, 5, '坏 state_json 绝不能调用 record_success 把失败数清零')
        self.assertEqual(cb.snapshot()['state'], 'open')
        self.assertFalse(cb._half_open_probe)

    def test_f10_missing_or_non_dict_outputs_does_not_reset_failures_and_releases_half_open(self):
        for bad_outputs in (None, 'not-a-dict', {'result_json': '{}'}, {'result_json': '[]', 'state_json': '{}'}):
            with self.subTest(outputs=bad_outputs):
                cb = cc.DifyCircuitBreaker(failure_threshold=5, open_seconds=30.0)
                cb._failures = 4
                client = cc.DifyContextClient('http://dify.invalid/v1', api_key='app-k', circuit_breaker=cb)
                bad_resp = {
                    'workflow_run_id': 'run-bad-out',
                    'data': {'id': 'run-bad-out', 'status': 'succeeded', 'outputs': bad_outputs},
                }
                with patch.object(client, '_request', return_value=bad_resp):
                    with self.assertRaises(cc.DifyRunError):
                        client.parse({'message_id': 'm1', 'raw_text': 'hi'})
                self.assertEqual(cb._failures, 4, '非法 outputs 不得把 cb._failures 清零')

        # 半开探针遇到非法 outputs 必须释放探针、不能自锁也不能误记成功
        cb_ho = cc.DifyCircuitBreaker(failure_threshold=2, open_seconds=30.0)
        cb_ho._failures = 2
        cb_ho._opened_until = time.monotonic() - 0.01
        client_ho = cc.DifyContextClient('http://dify.invalid/v1', api_key='app-k', circuit_breaker=cb_ho)
        bad_resp = {'workflow_run_id': 'run-ho', 'data': {'id': 'run-ho', 'status': 'succeeded', 'outputs': {}}}
        with patch.object(client_ho, '_request', return_value=bad_resp):
            with self.assertRaises(cc.DifyRunError):
                client_ho.parse({'message_id': 'm1', 'raw_text': 'hi'})
        self.assertFalse(cb_ho._half_open_probe)
        self.assertEqual(cb_ho._failures, 2)

    def test_f10_key_file_and_api_key_strip_bearer_prefix(self):
        with tempfile.TemporaryDirectory() as td:
            kf = Path(td) / 'dify.key'
            kf.write_bytes('\ufeff  Bearer   app-clean-token-123  \n'.encode('utf-8'))
            cli = cc.DifyContextClient('http://dify.invalid/v1', key_file=kf)
            self.assertEqual(cli.key, 'app-clean-token-123')

            cli2 = cc.DifyContextClient('http://dify.invalid/v1', api_key='bearer app-other-456')
            self.assertEqual(cli2.key, 'app-other-456')

            kf_empty = Path(td) / 'empty.key'
            kf_empty.write_text('Bearer   \n', encoding='utf-8')
            with self.assertRaisesRegex(ValueError, 'DIFY_KEY_EMPTY'):
                cc.DifyContextClient('http://dify.invalid/v1', key_file=kf_empty)

    def test_f10_transient_http_codes_remain_compatible(self):
        self.assertEqual(cc._TRANSIENT_HTTP_CODES, (408, 429, 500, 502, 503, 504))


# =============================================================================
# 4. F14-client: 非 JSON HTTP 错误正文绝不透传原始文本
# =============================================================================
class F14HttpErrorSanitizationTests(unittest.TestCase):
    def test_f14_non_json_body_never_leaks_into_dify_message(self):
        samples = [
            (502, b'<html><body>Gateway error: customer=ZhangSan acct=622200018888</body></html>'),
            (500, b'Traceback (most recent call last): File "/srv/secret/app.py" internal_token_abc'),
            (400, b'{"code":"err","message":"truncated secret payload without closing quote'),
            (503, b'["raw-array-secret-123"]'),
        ]
        for status, raw_body in samples:
            with self.subTest(status=status):
                err = _http_error('http://dify.invalid/v1/workflows/run', status, raw_body)
                code, msg = cc._extract_dify_http_error(err, secrets=('app-secret',))
                self.assertEqual(code, 'non_json_error')
                self.assertEqual(msg, f'HTTP {status} non-JSON response')
                for forbidden in ('ZhangSan', '622200018888', 'Traceback', 'internal_token', 'truncated secret', 'raw-array-secret'):
                    self.assertNotIn(forbidden, code + msg)

    def test_f14_json_error_reads_only_whitelisted_redacted_fields(self):
        payload = json.dumps({
            'code': 'invalid_param',
            'message': 'Bad header Bearer tok-secret-999\nsecond line',
            'debug_dump': 'SENSITIVE_DUMP_MUST_NOT_LEAK',
        })
        err = _http_error('http://dify.invalid/v1/workflows/run', 400, payload)
        code, msg = cc._extract_dify_http_error(err, secrets=('app-own-key',))
        self.assertEqual(code, 'invalid_param')
        self.assertIn('***', msg)
        self.assertNotIn('tok-secret-999', msg)
        self.assertNotIn('\n', msg)
        self.assertNotIn('SENSITIVE_DUMP_MUST_NOT_LEAK', code + msg)


# =============================================================================
# 5. F17-keepalive: 真实 HTTP/1.1 回环服务验证单连接复用、陈旧重连、禁重定向与中断
# =============================================================================
class _CountingHTTP11Server(ThreadingHTTPServer):
    allow_reuse_address = True

    def __init__(self, server_address, RequestHandlerClass):
        self.accepted_connections = 0
        self.requests_seen: list[dict] = []
        self.mode = 'ok'
        self.drop_after_request_n: int | None = None
        self.slow_on_request_n: int | None = None
        self.stop_event = threading.Event()
        self._cnt_lock = threading.Lock()
        super().__init__(server_address, RequestHandlerClass)

    def get_request(self):
        conn, addr = super().get_request()
        with self._cnt_lock:
            self.accepted_connections += 1
        return conn, addr


class _DifyKeepAliveHandler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):
        pass

    def do_POST(self):
        length = int(self.headers.get('Content-Length') or 0)
        _ = self.rfile.read(length)
        with self.server._cnt_lock:
            req_no = len(self.server.requests_seen) + 1
            self.server.requests_seen.append({
                'n': req_no,
                'path': self.path,
                'connection': (self.headers.get('Connection') or '').lower(),
                'auth': self.headers.get('Authorization') or '',
            })
        if self.server.mode == 'redirect':
            self.send_response(302)
            self.send_header('Location', '/v1/redirect-target')
            self.send_header('Content-Length', '0')
            self.end_headers()
            return
        if self.server.drop_after_request_n == req_no:
            # 模拟对端无预警断开半开连接，不回发任何响应字节
            self.close_connection = True
            return
        resp_obj = {
            'workflow_run_id': f'run-{req_no}',
            'data': {
                'id': f'run-{req_no}',
                'workflow_id': 'wf-ka',
                'status': 'succeeded',
                'outputs': {
                    'result_json': json.dumps({'processing_status': 'ok', 'seq': req_no}),
                    'state_json': json.dumps({'version': req_no}),
                },
            },
        }
        raw = json.dumps(resp_obj).encode('utf-8')
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        with self.server._cnt_lock:
            self.server.requests_seen.append({'path': self.path, 'method': 'GET'})
        raw = b'{"redirected":true}'
        self.send_response(200)
        self.send_header('Content-Length', str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


class _EsKeepAliveHandler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):
        pass

    def _record(self):
        with self.server._cnt_lock:
            req_no = len(self.server.requests_seen) + 1
            self.server.requests_seen.append({
                'n': req_no,
                'method': self.command,
                'path': self.path,
                'connection': (self.headers.get('Connection') or '').lower(),
            })
            return req_no

    def do_POST(self):
        length = int(self.headers.get('Content-Length') or 0)
        raw_req = self.rfile.read(length)
        req_no = self._record()
        if self.server.drop_after_request_n == req_no:
            self.close_connection = True
            return
        queries = _msearch_bodies(raw_req) if self.path.startswith('/_msearch') else []
        rows = []
        for q in queries:
            q_str = json.dumps(q, ensure_ascii=False)
            if 'hx_gram' in q_str:
                rows.append({'hits': {'hits': [{'matched_queries': ['hx_gram']}]}})
            else:
                rows.append({'hits': {'hits': [{
                    '_source': {
                        'entity_id': 'b-240210',
                        'entity_type': 'bond',
                        'name': '24国开10',
                        'code': '240210.IB',
                        'active': True,
                        'reviewed': True,
                    },
                    '_score': 5.0,
                }]}})
        data = json.dumps({'responses': rows}).encode('utf-8')
        if self.server.slow_on_request_n == req_no:
            head = b'HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n' % len(data)
            try:
                self.wfile.write(head)
                for i in range(min(10, len(data))):
                    self.wfile.write(data[i:i + 1])
                    self.wfile.flush()
                    if self.server.stop_event.wait(0.12):
                        return
                self.wfile.write(data[10:])
            except OSError:
                pass
            self.close_connection = True
            return
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        req_no = self._record()
        if self.server.drop_after_request_n == req_no:
            self.close_connection = True
            return
        data = json.dumps({'count': req_no}).encode('utf-8')
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class F17KeepAlivePoolingTests(unittest.TestCase):
    def _start_server(self, handler_cls):
        srv = _CountingHTTP11Server(('127.0.0.1', 0), handler_cls)
        th = threading.Thread(target=srv.serve_forever, kwargs={'poll_interval': 0.02}, daemon=True)
        th.start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        self.addCleanup(srv.stop_event.set)
        return srv, f'http://127.0.0.1:{srv.server_port}'

    def test_f17_dify_client_reuses_single_tcp_connection_and_handles_stale_and_redirect(self):
        srv, base_url = self._start_server(_DifyKeepAliveHandler)
        client = cc.DifyContextClient(base_url + '/v1', api_key='Bearer app-ka-token', timeout=5)
        self.addCleanup(client.close)

        for i in range(5):
            res, ev = client.parse({'message_id': f'm-{i}', 'raw_text': 'hi'})
            self.assertEqual(res['processing_status'], 'ok')
            self.assertEqual(ev['workflow_run_id'], f'run-{i + 1}')

        self.assertEqual(srv.accepted_connections, 1, '同线程 5 次 Dify 请求必须复用 1 条 TCP 连接')
        self.assertEqual(len(srv.requests_seen), 5)
        self.assertTrue(all(r['connection'] == 'keep-alive' for r in srv.requests_seen))
        self.assertTrue(all(r['auth'] == 'Bearer app-ka-token' for r in srv.requests_seen))

        # 模拟对端在第 6 次请求时断开陈旧连接：客户端应透明重连并在第 7 次请求成功
        srv.drop_after_request_n = 6
        res6, _ = client.parse({'message_id': 'm-6', 'raw_text': 'hi'})
        self.assertEqual(res6['processing_status'], 'ok')
        self.assertEqual(srv.accepted_connections, 2)

        # 302 重定向必须被拦截且绝不跟随目标地址
        srv.drop_after_request_n = None
        srv.mode = 'redirect'
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            client._request('/workflows/run', b'{}')
        self.assertEqual(ctx.exception.code, 302)
        self.assertFalse(any(r.get('path') == '/v1/redirect-target' for r in srv.requests_seen))

        client.close()
        self.assertEqual(len(client._live_conns), 0)

    def test_f17_fuzzy_http_reuses_single_tcp_connection_no_extra_connect_threads_and_deadline_works(self):
        srv, base_url = self._start_server(_EsKeepAliveHandler)
        es_svc = fz.EsFuzzyService(es_base_url=base_url, es_timeout=5, use_env_credentials=False)
        self.addCleanup(es_svc.close)

        connect_calls = 0
        orig_connect = SearchBudget.connect

        def counting_connect(budget_self, conn, connect_fn):
            nonlocal connect_calls
            connect_calls += 1
            return orig_connect(budget_self, conn, connect_fn)

        with patch.object(SearchBudget, 'connect', counting_connect):
            for _ in range(5):
                out = es_svc.fuzzy_match({'text': '240210.IB', 'entity_types': ['bond']})
                self.assertEqual(out['match_count'], 1)
            # 非预算请求 /_count 同样复用同一条线程局部 Keep-Alive 连接
            for _ in range(3):
                cnt = es_svc.remote_document_count()
                self.assertGreater(cnt, 0)

        self.assertEqual(srv.accepted_connections, 1, '同线程多次 ES 模糊查询与计数请求必须复用 1 条 TCP 连接')
        self.assertEqual(connect_calls, 1, 'Keep-Alive 复用后不得为每次预算查询重复创建连接线程')
        self.assertEqual(len(srv.requests_seen), 8)
        self.assertTrue(all(r['connection'] == 'keep-alive' for r in srv.requests_seen))

        # 模拟陈旧连接断开：第 9 次请求透明重连并成功
        srv.drop_after_request_n = 9
        out_reconnect = es_svc.fuzzy_match({'text': '240210.IB', 'entity_types': ['bond']})
        self.assertEqual(out_reconnect['match_count'], 1)
        self.assertEqual(srv.accepted_connections, 2)

        # 验证复用连接上的总时限中断：第 11 次请求走已有 Keep-Alive socket 但服务端慢发响应体 -> 必须按时限中断且不误重试
        srv.drop_after_request_n = None
        srv.slow_on_request_n = len(srv.requests_seen) + 1
        es_svc.es_timeout = 0.3
        t0 = time.monotonic()
        with self.assertRaises(MatchDeadline):
            es_svc.fuzzy_match({'text': '240210.IB', 'entity_types': ['bond']})
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 0.9, f'复用连接慢响应超时未及时中断: {elapsed:.2f}s')

        # 中断后下一次请求在新连接上立即恢复
        srv.slow_on_request_n = None
        es_svc.es_timeout = 5
        self.assertEqual(es_svc.fuzzy_match({'text': '240210.IB', 'entity_types': ['bond']})['match_count'], 1)
        es_svc.close()


# =============================================================================
# 6. T01 & T02: resolve_bond_identity 4 参替身向后兼容 + test_spot_bond_info_entities 全绿
# =============================================================================
class T01T02ResolveBondIdentityCompatTests(unittest.TestCase):
    def test_t01_t02_4arg_patched_resolve_bond_identity_works_and_real_typeerror_propagates(self):
        srv = fz.EsFuzzyService(use_env_credentials=False)
        fake_hit = {
            'entity_id': 'b-1',
            'entity_type': 'bond',
            'entity_type_label': '债券',
            'code': '990111.IB',
            'full_name': '26样品01',
            'short_name': '26样品01',
            'score': 1.0,
            'matched_on': 'code',
            'matched_field_label': '代码',
            'matched_value': '990111.IB',
            'match_stage': 'exact',
            'match_stage_label': '精确',
        }
        with patch('huaxia.es_sync_fuzzy.resolve_bond_identity', side_effect=lambda s, c, m, n: (fake_hit, None)):
            batch_out = srv.resolve_entity_batch([
                {'ref': 'r1', 'role': 'quote_bond', 'code': '990111', 'market': 'IB', 'name': '26样品01', 'entity_types': ['bond']},
            ])
        self.assertEqual(batch_out['results']['r1']['code'], '990111.IB')

        # 与 warnings 无关的真实 TypeError 必须继续上抛，不能误吞
        with patch('huaxia.es_sync_fuzzy.resolve_bond_identity', side_effect=TypeError('unrelated internal error')):
            with self.assertRaisesRegex(TypeError, 'unrelated internal error'):
                srv.resolve_entity_batch([
                    {'ref': 'r1', 'role': 'quote_bond', 'code': '990111', 'market': 'IB', 'name': '26样品01', 'entity_types': ['bond']},
                ])

    def test_t01_t02_spot_bond_info_entities_module_all_pass(self):
        import tests.test_spot_bond_info_entities as mod

        mod.test_only_current_bonds_not_price_or_old_orders_are_looked_up()
        mod.test_amount_cannot_be_an_unrelated_product_but_real_queries_still_work()
        mod.test_different_party_does_not_run_the_previous_partys_search()


if __name__ == '__main__':
    unittest.main()
