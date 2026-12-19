"""P0/P1 ES/Fuzzy & Intranet Runtime 性能与可靠性回归套件。

覆盖：
- V-02: fuzzy_match_cached / fuzzy_match 校验去重；
- F-13: _opener 独立 _http_lock 无主锁竞争、_MatchQueryCache 无双重 deepcopy；
- DEF-P1-3: resolve_corpus_entities Step 2.5 零重复 ES 查询与超集复用；
- PERF-P0-4: 远端 ES 批量 _msearch 预热、turn_budget_s 预算、money_market 历史去重、bond_identity 短路；
- PERF-P0-5: db_direct 热态 stale-while-revalidate、TTL=0 并发合流、慢 DB 期间不占半开探针；
- DEF-P1-1: BankClient 正确继承 DifyContextClient (DifyCircuitBreaker + require_run_id + 脱敏)；
- PERF-P0-6: ScopeCoordinator 释放锁外做 I/O、RedisClient 熔断快速失败与连接池防泄漏、
  MySQLStore SKIP LOCKED 及 1064 自动降级缓存、StorePool 连接复用与自动重连、
  BatchServer daemon_threads/request_queue_size/SEARCH_MAX_CONCURRENCY、后台 telemetry 线程隔离。
"""
from __future__ import annotations

import copy
import hashlib
import io
import json
import os
import socket
import socketserver
import sys
import threading
import time
import types
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / 'deploy' / 'intranet') not in sys.path:
    sys.path.insert(0, str(ROOT / 'deploy' / 'intranet'))


def _ensure_pymysql_importable() -> None:
    try:
        import pymysql  # noqa: F401
        return
    except ImportError:
        stub = types.ModuleType('pymysql')
        cursors = types.ModuleType('pymysql.cursors')
        err = types.ModuleType('pymysql.err')

        class DictCursor:
            pass

        class IntegrityError(Exception):
            pass

        class OperationalError(Exception):
            pass

        class ProgrammingError(Exception):
            pass

        cursors.DictCursor = DictCursor
        err.IntegrityError = IntegrityError
        err.OperationalError = OperationalError
        err.ProgrammingError = ProgrammingError
        stub.cursors = cursors
        stub.err = err
        stub.connect = lambda **kwargs: None
        sys.modules['pymysql'] = stub
        sys.modules['pymysql.cursors'] = cursors
        sys.modules['pymysql.err'] = err


_ensure_pymysql_importable()

from huaxia import bond_identity  # noqa: E402
from huaxia import es_sync_fuzzy as fz  # noqa: E402
from huaxia.context_client import DifyCircuitBreaker, DifyCircuitOpenError, DifyRunError  # noqa: E402
from huaxia.fuzzy_errors import EsResponseError, MatchDeadline, MatchInputError  # noqa: E402
from runtime import feed, outbox, service  # noqa: E402
from runtime.mysql_store import MySQLStore  # noqa: E402
from runtime.redis_client import RedisClient, RedisError  # noqa: E402


def _msearch_bodies(raw_body: bytes) -> list[dict]:
    return [json.loads(line) for line in raw_body.splitlines()[1::2]]


# =============================================================================
# 1. V-02 & F-13: Validation Deduplication, _http_lock & _MatchQueryCache
# =============================================================================
class EsValidationCacheAndLockTests(unittest.TestCase):
    def test_v02_fuzzy_match_cached_validates_payload_only_once_on_miss(self) -> None:
        srv = fz.EsFuzzyService(use_env_credentials=False)
        srv.sync_files_payload([
            {'filename': 'hx_yingmi_org_es_sync_20261219.txt', 'content': '兴业银行股份有限公司,兴业银行,ORG_CIB\n'}
        ], push_remote=False)

        orig_validate = fz.EsFuzzyService._validate_match_payload
        calls = 0

        def counting_validate(payload):
            nonlocal calls
            calls += 1
            return orig_validate(payload)

        with patch.object(fz.EsFuzzyService, '_validate_match_payload', side_effect=counting_validate):
            res1 = srv.fuzzy_match_cached({'text': '兴业银行', 'entity_types': ['institution'], 'size': '10'})
            self.assertEqual(calls, 1, 'Cache miss must validate payload exactly once, not twice')
            self.assertEqual(res1['match_count'], 1)
            res2 = srv.fuzzy_match_cached({'text': '兴业银行', 'entity_types': ['institution'], 'size': '10'})
            self.assertEqual(calls, 2)
            self.assertTrue(res2.get('cache_hit'))

        # Malformed giant size string raises MatchInputError cleanly in cached path too
        with self.assertRaises(MatchInputError):
            srv.fuzzy_match_cached({'text': '兴业银行', 'size': '5' * 8000})

    def test_f13_opener_uses_dedicated_http_lock_not_main_index_lock(self) -> None:
        srv = fz.EsFuzzyService(es_base_url='http://127.0.0.1:9200', use_env_credentials=False)
        self.addCleanup(srv.close)
        locked = threading.Event()
        release = threading.Event()
        opener_done = threading.Event()
        errors: list[Exception] = []

        def hold_main_lock():
            with srv._lock:
                locked.set()
                release.wait(3.0)

        def call_opener():
            try:
                op = srv._opener('http://127.0.0.1:9200')
                self.assertIsNotNone(op)
                opener_done.set()
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        t_hold = threading.Thread(target=hold_main_lock)
        t_hold.start()
        self.assertTrue(locked.wait(1.0))
        try:
            t_op = threading.Thread(target=call_opener)
            t_op.start()
            self.assertTrue(opener_done.wait(1.0), '_opener() must NOT contend on main self._lock')
            t_op.join(timeout=1.0)
        finally:
            release.set()
            t_hold.join(timeout=1.0)
        self.assertEqual(errors, [])

    def test_f13_match_query_cache_avoids_copy_deepcopy_and_isolates_mutations(self) -> None:
        cache = fz._MatchQueryCache(max_entries=16, ttl_seconds=60.0)
        sample = {
            'matches': [{'entity_id': 'e1', 'score': 1.0}],
            'tokens': [{'text': '兴业银行'}],
            'grouped_matches': {'institution': {'count': 1, 'items': [{'entity_id': 'e1'}]}},
        }
        with patch.object(fz.copy, 'deepcopy', side_effect=AssertionError('deepcopy must not be called in _MatchQueryCache')):
            cache.put(('k1',), sample)
            got1 = cache.get(('k1',))
            self.assertIsNotNone(got1)
            got1['cache_hit'] = True
            got1['matches'][0]['score'] = 0.0
            got1['matches'].append({'entity_id': 'mutated'})
            got1['grouped_matches']['institution']['items'].clear()

            got2 = cache.get(('k1',))
            self.assertNotIn('cache_hit', got2)
            self.assertEqual(len(got2['matches']), 1)
            self.assertEqual(got2['matches'][0]['score'], 1.0)
            self.assertEqual(len(got2['grouped_matches']['institution']['items']), 1)


# =============================================================================
# 2. DEF-P1-3 & PERF-P0-4: Step 2.5 Zero Double Query, Batched _msearch, Turn Budget, bond_identity
# =============================================================================
class EsCorpusAndBondIdentityPerfTests(unittest.TestCase):
    def test_def_p1_3_step25_zero_double_query_for_narrower_entity_types(self) -> None:
        srv = fz.EsFuzzyService(use_env_credentials=False)
        srv.sync_files_payload([
            {
                'filename': 'hx_yingmi_org_es_sync_20261219.txt',
                'content': '兴业银行股份有限公司,兴业银行,ORG_CIB\n',
            },
            {
                'filename': 'hx_yingmi_prod_es_sync_20261219.txt',
                'content': '华夏理财固收纯债1号理财产品,华夏理财1号,PROD01\n',
            },
            {
                'filename': 'hx_yingmi_bond_es_sync_20261219.txt',
                'content': '24国开10全称,24国开10,240210,IB\n',
            },
        ], push_remote=False)

        msg = {
            'message_id': 'm-step25',
            'raw_text': '华夏理财1号 借7D 兴业银行 押240210.IB',
        }
        engine_out = {
            'current_results': [{
                'inquiry_id': 'inq-1',
                'status': 'open',
                'fields': {
                    'our_account_raw': '华夏理财1号',
                    'counterparty_institution_raw': '兴业银行',
                },
            }],
            'collateral_results': [{
                'record_id': 'col-1',
                'source_message_id': 'm-step25',
                'bond_items': [{'bond_code': '240210', 'market': 'IB', 'bond_name_raw': '24国开10'}],
            }],
            'entity_lookup_requests': [
                {'ref': 'inq-1#our', 'role': 'our_account', 'raw_text': '华夏理财1号', 'entity_types': ['product', 'plan']},
                {'ref': 'inq-1#cp', 'role': 'counterparty_institution', 'raw_text': '兴业银行', 'entity_types': ['institution']},
                # Even a different role with narrower types must reuse the superset lookup
                {'ref': 'hint-1', 'role': 'llm_hint', 'raw_text': '华夏理财1号', 'entity_types': ['product']},
                {'ref': 'col-1#1', 'role': 'collateral_bond', 'raw_text': '240210.IB', 'entity_types': ['bond']},
            ],
            'state': {'inquiries': []},
        }

        slot_calls: list[tuple[str, tuple[str, ...]]] = []
        orig_lookup = srv.lookup_best_entity

        def tracking_lookup(mention, preferred_types=fz.ENABLED_ENTITY_TYPES, **kwargs):
            slot_calls.append((mention, tuple(preferred_types)))
            return orig_lookup(mention, preferred_types, **kwargs)

        bond_calls = 0
        orig_bond_resolve = fz.resolve_bond_identity

        def tracking_bond(*args, **kwargs):
            nonlocal bond_calls
            bond_calls += 1
            return orig_bond_resolve(*args, **kwargs)

        with patch.object(srv, 'lookup_best_entity', side_effect=tracking_lookup), \
                patch.object(fz, 'resolve_bond_identity', side_effect=tracking_bond):
            res = srv.resolve_corpus_entities('money_market', msg, engine_out)

        self.assertEqual(slot_calls, [
            ('华夏理财1号', ('product', 'plan')),
            ('兴业银行', ('institution',)),
        ], f'Each unique slot mention must be queried at most once, got {slot_calls}')
        self.assertEqual(bond_calls, 1, 'Step 2.5 must not re-query bond already resolved in Step 1')
        self.assertEqual(res['slots']['our_account']['code'], 'PROD01')
        self.assertEqual(res['slots']['counterparty_institution']['code'], 'ORG_CIB')
        self.assertIn('240210.IB', res['bond_lookup'])

    def test_perf_p0_4_remote_30_bond_quote_batched_into_single_msearch(self) -> None:
        srv = fz.EsFuzzyService(es_base_url='http://127.0.0.1:9200', use_env_credentials=False)
        bonds_by_code = {
            f'{250000 + i}.SH': {
                'entity_id': f'bond-{i}',
                'primary_key': f'PK{i}',
                'entity_type': 'bond',
                'name': f'25合成债{i:02d}全称',
                'short_name': f'25合成债{i:02d}',
                'aliases': [f'25合成债{i:02d}'],
                'code': f'{250000 + i}.SH',
                'codes': [f'{250000 + i}.SH'],
                'active': True,
                'reviewed': True,
            }
            for i in range(30)
        }
        msearch_calls: list[list[dict]] = []

        def fake_es(path, body=None, method=None, content_type='application/json'):
            self.assertEqual(path, '/_msearch')
            rows = _msearch_bodies(body)
            msearch_calls.append(rows)
            responses = []
            for q in rows:
                hits = []
                for clause in (q.get('query', {}).get('bool', {}).get('should') or []):
                    if 'term' in clause:
                        for v in clause['term'].values():
                            if v in bonds_by_code:
                                hits = [{'_source': bonds_by_code[v], '_score': 10.0}]
                                break
                    if hits:
                        break
                responses.append({'hits': {'hits': hits}})
            return {'responses': responses}

        quote_results = [
            {
                'quote_id': f'sq-{i}',
                'fields': {
                    'bond_code': f'{250000 + i}',
                    'market': 'SH',
                    'bond_name': f'25合成债{i:02d}',
                },
            }
            for i in range(30)
        ]
        msg = {
            'message_id': 'm-30bonds',
            'raw_text': '\n'.join(f'{250000 + i}.SH 25合成债{i:02d} 2.05' for i in range(30)),
        }
        with patch.object(srv, '_es_request', side_effect=fake_es):
            res = srv.resolve_corpus_entities(
                'spot_bond',
                msg,
                {'quote_results': quote_results, 'message_analysis': {'primary_intent': 'MARKET_QUOTE'}},
            )

        self.assertEqual(len(msearch_calls), 1, f'Expected 1 batched _msearch HTTP call for 30 exact bonds, got {len(msearch_calls)}')
        self.assertEqual(len(res['items']), 30)
        for i in range(30):
            self.assertEqual(res['bond_lookup'][f'{250000 + i}.SH']['entity_id'], f'bond-{i}')

    def test_perf_p0_4_remote_bare_bond_codes_batched_in_two_msearch_calls(self) -> None:
        srv = fz.EsFuzzyService(es_base_url='http://127.0.0.1:9200', use_env_credentials=False)
        bonds_by_digits = {
            f'{660000 + i}': {
                'entity_id': f'bare-{i}',
                'primary_key': f'BPK{i}',
                'entity_type': 'bond',
                'name': f'25裸码债{i:02d}全称',
                'short_name': f'25裸码债{i:02d}',
                'aliases': [f'25裸码债{i:02d}'],
                'code': f'{660000 + i}.IB',
                'codes': [f'{660000 + i}.IB'],
                'active': True,
                'reviewed': True,
            }
            for i in range(15)
        }
        msearch_calls: list[list[dict]] = []

        def fake_es(path, body=None, method=None, content_type='application/json'):
            rows = _msearch_bodies(body)
            msearch_calls.append(rows)
            responses = []
            for q in rows:
                hits = []
                for clause in (q.get('query', {}).get('bool', {}).get('should') or []):
                    if 'wildcard' in clause:
                        for spec in clause['wildcard'].values():
                            val = spec.get('value', '').strip('*')
                            if val in bonds_by_digits:
                                hits = [{'_source': bonds_by_digits[val], '_score': 5.0}]
                                break
                    if hits:
                        break
                responses.append({'hits': {'hits': hits}})
            return {'responses': responses}

        quote_results = [
            {'quote_id': f'q-{i}', 'fields': {'bond_code': f'{660000 + i}'}}
            for i in range(15)
        ]
        with patch.object(srv, '_es_request', side_effect=fake_es):
            res = srv.resolve_corpus_entities(
                'spot_bond',
                {'message_id': 'm-bare', 'raw_text': ' '.join(f'{660000 + i}' for i in range(15))},
                {'quote_results': quote_results, 'message_analysis': {'primary_intent': 'MARKET_QUOTE'}},
            )
        self.assertEqual(len(msearch_calls), 2, f'Expected 2 batched _msearch calls (exact + wildcard), got {len(msearch_calls)}')
        self.assertEqual(len(res['items']), 15)
        self.assertEqual(res['bond_lookup']['660000']['code'], '660000.IB')

    def test_perf_p0_4_turn_budget_s_stops_slow_queries_and_records_warning(self) -> None:
        srv = fz.EsFuzzyService(use_env_credentials=False)
        calls = 0

        def slow_match(payload):
            nonlocal calls
            calls += 1
            time.sleep(0.04)
            return {'matches': []}

        quotes = [{'quote_id': f'q-{i}', 'fields': {'bond_code': f'{770000 + i}.IB'}} for i in range(10)]
        with patch.object(srv, 'fuzzy_match', side_effect=slow_match):
            res = srv.resolve_corpus_entities(
                'spot_bond',
                {'message_id': 'm-budget', 'raw_text': '报价'},
                {'quote_results': quotes},
                turn_budget_s=0.06,
            )
        self.assertLess(calls, 10, f'turn_budget_s must halt remaining bond lookups, got {calls} calls')
        self.assertTrue(
            any(w.get('code') == 'TURN_BUDGET_EXCEEDED' for w in res['es_warnings']),
            f'Expected TURN_BUDGET_EXCEEDED warning, got {res["es_warnings"]}',
        )

    def test_perf_p0_4_money_market_skips_stale_terminal_historical_inquiries(self) -> None:
        srv = fz.EsFuzzyService(use_env_credentials=False)
        srv.sync_files_payload([
            {'filename': 'hx_yingmi_prod_es_sync_20261219.txt', 'content': '华夏理财当前产品,华夏当前户,P_CUR\n华夏理财历史产品,华夏历史户,P_OLD\n'},
            {'filename': 'hx_yingmi_org_es_sync_20261219.txt', 'content': '兴业银行股份有限公司,兴业银行,ORG1\n招商银行股份有限公司,招商银行,ORG2\n'},
        ], push_remote=False)

        queried: list[str] = []
        orig_lookup = srv.lookup_best_entity

        def tracking_lookup(mention, preferred_types=fz.ENABLED_ENTITY_TYPES, **kwargs):
            queried.append(mention)
            return orig_lookup(mention, preferred_types, **kwargs)

        engine_out = {
            'current_results': [{
                'inquiry_id': 'inq-cur',
                'status': 'open',
                'fields': {'our_account_raw': '华夏当前户', 'counterparty_institution_raw': '兴业银行'},
            }],
            'state': {
                'inquiries': [
                    {
                        'inquiry_id': 'inq-old-1',
                        'status': 'confirmed',
                        'fields': {'our_account_raw': '华夏历史户', 'counterparty_institution_raw': '招商银行'},
                    },
                    {
                        'inquiry_id': 'inq-old-2',
                        'status': 'confirmed',
                        'fields': {'our_account_raw': '华夏当前户', 'counterparty_institution_raw': '兴业银行'},
                    },
                ],
            },
        }
        with patch.object(srv, 'lookup_best_entity', side_effect=tracking_lookup):
            res = srv.resolve_corpus_entities(
                'money_market',
                {'message_id': 'm-hist', 'raw_text': '好的'},
                engine_out,
            )
        self.assertEqual(queried, ['华夏当前户', '兴业银行'])
        self.assertEqual(res['slots']['our_account']['code'], 'P_CUR')
        self.assertEqual(res['slots']['counterparty_institution']['code'], 'ORG1')

    def test_bond_identity_skips_redundant_calls_on_market_conflict_and_deadline_and_cb(self) -> None:
        srv = fz.EsFuzzyService(use_env_credentials=False)
        srv.sync_files_payload([
            {'filename': 'hx_yingmi_bond_es_sync_20261219.txt', 'content': '合成星港债券第1期,26星港债01,882201,IB\n'}
        ], push_remote=False)

        # 1) Explicit market conflict where digits lookup already matches name -> skip 3rd name query!
        calls: list[str] = []
        orig_fmc = srv.fuzzy_match_cached

        def track_fmc(payload, **kwargs):
            calls.append(payload['text'])
            return orig_fmc(payload, **kwargs)

        with patch.object(srv, 'fuzzy_match_cached', side_effect=track_fmc):
            hit, risk = bond_identity.resolve_bond_identity(srv, '882201.SH', 'SH', '26星港债01')
        self.assertIsNone(hit)
        self.assertEqual(risk['field'], 'market')
        self.assertEqual(calls, ['882201.SH', '882201'], 'Must not issue 3rd name query when code_hits already matched name')

        # 2) Expired deadline aborts immediately with 0 ES calls
        calls.clear()
        warns: list[dict] = []
        with patch.object(srv, 'fuzzy_match_cached', side_effect=track_fmc):
            hit2, risk2 = bond_identity.resolve_bond_identity(
                srv, '882201.IB', 'IB', '26星港债01', warnings=warns, deadline=time.monotonic() - 1.0,
            )
        self.assertIsNone(hit2)
        self.assertIsNone(risk2)
        self.assertEqual(calls, [])
        self.assertEqual(warns[0]['code'], 'TURN_BUDGET_EXCEEDED')

        # 3) Open circuit breaker aborts before 2nd/3rd call
        remote_srv = fz.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False, cb_failure_threshold=1)
        remote_srv.circuit_breaker.record_failure('ES_CONNECTION_FAILED')
        cb_warns: list[dict] = []
        with patch.object(remote_srv, 'fuzzy_match', side_effect=AssertionError('must not hit ES when CB open')):
            hit3, risk3 = bond_identity.resolve_bond_identity(remote_srv, '882201.SH', 'SH', '26星港债01', warnings=cb_warns)
        self.assertIsNone(hit3)
        self.assertIsNone(risk3)
        self.assertEqual(len(cb_warns), 1)
        self.assertEqual(cb_warns[0]['code'], 'ES_CIRCUIT_OPEN')


# =============================================================================
# 3. PERF-P0-5: db_direct Stale-While-Revalidate, TTL=0 Coalescing & CB Probe Safety
# =============================================================================
class DbDirectRefreshPerfTests(unittest.TestCase):
    @staticmethod
    def _doc(code: str, name: str) -> dict:
        return {
            'bond': {
                f'bond:{code}': {
                    'entity_id': f'bond:{code}',
                    'primary_key': code,
                    'entity_type': 'bond',
                    'name': name,
                    'short_name': name,
                    'aliases': [name],
                    'code': code,
                    'codes': [code],
                    'active': True,
                    'reviewed': True,
                }
            },
            'institution': {},
            'plan': {},
            'product': {},
        }

    def test_warm_ttl_positive_uses_non_blocking_stale_while_revalidate(self) -> None:
        srv = fz.EsFuzzyService(source_mode='db_direct', use_env_credentials=False)
        srv.db_source.cache_ttl_seconds = 30
        fetch_count = 0
        fetch_lock = threading.Lock()
        bg_entered = threading.Event()
        bg_release = threading.Event()

        def fake_fetch(force_refresh=True):
            nonlocal fetch_count
            with fetch_lock:
                fetch_count += 1
                n = fetch_count
            if n == 1:
                return self._doc('240210.IB', '24国开10')
            bg_entered.set()
            bg_release.wait(3.0)
            return self._doc('250210.IB', '25国开10')

        with patch.object(srv.db_source, 'is_configured', return_value=True), \
                patch.object(srv.db_source, 'fetch_all_documents', side_effect=fake_fetch):
            # Cold load is synchronous
            r_cold = srv.fuzzy_match({'text': '240210.IB', 'entity_types': ['bond']})
            self.assertEqual(r_cold['match_count'], 1)
            self.assertEqual(fetch_count, 1)

            # Expire TTL -> 8 concurrent callers must return immediately serving existing index, triggering ONLY 1 bg refresh
            srv._last_db_direct_refresh_ts = time.monotonic() - 60.0
            barrier = threading.Barrier(8)
            results: list[tuple[float, int]] = []
            res_lock = threading.Lock()

            def caller():
                barrier.wait()
                t0 = time.perf_counter()
                r = srv.fuzzy_match({'text': '240210.IB', 'entity_types': ['bond']})
                dt_ms = (time.perf_counter() - t0) * 1000.0
                with res_lock:
                    results.append((dt_ms, r['match_count']))

            threads = [threading.Thread(target=caller) for _ in range(8)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=3.0)

            self.assertEqual(len(results), 8)
            self.assertTrue(all(cnt == 1 for _, cnt in results), 'Existing index must keep serving during SWR')
            self.assertLess(max(ms for ms, _ in results), 150.0, 'SWR callers must NOT block on 3s background DB refresh')
            self.assertTrue(bg_entered.wait(1.0), 'Single background refresh thread must start')
            self.assertEqual(fetch_count, 2, 'Exactly 1 background refresh should run for 8 concurrent callers')

            # Release background refresh -> new data becomes searchable
            bg_release.set()
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and srv._db_refresh_in_progress:
                time.sleep(0.01)
            r_new = srv.fuzzy_match({'text': '250210.IB', 'entity_types': ['bond']})
            self.assertEqual(r_new['match_count'], 1)

    def test_ttl_zero_coalesces_concurrent_waiters_and_still_refreshes_sequentially(self) -> None:
        srv = fz.EsFuzzyService(source_mode='db_direct', use_env_credentials=False)
        srv.db_source.cache_ttl_seconds = 0
        fetch_count = 0
        fetch_lock = threading.Lock()
        first_in = threading.Event()
        release_first = threading.Event()

        def slow_fetch(force_refresh=True):
            nonlocal fetch_count
            with fetch_lock:
                fetch_count += 1
                n = fetch_count
            if n == 1:
                first_in.set()
                release_first.wait(2.0)
            else:
                time.sleep(0.04)
            return self._doc('240210.IB', '24国开10')

        with patch.object(srv.db_source, 'is_configured', return_value=True), \
                patch.object(srv.db_source, 'fetch_all_documents', side_effect=slow_fetch):
            t1 = threading.Thread(target=srv.fuzzy_match, args=({'text': '240210.IB', 'entity_types': ['bond']},))
            t1.start()
            self.assertTrue(first_in.wait(1.0))

            # Queue 6 concurrent waiters behind t1 while t1 is running
            waiters = [
                threading.Thread(target=srv.fuzzy_match, args=({'text': '240210.IB', 'entity_types': ['bond']},))
                for _ in range(6)
            ]
            for w in waiters:
                w.start()
            time.sleep(0.05)  # ensure all 6 waiters recorded t_enter_ns and blocked on _db_refresh_lock
            release_first.set()
            t1.join(timeout=3.0)
            for w in waiters:
                w.join(timeout=3.0)

            # All 6 queued waiters must coalesce into a single refresh #2 (total 2 instead of 7!)
            self.assertLessEqual(fetch_count, 2, f'Expected <= 2 coalesced refreshes for 7 concurrent TTL=0 callers, got {fetch_count}')

            # Subsequent sequential call AFTER completion must still run a fresh synchronous refresh
            before_seq = fetch_count
            srv.fuzzy_match({'text': '240210.IB', 'entity_types': ['bond']})
            self.assertEqual(fetch_count, before_seq + 1)

    def test_half_open_cb_probe_not_held_during_slow_db_read(self) -> None:
        srv = fz.EsFuzzyService(
            es_base_url='http://127.0.0.1:9200',
            source_mode='db_direct',
            use_env_credentials=False,
            cb_failure_threshold=1,
            cb_open_seconds=10.0,
        )
        srv.db_source.cache_ttl_seconds = 30
        cb = srv.circuit_breaker
        cb.record_failure('ES_CONNECTION_FAILED')
        with cb._lock:
            cb._opened_until = time.monotonic() - 0.01  # enter half-open window

        probe_states_during_db: list[str] = []

        def slow_db_fetch(force_refresh=True):
            probe_states_during_db.append(cb.snapshot()['state'])
            self.assertFalse(cb._half_open_probe, 'Half-open CB probe must NOT be held across DB fetch_all_documents!')
            return self._doc('240210.IB', '24国开10')

        with patch.object(srv.db_source, 'is_configured', return_value=True), \
                patch.object(srv.db_source, 'fetch_all_documents', side_effect=slow_db_fetch), \
                patch.object(srv, '_push_docs_to_remote_es', return_value={'bulk_indexed': 1}), \
                patch.object(srv, '_es_request', return_value={'responses': [{'hits': {'hits': []}}]}):
            srv.fuzzy_match_cached({'text': '240210.IB', 'entity_types': ['bond']}, respect_circuit_breaker=True)

        self.assertEqual(probe_states_during_db, ['closed'])
        self.assertEqual(cb.snapshot()['state'], 'closed')


# =============================================================================
# 4. DEF-P1-1: BankClient Inherits DifyCircuitBreaker, require_run_id & Redaction
# =============================================================================
class BankClientInheritanceTests(unittest.TestCase):
    def _env(self) -> dict[str, str]:
        return {
            'DIFY_BASE_URL': 'http://127.0.0.1:1/v1',
            'DIFY_API_KEY': 'app-BankSecretToken9999',
            'DIFY_WORKFLOW_NAME': 'huaxia-wf',
            'HTTP_TIMEOUT_SECONDS': '5',
        }

    def test_bank_client_inherits_circuit_breaker_require_run_id_and_redacts_secrets(self) -> None:
        secret_key = 'app-BankSecretToken9999'
        cb = DifyCircuitBreaker(failure_threshold=2, open_seconds=30.0)

        class _ErrOpener:
            def __init__(self, mode):
                self.mode = mode
                self.calls = 0

            def open(self, req, timeout=None):
                self.calls += 1
                if self.mode == '401_leak':
                    body = json.dumps({
                        'code': f'auth_err {secret_key}',
                        'message': f'invalid Bearer {secret_key} / sk-leak123456',
                    }).encode('utf-8')
                    raise urllib.error.HTTPError(req.full_url, 401, 'Unauthorized', {}, io.BytesIO(body))
                if self.mode == 'no_run_id':
                    payload = json.dumps({
                        'data': {'status': 'succeeded', 'outputs': {'result_json': '{}', 'state_json': '{}'}},
                    }).encode('utf-8')
                    return io.BytesIO(payload)
                raise urllib.error.URLError('connection refused')

        with patch.dict(os.environ, self._env(), clear=False):
            # 1) Secret redaction on HTTPError
            c1 = service.BankClient(_ErrOpener('401_leak'), circuit_breaker=cb)
            self.assertIsInstance(c1._circuit_breaker, DifyCircuitBreaker)
            self.assertTrue(c1.require_run_id)
            with self.assertRaises(urllib.error.HTTPError) as ctx1:
                c1._request('/workflows/run', b'{}')
            self.assertNotIn(secret_key, ctx1.exception.dify_message + ctx1.exception.dify_code)
            self.assertNotIn('sk-leak123456', ctx1.exception.dify_message)

            # 2) require_run_id=True enforcement in parse()
            c2 = service.BankClient(_ErrOpener('no_run_id'), circuit_breaker=DifyCircuitBreaker())
            with self.assertRaisesRegex(DifyRunError, 'DIFY_RUN_ID_MISSING'):
                c2.parse({'message_id': 'm1'}, {}, [])

            # 3) Circuit breaker opens after 2 transport failures and fast-fails with DifyCircuitOpenError
            opener3 = _ErrOpener('conn_err')
            c3 = service.BankClient(opener3, circuit_breaker=DifyCircuitBreaker(failure_threshold=2, open_seconds=30.0))
            with patch('huaxia.context_client.time.sleep'):
                for _ in range(2):
                    with self.assertRaises(urllib.error.URLError):
                        c3.parse({'message_id': 'm1'}, {}, [])
            calls_before_open = opener3.calls
            self.assertEqual(c3._circuit_breaker.snapshot()['state'], 'open')
            with self.assertRaises(DifyCircuitOpenError):
                c3.parse({'message_id': 'm2'}, {}, [])
            self.assertEqual(opener3.calls, calls_before_open, 'Open breaker must not hit remote opener')

    def test_drain_treats_dify_circuit_open_as_transient_not_permanent_failure(self) -> None:
        released: list[tuple[str, int]] = []
        failed_calls: list[str] = []

        class _Store:
            def __init__(self):
                self.served = False

            def claim(self, lease_seconds=180, exclude_scopes=()):
                if self.served:
                    return None
                self.served = True
                return {
                    'scope_key': 'sc-cb',
                    'lease_id': 'l-1',
                    'version': 0,
                    'attempts': 1,
                    'message': {'message_id': 'm-cb', 'source_account_id': 'a1', 'conversation_id': 'b1'},
                    'state': {'version': 0},
                    'history': [],
                }

            def release(self, claim, backoff_seconds=0):
                released.append((claim['scope_key'], backoff_seconds))

            def fail(self, claim, reason, retry=True):
                failed_calls.append(reason)

        class _OpenClient:
            timeout = 5

            def parse(self, *args, **kwargs):
                raise DifyCircuitOpenError('DIFY_CIRCUIT_OPEN')

        with patch.dict(os.environ, {'PARSE_MAX_ATTEMPTS': '5', 'PARSE_RETRY_BASE_SECONDS': '3'}, clear=False):
            with self.assertRaises(DifyCircuitOpenError):
                service.drain(_Store(), _OpenClient(), None, 5, threading.Event())
        self.assertEqual(released, [('sc-cb', 3)])
        self.assertEqual(failed_calls, [])


# =============================================================================
# 5. PERF-P0-6: RedisClient CB & Pool, ScopeCoordinator Lock-Free I/O, MySQLStore SKIP LOCKED, BatchServer & StorePool
# =============================================================================
class _MiniPoolRedisServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self):
        self.connections_opened = 0
        self.lock = threading.Lock()
        self.kv: dict[str, str] = {}
        super().__init__(('127.0.0.1', 0), _MiniPoolRedisHandler)


class _MiniPoolRedisHandler(socketserver.StreamRequestHandler):
    def handle(self):
        with self.server.lock:
            self.server.connections_opened += 1
        while True:
            head = self.rfile.readline()
            if not head:
                return
            if not head.startswith(b'*'):
                return
            argc = int(head[1:].strip())
            parts = []
            for _ in range(argc):
                size_line = self.rfile.readline()
                n = int(size_line[1:].strip())
                val = self.rfile.read(n)
                self.rfile.read(2)
                parts.append(val.decode('utf-8'))
            op = parts[0].upper()
            if op == 'PING':
                self.wfile.write(b'+PONG\r\n')
            elif op == 'INFO':
                info = b'redis_version:7.2.4\r\nrole:master\r\n'
                self.wfile.write(f'${len(info)}\r\n'.encode('ascii') + info + b'\r\n')
            elif op == 'SET':
                self.server.kv[parts[1]] = parts[2]
                self.wfile.write(b'+OK\r\n')
            elif op == 'GET':
                v = self.server.kv.get(parts[1])
                if v is None:
                    self.wfile.write(b'$-1\r\n')
                else:
                    raw = v.encode('utf-8')
                    self.wfile.write(f'${len(raw)}\r\n'.encode('ascii') + raw + b'\r\n')
            else:
                self.wfile.write(b'+OK\r\n')
            self.wfile.flush()


class IntranetRuntimePerfAndResilienceTests(unittest.TestCase):
    def test_redis_circuit_breaker_fast_fails_and_recovers_via_half_open_probe(self) -> None:
        # Allocate a closed port so TCP connection fails deterministically
        with socket.socket() as s:
            s.bind(('127.0.0.1', 0))
            dead_port = s.getsockname()[1]

        client = RedisClient(
            '127.0.0.1',
            dead_port,
            timeout=1,
            cb_failure_threshold=2,
            cb_open_seconds=15.0,
        )
        connect_attempts = 0
        orig_connect = client._connect

        def counting_connect():
            nonlocal connect_attempts
            connect_attempts += 1
            return orig_connect()

        with patch.object(client, '_connect', side_effect=counting_connect):
            for _ in range(2):
                with self.assertRaises(RedisError) as ctx:
                    client.command('PING')
                self.assertEqual(ctx.exception.code, 'REDIS_UNAVAILABLE')
            self.assertEqual(connect_attempts, 2)
            self.assertEqual(client.circuit_state()['state'], 'open')

            # While open, calls must fail fast (< 5ms) with REDIS_CIRCUIT_OPEN and 0 socket connects
            t0 = time.perf_counter()
            for _ in range(10):
                with self.assertRaises(RedisError) as ctx_open:
                    client.command('PING')
                self.assertEqual(ctx_open.exception.code, 'REDIS_CIRCUIT_OPEN')
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self.assertLess(elapsed_ms, 50.0)
            self.assertEqual(connect_attempts, 2)

            # Non-fatal fallback still returns True immediately when breaker is open
            self.assertTrue(client.acquire_session_lock('parse', 's1', 'tok', 30))
            self.assertEqual(connect_attempts, 2)

        # Half-open recovery when Redis comes back online
        srv = _MiniPoolRedisServer()
        srv_t = threading.Thread(target=srv.serve_forever, daemon=True)
        srv_t.start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        try:
            client.port = srv.server_address[1]
            with client._cb_lock:
                client._cb_opened_until = time.monotonic() - 0.01
            self.assertEqual(client.command('PING'), 'PONG')
            self.assertEqual(client.circuit_state()['state'], 'closed')
        finally:
            client.close()

    def test_redis_bounded_lifo_pool_reuses_sockets_across_ephemeral_threads(self) -> None:
        srv = _MiniPoolRedisServer()
        srv_t = threading.Thread(target=srv.serve_forever, daemon=True)
        srv_t.start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)

        client = RedisClient('127.0.0.1', srv.server_address[1], timeout=2, max_connections=4)
        self.addCleanup(client.close)

        # Spawn 20 sequential ephemeral threads (simulating ThreadingMixIn HTTP requests)
        for i in range(20):
            err: list[Exception] = []

            def worker(idx=i):
                try:
                    self.assertEqual(client.command('SET', f'k{idx}', f'v{idx}'), 'OK')
                    self.assertEqual(client.command('GET', f'k{idx}'), f'v{idx}')
                except Exception as exc:  # noqa: BLE001
                    err.append(exc)

            t = threading.Thread(target=worker)
            t.start()
            t.join(timeout=2.0)
            self.assertEqual(err, [])

        self.assertEqual(srv.connections_opened, 1, f'Expected 1 pooled TCP socket reused across 20 ephemeral threads, got {srv.connections_opened}')
        self.assertEqual(client._pool.qsize(), 1)
        client.close()
        self.assertEqual(client._pool.qsize(), 0)

    def test_scope_coordinator_does_not_hold_locks_during_claim_or_redis_io(self) -> None:
        claim_entered = threading.Event()
        claim_release = threading.Event()
        redis_entered = threading.Event()
        redis_release = threading.Event()
        claim_seq = 0
        claim_lock = threading.Lock()
        released_claims: list[str] = []

        class _SlowStore:
            def claim(self, lease_seconds=180, exclude_scopes=()):
                nonlocal claim_seq
                with claim_lock:
                    claim_seq += 1
                    idx = claim_seq
                if idx == 1:
                    claim_entered.set()
                    claim_release.wait(2.0)
                    return {'scope_key': 'scope-1', 'lease_id': 'lease-1'}
                if 'scope-2' not in exclude_scopes:
                    return {'scope_key': 'scope-2', 'lease_id': 'lease-2'}
                return None

            def release(self, claim):
                released_claims.append(claim['scope_key'])

        class _SlowRedis:
            def acquire_session_lock(self, lane, scope, token, ttl):
                if scope == 'scope-1':
                    redis_entered.set()
                    redis_release.wait(2.0)
                    return False  # simulate busy lock held by another worker -> must clean up reservation!
                return True

            def release_session_lock(self, lane, scope, token):
                pass

        coord = service.ScopeCoordinator(redis_client=_SlowRedis())
        store = _SlowStore()
        res1: list[dict | None] = []
        res2: list[dict | None] = []

        t1 = threading.Thread(target=lambda: res1.append(coord.claim_parse(store, 60)))
        t1.start()
        self.assertTrue(claim_entered.wait(1.0))

        # While t1 is blocked inside slow store.claim(), t2 MUST NOT be blocked on _parse_lock!
        t2 = threading.Thread(target=lambda: res2.append(coord.claim_parse(store, 60)))
        t2.start()
        t2.join(timeout=1.0)
        self.assertFalse(t2.is_alive(), 'claim_parse must NOT hold _parse_lock during store.claim()')
        self.assertEqual(res2[0]['scope_key'], 'scope-2')

        # Now let t1 proceed into slow Redis I/O -> active_counts() must remain responsive (lock not held!)
        claim_release.set()
        self.assertTrue(redis_entered.wait(1.0))
        p_active, _ = coord.active_counts()
        self.assertEqual(p_active, 2, 'scope-1 must be reserved while Redis lock is in flight')

        # Let Redis return False for scope-1 -> reservation cleaned up & DB claim released
        redis_release.set()
        t1.join(timeout=1.0)
        self.assertIsNone(res1[0])
        self.assertEqual(released_claims, ['scope-1'])
        self.assertEqual(coord.active_counts(), (1, 0))
        coord.finish_parse('scope-2')
        self.assertEqual(coord.active_counts(), (0, 0))

    def test_mysql_store_skip_locked_and_1064_fallback_cached_per_instance(self) -> None:
        class _Fake1064Error(Exception):
            pass

        class _FakeCur:
            def __init__(self, conn):
                self.conn = conn
                self._rows = []

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def execute(self, sql, args=()):
                self.conn.queries.append((sql, args))
                if 'SKIP LOCKED' in sql and self.conn.reject_skip_locked:
                    raise _Fake1064Error(1064, 'You have an error in your SQL syntax near SKIP LOCKED')
                self._rows = []

            def fetchone(self):
                return None

            def fetchall(self):
                return []

        class _FakeConn:
            def __init__(self, server_version, reject_skip_locked=False):
                self.server_version = server_version
                self.reject_skip_locked = reject_skip_locked
                self.queries: list[tuple[str, tuple]] = []

            def begin(self):
                pass

            def commit(self):
                pass

            def rollback(self):
                pass

            def close(self):
                pass

            def cursor(self):
                return _FakeCur(self)

        # 1) MySQL 8.0 uses FOR UPDATE SKIP LOCKED
        c8 = _FakeConn('8.0.36')
        s8 = MySQLStore(c8)
        self.assertTrue(s8._supports_skip_locked)
        self.assertIsNone(s8.claim(lease_seconds=60))
        self.assertIn('FOR UPDATE SKIP LOCKED', c8.queries[0][0])

        # 2) OceanBase tries SKIP LOCKED; if server returns 1064, falls back cleanly and caches False
        c_ob = _FakeConn('5.7.25-OceanBase_CE-v4.2.1.0', reject_skip_locked=True)
        s_ob = MySQLStore(c_ob)
        self.assertTrue(s_ob._supports_skip_locked)
        self.assertIsNone(s_ob.claim(lease_seconds=60))
        self.assertFalse(s_ob._supports_skip_locked)
        self.assertEqual(len(c_ob.queries), 2)
        self.assertIn('FOR UPDATE SKIP LOCKED', c_ob.queries[0][0])
        self.assertIn('FOR UPDATE', c_ob.queries[1][0])
        self.assertNotIn('SKIP LOCKED', c_ob.queries[1][0])

        # Second claim goes straight to plain FOR UPDATE (capability cached!)
        self.assertIsNone(s_ob.claim(lease_seconds=60))
        self.assertEqual(len(c_ob.queries), 3)
        self.assertNotIn('SKIP LOCKED', c_ob.queries[2][0])

    def test_store_pool_reuses_connections_across_batch_posts_and_work_once(self) -> None:
        created = 0
        closed = 0

        class _PooledFakeStore:
            def __init__(self):
                nonlocal created
                created += 1
                self.id = created
                self.open = True

            def ping(self, reconnect=True):
                return self.open

            def has_pending(self):
                return False

            def close(self):
                nonlocal closed
                if self.open:
                    self.open = False
                    closed += 1

        # 1) work_once with StorePool reuses 1 store across 5 idle polls and closes on pool.close()
        pool = feed.StorePool(_PooledFakeStore, max_idle=4)
        stopping = threading.Event()
        for _ in range(5):
            ok = service.work_once('parse', _PooledFakeStore, None, None, None, 10, stopping, store_pool=pool)
            self.assertTrue(ok)
        self.assertEqual(created, 1)
        self.assertEqual(closed, 0)
        pool.close()
        self.assertEqual(closed, 1)

        # 2) BatchServer uses StorePool across multiple HTTP POSTs and closes on server_close()
        created = 0
        closed = 0
        token = hashlib.sha256(b'Bearer pool-key').digest()
        cfg = type('Cfg', (), {'tokens': {token: 'src-pool'}, 'host': '127.0.0.1', 'port': 0, 'tls': None})()
        server = feed.make_server(cfg, _PooledFakeStore)
        orig_accept = outbox.accept_batch
        outbox.accept_batch = lambda store, body: None
        srv_t = threading.Thread(target=server.serve_forever, daemon=True)
        srv_t.start()
        try:
            host, port = server.server_address
            url = f'http://{host}:{port}/v1/qidian/batches'
            for i in range(4):
                payload = {
                    'protocol': 'huaxia.qidian.v1',
                    'source_id': 'src-pool',
                    'batch_id': f'{i:032x}',
                    'status': {
                        'client_running': True,
                        'logged_in': True,
                        'online': True,
                        'account_id': 'a1',
                        'observed_at': '2026-12-19T01:00:00Z',
                        'capture_status': 'ok',
                    },
                    'messages': [],
                }
                req = urllib.request.Request(
                    url,
                    data=json.dumps(payload).encode('utf-8'),
                    headers={'Authorization': 'Bearer pool-key', 'Content-Type': 'application/json'},
                )
                with urllib.request.urlopen(req, timeout=5) as resp:
                    self.assertEqual(resp.status, 200)
            self.assertEqual(created, 1, f'Expected 1 pooled store reused across 4 POSTs, got {created}')
        finally:
            outbox.accept_batch = orig_accept
            server.shutdown()
            server.server_close()
        self.assertEqual(closed, 1, 'server_close() must close all pooled store connections')

    def test_batch_server_daemon_threads_queue_size_and_configurable_search_slots(self) -> None:
        self.assertTrue(feed.BatchServer.daemon_threads)
        self.assertGreaterEqual(feed.BatchServer.request_queue_size, 256)

        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop('SEARCH_MAX_CONCURRENCY', None)
            srv_def = feed.BatchServer(('127.0.0.1', 0), feed.BatchHandler)
            self.addCleanup(srv_def.server_close)
            self.assertEqual(srv_def.search_slots._initial_value, 8)

        with patch.dict(os.environ, {'SEARCH_MAX_CONCURRENCY': '12'}, clear=False):
            srv_cfg = feed.BatchServer(('127.0.0.1', 0), feed.BatchHandler)
            self.addCleanup(srv_cfg.server_close)
            self.assertEqual(srv_cfg.search_slots._initial_value, 12)
            # Explicit test override still works seamlessly
            srv_cfg.search_slots = threading.BoundedSemaphore(2)
            self.assertEqual(srv_cfg.search_slots._initial_value, 2)

    def test_background_telemetry_loop_runs_redis_ping_off_main_thread(self) -> None:
        pinged = threading.Event()
        ping_threads: list[str] = []

        class _FakeRedis:
            def ping_info(self):
                ping_threads.append(threading.current_thread().name)
                pinged.set()
                return {'redis_version': '7.2'}

        stopping = threading.Event()
        coord = service.ScopeCoordinator()
        t = threading.Thread(
            target=service._run_telemetry_loop,
            args=(stopping, coord, _FakeRedis(), 0.02),
            name='telemetry-health',
            daemon=True,
        )
        t.start()
        try:
            self.assertTrue(pinged.wait(1.0))
            self.assertEqual(ping_threads[0], 'telemetry-health')
        finally:
            stopping.set()
            t.join(timeout=1.0)
        self.assertFalse(t.is_alive())


if __name__ == '__main__':
    unittest.main()
