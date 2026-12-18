"""Step 2 回归单测：ES 强类型裁剪、批量去重、锁非阻塞同步、db_direct 单飞、熔断器与连接池隔离。"""
from __future__ import annotations

import json
import threading
import time
import unittest
from unittest.mock import patch

from huaxia import bond_identity
from huaxia import es_sync_fuzzy as fuzzy
from huaxia.bond_parser import BondPipeline
from huaxia.fuzzy_errors import EsResponseError, MatchDeadline
from huaxia.fuzzy_http import SearchBudget
from huaxia.repo_parser.fuzzy_enrichment import enrich_repo_result_with_fuzzy_entities
from huaxia.repo_parser.mq_format import build_repo_mq_messages


def _msearch_bodies(raw_body: bytes) -> list[dict]:
    return [json.loads(line) for line in raw_body.splitlines()[1::2]]


def _msearch_entity_types(calls: list[list[dict]]) -> set[str]:
    types: set[str] = set()
    for batch in calls:
        for body in batch:
            q = body.get('query', {}).get('bool', {})
            for flt in (q.get('filter') or []):
                if 'term' in flt and 'entity_type' in flt['term']:
                    types.add(flt['term']['entity_type'])
                elif 'terms' in flt and 'entity_type' in flt['terms']:
                    types.update(flt['terms']['entity_type'])
            for sh in (q.get('should') or []):
                if isinstance(sh, dict) and 'terms' in sh and 'entity_type' in sh['terms']:
                    # ignore hx_gram probe should clause
                    pass
    return types


class EsRoutingAndPruningTests(unittest.TestCase):
    def test_span_routing_classifies_numbered_plans_tenors_and_bonds_accurately(self) -> None:
        for text in ('西藏信托128号', '福临广盈7', '福临广盈七号', '90天稳健1号', '30天滚1号', '14天稳利2号', '君得利1号A'):
            intent, strong = fuzzy.classify_span_entity_routing(text)
            self.assertEqual((intent, strong), ('product_or_plan', True), msg=text)

        for text in ('24湖产06', '25农行二级01A', '24国君G1', '2000国开一期', '26锡科K2'):
            intent, strong = fuzzy.classify_span_entity_routing(text)
            self.assertEqual((intent, strong), ('bond', True), msg=text)

        for text in ('中信证券股份有限公司', '海通证券', '招银理财', '兴业银行'):
            intent, strong = fuzzy.classify_span_entity_routing(text)
            self.assertEqual((intent, strong), ('institution', True), msg=text)

    def test_boilerplate_and_market_noise_make_zero_es_calls(self) -> None:
        srv = fuzzy.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False)
        calls: list[list[dict]] = []

        def fake_req(path, *, body=None, **kwargs):
            calls.append(_msearch_bodies(body))
            return {'responses': [{'hits': {'hits': []}} for _ in calls[-1]]}

        with patch.object(srv, '_es_request', side_effect=fake_req):
            for noise in ('好的', '收到', 'OK', 'done', 'tkn', '1.85', '2.03*', '3k', '5k', 'AAA/AAA', 'AA/--', '1.59Y+2Y'):
                res = srv.fuzzy_match({'text': noise})
                self.assertEqual(res['match_count'], 0, msg=noise)
        self.assertEqual(calls, [], 'Pure acknowledgements and quote numeric/rating noise must trigger 0 ES queries')

    def test_numbered_plan_narrows_fuzzy_pass_to_plan_and_product_first(self) -> None:
        srv = fuzzy.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False)
        for sample in ('西藏信托128号', '福临广盈7', '90天稳健1号', '福临广盈七号'):
            calls: list[list[dict]] = []

            def fake_req(path, *, body=None, **kwargs):
                rows = _msearch_bodies(body)
                calls.append(rows)
                return {'responses': [{'hits': {'hits': []}} for _ in rows]}

            with patch.object(srv, '_es_request', side_effect=fake_req):
                srv.fuzzy_match({'text': sample})

            # Pass 1 exact covers all caller-allowed types (F09); first fuzzy pass narrows to plan/product
            data_batches = [
                [q for q in batch if 'hx_gram' not in json.dumps(q)]
                for batch in calls
            ]
            data_batches = [b for b in data_batches if b]
            self.assertGreaterEqual(len(data_batches), 2, msg=sample)
            self.assertEqual(
                _msearch_entity_types([data_batches[0]]),
                {'institution', 'bond', 'plan', 'product'},
                msg=f'{sample} Pass 1 exact must cover all caller-allowed types',
            )
            self.assertEqual(
                _msearch_entity_types([data_batches[1]]),
                {'plan', 'product'},
                msg=f'{sample} primary fuzzy pass must narrow to plan/product first',
            )

    def test_ib_bond_code_and_bond_shortname_narrow_fuzzy_pass_to_bond_first(self) -> None:
        srv = fuzzy.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False)
        for sample in ('242580011.IB', '24湖产06', '25农行二级01A'):
            calls: list[list[dict]] = []

            def fake_req(path, *, body=None, **kwargs):
                rows = _msearch_bodies(body)
                calls.append(rows)
                return {'responses': [{'hits': {'hits': []}} for _ in rows]}

            with patch.object(srv, '_es_request', side_effect=fake_req):
                srv.fuzzy_match({'text': sample})

            data_batches = [
                [q for q in batch if 'hx_gram' not in json.dumps(q)]
                for batch in calls
            ]
            data_batches = [b for b in data_batches if b]
            self.assertGreaterEqual(len(data_batches), 2, msg=sample)
            self.assertEqual(
                _msearch_entity_types([data_batches[0]]),
                {'institution', 'bond', 'plan', 'product'},
                msg=f'{sample} Pass 1 exact must cover all caller-allowed types',
            )
            self.assertEqual(
                _msearch_entity_types([data_batches[1]]),
                {'bond'},
                msg=f'{sample} primary fuzzy/code pass must narrow to bond first',
            )


class EsDeduplicationAndResilienceTests(unittest.TestCase):
    def test_resolve_entity_batch_deduplicates_and_tracks_cache_hits(self) -> None:
        srv = fuzzy.EsFuzzyService(use_env_credentials=False)
        srv.sync_files_payload([
            {
                'filename': 'hx_yingmi_bond_es_sync_20261217.txt',
                'content': '24湖产06全称,24湖产06,256250,SH\n',
            },
            {
                'filename': 'hx_yingmi_plan_es_sync_20261217.txt',
                'content': '西藏信托-128号集合资金信托计划,西藏信托128号,XZXT128\n',
            },
        ], push_remote=False)
        out = srv.resolve_entity_batch([
            {'ref': 'b1', 'role': 'quote_bond', 'code': '256250', 'market': 'SH', 'name': '24湖产06', 'entity_types': ['bond']},
            {'ref': 'b2', 'role': 'inquiry_bond', 'code': '256250', 'market': 'SH', 'name': '24湖产06', 'entity_types': ['bond']},
            {'ref': 'a1', 'role': 'counterparty_account', 'raw_text': '西藏信托128号', 'entity_types': ['plan', 'product', 'institution']},
            {'ref': 'a2', 'role': 'counterparty_account', 'raw_text': '西藏信托128号', 'entity_types': ['plan', 'product', 'institution']},
        ])
        self.assertEqual(out['es_calls'], 2)
        self.assertEqual(out['cache_hits'], 2)
        self.assertEqual(out['results']['b1']['code'], '256250.SH')
        self.assertEqual(out['results']['b2']['code'], '256250.SH')
        self.assertEqual(out['results']['a1']['code'], 'XZXT128')
        self.assertEqual(out['results']['a2']['code'], 'XZXT128')

    def test_bond_identity_aborts_after_first_timeout_without_cascade(self) -> None:
        srv = fuzzy.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False)
        warnings: list[dict] = []
        with patch.object(srv, 'fuzzy_match', side_effect=MatchDeadline()) as mocked:
            hit, risk = bond_identity.resolve_bond_identity(srv, '256250.SH', 'SH', '24湖产06', warnings=warnings)
        self.assertIsNone(hit)
        self.assertIsNone(risk)
        self.assertEqual(mocked.call_count, 1, 'Must abort immediately on MatchDeadline instead of 3x cascade')
        self.assertEqual(len(warnings), 1)
        self.assertEqual(warnings[0]['code'], 'MATCH_DEADLINE')

    def test_circuit_breaker_opens_after_threshold_and_recovers(self) -> None:
        srv = fuzzy.EsFuzzyService(
            es_base_url='http://127.0.0.1:1',
            use_env_credentials=False,
            cb_failure_threshold=3,
            cb_open_seconds=20.0,
        )
        with patch.object(srv, 'fuzzy_match', side_effect=MatchDeadline()) as mocked:
            warnings: list[dict] = []
            for idx in range(6):
                srv.lookup_best_entity(f'西藏信托{100 + idx}号', ('plan', 'product'), warnings=warnings)
        # Only 3 actual calls should hit ES before circuit opens and short-circuits remaining 3
        self.assertEqual(mocked.call_count, 3)
        self.assertEqual(srv.circuit_breaker.snapshot()['state'], 'open')
        self.assertTrue(any(w['code'] == 'ES_CIRCUIT_OPEN' for w in warnings))

        srv.circuit_breaker.reset()
        self.assertEqual(srv.circuit_breaker.snapshot()['state'], 'closed')

    def test_spot_pipeline_deduplicates_es_calls_for_multi_bond_quote(self) -> None:
        srv = fuzzy.EsFuzzyService(use_env_credentials=False)
        srv.sync_files_payload([
            {
                'filename': 'hx_yingmi_bond_es_sync_20261217.txt',
                'content': '24湖产06全称,24湖产06,256250,SH\n25松阳01全称,25松阳01,281148,SH\n',
            }
        ], push_remote=False)
        pipe = BondPipeline(spot_mode='dsl', fuzzy_service=srv)
        msg = {
            'message_id': 'm-quote-1',
            'conversation_id': 'c-quote-1',
            'message_direction': 'received',
            'message_time': '2026-12-17T10:00:00+08:00',
            'raw_text': 'ofr: 1.59Y+2Y 256250.SH 24湖产06 1.72*出2200\n2.74Y 281148.SH 25松阳01 2.03*出3000',
        }
        orig_fm = srv.fuzzy_match
        call_count = 0

        def counting_fm(payload):
            nonlocal call_count
            call_count += 1
            return orig_fm(payload)

        with patch.object(srv, 'fuzzy_match', side_effect=counting_fm):
            resp = pipe.parse({'message': msg})
        self.assertEqual(len(resp.result.get('quote_results') or []), 2)
        # Each unique bond should hit fuzzy_match at most once (2 bonds -> <= 2 calls, zero redundant scans!)
        self.assertLessEqual(call_count, 2, f'Expected <= 2 ES calls for 2-bond quote, got {call_count}')

    def test_money_ack_and_sent_quote_avoid_wasted_es_calls(self) -> None:
        srv = fuzzy.EsFuzzyService(use_env_credentials=False)
        with patch.object(srv, 'fuzzy_match', side_effect=AssertionError('ES must not be called for pure ack')):
            engine_out = {
                'message_id': 'm-ack',
                'current_results': [],
                'final_results': [],
                'collateral_results': [],
                'quote_results': [],
                'state': {'inquiries': [], 'deals': []},
            }
            enrich_repo_result_with_fuzzy_entities(
                engine_out,
                message={'message_id': 'm-ack', 'message_direction': 'sent', 'raw_text': '好的'},
                fuzzy_service=srv,
            )

        with patch.object(srv, 'lookup_best_entity', side_effect=AssertionError('Trader name must not query ES institution')):
            mq_items = build_repo_mq_messages(
                {
                    'quote_results': [{'quote_id': 'q1', 'fields': {'funding_direction': '出', 'tenor': '7D', 'rate_pct': 1.8}}],
                    'state': {'inquiries': [], 'deals': []},
                },
                message={
                    'message_id': 'm-q1',
                    'message_direction': 'sent',
                    'our_trader_name': '交易员张三',
                    'message_time': '2026-12-17T10:00:00+08:00',
                    'raw_text': '出7D 1.8',
                },
                session_id='s-q1',
                fuzzy_service=srv,
            )
        self.assertEqual(len(mq_items), 1)

    def test_sync_files_payload_does_not_block_status_or_search_during_bulk(self) -> None:
        srv = fuzzy.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False)
        entered_bulk = threading.Event()
        release_bulk = threading.Event()

        def slow_bulk(docs, delete_ids=None, **kwargs):
            entered_bulk.set()
            release_bulk.wait(2.0)
            return {'index_status': 'exists', 'bulk_actions': len(docs), 'bulk_indexed': len(docs), 'bulk_deleted': 0}

        sync_errors: list[Exception] = []

        def run_sync():
            try:
                srv.sync_files_payload([
                    {'filename': 'hx_yingmi_bond_es_sync_20261217.txt', 'content': '24湖产06全称,24湖产06,256250,SH\n'}
                ], push_remote=True)
            except Exception as exc:
                sync_errors.append(exc)

        with patch.object(srv, '_push_docs_to_remote_es', side_effect=slow_bulk):
            t = threading.Thread(target=run_sync)
            t.start()
            self.assertTrue(entered_bulk.wait(1.0))
            t0 = time.monotonic()
            snap = srv.status_snapshot()
            elapsed = time.monotonic() - t0
            release_bulk.set()
            t.join(timeout=2.0)

        self.assertEqual(sync_errors, [])
        self.assertIn('circuit_breaker', snap)
        self.assertLess(elapsed, 0.25, 'status_snapshot must not block while remote _bulk is running')

    def test_db_direct_single_flight_refresh_under_concurrency(self) -> None:
        srv = fuzzy.EsFuzzyService(source_mode='db_direct', use_env_credentials=False)
        srv.db_source.cache_ttl_seconds = 60
        fetch_calls = 0
        fetch_lock = threading.Lock()
        barrier = threading.Barrier(6)

        def slow_fetch(force_refresh=True):
            nonlocal fetch_calls
            with fetch_lock:
                fetch_calls += 1
            time.sleep(0.08)
            return {t: {} for t in fuzzy.ENABLED_ENTITY_TYPES}

        def worker():
            barrier.wait()
            srv.fuzzy_match({'text': '24湖产06', 'entity_types': ['bond']})

        with patch.object(srv.db_source, 'is_configured', return_value=True), \
                patch.object(srv.db_source, 'fetch_all_documents', side_effect=slow_fetch):
            threads = [threading.Thread(target=worker) for _ in range(6)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=5.0)
        self.assertEqual(fetch_calls, 1, f'Expected single-flight DB refresh (1 call), got {fetch_calls}')

    def test_search_budget_separates_es_and_gateway_pools(self) -> None:
        es_b = SearchBudget(1.0, pool='es')
        gw_b = SearchBudget(1.0, pool='gateway')
        self.assertIsNot(es_b._pool, gw_b._pool)
        es_b.close()
        gw_b.close()


if __name__ == '__main__':
    unittest.main()
