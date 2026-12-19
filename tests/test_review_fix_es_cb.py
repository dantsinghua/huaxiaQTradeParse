"""代码评审修复回归：ES 线性 ReDoS 匹配器、ES/Dify/FlowExecutor 熔断探针归属、db_direct 单次刷新、
机构路由（人寿/财险…）、本地倒排高频兜底召回、既有索引增量补映射、Dify 报错凭证脱敏。"""
from __future__ import annotations

import io
import json
import random
import re
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / 'deploy' / 'intranet') not in sys.path:
    sys.path.insert(0, str(ROOT / 'deploy' / 'intranet'))

from huaxia import context_client as cc  # noqa: E402
from huaxia import es_sync_fuzzy as fz  # noqa: E402
from huaxia.fuzzy_errors import MatchDeadline  # noqa: E402
from huaxia.msg_parser.llm.guard import CircuitBreaker  # noqa: E402


def _elapsed_ms(fn, *args):
    t0 = time.perf_counter()
    out = fn(*args)
    return out, (time.perf_counter() - t0) * 1000.0


# =============================================================================
# 1. P0-3 BARE_SERIAL_OR_VARIETY_ONLY_RE 线性化
# =============================================================================
class BareSerialLinearMatcherTests(unittest.TestCase):
    def test_redos_vectors_each_under_50ms(self):
        fz.is_generic_boilerplate_span.cache_clear()
        for text in ('1优aa' * 14 + '!', '1优a' * 22 + '!', '品种aa' * 20 + '!'):
            _, ms = _elapsed_ms(fz.is_generic_boilerplate_span, text)
            self.assertLess(ms, 50.0, f'{text[:12]}… took {ms:.1f}ms')
        for text in ('a ' * 24 + '!', '1优aa' * 14 + '!', '1优a' * 22 + '!', '品种aa' * 20 + '!'):
            res, ms = _elapsed_ms(fz.BARE_SERIAL_OR_VARIETY_ONLY_RE.match, text)
            self.assertIsNone(res)
            self.assertLess(ms, 50.0, f'{text[:12]}… took {ms:.1f}ms')
        # 超长输入仍是线性
        res, ms = _elapsed_ms(fz.BARE_SERIAL_OR_VARIETY_ONLY_RE.fullmatch, 'a ' * 5000 + '!')
        self.assertIsNone(res)
        self.assertLess(ms, 500.0)

    def test_api_compatible_and_language_preserved(self):
        m = fz.BARE_SERIAL_OR_VARIETY_ONLY_RE
        for ok in ('3号', '第 2 期', '6个月', '02优', '01优先级a1', '品种一', 'a类', 'b 份额', 'c', '1y', '-'):
            self.assertIsNotNone(m.match(ok), ok)
            self.assertIsNotNone(m.fullmatch(ok), ok)
            self.assertEqual(m.match(ok).group(0), ok)
        for bad in ('', '华夏', '华夏' + '-' * 50 + '银行', '1234优', '品种', '优先'):
            self.assertIsNone(m.match(bad), bad)

    def test_equivalent_to_original_regex_on_random_short_strings(self):
        ref = re.compile(fz.BARE_SERIAL_OR_VARIETY_ONLY_PATTERN)
        alpha = list('第 0123优先级次品种一十adwmy款类份额个月号期-#（!x\n') + ['优先级', '份额', '品种', '个月']
        rnd = random.Random(20261218)
        for _ in range(20000):
            s = ''.join(rnd.choice(alpha) for _ in range(rnd.randint(0, 6)))
            self.assertEqual(bool(ref.match(s)), bool(fz.BARE_SERIAL_OR_VARIETY_ONLY_RE.match(s)), repr(s))


# =============================================================================
# 2. P1-9 ES 熔断器探针归属 / record_success 顺序 / db_direct 单次刷新
# =============================================================================
class _RecordingBreaker(fz.EsCircuitBreaker):
    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.calls: list[str] = []

    def try_acquire(self):
        res = super().try_acquire()
        self.calls.append(f'try_acquire:{res[1]}')
        return res

    def record_success(self):
        self.calls.append('record_success')
        super().record_success()

    def release_probe(self, owned=True):
        self.calls.append(f'release_probe:{owned}')
        super().release_probe(owned)

    def record_failure(self, reason='', *, probe_owned=None):
        self.calls.append(f'record_failure:{reason}:{probe_owned}')
        super().record_failure(reason, probe_owned=probe_owned)


def _force_half_open(cb: fz.EsCircuitBreaker) -> None:
    for _ in range(max(1, cb.failure_threshold)):
        cb.record_failure('ES_CONNECTION_FAILED')
    with cb._lock:
        cb._opened_until = time.monotonic() - 0.01


class EsCircuitBreakerOwnershipTests(unittest.TestCase):
    def _svc(self):
        srv = fz.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False,
                                cb_failure_threshold=2, cb_open_seconds=20.0)
        srv.circuit_breaker = _RecordingBreaker(failure_threshold=2, open_seconds=20.0)
        return srv

    def test_success_settles_before_finally_no_release_probe(self):
        srv = self._svc()
        cb = srv.circuit_breaker
        _force_half_open(cb)
        cb.calls.clear()
        with patch.object(srv, 'fuzzy_match', return_value={'matches': [], 'ok': True}):
            srv.fuzzy_match_cached({'text': '华夏理财'})
        self.assertEqual(cb.calls, ['try_acquire:True', 'record_success'])
        self.assertEqual(cb.snapshot()['state'], 'closed')

    def test_non_probe_failure_does_not_clear_other_threads_probe(self):
        srv = self._svc()
        cb = srv.circuit_breaker
        holder = {}

        def slow_stale_request(payload):
            # 本请求在闭合态放行；执行中熔断器被别人打开、另一线程拿到半开探针
            _force_half_open(cb)
            holder['probe'] = cb.try_acquire()
            raise MatchDeadline()

        with patch.object(srv, 'fuzzy_match', side_effect=slow_stale_request):
            with self.assertRaises(MatchDeadline):
                srv.fuzzy_match_cached({'text': '华夏理财'})
        self.assertEqual(holder['probe'], (True, True))
        self.assertEqual(cb.snapshot()['state'], 'half_open', '陈旧非探针失败不得清掉别人的探针')
        self.assertEqual(cb.try_acquire(), (False, False))
        self.assertNotIn('release_probe:True', cb.calls)

    def test_breaker_level_probe_ownership(self):
        cb = fz.EsCircuitBreaker(failure_threshold=1, open_seconds=20.0)
        _force_half_open(cb)
        self.assertEqual(cb.try_acquire(), (True, True))
        cb.release_probe(owned=False)
        cb.record_failure('ES_CONNECTION_FAILED', probe_owned=False)
        cb.record_failure('ES_BAD_REQUEST', probe_owned=False)
        self.assertEqual(cb.snapshot()['state'], 'half_open')
        self.assertFalse(cb.allow_request())
        cb.record_failure('ES_CONNECTION_FAILED', probe_owned=True)
        self.assertEqual(cb.snapshot()['state'], 'open')

    def test_probe_owner_failure_reopens(self):
        srv = self._svc()
        cb = srv.circuit_breaker
        _force_half_open(cb)
        with patch.object(srv, 'fuzzy_match', side_effect=MatchDeadline()):
            with self.assertRaises(MatchDeadline):
                srv.fuzzy_match_cached({'text': '华夏理财'})
        self.assertEqual(cb.snapshot()['state'], 'open')
        self.assertIn('record_failure:MATCH_DEADLINE:True', cb.calls)
        self.assertNotIn('release_probe:True', cb.calls)


class DbDirectRefreshTests(unittest.TestCase):
    def _svc(self, ttl, es_url=''):
        srv = fz.EsFuzzyService(es_base_url=es_url or None, use_env_credentials=False,
                                cb_failure_threshold=2, cb_open_seconds=20.0)
        srv.source_mode = 'db_direct'
        srv.db_source.cache_ttl_seconds = ttl
        return srv

    def test_ttl_zero_refreshes_exactly_once_per_query(self):
        srv = self._svc(0)
        with patch.object(srv.db_source, 'is_configured', return_value=True), \
                patch.object(srv, 'sync_from_database', return_value={'ok': True}) as sync:
            srv.fuzzy_match_cached({'text': '华夏理财'})
        self.assertEqual(sync.call_count, 1)

    def test_ttl_positive_refreshes_once_and_fuzzy_match_skips(self):
        srv = self._svc(30)
        with patch.object(srv.db_source, 'is_configured', return_value=True), \
                patch.object(srv, 'sync_from_database', return_value={'ok': True}) as sync:
            srv.fuzzy_match_cached({'text': '华夏理财'})
        self.assertEqual(sync.call_count, 1)
        # 直接调用 fuzzy_match（无缓存层）仍会自己刷新
        with patch.object(srv.db_source, 'is_configured', return_value=True), \
                patch.object(srv, 'sync_from_database', return_value={'ok': True}) as sync2:
            srv.fuzzy_match({'text': '华夏理财'})
        self.assertEqual(sync2.call_count, 1)

    def test_open_breaker_blocks_remote_pushing_refresh(self):
        for ttl in (0, 30):
            with self.subTest(ttl=ttl):
                srv = self._svc(ttl, 'http://127.0.0.1:1')
                for _ in range(2):
                    srv.circuit_breaker.record_failure('ES_CONNECTION_FAILED')
                self.assertEqual(srv.circuit_breaker.snapshot()['state'], 'open')
                with patch.object(srv.db_source, 'is_configured', return_value=True), \
                        patch.object(srv, 'sync_from_database', return_value={'ok': True}) as sync:
                    with self.assertRaises(fz.EsResponseError) as caught:
                        srv.fuzzy_match_cached({'text': '华夏理财'})
                self.assertEqual(caught.exception.reason, 'ES_CIRCUIT_OPEN')
                self.assertEqual(sync.call_count, 0)

    def test_refresh_es_failure_is_recorded_on_breaker(self):
        srv = self._svc(30, 'http://127.0.0.1:1')
        with patch.object(srv.db_source, 'is_configured', return_value=True), \
                patch.object(srv, 'sync_from_database', side_effect=fz.EsResponseError('ES_CONNECTION_FAILED')):
            for _ in range(2):
                with self.assertRaises(fz.EsResponseError):
                    srv.fuzzy_match_cached({'text': '华夏理财'})
        self.assertEqual(srv.circuit_breaker.snapshot()['state'], 'open')


# =============================================================================
# 3. P1-10 DifyContextClient：上传计入熔断、探针归属、凭证脱敏
# =============================================================================
_PNG = b'\x89PNG\r\n\x1a\n' + b'\x00' * 32


class DifyContextClientBreakerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.img = Path(self.tmp.name) / 'a.png'
        self.img.write_bytes(_PNG)
        self.client = cc.DifyContextClient('http://dify.invalid/v1', api_key='app-unit-secret-123456')
        self.client._circuit_breaker = cc.DifyCircuitBreaker(failure_threshold=2, open_seconds=30.0)
        self.calls: list[str] = []

    def tearDown(self):
        self.tmp.cleanup()

    def _failing_request(self, route, data, content_type='application/json'):
        self.calls.append(route)
        raise urllib.error.URLError('connection refused')

    def test_upload_failures_trip_closed_breaker(self):
        cb = self.client._circuit_breaker
        with patch.object(self.client, '_request', side_effect=self._failing_request), \
                patch.object(cc.time, 'sleep'):
            for _ in range(2):
                with self.assertRaises(urllib.error.URLError) as caught:
                    self.client.parse({'raw_text': 'x'}, image_paths=[str(self.img)])
                self.assertEqual(caught.exception.attempts[-1]['stage'], 'upload')
                self.assertEqual(caught.exception.attempts[-1]['upload_attempts'], cc.DIFY_MAX_ATTEMPTS)
                self.assertGreaterEqual(caught.exception.elapsed_seconds, 0.0)
        self.assertEqual(cb.snapshot()['state'], 'open')
        self.assertNotIn('/workflows/run', self.calls)
        n = len(self.calls)
        with patch.object(self.client, '_request', side_effect=self._failing_request):
            with self.assertRaises(cc.DifyCircuitOpenError):
                self.client.parse({'raw_text': 'x'}, image_paths=[str(self.img)])
        self.assertEqual(len(self.calls), n, '熔断后不得再打远端')

    def test_half_open_probe_upload_failure_reopens(self):
        cb = self.client._circuit_breaker
        with cb._lock:
            cb._opened_until = time.monotonic() - 0.01
        with patch.object(self.client, '_request', side_effect=self._failing_request), \
                patch.object(cc.time, 'sleep'):
            with self.assertRaises(urllib.error.URLError):
                self.client.parse({'raw_text': 'x'}, image_paths=[str(self.img)])
        snap = cb.snapshot()
        self.assertEqual(snap['state'], 'open')
        self.assertGreater(snap['remaining_open_seconds'], 1.0)

    def test_breaker_probe_owner_awareness(self):
        cb = cc.DifyCircuitBreaker(failure_threshold=2, open_seconds=30.0)
        with cb._lock:
            cb._opened_until = time.monotonic() - 0.01
        self.assertTrue(cb.before_call())  # 本线程拿到探针
        cb.release_probe(owned=False)
        cb.record_failure(is_transport_failure=True, probe_owned=False)
        cb.record_failure(is_transport_failure=False, probe_owned=False)
        self.assertEqual(cb.snapshot()['state'], 'half_open')
        with self.assertRaises(cc.DifyCircuitOpenError):
            cb.before_call()
        cb.record_failure(is_transport_failure=True, probe_owned=True)
        self.assertEqual(cb.snapshot()['state'], 'open')

    def test_transient_codes_unchanged(self):
        self.assertEqual(cc._TRANSIENT_HTTP_CODES, (408, 429, 500, 502, 503, 504))

    def test_http_error_message_redacts_credentials(self):
        own_key = 'plainOwnSecretKey9876'
        client = cc.DifyContextClient('http://dify.invalid/v1', api_key=own_key)
        body = json.dumps({
            'code': 'unauthorized app-codeSecret999',
            'message': f'bad token app-AbCdEf123456 / Bearer abc.def-ghi / sk-xyz12345 / key={own_key}',
        }).encode()

        class _Opener:
            def open(self, req, timeout=None):
                raise urllib.error.HTTPError(req.full_url, 401, 'unauthorized', {}, io.BytesIO(body))

        with patch.object(client, '_opener', return_value=_Opener()):
            with self.assertRaises(urllib.error.HTTPError) as caught:
                client._request('/workflows/run', b'{}')
        msg, code = caught.exception.dify_message, caught.exception.dify_code
        for secret in ('AbCdEf123456', 'abc.def-ghi', 'xyz12345', own_key, 'codeSecret999'):
            self.assertNotIn(secret, msg + code)
        self.assertIn('***', msg)
        # 被字节截断的密钥前缀也要脱敏
        self.assertEqual(cc._redact_secrets('tail ' + own_key[:9], (own_key,)), 'tail ***')


# =============================================================================
# 4. P1-10 FlowExecutor 快速拒绝 + guard 探针归属
# =============================================================================
class FlowExecutorFastRejectTests(unittest.TestCase):
    def _executor(self):
        from tests.msg_parser import _support as S
        fake = S.FakeLLM([{'flow': 'F-A', 'output': S.DEFAULT_OUTPUTS['F-A']}])
        cfg = S.build_config('assist')
        ex = S.sym('FlowExecutor')(cfg, fake.clients(), sleep=lambda _s: None)
        return ex, fake, S

    def _drain_global(self, ex):
        n = 0
        while ex._global_sem.acquire(blocking=False):
            n += 1
        return n

    def test_open_breaker_rejects_without_waiting_for_semaphores(self):
        ex, fake, S = self._executor()
        cb = ex._breakers['F-A']
        for _ in range(cb._threshold):
            cb.record_failure()
        self.assertEqual(cb.state, 'open')
        drained = self._drain_global(ex)
        try:
            call = S.sym('FlowCall')(flow='F-A', segment_id='s1', inputs={'text': 'x'})
            t0 = time.perf_counter()
            res = ex.run_one(call, S.sym('Deadline')(2000))
            ms = (time.perf_counter() - t0) * 1000.0
        finally:
            for _ in range(drained):
                ex._global_sem.release()
        self.assertEqual(str(getattr(res.status, 'value', res.status)), 'circuit_open')
        self.assertLess(ms, 20.0)
        self.assertEqual(fake.count('F-A'), 0)

    def test_saturated_half_open_rejects_fast(self):
        ex, fake, S = self._executor()
        cb = ex._breakers['F-A']
        with cb._lock:
            cb._state = 'half_open'
            cb._half_open_inflight = 1
        drained = self._drain_global(ex)
        try:
            call = S.sym('FlowCall')(flow='F-A', segment_id='s1', inputs={'text': 'x'})
            t0 = time.perf_counter()
            res = ex.run_one(call, S.sym('Deadline')(2000))
            ms = (time.perf_counter() - t0) * 1000.0
        finally:
            for _ in range(drained):
                ex._global_sem.release()
        self.assertEqual(str(getattr(res.status, 'value', res.status)), 'circuit_open')
        self.assertLess(ms, 20.0)
        self.assertEqual(cb._half_open_inflight, 1, '快速拒绝不得消耗/归还他人探针')

    def test_window_elapsed_probe_success_closes(self):
        ex, fake, S = self._executor()
        cb = ex._breakers['F-A']
        for _ in range(cb._threshold):
            cb.record_failure()
        with cb._lock:
            cb._opened_at = cb._clock() - 10_000
        call = S.sym('FlowCall')(flow='F-A', segment_id='s1', inputs={'text': 'x'})
        res = ex.run_one(call, S.sym('Deadline')(5000))
        self.assertEqual(str(getattr(res.status, 'value', res.status)), 'ok')
        self.assertEqual(cb.state, 'closed')

    def test_guard_probe_ownership(self):
        cb = CircuitBreaker(failure_threshold=1, open_seconds=0.01)
        cb.record_failure()
        time.sleep(0.02)
        self.assertFalse(cb.would_reject())
        self.assertEqual(cb.try_acquire(), (True, True))
        self.assertTrue(cb.would_reject())
        cb.release_probe(owned=False)
        cb.record_failure(probe_owned=False)
        self.assertEqual(cb.state, 'half_open')
        self.assertEqual(cb.try_acquire(), (False, False))
        cb.release_probe(owned=True)
        self.assertEqual(cb.try_acquire(), (True, True))
        cb.record_failure(probe_owned=True)
        self.assertEqual(cb.state, 'open')
        # 闭合态的非探针失败照常累计
        cb2 = CircuitBreaker(failure_threshold=2, open_seconds=30)
        self.assertEqual(cb2.try_acquire(), (True, False))
        cb2.record_failure(probe_owned=False)
        cb2.record_failure(probe_owned=False)
        self.assertEqual(cb2.state, 'open')


# =============================================================================
# 5-7. P2 路由 / 本地倒排兜底召回 / 既有索引增量补映射
# =============================================================================
class RoutingFallbackMappingTests(unittest.TestCase):
    def test_insurer_short_names_route_to_institution(self):
        for name in ('百年人寿', '中国人寿', '平安财险', '人保健康险', '国寿养老险'):
            self.assertEqual(fz.classify_span_entity_routing(name), ('institution', True), name)
        self.assertEqual(fz.classify_span_entity_routing('泰康人寿2号')[0], 'product_or_plan')

    def test_high_frequency_fallback_recalls_doc_beyond_truncation(self):
        pool = '赤橙黄绿青蓝紫金木水火土风雷山泽天地日月星辰江河湖海松柏梅兰竹菊春夏秋冬东南西北'
        target = '宏达乙甲科技'
        lines = []
        for i in range(2500):  # “宏达”倒排 2500 条：> max_posting(2000)、<= 35%·N，被跳过后只能靠兜底
            if i == 2400:      # 目标文档排在插入序 2000 名之后
                lines.append(f'{target},{target},TGT001')
                continue
            a, b = pool[i % len(pool)], pool[(i // len(pool)) % len(pool)]
            lines.append(f'宏达{a}{b}{i}号机构,宏达{a}{b}{i},HD{i:05d}')
        lines.append('甲方丙丁咨询,甲方丙丁,JF0001')  # 单字“甲”噪声命中无关文档（sc_cnt == 1）
        for i in range(5500):
            a, b = pool[i % len(pool)], pool[(i // len(pool)) % len(pool)]
            lines.append(f'{a}{b}测试{i}机构,{a}{b}测试{i},FL{i:05d}')
        srv = fz.EsFuzzyService(use_env_credentials=False)
        srv.sync_files_payload([{'filename': 'hx_yingmi_org_es_sync_20261215.txt',
                                 'content': '\n'.join(lines).encode()}], push_remote=False)
        inv = srv._inv['institution']
        self.assertEqual(len(inv['char_gram']['宏达']), 2500)
        self.assertLessEqual(len(inv['char_gram']['甲']), 2)

        def fake_align(stext, val, kind, etype, **kw):
            return 0.95 if target in str(val) else None

        with patch.object(fz, 'align_span_to_field', side_effect=fake_align):
            found = srv._search_local_index([{'text': '宏达甲', 'start': 0, 'end': 3}], ['institution'])
        self.assertIn(target, [h['full_name'] for h in found])

    def test_push_runs_additive_mapping_once_for_existing_index(self):
        srv = fz.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False)
        requests: list[tuple[str, str]] = []

        def fake_es(path, body=None, method=None, content_type='application/json'):
            requests.append((method or 'POST', path))
            if path.startswith('/_bulk'):
                return {'errors': False, 'items': []}
            return {'acknowledged': True}

        with patch.object(srv, '_ensure_remote_index_raw', return_value='exists'), \
                patch.object(srv, '_es_request', side_effect=fake_es):
            srv._push_docs_to_remote_es([{'entity_id': 'e1', 'name': 'x'}])
            srv._push_docs_to_remote_es([{'entity_id': 'e2', 'name': 'y'}])
        mapping_puts = [r for r in requests if r == ('PUT', f'/{srv.es_index}/_mapping')]
        self.assertEqual(len(mapping_puts), 1)
        self.assertLess(requests.index(('PUT', f'/{srv.es_index}/_mapping')),
                        [i for i, r in enumerate(requests) if r[1].startswith('/_bulk')][0])

    def test_push_tolerates_mapping_permission_denied(self):
        srv = fz.EsFuzzyService(es_base_url='http://127.0.0.1:1', use_env_credentials=False)

        def fake_es(path, body=None, method=None, content_type='application/json'):
            if path.endswith('/_mapping'):
                raise urllib.error.HTTPError(path, 403, 'forbidden', {}, io.BytesIO(b'{}'))
            return {'errors': False, 'items': []}

        with patch.object(srv, '_ensure_remote_index_raw', return_value='exists'), \
                patch.object(srv, '_es_request', side_effect=fake_es) as req:
            res = srv._push_docs_to_remote_es([{'entity_id': 'e1', 'name': 'x'}])
            srv._push_docs_to_remote_es([{'entity_id': 'e2', 'name': 'y'}])
        self.assertEqual(res['bulk_indexed'], 1)
        self.assertEqual(sum(1 for c in req.call_args_list if c.args[0].endswith('/_mapping')), 1)

    def test_entity_sync_create_and_bulk_ensure_additive_mapping(self):
        from runtime import entity_sync as es_mod
        calls: list[tuple[str, str]] = []

        class _Idx(es_mod.ElasticIndex):
            def exists(self):
                calls.append(('HEAD', self.index))
                return True

            def _open(self, url, data=None, method=None, content_type=None):
                calls.append((method or 'GET', url.replace(self.base, '')))
                return {'errors': False, 'acknowledged': True}

        with patch.dict('os.environ', {'ES_PRESERVE_EXISTING': ''}):
            idx = _Idx(None, 'http://es.invalid:9200', 'hx_idx', None, 5)
            self.assertEqual(idx.create(), 'exists')
        self.assertIn(('PUT', '/hx_idx/_mapping'), calls)

        calls.clear()
        idx2 = _Idx(None, 'http://es.invalid:9200', 'hx_idx', None, 5)
        doc = {'entity_id': 'e1', 'entity_type': 'bond', 'name': 'x'}
        idx2.bulk([{'op': 'index', 'entity_id': 'e1', 'document': doc}])
        idx2.bulk([{'op': 'index', 'entity_id': 'e1', 'document': doc}])
        self.assertEqual(calls.count(('PUT', '/hx_idx/_mapping')), 1)
        self.assertLess(calls.index(('PUT', '/hx_idx/_mapping')), calls.index(('POST', '/_bulk')))


if __name__ == '__main__':
    unittest.main()
