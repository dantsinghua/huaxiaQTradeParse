"""Wave 1 & Wave 2 审计缺陷与跑批稳定性回归测试套件（100% 纯离线、零外网依赖）。"""
from __future__ import annotations

import builtins
import io
import json
from pathlib import Path
import socket
import struct
import threading
import time
import unittest
from unittest.mock import patch
import urllib.error
import zipfile

import yaml

ROOT = Path(__file__).resolve().parents[1]


def _run_in_strict_dify_sandbox(code: str, fn_name: str, *args, **kwargs):
    """模拟 Dify 1.18 dify-sandbox：禁止导入 huaxia.* 与所有受限标准库（os/pathlib/logging/...）。"""
    forbidden = frozenset({
        'os', 'pathlib', 'logging', 'subprocess', 'socket',
        'threading', 'multiprocessing', 'shutil', 'tempfile', 'http',
    })
    real_import = builtins.__import__

    def guarded_import(name, globals=None, locals=None, fromlist=(), level=0):
        top = str(name or '').split('.', 1)[0]
        if top == 'huaxia' or top in forbidden:
            raise ImportError(f'SANDBOX_FORBIDDEN:{name}')
        return real_import(name, globals, locals, fromlist, level)

    ns = {'__builtins__': {**vars(builtins), '__import__': guarded_import}}
    exec(compile(code, '<dify-sandbox>', 'exec'), ns)
    return ns[fn_name](*args, **kwargs)


class AuditWave1Wave2RegressionTests(unittest.TestCase):
    # =========================================================================
    # 1. Dify 1.18 沙箱严格隔离（禁止 os/pathlib/logging/huaxia 泄漏）
    # =========================================================================
    def test_both_dify_dsls_execute_under_strict_sandbox(self):
        money_doc = yaml.safe_load((ROOT / 'dify/huaxia-context.yml').read_text(encoding='utf-8'))
        spot_doc = yaml.safe_load((ROOT / 'dify/huaxia-spot-bond-context.yml').read_text(encoding='utf-8'))

        money_nodes = {n['id']: n['data']['code'] for n in money_doc['workflow']['graph']['nodes'] if n['data'].get('type') == 'code'}
        spot_nodes = {n['id']: n['data']['code'] for n in spot_doc['workflow']['graph']['nodes'] if n['data'].get('type') == 'code'}
        self.assertGreaterEqual(len(money_nodes), 5)
        self.assertGreaterEqual(len(spot_nodes), 4)

        mm_msg = {
            'message_id': 'sb-mm-1',
            'conversation_id': 'sb-room-1',
            'source_account_id': 'ours',
            'sender_id': 'peer-1',
            'message_direction': 'received',
            'message_time': '2026-12-18T10:00:00+08:00',
            'raw_text': '出隔夜 3600W 1.55%',
            'content_type': 'text',
            'source_text_complete': True,
        }
        mm_out = _run_in_strict_dify_sandbox(
            money_nodes['pre'], 'main',
            json.dumps(mm_msg, ensure_ascii=False), '{}', '[]', False, '[]',
        )
        self.assertEqual(mm_out['processing_status'], 'ok')

        sp_msg = {
            'message_id': 'sb-sp-1',
            'conversation_id': 'sb-spot-1',
            'sender_id': 'peer-1',
            'message_direction': 'received',
            'message_time': '2026-12-18T10:00:00+08:00',
            'raw_text': '24国开10 2.15 ofr 3000万',
        }
        sp_out = _run_in_strict_dify_sandbox(
            spot_nodes['pre'], 'main',
            json.dumps(sp_msg, ensure_ascii=False), '{}', '[]', False, '[]',
        )
        self.assertEqual(sp_out['processing_status'], 'ok')

    # =========================================================================
    # 2. 三处熔断器半开探测锁死修复 + HTTPError 诊断透传
    # =========================================================================
    def test_dify_http_error_extracts_status_code_message_and_closes_body(self):
        from huaxia.context_client import DifyContextClient

        body_stream = io.BytesIO(json.dumps({
            'code': 'workflow_not_published',
            'message': 'Workflow is not published yet',
        }).encode('utf-8'))
        closed = []
        orig_close = body_stream.close

        def track_close():
            closed.append(True)
            orig_close()

        body_stream.close = track_close
        http_err = urllib.error.HTTPError(
            'http://127.0.0.1:9999/v1/workflows/run', 400, 'Bad Request', {}, body_stream,
        )

        class _FakeOpener:
            def open(self, req, timeout=None):
                raise http_err

        client = DifyContextClient('http://127.0.0.1:9999/v1', api_key='app-test-key', timeout=5)
        with patch.object(client, '_opener', return_value=_FakeOpener()):
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                client.parse({'message_id': 'm1', 'conversation_id': 'c1', 'raw_text': 'hi'}, {}, [])
        exc = ctx.exception
        self.assertEqual(getattr(exc, 'http_status', None), 400)
        self.assertEqual(getattr(exc, 'dify_code', None), 'workflow_not_published')
        self.assertIn('not published', getattr(exc, 'dify_message', ''))
        self.assertTrue(closed, 'HTTPError response handle must be closed immediately')

    def test_dify_circuit_breaker_image_upload_does_not_self_deadlock(self):
        from huaxia.context_client import DifyCircuitBreaker, DifyContextClient

        cb = DifyCircuitBreaker(failure_threshold=1, open_seconds=0.01)
        cb.record_failure(is_transport_failure=True)
        time.sleep(0.02)  # enter half-open window

        client = DifyContextClient('http://127.0.0.1:9999/v1', api_key='app-test-key', timeout=5, circuit_breaker=cb)
        png_bytes = b'\x89PNG\r\n\x1a\n' + b'\x00' * 16
        import hashlib
        img = {'bytes': png_bytes, 'sha256': hashlib.sha256(png_bytes).hexdigest()}

        calls = []

        def fake_request(route, data, content_type='application/json'):
            calls.append(route)
            if route == '/files/upload':
                return {'id': 'file-123'}
            return {
                'workflow_run_id': 'run-123',
                'data': {
                    'id': 'run-123',
                    'workflow_id': 'wf-1',
                    'status': 'succeeded',
                    'outputs': {
                        'result_json': json.dumps({'message_id': 'm-img', 'processing_status': 'ok'}),
                        'state_json': '{}',
                    },
                },
            }

        with patch.object(client, '_request', side_effect=fake_request):
            res, ev = client.parse(
                {'message_id': 'm-img', 'conversation_id': 'c-img', 'raw_text': '[/pic/a.png]'},
                {}, [], image_paths=[img],
            )
        self.assertEqual(calls, ['/files/upload', '/workflows/run'])
        self.assertEqual(res['processing_status'], 'ok')
        self.assertEqual(ev['workflow_run_id'], 'run-123')
        self.assertFalse(cb._half_open_probe)

    def test_es_circuit_breaker_releases_half_open_probe_on_validation_error(self):
        from huaxia.es_sync_fuzzy import EsCircuitBreaker, EsFuzzyService

        svc = EsFuzzyService(use_env_credentials=False, preserve_existing=True)
        svc._circuit_breaker = EsCircuitBreaker(failure_threshold=1, open_seconds=0.01)
        svc._circuit_breaker.record_failure('ES_TIMEOUT')
        time.sleep(0.02)
        with self.assertRaises(ValueError):
            svc.fuzzy_match_cached('bad\x00input', respect_circuit_breaker=True)
        self.assertFalse(svc._circuit_breaker._half_open_probe)

    def test_llm_guard_circuit_breaker_release_probe(self):
        from huaxia.msg_parser.llm.guard import CircuitBreaker

        cb = CircuitBreaker(failure_threshold=1, open_seconds=0.01)
        cb.record_failure()
        time.sleep(0.02)
        self.assertTrue(cb.allow())
        self.assertFalse(cb.allow(), 'Second concurrent probe must be rejected while first is in flight')
        cb.release_probe()
        self.assertTrue(cb.allow(), 'After release_probe, next caller must be able to probe')

    # =========================================================================
    # 3. 4 处 ReDoS 恶意输入 < 50ms
    # =========================================================================
    def test_four_redos_vectors_complete_under_50ms(self):
        from huaxia.context_guards import cg_is_ack
        from huaxia.es_sync_fuzzy import (
            BARE_SERIAL_OR_VARIETY_ONLY_RE,
            _is_pure_boilerplate_composition,
        )
        from huaxia.spot_bond_context import _is_pure_ack

        t0 = time.perf_counter()
        self.assertFalse(_is_pure_ack('1' * 50 + 'x'))
        self.assertFalse(_is_pure_ack('嗯' * 50 + 'x'))
        self.assertFalse(cg_is_ack('1' * 50 + 'x'))
        self.assertFalse(cg_is_ack('嗯' * 50 + 'x'))
        self.assertFalse(_is_pure_boilerplate_composition('永续债' * 50 + '!'))
        self.assertIsNone(BARE_SERIAL_OR_VARIETY_ONLY_RE.fullmatch('华夏' + '-' * 50 + '银行'))
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        self.assertLess(elapsed_ms, 50.0, f'ReDoS check took {elapsed_ms:.2f}ms')

    # =========================================================================
    # 4. ES 映射、路由裁剪、中介偏移与 db_direct 缓存
    # =========================================================================
    def test_es_strict_mapping_includes_primary_key_and_business_id(self):
        from huaxia.es_sync_fuzzy import EsFuzzyService

        file_schema = json.loads((ROOT / 'deploy/intranet/runtime/entity_index.json').read_text(encoding='utf-8'))
        for schema in (file_schema, EsFuzzyService._default_index_mapping()):
            props = schema['mappings']['properties']
            self.assertIn('primary_key', props)
            self.assertIn('business_id', props)
            meta_props = props['metadata']['properties']
            self.assertIn('primary_key', meta_props)
            self.assertIn('business_id', meta_props)

    def test_es_routing_pruning_accuracy_for_bonds_products_and_plans(self):
        from huaxia.es_sync_fuzzy import classify_span_entity_routing

        self.assertEqual(classify_span_entity_routing('25华夏银行中期票据01')[0], 'bond')
        self.assertEqual(classify_span_entity_routing('25城投短期融资券001')[0], 'bond')
        self.assertEqual(classify_span_entity_routing('25农行同业存单001')[0], 'bond')
        self.assertEqual(classify_span_entity_routing('西藏信托128号')[0], 'product_or_plan')
        self.assertNotEqual(classify_span_entity_routing('天弘余额宝货币')[0], 'institution')

    def test_es_fuzzy_enrichment_broker_offset_and_lending_confirm(self):
        from huaxia.context_engine import _missing

        # 资金融出（出）不需要 counterparty_account_raw 也能达到完整确认条件
        lending_fields = {
            'our_account_raw': '华夏理财产品A',
            'funding_direction': '出',
            'tenor': '1D',
            'amount_wan': 3000.0,
            'rate_pct': 1.55,
            'counterparty_account_raw': None,
            'counterparty_institution_raw': '兴业银行',
        }
        self.assertEqual(_missing(lending_fields), [])

    # =========================================================================
    # 5. 现券 / 资金解析、Quebee、OCR 与 AGENTS.md 规则
    # =========================================================================
    def test_spot_quebee_state_inquiry_updates_price_on_turn2(self):
        from huaxia.bond_parser.quebee import enrich_spot_result_with_quebee_fields
        from huaxia.spot_bond_workflow import prepare_spot_context

        m1 = {
            'message_id': 'qb-m1', 'conversation_id': 'qb-conv',
            'message_direction': 'sent', 'sender_id': 'me',
            'message_time': '2026-12-18T10:00:00+08:00',
            'raw_text': '24国开10 bid 2.50 3000万',
        }
        p1 = prepare_spot_context(json.dumps(m1, ensure_ascii=False))
        r1 = json.loads(p1['result_json'])
        r1['state'] = json.loads(p1['state_json'])
        e1 = enrich_spot_result_with_quebee_fields(r1, message=m1)
        self.assertEqual(e1['state']['inquiries'][0]['fields']['our_price_str'], '2.5')

        m2 = {
            'message_id': 'qb-m2', 'conversation_id': 'qb-conv',
            'message_direction': 'sent', 'sender_id': 'me',
            'message_time': '2026-12-18T10:01:00+08:00',
            'raw_text': '24国开10 改到 2.60',
        }
        p2 = prepare_spot_context(json.dumps(m2, ensure_ascii=False), json.dumps(e1['state'], ensure_ascii=False))
        r2 = json.loads(p2['result_json'])
        r2['state'] = json.loads(p2['state_json'])
        e2 = enrich_spot_result_with_quebee_fields(r2, message=m2)
        self.assertEqual(e2['state']['inquiries'][0]['fields']['our_price_str'], '2.6')

    def test_broker_decor_stripping_for_pingan_lishun_and_numbered_ack(self):
        from huaxia.context_guards import cg_is_ack, cg_strip_broker
        from huaxia.spot_bond_parser import strip_broker_decor

        self.assertEqual(strip_broker_decor('【平安利顺】1) 24国开10 2.15').strip(), '24国开10 2.15')
        self.assertEqual(cg_strip_broker('【国利】1) 好的').strip(), '好的')
        self.assertTrue(cg_is_ack('【国利】1) 好的'))

    def test_money_mq_tenor_change_clears_stale_rate_and_cancelled_quote_allocates_new_id(self):
        from huaxia.repo_parser.mq_format import build_repo_mq_messages

        base_msg = {
            'message_id': 'mq-m1', 'conversation_id': 'mq-s1',
            'message_direction': 'received', 'sender_id': 'peer',
            'message_time': '2026-12-18T10:00:00+08:00',
            'raw_text': '出7D 1.60 3000万',
        }
        res1 = {
            'processing_status': 'ok',
            'quote_results': [{
                'quote_id': 'q-1', 'status': 'active',
                'fields': {'funding_direction': '出', 'tenor': '7D', 'rate_pct': 1.60, 'amount_wan': 3000.0},
            }],
            'current_results': [{
                'inquiry_id': 'i-1', 'status': 'draft',
                'fields': {'funding_direction': '借', 'tenor': '7D', 'rate_pct': 1.60, 'amount_wan': 3000.0},
                'missing_fields': ['our_account_raw'],
            }],
            'state': {'inquiries': [{
                'inquiry_id': 'i-1', 'status': 'draft',
                'fields': {'funding_direction': '借', 'tenor': '7D', 'rate_pct': 1.60, 'amount_wan': 3000.0},
                'missing_fields': ['our_account_raw'],
            }]},
        }
        mq1 = build_repo_mq_messages(res1, message=base_msg, session_id='mq-s1')
        q1_id = next(m['payload']['data']['quoteId'] for m in mq1 if m['route'] == 'repo_quote')

        # Cancel q-1, then post a fresh quote on the same slot without replying -> must allocate a NEW QT- ID
        res_cancel = {
            'processing_status': 'ok',
            'quote_results': [{
                'quote_id': 'q-1', 'status': 'cancelled',
                'fields': {'funding_direction': '出', 'tenor': '7D', 'rate_pct': 1.60, 'amount_wan': 3000.0},
            }],
            'current_results': [],
            'state': res1['state'],
        }
        build_repo_mq_messages(res_cancel, message={**base_msg, 'message_id': 'mq-m2'}, session_id='mq-s1')

        # Turn 3: new quote on same slot + inquiry tenor changed 7D -> 14D with rate_pct=None
        res3 = {
            'processing_status': 'ok',
            'quote_results': [{
                'quote_id': 'q-3', 'status': 'active',
                'fields': {'funding_direction': '出', 'tenor': '7D', 'rate_pct': 1.65, 'amount_wan': 5000.0},
            }],
            'current_results': [{
                'inquiry_id': 'i-1', 'status': 'draft',
                'fields': {'funding_direction': '借', 'tenor': '14D', 'rate_pct': None, 'amount_wan': 3000.0},
                'missing_fields': ['our_account_raw', 'rate_pct'],
            }],
            'state': {**res_cancel['state'], 'inquiries': [{
                'inquiry_id': 'i-1', 'status': 'draft',
                'fields': {'funding_direction': '借', 'tenor': '14D', 'rate_pct': None, 'amount_wan': 3000.0},
                'missing_fields': ['our_account_raw', 'rate_pct'],
            }]},
        }
        mq3 = build_repo_mq_messages(res3, message={**base_msg, 'message_id': 'mq-m3'}, session_id='mq-s1')
        q3_id = next(m['payload']['data']['quoteId'] for m in mq3 if m['route'] == 'repo_quote')
        inq3 = next(m['payload']['data'] for m in mq3 if m['route'] in ('repo_inquiry', 'repo_deal'))
        self.assertNotEqual(q3_id, q1_id, 'New quote after cancellation must not reuse cancelled QT- ID')
        self.assertEqual(inq3['tenor'], '14D')
        self.assertIsNone(inq3['ratePct'], 'Tenor change must not resurrect stale 7D ratePct')

    def test_money_prepare_prompt_handles_malformed_ocr_json_without_crash(self):
        from huaxia.context_workflow import prepare_prompt

        msg = {
            'message_id': 'mm-ocr-bad',
            'conversation_id': 'mm-ocr-conv',
            'source_account_id': 'ours',
            'sender_id': 'peer',
            'message_direction': 'received',
            'message_time': '2026-12-18T10:00:00+08:00',
            'raw_text': '[/pic/broken.png]',
            'content_type': 'image',
            'source_text_complete': True,
        }
        out = prepare_prompt(json.dumps(msg, ensure_ascii=False), '{}', '[]', ocr_output='{not-valid-json')
        self.assertEqual(out['security_blocked'], 'yes')
        res = json.loads(out['result_json'])
        self.assertEqual(res['processing_status'], 'needs_clarification')
        self.assertIn({'message_id': 'mm-ocr-bad', 'code': 'OCR_FAILED'}, res['issues'])

    def test_pipeline_finish_normalizes_ocr_synonyms(self):
        from huaxia.pipeline import finish

        out = finish(
            json.dumps({'transcription': '7D 0fr 1.65% 3000万'}),
            message_id='p-ocr-1',
            raw_text='',
            message_direction='received',
            content_type='image',
        )
        self.assertNotEqual(out['processing_status'], 'security_blocked')
        res = json.loads(out['result_json'])
        if 'ocr_text_normalized' in res:
            self.assertIn('ofr', res['ocr_text_normalized'].lower())

    def test_collateral_binding_publish_turn_uses_ok_status(self):
        from huaxia.repo_parser.collateral_binding import _publish_turn

        res = {
            'processing_status': 'needs_clarification',
            'issues': [{'message_id': 'm1', 'code': 'COLLATERAL_DETAILS_UNRESOLVED'}],
            'message_items': [],
            'message_intents': [],
        }
        _publish_turn(res, 'm1', {'kind': 'COLLATERAL_REQUEST', 'bond_items': []}, [])
        self.assertEqual(res['processing_status'], 'ok')

    def test_context_engine_multi_tenor_events_do_not_duplicate_quotes(self):
        from huaxia.context_engine import apply_events, initial_state

        msg = {
            'message_id': 'mt-1',
            'conversation_id': 'mt-room',
            'source_account_id': 'ours',
            'sender_id': 'peer',
            'message_direction': 'received',
            'message_time': '2026-12-18T10:00:00+08:00',
            'raw_text': '1.6% 出隔夜、出7天',
            'content_type': 'text',
            'source_text_complete': True,
        }
        events = [
            {'event_type': 'quote', 'fields': {'funding_direction': '出', 'tenor': '1D', 'rate_pct': 1.6}},
            {'event_type': 'quote', 'fields': {'funding_direction': '出', 'tenor': '7D', 'rate_pct': 1.6}},
        ]
        out = apply_events(msg, initial_state(msg), events)
        self.assertEqual(len(out['state']['quotes']), 2)
        self.assertEqual({q['fields']['tenor'] for q in out['state']['quotes']}, {'1D', '7D'})

    # =========================================================================
    # 6. 长会话压缩（资金 150 轮 & 现券多券活跃超限保护）
    # =========================================================================
    def test_money_150_turn_session_stays_under_74kb_without_security_block(self):
        from huaxia.context_workflow import prepare_context

        state_json = '{}'
        long_msg_1 = None
        for i in range(1, 151):
            hh = 9 + (i // 60)
            mm = i % 60
            pad = ('补充说明' * 80) if i == 1 else ''
            msg = {
                'message_id': f'long-m-{i}',
                'conversation_id': 'long-conv',
                'source_account_id': 'ours',
                'sender_id': 'peer',
                'message_direction': 'received',
                'message_time': f'2026-12-18T{hh:02d}:{mm:02d}:00+08:00',
                'raw_text': f'出7天 {1.50 + (i % 9) * 0.01:.2f}% {1000 + i * 10}万 {pad}'.strip(),
                'content_type': 'text',
                'source_text_complete': True,
            }
            if i == 1:
                long_msg_1 = msg
            out = prepare_context(json.dumps(msg, ensure_ascii=False), state_json)
            self.assertNotEqual(out['processing_status'], 'security_blocked', f'Unexpected security block at turn {i}')
            state_json = out['state_json']
            self.assertLessEqual(len(state_json), 74000, f'state_json exceeded 74KB at turn {i}: {len(state_json)}')
        # 验证被阶段 4 截断后重放同 message_id 不误报 MESSAGE_ID_CONTENT_CONFLICT
        assert long_msg_1 is not None
        st_obj = json.loads(state_json)
        if 'long-m-1' in st_obj.get('sources', {}):
            replay = prepare_context(json.dumps(long_msg_1, ensure_ascii=False), state_json)
            res_r = json.loads(replay['result_json'])
            self.assertEqual(res_r['processing_status'], 'duplicate')

    def test_spot_compaction_survives_many_active_inquiries(self):
        from huaxia.spot_bond_context import _compact_spot_state

        st = {
            'schema_version': 'spot-bond-context-1.0',
            'conversation_id': 'heavy-spot',
            'seen_message_ids': [f'm-{i}' for i in range(60)],
            'sources': {f'm-{i}': {'message_id': f'm-{i}', 'raw_text': '报价' * 200} for i in range(60)},
            'quotes': [],
            'inquiries': [
                {
                    'inquiry_id': f'si-{i}',
                    'status': 'open',
                    'updated_message_id': f'm-{i}',
                    'evidence_text': '超长证据文本' * 80,
                    'fields': {'bond_code': f'2400{i:02d}', 'bond_name': f'24国开{i:02d}', 'evidence_text': '详情' * 80},
                    'history': [{'v': k, 'note': '历史' * 40} for k in range(5)],
                }
                for i in range(60)
            ],
            'deals': [],
            'bond_anchors': {},
            'message_quote_links': {},
            'focus_inquiry_id': 'si-59',
        }
        _compact_spot_state(st, current_mid='m-59', max_chars=20000)
        dumped = json.dumps(st, ensure_ascii=False, separators=(',', ':'))
        self.assertLessEqual(len(dumped), 20000)
        self.assertTrue(any(i['inquiry_id'] == 'si-59' for i in st['inquiries']))

    # =========================================================================
    # 7. 跑批错误透传、skipped_after_error 导出、矩形评分 O(min^2*max)、Excel 炸弹与 WS 限长
    # =========================================================================
    def test_batch_job_surfaces_http_error_and_exports_skipped_after_error(self):
        from huaxia.tester_batch import BatchJob
        from huaxia.tester_batch_export import export_batch

        items = [
            {'mid': 'm1', 'session': 's1', 'sender': 'A', 'receiver': 'B', 'our': 'A', 'peer': 'B',
             'direction': 'sent', 'time': '10:00:00', 'text': '出隔夜 3000万', 'seq': 1, 'sheet': 'S1', 'row': 2, 'gold': []},
            {'mid': 'm2', 'session': 's1', 'sender': 'B', 'receiver': 'A', 'our': 'A', 'peer': 'B',
             'direction': 'received', 'time': '10:01:00', 'text': '好的', 'seq': 2, 'sheet': 'S1', 'row': 3, 'gold': []},
        ]
        job = BatchJob('raw', items, domain='money_market', halt_session_on_error=True)

        def fail_parser(_msg):
            err = urllib.error.HTTPError('http://dify/v1/workflows/run', 401, 'Unauthorized', {}, None)
            err.http_status = 401
            err.dify_code = 'unauthorized'
            err.dify_message = 'Access token is invalid'
            raise err

        job.start(lambda: fail_parser, threading.Semaphore(1))
        self.assertTrue(job.finished_event.wait(timeout=5))
        self.assertEqual(job.phase, 'completed')
        self.assertEqual(job.rows['m1']['state'], 'failed')
        self.assertIn('HTTP 401 unauthorized', job.rows['m1']['error'])
        self.assertEqual(job.rows['m2']['state'], 'skipped_after_error')

        # 导出含 skipped_after_error 行的工作簿必须成功且包含“前序失败已跳过”
        xlsx_bytes = export_batch(job.export_snapshot())
        with zipfile.ZipFile(io.BytesIO(xlsx_bytes)) as zf:
            xml = zf.read('xl/worksheets/sheet1.xml').decode('utf-8')
        self.assertIn('前序失败已跳过', xml)

    def test_money_lookup_bond_hits_counter_stable_under_overwrite(self):
        from huaxia.tester_batch import _MoneyLookup

        class _FakeGw:
            def call(self, method, path, payload):
                return 200, {'matches': [{'code': '240001.IB', 'name': '24国开01'}]}

        lookup = _MoneyLookup(_FakeGw())
        r1 = lookup.fuzzy_match({'text': '24国开01', 'entity_types': ['bond']})
        self.assertEqual(lookup.bond_hits, 1)
        r1['matches'].clear()  # mutating caller copy must not corrupt cached list
        r2 = lookup.fuzzy_match({'text': '24国开01', 'entity_types': ['bond']})
        self.assertEqual(len(r2['matches']), 1)

    def test_rectangular_hungarian_500x1_under_100ms(self):
        from scripts.spot_eval.bank_review import _match_slots
        from scripts.spot_eval.original import pair_details
        from scripts.spot_eval.project import assign

        g500 = [{'code': f'2400{i:03d}.IB', 'name': f'24债{i:03d}', 'intent': '行情', 'ofr': '2.10'} for i in range(500)]
        a1 = [{'code': '2400250.IB', 'name': '24债250', 'intent': '行情', 'ofr': '2.10'}]
        marked500 = [(i, g, '本方行情') for i, g in enumerate(g500)]

        t0 = time.perf_counter()
        p1 = assign(g500, a1)
        p2 = list(pair_details(g500, a1))
        p3 = _match_slots(marked500, a1)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        self.assertLess(elapsed_ms, 100.0, f'500x1 Hungarian scoring took {elapsed_ms:.2f}ms')
        self.assertEqual(len(p1), 500)
        self.assertEqual(len(p2), 500)
        self.assertIn(250, p3)

    def test_excel_cell_ref_bomb_and_doctype_and_spoofed_zip_rejected(self):
        from huaxia.corpus_io import _xlsx_matrix
        from huaxia.tester_batch_io import _chunks

        # 1) r="AAAAAAA1" 列下标炸弹
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, 'w', zipfile.ZIP_DEFLATED) as zf:
            zf.writestr('xl/workbook.xml', '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="S1" sheetId="1" r:id="rId1"/></sheets></workbook>')
            zf.writestr('xl/_rels/workbook.xml.rels', '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/></Relationships>')
            zf.writestr('xl/worksheets/sheet1.xml', '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData><row r="1"><c r="AAAAAAA1" t="inlineStr"><is><t>boom</t></is></c></row></sheetData></worksheet>')
        t0 = time.perf_counter()
        with self.assertRaises(ValueError):
            _xlsx_matrix(buf.getvalue())
        self.assertLess((time.perf_counter() - t0) * 1000.0, 50.0)

        # 2) tester_batch_io._chunks 实测解压字节上限拦截
        zbuf = io.BytesIO()
        with zipfile.ZipFile(zbuf, 'w', zipfile.ZIP_DEFLATED) as zf:
            zf.writestr('payload.xml', b'A' * 200_000)
        with zipfile.ZipFile(zbuf, 'r') as zf:
            with self.assertRaises(ValueError):
                list(_chunks(zf, 'payload.xml', max_bytes=100_000))

    def test_ws_client_rejects_oversized_frame_and_preserves_partial_on_timeout(self):
        from huaxia.ws_hub import SimpleWebSocketClient, ws_encode_text

        s_client, s_server = socket.socketpair()
        try:
            ws = SimpleWebSocketClient.__new__(SimpleWebSocketClient)
            ws._sock = s_client
            ws._leftover = bytearray()
            ws._max_frame_bytes = 1024

            # 发送半帧 -> 触发超时 -> 再发后半帧，验证不破坏帧边界
            frame = ws_encode_text(json.dumps({'ok': True}))
            s_server.sendall(frame[:3])
            with self.assertRaises(TimeoutError):
                ws.recv_json(timeout_s=0.05)
            s_server.sendall(frame[3:])
            self.assertEqual(ws.recv_json(timeout_s=1.0), {'ok': True})

            # 发送声称 100MB 的帧头 -> 立即拒绝 WS_FRAME_TOO_LARGE
            huge_hdr = bytes([0x81, 127]) + struct.pack('>Q', 100 * 1024 * 1024)
            s_server.sendall(huge_hdr)
            with self.assertRaisesRegex(ValueError, 'WS_FRAME_TOO_LARGE'):
                ws.recv_json(timeout_s=1.0)
        finally:
            s_client.close()
            s_server.close()


if __name__ == '__main__':
    unittest.main()
