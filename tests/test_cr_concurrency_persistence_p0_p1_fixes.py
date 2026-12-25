"""Code Review B 域 P0（4 项）+ P1（11 项）+ 协同 P0-F2 全覆盖专项回归测试。"""

from __future__ import annotations

import concurrent.futures
import copy
import hashlib
import hmac
import http.client
import json
import os
from pathlib import Path
import queue
import socket
import ssl
import tempfile
import threading
import time
import unittest
from unittest.mock import MagicMock, patch
import urllib.error
import urllib.request

from huaxia.context_client import DifyOutputDecodeError, DifyRunError
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.integrations import SourceAuthRegistry, sign_webhook_payload
from huaxia.kafka_wire import PureKafkaProducer, _LeaderChanged, _ProduceNotSent
from huaxia.media_store import MediaStore
from huaxia.mq_publisher import MqQueuePublisher
from huaxia.msg_receiver.downstream import ThreeRouteDownstreamPusher
from huaxia.msg_receiver.dsl_runtime import (
    DifyDslNodeExecutor,
    _allowed_dsl_root_dirs,
    validate_dsl_path,
)
from huaxia.msg_receiver.http_routes import make_receiver_handler
from huaxia.msg_receiver.http_server import MsgReceiverHTTPServer
from huaxia.msg_receiver.hub import SessionEngineHub
from huaxia.parser_router import ParserMasterRouter
from huaxia.persistence import (
    BatchIdConflictError,
    MessageIdConflictError,
    StorageConflictError,
    UnifiedRelationalStore,
)
from huaxia.persistence_store.inquiries import _extract_structured_inquiries
from huaxia.ws_hub import MqWebSocketStreamHub, _WsClientSubscriber

ROOT = Path(__file__).resolve().parents[1]


def _http_call(
    base_url: str,
    method: str,
    path: str,
    body: dict | bytes | None = None,
    *,
    headers: dict[str, str] | None = None,
    timeout: float = 15.0,
) -> tuple[int, dict, dict[str, str]]:
    hdrs = dict(headers or {})
    data: bytes | None = None
    if isinstance(body, bytes):
        data = body
        hdrs.setdefault('Content-Type', 'application/json; charset=utf-8')
    elif body is not None:
        data = json.dumps(body, ensure_ascii=False).encode('utf-8')
        hdrs.setdefault('Content-Type', 'application/json; charset=utf-8')
    req = urllib.request.Request(base_url + path, data=data, headers=hdrs, method=method)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw.decode('utf-8')) if raw else {}), dict(resp.headers.items())
    except urllib.error.HTTPError as err:
        raw = err.read()
        try:
            parsed = json.loads(raw.decode('utf-8')) if raw else {}
        except Exception:
            parsed = {'raw': raw.decode('utf-8', errors='replace')}
        return err.code, parsed, dict(err.headers.items())


def _start_receiver_server(hub: SessionEngineHub, **handler_kwargs) -> tuple[MsgReceiverHTTPServer, str, threading.Thread]:
    srv = MsgReceiverHTTPServer(('127.0.0.1', 0), make_receiver_handler(hub, **handler_kwargs))
    th = threading.Thread(target=srv.serve_forever, kwargs={'poll_interval': 0.02}, daemon=True)
    th.start()
    host, port = srv.server_address
    return srv, f'http://{host}:{port}', th


class TestP0B1AndP0B4MoneyDifyWire(unittest.TestCase):
    """P0-B1 + P0-B4: 资金 Dify 线协议跨日防串桶、history 保留、三字典防复活、统一 reply_mid 捞取与钉住早期 deals。"""

    def test_p0_b1_b4_cross_day_bucket_guard_and_reference_state_skip_slim(self) -> None:
        prev_day = {
            'business_date': '2026-12-22',
            'inquiries': [{'inquiry_id': f'mi-old-{i}', 'status': 'active'} for i in range(10)],
            'quotes': [],
            'business_quotes': {},
            'sources': {},
            'message_quote_links': {},
        }
        ret_new_day = {
            'business_date': '2026-12-23',
            'inquiries': [{'inquiry_id': 'mi-today-1', 'status': 'active'}],
            'quotes': [],
            'business_quotes': {},
            'sources': {},
            'message_quote_links': {},
        }
        SessionEngineHub._merge_restored_money_state(prev_day, ret_new_day, {'kept_inq_ids': set()})
        self.assertEqual([i['inquiry_id'] for i in ret_new_day['inquiries']], ['mi-today-1'])

        # 含 _reference_state 信封的跨日引用轮次直接跳过瘦身裁剪
        cross_day_prev = {
            **prev_day,
            'business_date': '2026-12-23',
            '_reference_state': {'business_date': '2026-12-22', 'inquiries': [{'inquiry_id': 'mi-ref-1'}]},
        }
        wire_state, _wire_hist, pruned = SessionEngineHub._prepare_dify_money_wire(
            {'message_id': 'm-cross', 'raw_text': '改 5000', 'reply_to_message_id': 'm-yest'},
            cross_day_prev,
            [],
        )
        self.assertIs(wire_state, cross_day_prev)
        self.assertIsNone(pruned)

    def test_p0_b1_b4_preserves_inquiry_history_no_infinite_concat(self) -> None:
        inqs = [
            {
                'inquiry_id': f'mi-{i}',
                'status': 'active',
                'history': [{'message_id': f'h-{i}-1', 'direction': 'sent'}, {'message_id': f'h-{i}-2', 'direction': 'received'}],
            }
            for i in range(1, 10)
        ]
        prev_state = {
            'business_date': '2026-12-23',
            'focus_inquiry_id': 'mi-9',
            'inquiries': inqs,
            'quotes': [],
            'business_quotes': {},
            'sources': {},
            'message_quote_links': {},
        }
        wire_state, _, pruned = SessionEngineHub._prepare_dify_money_wire(
            {'message_id': 'm-cur', 'raw_text': '好的'},
            prev_state,
            [],
        )
        self.assertIsNotNone(pruned)
        self.assertNotIn('stripped_histories', pruned)
        kept_focus = next(i for i in wire_state['inquiries'] if i['inquiry_id'] == 'mi-9')
        self.assertEqual(len(kept_focus['history']), 2)

        # 引擎返回更新后的 [-2:] history，合回时绝不会无限拼接
        ret_state = copy.deepcopy(wire_state)
        for i in ret_state['inquiries']:
            if i['inquiry_id'] == 'mi-9':
                i['history'] = [{'message_id': 'h-9-2', 'direction': 'received'}, {'message_id': 'm-cur', 'direction': 'sent'}]
        SessionEngineHub._merge_restored_money_state(prev_state, ret_state, pruned)
        merged_focus = next(i for i in ret_state['inquiries'] if i['inquiry_id'] == 'mi-9')
        self.assertEqual([h['message_id'] for h in merged_focus['history']], ['h-9-2', 'm-cur'])

    def test_p0_b1_b4_unified_reply_mid_pins_early_deals_and_slim_off_history(self) -> None:
        inqs = [{'inquiry_id': f'mi-{i}', 'status': 'confirmed'} for i in range(1, 15)]
        deals = [
            {'deal_id': f'md-{i}', 'inquiry_id': f'mi-{i}', 'source_message_id': f'msg-deal-{i}'}
            for i in range(1, 15)
        ]
        prev_state = {
            'business_date': '2026-12-23',
            'inquiries': inqs,
            'quotes': [],
            'deals': deals,
            'business_quotes': {},
            'sources': {f'msg-deal-{i}': {'raw_text': f'd{i}'} for i in range(1, 15)},
            'message_quote_links': {},
        }
        # 5 种引用形式均能提取早期 msg-deal-1，并将 md-1 和关联 mi-1 纳入 pins
        variants = [
            {'message_id': 'm-1', 'raw_text': '改户', 'reply_to_message_id': 'msg-deal-1'},
            {'message_id': 'm-2', 'raw_text': '改户', 'reply_reference': {'message_id': 'msg-deal-1'}},
            {'message_id': 'm-3', 'raw_text': '改户', 'reply_snapshot': {'message_id': 'msg-deal-1'}},
            {'message_id': 'm-4', 'raw_text': '改户', 'reply_context': {'message_id': 'msg-deal-1'}},
            {'message_id': 'm-5', 'raw_text': '撤回', 'withdrawn_message_id': 'msg-deal-1'},
        ]
        for msg in variants:
            with self.subTest(msg_id=msg['message_id']):
                wire_state, _, pruned = SessionEngineHub._prepare_dify_money_wire(msg, prev_state, [])
                self.assertIsNotNone(pruned)
                self.assertIn('md-1', {d['deal_id'] for d in wire_state['deals']})
                self.assertIn('mi-1', {i['inquiry_id'] for i in wire_state['inquiries']})
                self.assertIn('msg-deal-1', wire_state['sources'])

        # DIFY_INPUT_SLIM=0 关闭瘦身时，位于第 17~32 条的 reply_mid 历史消息同样捞回（资金 & 现券）
        history_32 = [{'message_id': f'h-{i}', 'raw_text': f't-{i}'} for i in range(1, 33)]
        with patch.dict(os.environ, {'DIFY_INPUT_SLIM': '0'}):
            _, m_hist, m_pruned = SessionEngineHub._prepare_dify_money_wire(
                {'message_id': 'm-now', 'raw_text': '撤回', 'withdrawn_message_id': 'h-3'},
                prev_state,
                history_32,
            )
            self.assertIsNone(m_pruned)
            self.assertEqual(m_hist[0]['message_id'], 'h-3')
            self.assertEqual(len(m_hist), 17)

            _, s_hist, s_pruned = SessionEngineHub._prepare_dify_spot_wire(
                {'message_id': 's-now', 'raw_text': '改价', 'reply_context': {'message_id': 'h-5'}},
                {'inquiries': []},
                history_32,
            )
            self.assertIsNone(s_pruned)
            self.assertEqual(s_hist[0]['message_id'], 'h-5')
            self.assertEqual(len(s_hist), 17)

    def test_p0_b1_b4_three_dicts_never_resurrect_evicted_or_orphan_keys(self) -> None:
        # 构造足够多询价触发瘦身，含：
        # - mi-live-unkept (active，未送出 -> 应合回，其关联 bq/source/link 也应保留)
        # - mi-sent-evicted (已送出但在返回态被工作流主动淘汰 -> 其关联 bq/source/link 严禁复活)
        # - mi-term-1..25 (超窗口终态，最旧的 mi-term-1 被窗口淘汰 -> 其孤儿 bq/source/link 严禁合回)
        inqs = [
            {'inquiry_id': 'mi-live-unkept', 'status': 'active', 'business_quote_id': 'bq-live', 'created_message_id': 'm-live'},
        ] + [
            {'inquiry_id': f'mi-term-{i}', 'status': 'cancelled', 'business_quote_id': f'bq-term-{i}', 'created_message_id': f'm-term-{i}'}
            for i in range(1, 26)
        ] + [
            {'inquiry_id': 'mi-sent-evicted', 'status': 'active', 'business_quote_id': 'bq-sent', 'created_message_id': 'm-sent'},
            {'inquiry_id': 'mi-recent-1', 'status': 'active', 'business_quote_id': 'bq-r1', 'created_message_id': 'm-r1'},
            {'inquiry_id': 'mi-recent-2', 'status': 'active', 'business_quote_id': 'bq-r2', 'created_message_id': 'm-r2'},
            {'inquiry_id': 'mi-recent-3', 'status': 'active', 'business_quote_id': 'bq-r3', 'created_message_id': 'm-r3'},
            {'inquiry_id': 'mi-recent-4', 'status': 'active', 'business_quote_id': 'bq-r4', 'created_message_id': 'm-r4'},
            {'inquiry_id': 'mi-recent-5', 'status': 'active', 'business_quote_id': 'bq-r5', 'created_message_id': 'm-r5'},
        ]
        prev_state = {
            'business_date': '2026-12-23',
            'focus_inquiry_id': 'mi-sent-evicted',
            'inquiries': inqs,
            'quotes': [],
            'deals': [],
            'collateral_records': [],
            'business_quotes': {
                'bq-live': {'entity_id': 'mi-live-unkept', 'message_ids': ['m-live']},
                'bq-sent': {'entity_id': 'mi-sent-evicted', 'message_ids': ['m-sent']},
                'bq-term-1': {'entity_id': 'mi-term-1', 'message_ids': ['m-term-1']},
                'bq-orphan': {'entity_id': 'mi-nonexistent', 'message_ids': ['m-orphan']},
                'bq-r5': {'entity_id': 'mi-recent-5', 'message_ids': ['m-r5']},
            },
            'sources': {
                'm-live': {'raw_text': 'live'},
                'm-sent': {'raw_text': 'sent'},
                'm-term-1': {'raw_text': 'old-term'},
                'm-orphan': {'raw_text': 'orphan'},
                'm-r5': {'raw_text': 'r5'},
            },
            'message_quote_links': {
                'm-live': ['bq-live'],
                'm-sent': ['bq-sent'],
                'm-term-1': ['bq-term-1'],
                'm-orphan': ['bq-orphan'],
                'm-r5': ['bq-r5'],
            },
        }
        wire_state, _, pruned = SessionEngineHub._prepare_dify_money_wire(
            {'message_id': 'm-cur', 'raw_text': '不要了'},
            prev_state,
            [],
        )
        self.assertIsNotNone(pruned)
        self.assertIn('bq-sent', pruned['kept_bq_ids'])
        self.assertIn('m-sent', pruned['needed_mids'])
        self.assertNotIn('mi-live-unkept', pruned['kept_inq_ids'])

        # 工作流主动淘汰了 mi-sent-evicted、bq-sent、m-sent
        ret_state = copy.deepcopy(wire_state)
        ret_state['focus_inquiry_id'] = 'mi-recent-5'
        ret_state['inquiries'] = [i for i in ret_state['inquiries'] if i['inquiry_id'] != 'mi-sent-evicted']
        ret_state['business_quotes'].pop('bq-sent', None)
        ret_state['sources'].pop('m-sent', None)
        ret_state['message_quote_links'].pop('m-sent', None)

        SessionEngineHub._merge_restored_money_state(prev_state, ret_state, pruned)
        # 1) 被工作流淘汰的 sent key 绝不复活
        self.assertNotIn('bq-sent', ret_state['business_quotes'])
        self.assertNotIn('m-sent', ret_state['sources'])
        self.assertNotIn('m-sent', ret_state['message_quote_links'])
        # 2) 被淘汰的孤儿与超窗旧终态 key 绝不合回
        self.assertNotIn('bq-orphan', ret_state['business_quotes'])
        self.assertNotIn('m-orphan', ret_state['sources'])
        self.assertNotIn('m-orphan', ret_state['message_quote_links'])
        self.assertNotIn('bq-term-1', ret_state['business_quotes'])
        self.assertNotIn('m-term-1', ret_state['sources'])
        # 3) 未送出但仍存活的活跃询价及其三字典引用完整合回
        self.assertIn('mi-live-unkept', {i['inquiry_id'] for i in ret_state['inquiries']})
        self.assertIn('bq-live', ret_state['business_quotes'])
        self.assertIn('m-live', ret_state['sources'])
        self.assertIn('m-live', ret_state['message_quote_links'])


class TestP0B2PersistenceReadCommittedRace(unittest.TestCase):
    """P0-B2: MySQL READ COMMITTED 下无更新列占位 + FOR UPDATE 校验，绝不覆写已 processed 或冲突行。"""

    def test_p0_b2_enqueue_barrier_and_batch_never_overwrite_processed_or_conflict(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = UnifiedRelationalStore.from_sqlite(Path(td) / 'ingress.sqlite3')
            self.addCleanup(store.close)

            # 1) 正常入队并推进到 processed
            st1 = store.enqueue_im_message(
                source_id='im:1',
                message_id='m-proc-1',
                domain='spot_bond',
                session_id='s-1',
                immutable_sha256='sha-aaa',
                occurred_at_ms=1000,
                source_sequence=1,
                dispatch_payload={'raw_text': 'ok'},
                available_at_ms=0,
            )
            self.assertEqual(st1, 'queued')
            claim = store.claim_next_queued_qidian_message()
            self.assertIsNotNone(claim)
            self.assertTrue(store.finish_queued_qidian_message(claim))

            # 2) 对已 processed 行再次 enqueue_im_message / record_im_file_barrier / precheck_or_enqueue_qidian_batch
            self.assertEqual(
                store.enqueue_im_message(
                    source_id='im:1', message_id='m-proc-1', domain='spot_bond', session_id='s-1',
                    immutable_sha256='sha-aaa', occurred_at_ms=1000, source_sequence=1,
                    dispatch_payload={'raw_text': 'ok'}, available_at_ms=0,
                ),
                'duplicate',
            )
            self.assertEqual(
                store.record_im_file_barrier(
                    source_id='im:1', message_id='m-proc-1', domain='spot_bond', session_id='s-1',
                    immutable_sha256='sha-aaa', occurred_at_ms=1000, source_sequence=1,
                    required_file_ids=['f1'], reason='late',
                ),
                'duplicate',
            )
            with self.assertRaises(MessageIdConflictError):
                store.enqueue_im_message(
                    source_id='im:1', message_id='m-proc-1', domain='spot_bond', session_id='s-1',
                    immutable_sha256='sha-tampered', occurred_at_ms=1000, source_sequence=1,
                    dispatch_payload={'raw_text': 'evil'}, available_at_ms=0,
                )
            with self.assertRaises(MessageIdConflictError):
                store.record_im_file_barrier(
                    source_id='im:1', message_id='m-proc-1', domain='spot_bond', session_id='s-1',
                    immutable_sha256='sha-tampered', occurred_at_ms=1000, source_sequence=1,
                    required_file_ids=['f1'], reason='evil',
                )
            # 确认数据库状态仍严格保持 processed，绝未被降级为 queued 或 awaiting_file
            rcpt = store.find_ingress_receipt('m-proc-1', 's-1', 'm-proc-1')
            self.assertEqual(rcpt['status'], 'processed')

            # 3) precheck_or_enqueue_qidian_batch(async): 批内存在冲突消息时整批回滚（批记录与先插入消息均不得残留）
            with self.assertRaises(MessageIdConflictError):
                store.precheck_or_enqueue_qidian_batch(
                    source_id='qd-1',
                    batch_id='a' * 32,
                    payload_sha256='bsha-1',
                    status_meta={'observed_at': '2026-12-23T10:00:00Z'},
                    observed_iso='2026-12-23T10:00:00Z',
                    msg_entries=[
                        {
                            'message_id': 'm-new-rollback',
                            'immutable_sha256': 'sha-new',
                            'domain': 'spot_bond',
                            'session_id': 's-1',
                            'occurred_at_ms': 1001,
                            'source_sequence': 2,
                            'dispatch_payload': {'raw_text': 'new'},
                        },
                        {
                            'message_id': 'm-proc-1',
                            'immutable_sha256': 'sha-conflict',
                            'domain': 'spot_bond',
                            'session_id': 's-1',
                            'occurred_at_ms': 1002,
                            'source_sequence': 3,
                            'dispatch_payload': {'raw_text': 'bad'},
                        },
                    ],
                    ingest_mode='async',
                )
            self.assertIsNone(store.find_ingress_receipt('m-new-rollback', 's-1', 'm-new-rollback'))

            # 4) 合法 async 批次落库后，重复同 batch_id + 篡改 payload_sha256 抛 BatchIdConflictError
            res_ok = store.precheck_or_enqueue_qidian_batch(
                source_id='qd-1',
                batch_id='b' * 32,
                payload_sha256='bsha-ok',
                status_meta={'observed_at': '2026-12-23T10:00:00Z'},
                observed_iso='2026-12-23T10:00:00Z',
                msg_entries=[
                    {
                        'message_id': 'm-batch-ok-1',
                        'immutable_sha256': 'sha-ok-1',
                        'domain': 'spot_bond',
                        'session_id': 's-1',
                        'occurred_at_ms': 1003,
                        'source_sequence': 4,
                        'dispatch_payload': {'raw_text': 'ok1'},
                    },
                ],
                ingest_mode='async',
            )
            self.assertFalse(res_ok['duplicate_batch'])
            self.assertEqual(len(res_ok['new_entries']), 1)
            with self.assertRaises(BatchIdConflictError):
                store.precheck_or_enqueue_qidian_batch(
                    source_id='qd-1',
                    batch_id='b' * 32,
                    payload_sha256='bsha-tampered',
                    status_meta={'observed_at': '2026-12-23T10:00:00Z'},
                    observed_iso='2026-12-23T10:00:00Z',
                    msg_entries=[],
                    ingest_mode='async',
                )

            # 5) 验证所有 SQL 执行均采用无更新列占位（无 ON CONFLICT DO UPDATE SET status=...）
            sql_log: list[str] = []
            orig_upsert = store._driver.upsert_sql

            def _spy_upsert(table, cols, pk_cols, update_cols, coalesce_cols=()):
                sql_log.append(f'{table}:{update_cols}')
                return orig_upsert(table, cols, pk_cols, update_cols, coalesce_cols)

            with patch.object(store._driver, 'upsert_sql', side_effect=_spy_upsert):
                store.enqueue_im_message(
                    source_id='im:1', message_id='m-spy-1', domain='spot_bond', session_id='s-1',
                    immutable_sha256='sha-spy', occurred_at_ms=2000, source_sequence=5,
                    dispatch_payload={'raw_text': 'spy'}, available_at_ms=0,
                )
                store.record_im_file_barrier(
                    source_id='im:1', message_id='m-spy-2', domain='spot_bond', session_id='s-1',
                    immutable_sha256='sha-spy2', occurred_at_ms=2001, source_sequence=6,
                    required_file_ids=['f-spy'], reason='missing',
                )
            self.assertEqual(sql_log, ['hx_qidian_messages:[]', 'hx_qidian_messages:[]'])

            # 6) 并发竞态压测：8 线程同时入队同一 message_id，恰好 1 个返回 queued、7 个返回 duplicate
            barrier = threading.Barrier(8)

            def _worker():
                barrier.wait()
                return store.enqueue_im_message(
                    source_id='im:1', message_id='m-race-1', domain='spot_bond', session_id='s-race',
                    immutable_sha256='sha-race', occurred_at_ms=3000, source_sequence=1,
                    dispatch_payload={'raw_text': 'race'}, available_at_ms=0,
                )

            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                outcomes = list(pool.map(lambda _: _worker(), range(8)))
            self.assertEqual(outcomes.count('queued'), 1)
            self.assertEqual(outcomes.count('duplicate'), 7)


class TestP0B3DslPathSecurity(unittest.TestCase):
    """P0-B3: validate_dsl_path 默认移除 /tmp 与 tempfile.gettempdir()，仅放行 dify / examples/dify / DIFY_ALLOWED_DSL_DIRS。"""

    def test_p0_b3_rejects_tmp_by_default_and_blocks_http_config(self) -> None:
        roots = _allowed_dsl_root_dirs()
        tmp_resolved = Path(tempfile.gettempdir()).resolve()
        self.assertNotIn(tmp_resolved, roots)
        self.assertNotIn(Path('/tmp').resolve(), roots)
        self.assertIn((ROOT / 'dify').resolve(), roots)
        self.assertIn((ROOT / 'examples' / 'dify').resolve(), roots)

        with tempfile.TemporaryDirectory() as td:
            tmp_dsl = Path(td) / 'evil_or_custom.yml'
            tmp_dsl.write_bytes((ROOT / 'dify' / 'huaxia-spot-bond-context.yml').read_bytes())

            # 默认拒绝 /tmp
            with self.assertRaisesRegex(ValueError, 'DIFY_DSL_PATH_FORBIDDEN'):
                validate_dsl_path(tmp_dsl)

            # 显式 allow_temp_dir=True 或 extra_allowed_dirs 或 DIFY_ALLOWED_DSL_DIRS 允许
            self.assertEqual(validate_dsl_path(tmp_dsl, allow_temp_dir=True), tmp_dsl.resolve())
            self.assertEqual(validate_dsl_path(tmp_dsl, extra_allowed_dirs={Path(td)}), tmp_dsl.resolve())
            with patch.dict(os.environ, {'DIFY_ALLOWED_DSL_DIRS': td}):
                self.assertEqual(validate_dsl_path(tmp_dsl), tmp_dsl.resolve())

            # 生产模式 HTTP POST /v1/workflows/config 严格拒绝 /tmp
            with patch.dict(os.environ, {'MSG_RECEIVER_PUBLIC_ONLY': '0'}):
                hub = SessionEngineHub(es_service=EsFuzzyService(sync_dir=None), llm_enabled=False)
                self.addCleanup(hub.close)
                srv, base, _ = _start_receiver_server(hub, api_token='adm-tok')
                self.addCleanup(srv.server_close)
                self.addCleanup(srv.shutdown)
                code, obj, _ = _http_call(
                    base,
                    'POST',
                    '/v1/workflows/config',
                    {'persist_env': False, 'workflows': {'spot_bond': {'dsl_path': str(tmp_dsl)}}},
                    headers={'Authorization': 'Bearer adm-tok'},
                )
                self.assertEqual(code, 422)
                self.assertEqual(obj.get('error'), 'DIFY_DSL_PATH_FORBIDDEN')

            # 仓库白名单内合法 DSL 仍允许
            self.assertEqual(
                validate_dsl_path('dify/huaxia-spot-bond-context.yml'),
                (ROOT / 'dify' / 'huaxia-spot-bond-context.yml').resolve(),
            )
            self.assertEqual(
                validate_dsl_path('examples/dify/huaxia-spot-bond-context-dify-1.18.yml'),
                (ROOT / 'examples' / 'dify' / 'huaxia-spot-bond-context-dify-1.18.yml').resolve(),
            )
            # 显式 DifyDslNodeExecutor 传 allow_temp_dir=True 仅在显式开放时生效
            ex = DifyDslNodeExecutor(tmp_dsl, domain='spot_bond', allow_temp_dir=True)
            self.assertEqual(ex.dsl_name, 'evil_or_custom.yml')


class TestP1B1B2B6B8B11HttpSecurity(unittest.TestCase):
    """P1-B1, P1-B2, P1-B6, P1-B8(500 脱敏), P1-B11: HTTP 健康脱敏、分档限流、先验签、禁重推 delivered、500 脱敏与多采集端鉴权。"""

    def test_p1_b1_healthz_redacted_and_v1_health_fail_closed(self) -> None:
        with patch.dict(os.environ, {'MSG_RECEIVER_PUBLIC_ONLY': '0'}):
            hub = SessionEngineHub(es_service=EsFuzzyService(sync_dir=None), llm_enabled=False)
            self.addCleanup(hub.close)
            srv, base, _ = _start_receiver_server(hub, api_token='prod-admin-key')
            self.addCleanup(srv.server_close)
            self.addCleanup(srv.shutdown)

            # 未鉴权 GET /healthz 仅返回 {"status": "ok"}，不暴露内部配置
            c1, d1, _ = _http_call(base, 'GET', '/healthz')
            self.assertEqual(c1, 200)
            self.assertEqual(d1, {'status': 'ok'})

            # 未鉴权 GET /v1/health fail-closed 返回 401
            c2, d2, _ = _http_call(base, 'GET', '/v1/health')
            self.assertEqual(c2, 401)
            self.assertEqual(d2.get('error'), 'UNAUTHORIZED')

            # 鉴权后 GET /v1/health 返回完整快照
            c3, d3, _ = _http_call(base, 'GET', '/v1/health', headers={'Authorization': 'Bearer prod-admin-key'})
            self.assertEqual(c3, 200)
            self.assertEqual(d3.get('status'), 'ok')
            self.assertIn('database', d3)
            self.assertIn('workflows', d3)

    def test_p1_b2_tiered_body_limits_truncated_eof_and_webhook_verify_before_parse(self) -> None:
        with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {'MSG_RECEIVER_PUBLIC_ONLY': '0'}):
            media = MediaStore(Path(td) / 'media', max_bytes=1024 * 1024)
            hub = SessionEngineHub(
                es_service=EsFuzzyService(sync_dir=None),
                llm_enabled=False,
                media_store=media,
                upstream_webhook_secret='wh-secret-123',
            )
            self.addCleanup(hub.close)
            srv, base, _ = _start_receiver_server(hub, api_token='adm-tok')
            self.addCleanup(srv.server_close)
            self.addCleanup(srv.shutdown)
            host, port = srv.server_address

            # 1) /v1/integrations/webhook/messages：畸形非 JSON + 错误签名 -> 先验签返回 401，绝不走 json.loads 返 400
            bad_raw = b'<<<not-valid-json>>>'
            c_wh, d_wh, _ = _http_call(
                base,
                'POST',
                '/v1/integrations/webhook/messages',
                bad_raw,
                headers={
                    'Content-Type': 'application/json',
                    'X-Huaxia-Timestamp': str(int(time.time())),
                    'X-Huaxia-Signature': 'sha256=' + '0' * 64,
                },
            )
            self.assertEqual(c_wh, 401)
            self.assertEqual(d_wh.get('error'), 'WEBHOOK_SIGNATURE_MISMATCH')

            # 2) /v1/messages 与 /v1/collectors/messages 无任何凭据头直接 401（无需读体）
            for ep in ('/v1/messages', '/v1/collectors/messages'):
                conn = http.client.HTTPConnection(host, port, timeout=5)
                try:
                    conn.putrequest('POST', ep)
                    conn.putheader('Content-Type', 'application/json')
                    conn.putheader('Content-Length', str(20 * 1024 * 1024))
                    conn.endheaders()
                    resp = conn.getresponse()
                    obj = json.loads(resp.read().decode('utf-8'))
                    self.assertEqual(resp.status, 401, (ep, obj))
                    self.assertEqual(obj.get('error'), 'UNAUTHORIZED')
                finally:
                    conn.close()

            # 3) 分档限流：/v1/messages > 16MB 返回 413；/v1/collectors/messages > 32MB 返回 413；/v1/files > max_bytes+4MB 返回 413
            for ep, oversize in (
                ('/v1/messages', 16 * 1024 * 1024 + 1),
                ('/v1/collectors/messages', 32 * 1024 * 1024 + 1),
                ('/v1/files', 1024 * 1024 + 4 * 1024 * 1024 + 1),
            ):
                conn = http.client.HTTPConnection(host, port, timeout=5)
                try:
                    conn.putrequest('POST', ep)
                    conn.putheader('Authorization', 'Bearer adm-tok')
                    conn.putheader('Content-Type', 'application/json')
                    conn.putheader('Content-Length', str(oversize))
                    conn.endheaders()
                    resp = conn.getresponse()
                    obj = json.loads(resp.read().decode('utf-8'))
                    self.assertEqual(resp.status, 413, (ep, obj))
                    self.assertEqual(obj.get('error'), 'PAYLOAD_TOO_LARGE')
                finally:
                    conn.close()

            # 4) 提前 EOF 截断请求体 -> 返回 400 REQUEST_BODY_TRUNCATED
            sock = socket.create_connection((host, port), timeout=5)
            try:
                req_raw = (
                    b'POST /v1/messages/parse HTTP/1.1\r\n'
                    b'Host: 127.0.0.1\r\n'
                    b'Authorization: Bearer adm-tok\r\n'
                    b'Content-Type: application/json\r\n'
                    b'Content-Length: 200\r\n'
                    b'\r\n'
                    b'{"raw_text":"short'
                )
                sock.sendall(req_raw)
                sock.shutdown(socket.SHUT_WR)
                resp_bytes = b''
                while True:
                    chunk = sock.recv(4096)
                    if not chunk:
                        break
                    resp_bytes += chunk
                self.assertIn(b'400 ', resp_bytes)
                self.assertIn(b'REQUEST_BODY_TRUNCATED', resp_bytes)
            finally:
                sock.close()

    def test_p1_b6_forbid_retry_of_delivered_outbox_db_memory_and_http_409(self) -> None:
        with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {'MSG_RECEIVER_PUBLIC_ONLY': '0'}):
            store = UnifiedRelationalStore.from_sqlite(Path(td) / 'outbox.sqlite3')
            self.addCleanup(store.close)
            pusher = ThreeRouteDownstreamPusher(db_store=store, inquiry_url='http://127.0.0.1:1/inq')
            store.save_outbox_record({
                'delivery_id': 'dlv-done-1',
                'route': 'inquiry',
                'route_cn': '询价接口',
                'domain': 'spot_bond',
                'session_id': 's1',
                'session_epoch': '',
                'turn_no': 1,
                'message_id': 'm1',
                'raw_target_url': 'http://127.0.0.1:1/inq',
                'status': 'delivered',
                'http_status': 200,
                'attempts': 1,
                'error': None,
                'elapsed_ms': 5.0,
                'pushed_at': '2026-12-23T10:00:00Z',
                'payload': {'x': 1},
                'ack': {'ok': True},
            })

            # DB 直接调用拒绝
            with self.assertRaisesRegex(StorageConflictError, 'DELIVERY_ALREADY_DELIVERED'):
                store.mark_outbox_for_manual_retry('dlv-done-1')
            with self.assertRaisesRegex(StorageConflictError, 'DELIVERY_ALREADY_DELIVERED'):
                pusher.retry_delivery_by_id('dlv-done-1')

            # 无 DB 内存模式同样拒绝
            mem_pusher = ThreeRouteDownstreamPusher(inquiry_url='http://127.0.0.1:1/inq')
            mem_pusher._audit_log.appendleft({
                'delivery_id': 'dlv-mem-done',
                'route': 'inquiry',
                'domain': 'spot_bond',
                'session_id': 's1',
                'status': 'delivered',
                'payload': {'x': 1},
            })
            with self.assertRaisesRegex(StorageConflictError, 'DELIVERY_ALREADY_DELIVERED'):
                mem_pusher.retry_delivery_by_id('dlv-mem-done')

            # HTTP POST /v1/deliveries/{id}/retry 返回 409 DELIVERY_ALREADY_DELIVERED
            hub = SessionEngineHub(db_store=store, pusher=pusher, es_service=EsFuzzyService(sync_dir=None), llm_enabled=False)
            self.addCleanup(hub.close)
            srv, base, _ = _start_receiver_server(hub, api_token='adm-tok')
            self.addCleanup(srv.server_close)
            self.addCleanup(srv.shutdown)
            code, obj, _ = _http_call(
                base,
                'POST',
                '/v1/deliveries/dlv-done-1/retry',
                {},
                headers={'Authorization': 'Bearer adm-tok'},
            )
            self.assertEqual(code, 409)
            self.assertEqual(obj.get('error'), 'DELIVERY_ALREADY_DELIVERED')

    def test_p1_b8_http_500_responses_are_redacted(self) -> None:
        with patch.dict(os.environ, {'MSG_RECEIVER_PUBLIC_ONLY': '0'}):
            hub = SessionEngineHub(
                es_service=EsFuzzyService(sync_dir=None),
                llm_enabled=False,
                upstream_webhook_secret='wh-sec',
            )
            self.addCleanup(hub.close)
            srv, base, _ = _start_receiver_server(hub, api_token='adm-tok')
            self.addCleanup(srv.server_close)
            self.addCleanup(srv.shutdown)
            auth = {'Authorization': 'Bearer adm-tok'}
            secret_err = RuntimeError('mysql://root:SuperSecretPwd@10.0.0.9:3306/prod_db')

            # 1) webhook 500 脱敏
            wh_bytes = json.dumps({'raw_text': 'hi'}).encode('utf-8')
            ts, sig = sign_webhook_payload('wh-sec', wh_bytes)
            with patch.object(hub, 'receive_webhook_messages', side_effect=secret_err):
                c1, d1, _ = _http_call(
                    base, 'POST', '/v1/integrations/webhook/messages', wh_bytes,
                    headers={'X-Huaxia-Timestamp': ts, 'X-Huaxia-Signature': sig},
                )
            self.assertEqual(c1, 500)
            self.assertEqual(d1.get('error'), 'INTERNAL_ERROR')
            self.assertTrue(d1.get('request_id'))
            self.assertNotIn('SuperSecretPwd', json.dumps(d1))

            # 2) /v1/collectors/messages 500 脱敏
            with patch.object(hub, 'receive_collector_messages', side_effect=secret_err):
                c2, d2, _ = _http_call(base, 'POST', '/v1/collectors/messages', {'raw_text': 'hi'}, headers=auth)
            self.assertEqual(c2, 500)
            self.assertEqual(d2.get('error'), 'INTERNAL_ERROR')
            self.assertNotIn('SuperSecretPwd', json.dumps(d2))

            # 3) /v1/entities/es-sync-upload 500 脱敏
            with patch.object(hub.es_service, 'sync_files_payload', side_effect=secret_err):
                c3, d3, _ = _http_call(base, 'POST', '/v1/entities/es-sync-upload?filename=a.txt', b'abc', headers=auth)
            self.assertEqual(c3, 500)
            self.assertEqual(d3.get('error'), 'INTERNAL_ERROR')
            self.assertNotIn('SuperSecretPwd', json.dumps(d3))

            # 4) /v1/imports/parse-file 500 脱敏
            with patch('huaxia.msg_receiver.http_post_routes.decode_uploaded_messages', side_effect=secret_err):
                c4, d4, _ = _http_call(base, 'POST', '/v1/imports/parse-file?filename=a.csv', b'a,b', headers=auth)
            self.assertEqual(c4, 500)
            self.assertEqual(d4.get('error'), 'INTERNAL_ERROR')
            self.assertNotIn('SuperSecretPwd', json.dumps(d4))

            # 5) 通用 POST (/v1/messages/parse) 500 脱敏
            with patch.object(hub, 'parse_message', side_effect=secret_err):
                c5, d5, _ = _http_call(base, 'POST', '/v1/messages/parse', {'domain': 'spot_bond', 'raw_text': 'hi'}, headers=auth)
            self.assertEqual(c5, 500)
            self.assertEqual(d5.get('error'), 'INTERNAL_ERROR')
            self.assertNotIn('SuperSecretPwd', json.dumps(d5))

    def test_p1_b11_collector_auth_boundaries_and_403_no_fallback(self) -> None:
        router = ParserMasterRouter(
            collector_api_keys={'col-key': 'secret-key-col'},
            collector_post_secrets={'col-hmac': 'hmac-sec-a', 'col-other': 'hmac-sec-b'},
        )
        body = b'{"raw_text":"hello"}'
        sig_global = 'sha1=' + hmac.new(b'global-post-secret', body, hashlib.sha1).hexdigest()
        sig_other = 'sha1=' + hmac.new(b'hmac-sec-b', body, hashlib.sha1).hexdigest()

        # 1) 已配置专属凭据的采集端禁止回退 global_post_secret
        ok1, cid1, err1 = router.authenticate_collector_request(
            raw_body=body,
            x_signature=sig_global,
            claimed_collector_id='col-hmac',
            global_post_secret='global-post-secret',
        )
        self.assertEqual((ok1, cid1, err1), (False, None, 'UNAUTHORIZED'))
        ok2, cid2, err2 = router.authenticate_collector_request(
            raw_body=body,
            x_signature=sig_global,
            claimed_collector_id='col-key',
            global_post_secret='global-post-secret',
        )
        self.assertEqual((ok2, cid2, err2), (False, None, 'UNAUTHORIZED'))

        # 未配置专属凭据的采集端仍可使用 global_post_secret
        ok_unreg, cid_unreg, err_unreg = router.authenticate_collector_request(
            raw_body=body,
            x_signature=sig_global,
            claimed_collector_id='col-generic',
            global_post_secret='global-post-secret',
        )
        self.assertEqual((ok_unreg, cid_unreg, err_unreg), (True, 'col-generic', None))

        # 2) 显式声明 claimed 但不在 sec_map 中时，不遍历其余密钥（不返回 COLLECTOR_ID_MISMATCH，直接 UNAUTHORIZED）
        ok_sc, cid_sc, err_sc = router.authenticate_collector_request(
            raw_body=body,
            x_signature=sig_other,
            claimed_collector_id='not-in-sec-map',
        )
        self.assertEqual((ok_sc, cid_sc, err_sc), (False, None, 'UNAUTHORIZED'))

        # 3) HTTP /v1/collectors/messages 遇到 COLLECTOR_ID_MISMATCH 直接 403，不回落 _check_auth()
        with patch.dict(os.environ, {'MSG_RECEIVER_PUBLIC_ONLY': '0'}):
            hub = SessionEngineHub(
                es_service=EsFuzzyService(sync_dir=None),
                llm_enabled=False,
                parser_router=router,
                source_auth=SourceAuthRegistry(),
            )
            self.addCleanup(hub.close)
            srv, base, _ = _start_receiver_server(hub, api_token=None)
            self.addCleanup(srv.server_close)
            self.addCleanup(srv.shutdown)
            c_mis, d_mis, _ = _http_call(
                base,
                'POST',
                '/v1/collectors/messages',
                {'raw_text': 'test'},
                headers={
                    'Authorization': 'Bearer secret-key-col',
                    'X-Huaxia-Collector-Id': 'spoofed-collector',
                },
            )
            self.assertEqual(c_mis, 403)
            self.assertEqual(d_mis.get('error'), 'COLLECTOR_ID_MISMATCH')


class TestP1B3B4B5B7B8B9B10AndP0F2(unittest.TestCase):
    """P1-B3, P1-B4, P1-B5, P1-B7, P1-B8(Dify 引擎), P1-B9, P1-B10 及协同 P0-F2。"""

    def test_p1_b3_production_ignores_inbound_identity_and_strict_direction(self) -> None:
        hub = SessionEngineHub(
            es_service=EsFuzzyService(sync_dir=None),
            llm_enabled=False,
            production_identity_defaults=True,
        )
        self.addCleanup(hub.close)
        # production_identity_defaults=True 时 enable_test_mask_aliases 为 False
        self.assertFalse(hub.own_identity_snapshot()['enable_test_mask_aliases'])

        # 生产模式（not tester_sandbox）忽略入站伪造 identity_profile
        _, _, norm_msg = hub.normalize_inbound_message({
            'domain': 'spot_bond',
            'raw_text': '240210.IB bid 2.10 1000',
            'identity_profile': {
                'canonical_name': '伪造机构',
                'own_trader_uins': ['evil-999'],
                'enable_test_mask_aliases': True,
            },
        })
        prof = norm_msg.get('identity_profile') or {}
        self.assertNotEqual(prof.get('canonical_name'), '伪造机构')
        self.assertFalse(prof.get('enable_test_mask_aliases', True))

        # 显式空串 role / message_direction / message_role 抛 MESSAGE_DIRECTION_INVALID
        for bad_payload in (
            {'domain': 'spot_bond', 'raw_text': 'hi', 'role': ''},
            {'domain': 'spot_bond', 'raw_text': 'hi', 'message_direction': ''},
            {'domain': 'spot_bond', 'raw_text': 'hi', 'message_role': '   '},
            {'domain': 'spot_bond', 'raw_text': 'hi', 'role': 'sent', 'message_direction': 'received'},
            {'domain': 'spot_bond', 'raw_text': 'hi', 'role': 'broker', 'message_direction': 'sent'},
        ):
            with self.subTest(bad_payload=bad_payload):
                with self.assertRaisesRegex(ValueError, 'MESSAGE_DIRECTION_INVALID'):
                    hub.normalize_inbound_message(bad_payload)

    def test_p1_b4_spot_deals_extract_fields_version_and_block_multi_deal_ui_fallback(self) -> None:
        engine_result = {
            'current_results': [],
            'final_results': [],
            'deal_results': [
                {
                    'deal_id': 'sd-1',
                    'inquiry_id': 'si-1',
                    'confirmation_stage': 'formal_ticket',
                    'version': 3,
                    'fields': {
                        'bond_code': '240210.IB',
                        'bond_name': '24国开10',
                        'market': 'IB',
                        'our_direction': 'bid',
                        'yield_pct': 2.15,
                        'volume_wan': 3000.0,
                        'our_account_raw': '华夏合盈1号',
                        'counterparty_account_raw': '对手产品甲',
                        'counterparty_institution_raw': '某券商A',
                    },
                },
                {
                    'deal_id': 'sd-2',
                    'inquiry_id': 'si-2',
                    'confirmation_stage': 'formal_ticket',
                    'version': 2,
                    'fields': {
                        'bond_code': '250001.IB',
                        'bond_name': '25国债01',
                        'our_direction': 'ofr',
                        'net_price': 100.25,
                        'volume_wan': 5000.0,
                        # 刻意留空 our_account_raw：多笔成交时绝不能回退污染为 ui_view['our_account_raw']
                    },
                },
            ],
        }
        ui_view = {
            'bond_code': '999999.IB',
            'bond_name': '错误焦点券',
            'our_direction': 'bid',
            'our_account_raw': '不应泄漏的焦点账户',
        }
        rows, _ = _extract_structured_inquiries(
            'spot_bond', 'sess-1', '', 1, {'message_id': 'm-d1', 'counterparty_name': '对手甲'}, ui_view, engine_result,
        )
        by_id = {r['inquiry_id']: r for r in rows}
        self.assertEqual(by_id['sd-1']['version'], 3)
        self.assertEqual(by_id['sd-1']['bond_code'], '240210.IB')
        self.assertEqual(by_id['sd-1']['bond_name'], '24国开10')
        self.assertEqual(by_id['sd-1']['direction'], 'bid')
        self.assertEqual(by_id['sd-1']['rate_or_yield'], 2.15)
        self.assertEqual(by_id['sd-1']['volume_or_amount_wan'], 3000.0)
        self.assertEqual(by_id['sd-1']['our_account'], '华夏合盈1号')
        self.assertEqual(by_id['sd-1']['counterparty_account'], '对手产品甲')

        self.assertEqual(by_id['sd-2']['version'], 2)
        self.assertEqual(by_id['sd-2']['bond_code'], '250001.IB')
        self.assertEqual(by_id['sd-2']['direction'], 'ofr')
        self.assertEqual(by_id['sd-2']['rate_or_yield'], 100.25)
        self.assertEqual(by_id['sd-2']['volume_or_amount_wan'], 5000.0)
        self.assertEqual(by_id['sd-2']['our_account'], '')  # 严禁回退污染到 ui_view

    def test_p1_b5_ws_hub_full_queue_isolation_and_atomic_filters(self) -> None:
        # 1) 满队列并发塞入触发内层 put_nowait Full 不抛异常
        sub = _WsClientSubscriber()
        sub.out_queue = MagicMock()
        sub.out_queue.put_nowait.side_effect = [queue.Full(), queue.Full()]
        sub.out_queue.get_nowait.return_value = {'old': 1}
        sub.push({'new': 2})  # 不抛 queue.Full

        # 2) 广播循环单订阅者异常隔离
        ws_hub = MqWebSocketStreamHub(auto_start_consumer=False)
        bad_sub = _WsClientSubscriber()
        good_sub = _WsClientSubscriber()
        bad_sub.push = MagicMock(side_effect=RuntimeError('broken-sub'))
        with ws_hub._lock:
            ws_hub._subscribers.add(bad_sub)
            ws_hub._subscribers.add(good_sub)
        ws_hub._commit_and_broadcast_event(
            {
                'mq_message_id': 'mq-1',
                'topic': 'quebee.inquiry',
                'domain': 'spot_bond',
                'session_id': 's1',
                'sendTime': 1000,
            },
            from_kafka=False,
        )
        got = good_sub.out_queue.get_nowait()
        self.assertEqual(got['event']['mq_message_id'], 'mq-1')

        # 3) 过滤条件以不可变三元组原子替换，并发 matches 绝不读到撕裂组合
        fsub = _WsClientSubscriber(domain_filter='spot_bond', session_filter='s-spot', topic_filter='t-spot')
        stop = threading.Event()
        torn: list[tuple] = []

        def _writer():
            for i in range(2000):
                if i % 2 == 0:
                    fsub.set_filters('money_market', 's-money', 't-money')
                else:
                    fsub.set_filters('spot_bond', 's-spot', 't-spot')
            stop.set()

        def _reader():
            while not stop.is_set():
                # 撕裂事件（spot_bond + s-money）绝不能匹配
                if fsub.matches({'domain': 'spot_bond', 'session_id': 's-money', 'topic': 't-spot'}):
                    torn.append(('spot_money',))
                if fsub.matches({'domain': 'money_market', 'session_id': 's-spot', 'topic': 't-money'}):
                    torn.append(('money_spot',))

        tw = threading.Thread(target=_writer)
        tr = threading.Thread(target=_reader)
        tw.start()
        tr.start()
        tw.join()
        tr.join()
        self.assertEqual(torn, [])

    def test_p1_b7_memory_mode_im_barrier_drain_prevents_overtaking(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            media = MediaStore(Path(td) / 'media')
            hub = SessionEngineHub(
                es_service=EsFuzzyService(sync_dir=None),
                llm_enabled=False,
                media_store=media,
                im_atomic_file_check=True,
            )
            self.addCleanup(hub.close)

            import base64
            png_bytes = base64.b64decode(
                'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+ip1sAAAAASUVORK5CYII='
            )
            valid_fid = hashlib.sha256(png_bytes).hexdigest()

            # 1) seq=1 缺图建立队头屏障
            ev1_img = {
                'post_type': 'message', 'message_type': 'private', 'self_id': '10001', 'user_id': '20002',
                'message_id': 'im-seq-1', 'message_seq': 1, 'time': 1796866201,
                'message': [{'type': 'text', 'data': {'text': 'seq1'}}, {'type': 'image', 'data': {'file_id': valid_fid}}],
            }
            with self.assertRaises(Exception):
                hub.receive_im_event(ev1_img)

            # 2) seq=2 到达挂起在屏障之后
            ev2 = {
                'post_type': 'message', 'message_type': 'private', 'self_id': '10001', 'user_id': '20002',
                'message_id': 'im-seq-2', 'message_seq': 2, 'time': 1796866202, 'message': 'seq2',
            }
            r2 = hub.receive_im_event(ev2)
            self.assertTrue(r2.get('queued_behind_barrier'))

            # 补传文件后，线程 A 释放 seq=1 并在 parse_message(seq=1) 内暂停，期间线程 B 并发提交 seq=3，严禁 seq=3 超车
            media.save({
                'data': png_bytes, 'type': 'image', 'name': 'a.png',
                'mime': 'image/png', 'sha256': valid_fid, 'size': len(png_bytes),
            })
            order: list[str] = []
            seq1_entered = threading.Event()
            release_seq1 = threading.Event()

            def _fake_parse(payload: dict):
                txt = str(payload.get('raw_text') or '')
                order.append(txt)
                if 'seq1' in txt:
                    seq1_entered.set()
                    release_seq1.wait(timeout=5.0)
                return {'turn_no': len(order)}

            ev3 = {
                'post_type': 'message', 'message_type': 'private', 'self_id': '10001', 'user_id': '20002',
                'message_id': 'im-seq-3', 'message_seq': 3, 'time': 1796866203, 'message': 'seq3',
            }
            err_box: list[BaseException] = []

            def _run_a():
                try:
                    hub.receive_im_event(ev1_img)
                except BaseException as exc:
                    err_box.append(exc)

            with patch.object(hub, 'parse_message', side_effect=_fake_parse):
                t_a = threading.Thread(target=_run_a)
                t_a.start()
                self.assertTrue(seq1_entered.wait(timeout=5.0), f'thread A errors: {err_box}')
                res_b = {}

                def _run_b():
                    res_b['ack'] = hub.receive_im_event(ev3)

                t_b = threading.Thread(target=_run_b)
                t_b.start()
                time.sleep(0.08)  # 给线程 B 充分时间进入入队并等待串行排空
                release_seq1.set()
                t_a.join(timeout=5.0)
                t_b.join(timeout=5.0)

            self.assertEqual(err_box, [])
            self.assertEqual(len(order), 3)
            self.assertIn('seq1', order[0])
            self.assertEqual(order[1:], ['seq2', 'seq3'])
            self.assertEqual(res_b.get('ack', {}).get('status'), 'processed')

    def test_p1_b8_dify_mode_no_bypass_and_precise_fallback_classification(self) -> None:
        # 1) mode='dify' 禁止请求体 llm_enabled=False 绕过降级到本地 DSL
        hub_dify = SessionEngineHub(
            engine_mode='dify',
            spot_dify_url='http://127.0.0.1:19991/v1',
            spot_dify_key='app-spot-key-0001',
            money_dify_url='http://127.0.0.1:19992/v1',
            money_dify_key='app-money-key-0001',
            es_service=EsFuzzyService(sync_dir=None),
            llm_enabled=True,
        )
        self.addCleanup(hub_dify.close)
        with self.assertRaisesRegex(ValueError, 'DIFY_MODE_LLM_DISABLE_FORBIDDEN'):
            hub_dify.parse_message({'domain': 'spot_bond', 'raw_text': '240210.IB 2.1 bid', 'llm_enabled': False})
        with self.assertRaisesRegex(ValueError, 'DIFY_MODE_LLM_DISABLE_FORBIDDEN'):
            hub_dify.parse_message({'domain': 'money_market', 'raw_text': '出隔夜 1.65 3000万', 'llm_enabled': False})

        # 2) auto 模式下：ssl.SSLError 与普通 json.JSONDecodeError 允许降级；DifyOutputDecodeError / WORKFLOW_IDENTITY_MISMATCH / TESTER_DIFY_REQUIRED 严禁降级
        hub_auto = SessionEngineHub(
            engine_mode='auto',
            spot_dify_url='http://127.0.0.1:19991/v1',
            spot_dify_key='app-spot-key-0001',
            money_dify_url='http://127.0.0.1:19992/v1',
            money_dify_key='app-money-key-0001',
            es_service=EsFuzzyService(sync_dir=None),
            llm_enabled=True,
        )
        self.addCleanup(hub_auto.close)

        for domain, text in (('spot_bond', '240210.IB 2.10 bid 2000'), ('money_market', '出隔夜 1.65 3000万')):
            client = hub_auto._dify_clients[domain]
            for fallback_exc in (ssl.SSLError('tls reset'), json.JSONDecodeError('bad gateway html', '', 0)):
                with patch.object(client, 'parse', side_effect=fallback_exc):
                    turn = hub_auto.parse_message({'domain': domain, 'session_id': f's-fb-{domain}', 'raw_text': text})
                    self.assertTrue(turn['execution_engine'].startswith('dify-dsl:'), (domain, fallback_exc))

            for fatal_exc in (
                DifyOutputDecodeError('DIFY_OUTPUTS_JSON_INVALID', 'run-1', 'succeeded'),
                DifyRunError('WORKFLOW_IDENTITY_MISMATCH', run_id='run-2', status='failed'),
                RuntimeError('TESTER_DIFY_REQUIRED'),
            ):
                with patch.object(client, 'parse', side_effect=fatal_exc):
                    with self.assertRaises(type(fatal_exc)):
                        hub_auto.parse_message({'domain': domain, 'session_id': f's-no-fb-{domain}', 'raw_text': text})

    def test_p1_b9_kafka_leader_route_refresh_timeout_and_mem_transport_atomic_claim(self) -> None:
        # 1) Kafka 换 leader 刷新 _routes_for_topic 超时 -> 包装为 _ProduceNotSent（两条路径）
        prod = PureKafkaProducer('127.0.0.1:9092')
        self.addCleanup(prod.close)

        # 路径 A: 首次 leader 异常触发换 leader 刷新，刷新超时
        fake_conn = MagicMock()
        fake_conn.get_plan.return_value = MagicMock(produce_version=2)
        fake_conn.rpc.side_effect = _LeaderChanged('NOT_LEADER')
        with patch.object(prod, '_routes_for_topic', side_effect=[{0: ('127.0.0.1', 9092)}, TimeoutError('meta timeout')]), \
             patch.object(prod, '_connection', return_value=fake_conn), \
             patch('huaxia.kafka_wire.time.sleep'):
            with self.assertRaises(_ProduceNotSent):
                prod.send_immutable('t1', 'k1', b'{}', send_time_ms=1000)

        # 路径 B: Broker 返回 _LEADER_ERRORS (err_code=6) 触发换 leader 刷新，刷新超时
        import struct
        topic_b = b't1'
        resp_not_leader = (
            struct.pack('>ih', 1, len(topic_b)) + topic_b
            + struct.pack('>iihqq', 1, 0, 6, 0, 0)
        )
        fake_conn2 = MagicMock()
        fake_conn2.get_plan.return_value = MagicMock(produce_version=2)
        fake_conn2.rpc.return_value = resp_not_leader
        with patch.object(prod, '_routes_for_topic', side_effect=[{0: ('127.0.0.1', 9092)}, OSError('conn refused')]), \
             patch.object(prod, '_connection', return_value=fake_conn2), \
             patch('huaxia.kafka_wire.time.sleep'):
            with self.assertRaises(_ProduceNotSent):
                prod.send_immutable('t1', 'k1', b'{}', send_time_ms=1000)

        # 2) 无 DB 模式 MqQueuePublisher(transport=...) 并发入队同一 mq_message_id 严格只发 1 次
        sent_calls = []
        entered = threading.Event()
        release = threading.Event()

        def _slow_transport(topic, key, raw_bytes):
            sent_calls.append((topic, key))
            entered.set()
            release.wait(timeout=5.0)
            return True

        pub = MqQueuePublisher(db_store=None, transport=_slow_transport)
        payload_obj = {'sendTime': 1000, 'data': {'bond': '240210.IB'}}
        payload_json = json.dumps(payload_obj, ensure_ascii=False, separators=(',', ':'))
        payload_sha = hashlib.sha256(payload_json.encode('utf-8')).hexdigest()
        item = {
            'mq_message_id': 'mq-race-001',
            'topic': 'quebee.inquiry',
            'route': 'inquiry',
            'parser_service': 'bond_parser',
            'partition_key': 'spot_bond::s1',
            'message_id': 'm1',
            'send_time_ms': 1000,
            'payload': payload_obj,
            'payload_json': payload_json,
            'payload_sha256': payload_sha,
        }

        err_enq: list[BaseException] = []

        def _enq():
            try:
                return pub.enqueue_prebuilt_messages(
                    domain='spot_bond', session_id='s1', session_epoch='', turn_no=1, mq_messages=[copy.deepcopy(item)],
                )
            except BaseException as exc:
                err_enq.append(exc)

        t1 = threading.Thread(target=_enq)
        t1.start()
        self.assertTrue(entered.wait(timeout=5.0), f'enqueue errors: {err_enq}')
        t2 = threading.Thread(target=_enq)
        t2.start()
        time.sleep(0.05)
        release.set()
        t1.join(timeout=5.0)
        t2.join(timeout=5.0)
        self.assertEqual(err_enq, [])
        self.assertEqual(len(sent_calls), 1)

    def test_p1_b10_refresh_business_es_defers_close_until_borrows_release(self) -> None:
        hub = SessionEngineHub(es_service=EsFuzzyService(sync_dir=None), llm_enabled=False)
        self.addCleanup(hub.close)

        old_reader = MagicMock()
        new_reader = MagicMock()
        old_reader.business_disabled = False
        new_reader.business_disabled = False
        hub._business_es = old_reader
        hub._business_es_settings = {'MASTER_DATA_SOURCE_MODE': 'file_schedule'}

        with patch('huaxia.msg_receiver.hub_core.business_es_override', return_value=new_reader):
            with hub.borrow_business_es() as borrowed:
                self.assertIs(borrowed, old_reader)
                # 在途借用期间触发切换：新 reader 生效，旧 reader 绝不被提前 close()
                cur = hub.refresh_business_es()
                self.assertIs(cur, new_reader)
                self.assertEqual(old_reader.close.call_count, 0)
            # 借用释放后立即延迟关闭旧 reader（恰好 1 次）
            self.assertEqual(old_reader.close.call_count, 1)

    def test_p0_f2_confirmed_deal_revision_gets_readonly_fields_snapshot_without_leaking_state(self) -> None:
        hub = SessionEngineHub(es_service=EsFuzzyService(sync_dir=None), llm_enabled=False)
        self.addCleanup(hub.close)
        fake_deal_fields = {'bond_code': '240210.IB', 'bond_name': '24国开10', 'yield_pct': 2.15, 'volume_wan': 3000.0}
        fake_out = {
            'processing_status': 'ok',
            'message_intents': ['DEAL_AMEND_CONFIRM'],
            'current_results': [],
            'final_results': [],
            'quote_results': [],
            'deal_results': [],
            'changes': [],
            'issues': [],
            'message_analysis': {
                'primary_intent': 'DEAL_AMEND_CONFIRM',
                'deal_revisions': [
                    {'deal_id': 'sd-100', 'status': 'confirmed', 'version': 2, 'summary': '确认改量'},
                    {'deal_id': 'sd-101', 'status': 'rejected', 'version': 1},
                ],
            },
            'state': {
                'deals': [
                    {'deal_id': 'sd-100', 'inquiry_id': 'si-100', 'version': 2, 'fields': copy.deepcopy(fake_deal_fields)},
                ],
                'inquiries': [],
            },
        }
        with patch.object(hub, '_run_spot_engine', return_value=(fake_out, 'mock-engine')):
            turn = hub.parse_message({'domain': 'spot_bond', 'session_id': 's-f2', 'raw_text': '好的'})
        eng = turn['engine_result']
        self.assertNotIn('state', eng)
        revs = eng['message_analysis']['deal_revisions']
        self.assertEqual(revs[0]['inquiry_id'], 'si-100')
        self.assertEqual(revs[0]['fields'], fake_deal_fields)
        self.assertNotIn('fields', revs[1])
        # 修改返回副本不得污染会话内部 state
        revs[0]['fields']['volume_wan'] = 99999.0
        sess_state = hub._sessions[('spot_bond', 's-f2')]['state']
        self.assertEqual(sess_state['deals'][0]['fields']['volume_wan'], 3000.0)


if __name__ == '__main__':
    unittest.main()
