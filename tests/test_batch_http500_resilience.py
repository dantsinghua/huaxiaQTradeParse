"""Batch HTTP 500 抗毁与弹性回归测试套件（100% 纯离线、零外网依赖）。

覆盖 6 项端到端防线：
1. DifyContextClient.parse 超长字段 (>900_000 chars) 自动 _hx_archive_v1 封包与
   prepare_spot_context / prepare_context 无损解包及跨类型篡改拒收；
2. WorkflowParser / MoneyWorkflowParser 会话历史剥离 identity_profile 与 preceding_private_messages；
3. Dify 1.18 HTTP 500 确定性错误分类（workflow_not_published / workflow_not_found / payload_too_large）、
   零重试（1 attempt）、不触发熔断器（closed / consecutive_failures == 0）及 F14 静态提示零敏感回显；
4. ReplayRegistry.handle (18185) 隔离 KeyError / TypeError / AttributeError 返回 500 REPLAY_INTERNAL_ERROR 并释放 users；
5. configured_parser 私有 18185 fail-closed 提示与 deploy.offline_services.manager.check_dify /parameters 未发布拦截；
6. 未设置 BATCH_MAX_WORKERS 环境变量时默认并发 worker 数 == 2。
"""
from __future__ import annotations

import contextlib
import io
import json
import os
import sys
import threading
import unittest
import urllib.error
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from deploy.offline_services import manager
from huaxia.context_client import (
    DifyCircuitBreaker,
    DifyContextClient,
    _extract_dify_http_error,
    _is_transient_transport_error,
)
from huaxia.context_workflow import prepare_context
from huaxia.money_fields import MONEY_DOMAIN
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.tester_batch import (
    BatchError,
    BatchJob,
    MoneyWorkflowParser,
    WorkflowParser,
    _classify_batch_exception,
    configured_parser,
)
from huaxia.tester_replay import ReplayRegistry
from huaxia.workflow_wire import loads_workflow_field, pack_workflow_field, pack_workflow_object


def _http_500(body_obj: dict, url: str = 'http://127.0.0.1:18080/v1/workflows/run') -> urllib.error.HTTPError:
    raw = json.dumps(body_obj, ensure_ascii=False).encode('utf-8')
    return urllib.error.HTTPError(url, 500, 'Internal Server Error', {}, io.BytesIO(raw))


class OversizedWorkflowFieldArchiveTests(unittest.TestCase):
    """1. >900_000 字符输入封包 _hx_archive_v1 与工作流无损解包、跨 kind 篡改拦截。"""

    def test_dify_client_parse_packs_oversized_fields_and_leaves_small_plain(self):
        captured: list[dict] = []

        class _CapturingClient(DifyContextClient):
            def _request(self, route, data, content_type='application/json'):
                body = json.loads(data.decode('utf-8'))
                captured.append(body['inputs'])
                msg_raw = loads_workflow_field(body['inputs']['message_json'], 'message')
                return {
                    'workflow_run_id': 'run-pack-1',
                    'data': {
                        'id': 'run-pack-1',
                        'workflow_id': 'wf-pack-1',
                        'status': 'succeeded',
                        'outputs': {
                            'result_json': json.dumps(
                                {
                                    'message_id': msg_raw['message_id'],
                                    'conversation_id': msg_raw['conversation_id'],
                                    'processing_status': 'ok',
                                },
                                ensure_ascii=False,
                            ),
                            'state_json': json.dumps(
                                {'conversation_id': msg_raw['conversation_id']},
                                ensure_ascii=False,
                            ),
                        },
                    },
                }

        client = _CapturingClient('http://127.0.0.1:9999/v1', api_key='app-pack-test-key-0001')

        # (a) 正常大小 (<= 900_000 chars)：保持明文 JSON，不触发 _hx_archive_v1
        small_msg = {
            'message_id': 'm-small',
            'conversation_id': 'c-pack',
            'raw_text': '24国开10 2.15 bid 2000',
        }
        small_hist = [{'message_id': 'm-0', 'conversation_id': 'c-pack', 'raw_text': '早'}]
        small_master = [{'entity_type': 'bond', 'code': '240210.IB', 'name': '24国开10'}]
        client.parse(small_msg, state={'conversation_id': 'c-pack'}, history=small_hist, master_data=small_master)
        small_inputs = captured[-1]
        for key in ('message_json', 'history_json', 'master_data_json'):
            self.assertNotIn('_hx_archive_v1', small_inputs[key])
            self.assertEqual(
                json.loads(small_inputs[key]),
                {'message_json': small_msg, 'history_json': small_hist, 'master_data_json': small_master}[key],
            )

        # (b) 超长 (> 900_000 chars)：全部封包为 _hx_archive_v1 且可无损还原
        big_msg = {
            'message_id': 'm-big',
            'conversation_id': 'c-pack',
            'raw_text': '24国开10 2.15 bid 2000',
            'extra_padding': 'A' * 950_000,
        }
        big_hist = [
            {'message_id': f'h-{i}', 'conversation_id': 'c-pack', 'raw_text': 'B' * 100_000}
            for i in range(10)
        ]
        big_master = [
            {'entity_type': 'bond', 'code': f'2402{i:02d}.IB', 'name': '24国开10', 'note': 'C' * 100_000}
            for i in range(10)
        ]
        self.assertGreater(len(json.dumps(big_msg, ensure_ascii=False)), 900_000)
        self.assertGreater(len(json.dumps(big_hist, ensure_ascii=False)), 900_000)
        self.assertGreater(len(json.dumps(big_master, ensure_ascii=False)), 900_000)

        client.parse(big_msg, state={'conversation_id': 'c-pack'}, history=big_hist, master_data=big_master)
        big_inputs = captured[-1]

        for key, kind, expected in (
            ('message_json', 'message', big_msg),
            ('history_json', 'history', big_hist),
            ('master_data_json', 'master_data', big_master),
        ):
            self.assertIn('_hx_archive_v1', big_inputs[key])
            self.assertLessEqual(len(big_inputs[key]), 900_000)
            self.assertEqual(loads_workflow_field(big_inputs[key], kind), expected)

    def test_prepare_spot_and_money_context_unpack_archives_and_reject_cross_kind_tampering(self):
        # 现券：packed message / history / master_data & master 均可无损解包
        spot_h0 = {
            'message_id': 'sp-h0',
            'conversation_id': 'sp-arch',
            'sender_id': 'peer-1',
            'message_direction': 'received',
            'message_time': '2026-12-23T10:00:00+08:00',
            'raw_text': '25滹沱新投MTN002B 2.70 ofr 2000',
        }
        spot_m1 = {
            'message_id': 'sp-m1',
            'conversation_id': 'sp-arch',
            'sender_id': 'our-1',
            'message_direction': 'sent',
            'message_time': '2026-12-23T10:01:00+08:00',
            'raw_text': '2.71 bid 2000',
        }
        spot_master = [{
            'entity_type': 'bond',
            'bond_code': '102580580.IB',
            'bond_name': '25滹沱新投MTN002B',
            'market': 'IB',
        }]

        packed_spot_msg = pack_workflow_object({'value': spot_m1}, 'message', 100_000, field_only=True)
        packed_spot_hist = pack_workflow_object({'value': [spot_h0]}, 'history', 100_000, field_only=True)
        self.assertIn('_hx_archive_v1', packed_spot_msg)
        self.assertIn('_hx_archive_v1', packed_spot_hist)

        # 同时直接验证 pack_workflow_field 对超限 master_data 的压缩封包
        large_spot_master = spot_master + [
            {'entity_type': 'bond', 'bond_code': f'10258{i:04d}.IB', 'bond_name': f'25测试债{i:04d}', 'note': 'M' * 400}
            for i in range(10)
        ]
        self.assertGreater(len(json.dumps(large_spot_master, ensure_ascii=False)), 2000)

        for master_kind in ('master_data', 'master'):
            with self.subTest(domain='spot', master_kind=master_kind):
                packed_master = pack_workflow_field(large_spot_master, master_kind, limit=2000)
                self.assertIn('_hx_archive_v1', packed_master)
                out = prepare_spot_context(packed_spot_msg, '{}', packed_spot_hist, False, packed_master)
                self.assertEqual(out['processing_status'], 'ok')
                res = json.loads(out['result_json'])
                self.assertEqual(res['message_id'], 'sp-m1')
                st = json.loads(out['state_json'])
                self.assertEqual(len(st['inquiries']), 1)
                # 反向证明归档主数据被真正解包并回填到券码
                self.assertEqual(st['inquiries'][0]['fields']['bond_code'], '102580580')
                self.assertEqual(st['inquiries'][0]['fields']['market'], 'IB')
                self.assertEqual(st['inquiries'][0]['fields']['yield_pct'], 2.71)

        # 资金：packed message / history / master_data & master 均可无损解包
        mm_h0 = {
            'message_id': 'mm-h0',
            'conversation_id': 'mm-arch',
            'source_account_id': 'ours',
            'sender_id': 'ours',
            'message_direction': 'sent',
            'message_time': '2026-12-23T10:00:00+08:00',
            'raw_text': '早',
            'content_type': 'text',
            'source_text_complete': True,
        }
        mm_m1 = {
            'message_id': 'mm-m1',
            'conversation_id': 'mm-arch',
            'source_account_id': 'ours',
            'sender_id': 'ours',
            'message_direction': 'sent',
            'message_time': '2026-12-23T10:01:00+08:00',
            'raw_text': '青禾2号出隔夜 3000万 1.55%',
            'content_type': 'text',
            'source_text_complete': True,
        }
        mm_master = [{'entity_type': 'plan', 'code': 'P001', 'name': '青禾2号'}]
        large_mm_master = mm_master + [
            {'entity_type': 'plan', 'code': f'P{i:04d}', 'name': f'测试产品{i:04d}', 'note': 'N' * 400}
            for i in range(10)
        ]
        packed_mm_msg = pack_workflow_object({'value': mm_m1}, 'message', 100_000, field_only=True)
        packed_mm_hist = pack_workflow_object({'value': [mm_h0]}, 'history', 100_000, field_only=True)

        for master_kind in ('master_data', 'master'):
            with self.subTest(domain='money', master_kind=master_kind):
                packed_master = pack_workflow_field(large_mm_master, master_kind, limit=2000)
                self.assertIn('_hx_archive_v1', packed_master)
                out = prepare_context(packed_mm_msg, '{}', packed_mm_hist, False, packed_master)
                self.assertEqual(out['processing_status'], 'ok')
                res = json.loads(out['result_json'])
                self.assertEqual(res['message_id'], 'mm-m1')
                st = json.loads(out['state_json'])
                self.assertEqual(len(st['inquiries']), 1)
                self.assertEqual(st['inquiries'][0]['fields']['amount_wan'], 3000.0)

        # 跨 kind 篡改：把 kind='state' 的归档伪装成 master_data_json 必须抛 WORKFLOW_ARCHIVE_INVALID
        tampered_state_as_master = pack_workflow_object({'value': spot_master}, 'state', 100_000, field_only=True)
        self.assertIn('_hx_archive_v1', tampered_state_as_master)
        with self.assertRaises(ValueError) as sp_err:
            prepare_spot_context(packed_spot_msg, '{}', '[]', False, tampered_state_as_master)
        self.assertEqual(str(sp_err.exception), 'WORKFLOW_ARCHIVE_INVALID')

        with self.assertRaises(ValueError) as mm_err:
            prepare_context(packed_mm_msg, '{}', '[]', False, tampered_state_as_master)
        self.assertEqual(str(mm_err.exception), 'WORKFLOW_ARCHIVE_INVALID')

        # 跨 kind 篡改：把 kind='history' 伪装成 message_json 也必须拒收
        tampered_hist_as_msg = pack_workflow_object({'value': spot_m1}, 'history', 100_000, field_only=True)
        with self.assertRaises(ValueError):
            prepare_spot_context(tampered_hist_as_msg, '{}', '[]', False, '[]')
        with self.assertRaises(ValueError):
            prepare_context(tampered_hist_as_msg, '{}', '[]', False, '[]')


class HistoryTransientKeyStrippingTests(unittest.TestCase):
    """2. WorkflowParser / MoneyWorkflowParser 写入历史前剥离 identity_profile 与 preceding_private_messages。"""

    def test_workflow_parser_strips_transient_keys_from_history(self):
        seen_histories: list[list[dict]] = []

        class _FakeSpotClient:
            def parse(self, payload, state=None, history=None, master_data=None):
                seen_histories.append(list(history or []))
                sid = payload['conversation_id']
                return (
                    {
                        'message_id': payload['message_id'],
                        'conversation_id': sid,
                        'processing_status': 'ok',
                        'business_rows': [],
                        'message_intents': ['CHAT'],
                        'state': {'conversation_id': sid, 'inquiries': [], 'deals': [], 'quotes': []},
                    },
                    {'workflow_run_id': f"run-{payload['message_id']}", 'workflow_id': 'wf-spot', 'used_llm': False},
                )

        parser = WorkflowParser(_FakeSpotClient(), workflow_id='wf-spot')
        bulky_identity = {'own_trader_uins': ['10001'], 'large_blob': 'I' * 20_000}
        bulky_preceding = [{'message_id': 'prev-0', 'raw_text': 'P' * 20_000}]

        parser({
            'message_id': 'm-1',
            'conversation_id': 'sess-spot-strip',
            'sender_id': 'our',
            'message_direction': 'sent',
            'message_time': '2026-12-23T10:00:00+08:00',
            'raw_text': '早',
            'identity_profile': bulky_identity,
            'preceding_private_messages': bulky_preceding,
        })
        parser({
            'message_id': 'm-2',
            'conversation_id': 'sess-spot-strip',
            'sender_id': 'peer',
            'message_direction': 'received',
            'message_time': '2026-12-23T10:01:00+08:00',
            'raw_text': '早安',
            'identity_profile': bulky_identity,
            'preceding_private_messages': bulky_preceding,
        })

        self.assertEqual(len(seen_histories), 2)
        self.assertEqual(seen_histories[0], [])
        self.assertEqual(len(seen_histories[1]), 1)
        h0 = seen_histories[1][0]
        self.assertEqual(h0['message_id'], 'm-1')
        self.assertEqual(h0['raw_text'], '早')
        self.assertNotIn('identity_profile', h0)
        self.assertNotIn('preceding_private_messages', h0)
        # 序列化后的 history_json 保持紧凑（不包含 40KB 瞬态键）
        self.assertLess(len(json.dumps(seen_histories[1], ensure_ascii=False)), 1024)

    def test_money_workflow_parser_strips_transient_keys_from_history(self):
        seen_histories: list[list[dict]] = []

        class _FakeMoneyClient:
            def parse(self, msg, state=None, history=None, master_data=None):
                seen_histories.append(list(history or []))
                sid = msg['conversation_id']
                return (
                    {
                        'message_id': msg['message_id'],
                        'conversation_id': sid,
                        'processing_status': 'ok',
                        'targets_reconciled': True,
                        'deals_synced': True,
                        'current_results': [],
                        'final_results': [],
                        'quote_results': [],
                        'deal_results': [],
                        'amendment_results': [],
                        'collateral_results': [],
                        'state': {
                            'conversation_id': sid,
                            'business_date': '2026-12-23',
                            'inquiries': [],
                            'quotes': [],
                            'deals': [],
                        },
                    },
                    {'workflow_run_id': f"run-{msg['message_id']}", 'workflow_id': 'wf-money', 'used_llm': False},
                )

        parser = MoneyWorkflowParser(_FakeMoneyClient(), workflow_id='wf-money')
        bulky_identity = {'own_trader_uins': ['10001'], 'large_blob': 'I' * 20_000}
        bulky_preceding = [{'message_id': 'prev-0', 'raw_text': 'P' * 20_000}]

        parser({
            'message_id': 'mm-1',
            'conversation_id': 'sess-money-strip',
            'source_account_id': 'ours',
            'sender_id': 'ours',
            'message_direction': 'sent',
            'message_time': '2026-12-23T10:00:00+08:00',
            'raw_text': '早',
            'identity_profile': bulky_identity,
            'preceding_private_messages': bulky_preceding,
        })
        parser({
            'message_id': 'mm-2',
            'conversation_id': 'sess-money-strip',
            'source_account_id': 'ours',
            'sender_id': 'peer',
            'message_direction': 'received',
            'message_time': '2026-12-23T10:01:00+08:00',
            'raw_text': '早安',
            'identity_profile': bulky_identity,
            'preceding_private_messages': bulky_preceding,
        })

        self.assertEqual(len(seen_histories), 2)
        self.assertEqual(seen_histories[0], [])
        self.assertEqual(len(seen_histories[1]), 1)
        h0 = seen_histories[1][0]
        self.assertEqual(h0['message_id'], 'mm-1')
        self.assertEqual(h0['raw_text'], '早')
        self.assertNotIn('identity_profile', h0)
        self.assertNotIn('preceding_private_messages', h0)
        self.assertLess(len(json.dumps(seen_histories[1], ensure_ascii=False)), 1024)


class DifyHttp500DeterministicErrorTests(unittest.TestCase):
    """3. Dify 1.18 HTTP 500 确定性错误分类、零重试、不触发熔断器与 F14 脱敏安全。"""

    def test_deterministic_http500_classification_zero_retry_closed_cb_and_f14_safety(self):
        canary = 'RAW_BODY_CANARY_98765'
        secret_key = 'app-SUPERSECRET999888'
        bearer_secret = 'Bearer tok-secret-xyz-999'

        cases = [
            (
                {'message': f'Workflow not published ({canary} {secret_key} {bearer_secret})'},
                'workflow_not_published',
                'workflow_unavailable',
                'Dify 工作流尚未发布',
            ),
            (
                {'code': 'internal_server_error', 'message': f'Workflow not initialized ({canary} {secret_key})'},
                'workflow_not_found',
                'workflow_unavailable',
                'Dify 工作流未初始化或不存在',
            ),
            (
                {'message': f'message_json must be less than 100000 characters ({canary} {bearer_secret})'},
                'payload_too_large',
                'upstream_http_error',
                '输入超出工作流字段长度上限',
            ),
        ]

        for body, expected_code, expected_cat, expected_hint in cases:
            with self.subTest(expected_code=expected_code):
                # (a) _extract_dify_http_error + _is_transient_transport_error 单元测试
                err_unit = _http_500(body)
                code, msg = _extract_dify_http_error(err_unit, secrets=(secret_key,))
                self.assertEqual(code, expected_code)
                self.assertNotIn(secret_key, msg)
                self.assertNotIn('tok-secret-xyz-999', msg)
                err_unit.dify_code = code
                err_unit.dify_message = msg
                self.assertFalse(_is_transient_transport_error(err_unit))

                # (b) DifyContextClient.parse 端到端：1 次尝试即失败（无 3x 重试），熔断器保持 closed/0 失败
                cb = DifyCircuitBreaker(failure_threshold=2, open_seconds=60.0)
                client = DifyContextClient(
                    'http://127.0.0.1:18080/v1',
                    api_key=secret_key,
                    circuit_breaker=cb,
                )
                calls = {'n': 0}

                class _FailingOpener:
                    def open(self, request, timeout=None):
                        calls['n'] += 1
                        raise _http_500(body)

                # 挂在实例 __dict__ 上会自动切到非 keepalive 路径，完整走 _request -> _extract_dify_http_error
                client._opener = lambda: _FailingOpener()
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    client.parse({'message_id': 'm-500', 'conversation_id': 'c-500', 'raw_text': 'hi'})

                exc = ctx.exception
                self.assertEqual(calls['n'], 1, 'Deterministic HTTP 500 must fail in 1 attempt without retry')
                self.assertEqual(len(getattr(exc, 'attempts', [])), 1)
                self.assertFalse(exc.attempts[0]['transient'])
                self.assertEqual(getattr(exc, 'dify_code', ''), expected_code)

                snap = cb.snapshot()
                self.assertEqual(snap['state'], 'closed')
                self.assertEqual(snap['consecutive_failures'], 0)

                # (c) _classify_batch_exception 发出静态中文提示，且严格遵守 F14 不回显原始正文与密钥
                http_status, dify_code, run_id, category, diag_tag = _classify_batch_exception(exc)
                self.assertEqual(http_status, 500)
                self.assertEqual(dify_code, expected_code)
                self.assertEqual(category, expected_cat)
                self.assertIn(expected_hint, diag_tag)
                combined = f'{http_status}|{dify_code}|{run_id}|{category}|{diag_tag}'
                self.assertNotIn(canary, combined)
                self.assertNotIn(secret_key, combined)
                self.assertNotIn('tok-secret-xyz-999', combined)
                self.assertNotIn('Workflow not', combined)
                self.assertNotIn('100000 characters', combined)


class ReplayRegistryExceptionIsolationTests(unittest.TestCase):
    """4. ReplayRegistry.handle (18185) 异常隔离：KeyError / TypeError / AttributeError -> 500 REPLAY_INTERNAL_ERROR + users 归零。"""

    def test_replay_registry_isolates_engine_exceptions_and_releases_users(self):
        exc_queue = [
            KeyError('secret_internal_key'),
            TypeError('secret_type_detail'),
            AttributeError('secret_attr_detail'),
        ]

        class _FakeOwner:
            def __init__(self):
                self._config_lock = threading.Lock()
                self._dify_clients = {'spot_bond': object()}
                self.llm_enabled = True
                self.workflow_revision = {'spot_bond': 1}
                self._workflow_cfg = {'spot_bond': {'timeout': 30}}

            def _own_identity_profile(self):
                return {}

        class _BoomEngine:
            def __init__(self):
                self.closed = False
                self.released = []

            def parse_message(self, payload):
                raise exc_queue.pop(0)

            def release_replay_session(self, domain, session_id):
                self.released.append((domain, session_id))

            def close(self):
                self.closed = True

        engine = _BoomEngine()
        registry = ReplayRegistry(_FakeOwner(), lambda: engine)
        status, started = registry.handle({'action': 'begin', 'domain': 'spot_bond'})
        self.assertEqual(status, 200)
        handle = started['handle']

        for idx, secret_marker in enumerate(('secret_internal_key', 'secret_type_detail', 'secret_attr_detail')):
            with self.subTest(case=idx, marker=secret_marker):
                code, body = registry.handle({
                    'action': 'turn',
                    'handle': handle,
                    'message': {'session_id': 's-18185', 'message_id': f'mid-{idx}', 'raw_text': 'hi'},
                })
                self.assertEqual(code, 500)
                self.assertEqual(body.get('error'), 'REPLAY_INTERNAL_ERROR')
                self.assertNotIn(secret_marker, json.dumps(body, ensure_ascii=False))
                self.assertEqual(registry.scopes[handle].users, 0)

        code_close, body_close = registry.handle({'action': 'close', 'handle': handle})
        self.assertEqual(code_close, 200)
        self.assertEqual(body_close, {'ok': True})
        self.assertNotIn(handle, registry.scopes)
        self.assertTrue(engine.closed)


class ConfiguredParserAndManagerCheckDifyTests(unittest.TestCase):
    """5. configured_parser 18185 fail-closed 提示 & manager.check_dify /parameters 未发布检测。"""

    def test_configured_parser_private_backend_without_replay_fails_closed_with_18185_hint(self):
        class _DummyPrivateGateway:
            private_test_backend = True
            supports_replay = False

            def call(self, method, path, timeout=3.0):
                return {}

        clean_env = {
            k: v for k, v in os.environ.items()
            if k not in (
                'MSG_TESTER_BATCH_DIFY_URL',
                'MSG_TESTER_MONEY_BATCH_DIFY_URL',
            )
        }
        with patch.dict(os.environ, clean_env, clear=True):
            for domain in ('spot_bond', MONEY_DOMAIN):
                with self.subTest(domain=domain):
                    with self.assertRaises(BatchError) as ctx:
                        configured_parser(tester_gateway=_DummyPrivateGateway(), domain=domain)
                    self.assertEqual(ctx.exception.status, 503)
                    self.assertIn('18185', str(ctx.exception))

    def test_manager_check_dify_detects_unpublished_workflow_via_parameters(self):
        class _FakePath:
            def is_file(self):
                return True

        def _make_fake_client_cls(*, params_published: bool):
            class _FakeLiveDify118Client:
                def __init__(self, base_url, api_key, *, workflow_name=None, timeout=12, ca_file=None):
                    self.base_url = base_url
                    self.key = api_key
                    self.workflow_name = workflow_name

                def probe_info(self):
                    return {'actual_workflow_name': self.workflow_name or '现券工作流', 'name_matched': True}

                def _request(self, route, data, content_type='application/json'):
                    if route == '/parameters':
                        if params_published:
                            return {'user_input_form': []}
                        exc = _http_500({'message': 'Workflow not published'}, url=self.base_url + route)
                        dify_code, dify_msg = _extract_dify_http_error(exc, secrets=(self.key,))
                        exc.dify_code = dify_code
                        exc.dify_message = dify_msg
                        raise exc
                    return {}

            return _FakeLiveDify118Client

        apps = [('receiver.spot', 'http://127.0.0.1:18080/v1', 'app-check-key-0001', '现券工作流', None)]

        # (a) /info 200 OK 但 /parameters 500 Workflow not published -> 退出码 1 + WorkflowNotPublished
        buf_fail = io.StringIO()
        with (
            patch.object(manager, 'env_file', return_value=_FakePath()),
            patch.object(manager, 'config', return_value={}),
            patch.object(manager, 'test_config', return_value={}),
            patch.object(manager, 'app_settings', side_effect=[apps, []]),
            patch('huaxia.msg_receiver_service.LiveDify118Client', _make_fake_client_cls(params_published=False)),
            contextlib.redirect_stdout(buf_fail),
        ):
            rc_fail = manager.check_dify()
        self.assertEqual(rc_fail, 1)
        self.assertIn('WorkflowNotPublished', buf_fail.getvalue())

        # (b) /info 200 OK 且 /parameters 200 OK -> 退出码 0 + info=ok
        buf_ok = io.StringIO()
        with (
            patch.object(manager, 'env_file', return_value=_FakePath()),
            patch.object(manager, 'config', return_value={}),
            patch.object(manager, 'test_config', return_value={}),
            patch.object(manager, 'app_settings', side_effect=[apps, []]),
            patch('huaxia.msg_receiver_service.LiveDify118Client', _make_fake_client_cls(params_published=True)),
            contextlib.redirect_stdout(buf_ok),
        ):
            rc_ok = manager.check_dify()
        self.assertEqual(rc_ok, 0)
        self.assertIn('info=ok', buf_ok.getvalue())


class DefaultBatchMaxWorkersTests(unittest.TestCase):
    """6. 未配置 BATCH_MAX_WORKERS 时默认并发工作线程数为 2。"""

    def test_default_batch_max_workers_is_two_when_env_unset(self):
        class _StubDifyClient(DifyContextClient):
            def __init__(self):
                super().__init__('http://127.0.0.1:18080/v1', api_key='app-workers-test-0001', circuit_breaker=False)

            def parse(self, payload, state=None, history=None, image_paths=None, master_data=None):
                sid = payload['conversation_id']
                return (
                    {
                        'message_id': payload['message_id'],
                        'conversation_id': sid,
                        'processing_status': 'ok',
                        'business_rows': [],
                        'message_intents': ['CHAT'],
                        'state': {'conversation_id': sid, 'inquiries': [], 'deals': [], 'quotes': []},
                    },
                    {'workflow_run_id': f"run-{payload['message_id']}", 'workflow_id': 'wf-w', 'used_llm': False},
                )

        items = [
            {
                'mid': f'm-{i}',
                'session': f'sess-{i}',
                'sender': '我方',
                'receiver': '对方',
                'our': '我方',
                'peer': '对方',
                'direction': 'sent',
                'time': '10:00:00',
                'text': f'早{i}',
                'seq': i,
                'sheet': 'S1',
                'row': i + 1,
                'tab': 0,
                'gold': [],
            }
            for i in range(1, 5)
        ]

        recorded_max_workers: list[int] = []
        real_tpe = ThreadPoolExecutor

        def _spy_tpe(*args, **kwargs):
            mw = kwargs.get('max_workers', args[0] if args else None)
            recorded_max_workers.append(mw)
            return real_tpe(*args, **kwargs)

        clean_env = {k: v for k, v in os.environ.items() if k != 'BATCH_MAX_WORKERS'}
        with patch.dict(os.environ, clean_env, clear=True), patch('huaxia.tester_batch.ThreadPoolExecutor', side_effect=_spy_tpe):
            job = BatchJob('raw', items, domain='spot_bond')
            parser = WorkflowParser(_StubDifyClient(), workflow_id='wf-w')
            job._run(parser, threading.Lock())

        self.assertEqual(job.phase, 'completed')
        self.assertEqual(job.finished, 4)
        self.assertEqual(job.failed, 0)
        self.assertEqual(recorded_max_workers, [2])


if __name__ == '__main__':
    unittest.main()
