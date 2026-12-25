"""18182 跑批测试平台 CR 审查全量修复回归测试（P0-F1~F4 + P1-F1/F2/F4/F5/F6/F7/F8）。

100% 纯离线、零外网依赖，覆盖全部后端引擎、导入导出、CORS 网关与前端 UI JS 逻辑。
"""
from __future__ import annotations

import http.client
import io
import json
import os
import shutil
import sqlite3
import subprocess
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import openpyxl

from huaxia import msg_tester_web as web
from huaxia.batch_engine.errors import BatchError, BatchProgramError, fuzzy_hit_matches_gold
from huaxia.batch_engine.job import BatchJob
from huaxia.batch_engine.parsers import LocalPureRuleBatchParser, ReceiverReplayParser
from huaxia.batch_engine.records import _workflow_records
from huaxia.batch_engine.service import BatchService
from huaxia.context_client import DifyRunError
from huaxia.corpus_io import rows_to_batch_messages
from huaxia.integrations import SourceAuthRegistry
from huaxia.money_fields import MONEY_DOMAIN
from huaxia.parser_router import ParserMasterRouter
from huaxia.tester_batch_export import export_batch
from huaxia.tester_batch_io import (
    FUZZY_DOMAIN,
    _money_parties,
    import_fuzzy_workbook,
    import_workbook,
    terminal_text_messages,
)
from huaxia.tester_replay import ReplayRegistry

ROOT = Path(__file__).resolve().parents[1]
NODE = shutil.which('node')


def _xlsx_bytes(header, rows) -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(list(header))
    for r in rows:
        ws.append(list(r))
        for cell in ws[ws.max_row]:
            if cell.data_type == 'f':
                cell.data_type = 's'
    buf = io.BytesIO()
    wb.save(buf)
    wb.close()
    return buf.getvalue()


def _make_item(mid: str, *, session: str = 's1', seq: int = 1, time_str: str = '2026-12-23T10:00:00+08:00', text: str = '测试', **extra) -> dict:
    item = {
        'mid': mid,
        'session': session,
        'seq': seq,
        'time': time_str,
        'text': text,
        'sender': '我方',
        'receiver': '对方',
        'our': '我方',
        'peer': '对方',
        'direction': 'sent',
        'sheet': 'S1',
        'row': seq + 1,
        'tab': 0,
        'gold': [],
    }
    item.update(extra)
    return item


# ---------------------------------------------------------------------------
# P0-F1: 严格区分程序/DB 错误 vs Dify 降级 vs 标注不一致
# ---------------------------------------------------------------------------
class P0F1ErrorSeparationTests(unittest.TestCase):
    def _make_registry(self, exc_factory):
        class _FakeOwner:
            def __init__(self):
                self._config_lock = threading.Lock()
                self._dify_clients = {'spot_bond': object()}
                self.llm_enabled = True
                self.workflow_revision = {'spot_bond': 1}
                self._workflow_cfg = {'spot_bond': {'timeout': 30}}

            def _own_identity_profile(self):
                return {}

        class _Engine:
            def parse_message(self, payload):
                raise exc_factory(payload)

            def release_replay_session(self, domain, sid):
                return None

            def close(self):
                return None

        reg = ReplayRegistry(_FakeOwner(), lambda: _Engine())
        code, started = reg.handle({'action': 'begin', 'domain': 'spot_bond'})
        self.assertEqual(code, 200)
        return reg, started['handle']

    def test_p0_f1_replay_registry_returns_500_internal_error_and_502_for_dify(self):
        internal_cases = [
            KeyError('secret_key_leak'),
            TypeError('secret_type_leak'),
            AttributeError('secret_attr_leak'),
            ZeroDivisionError('div_zero_leak'),
            sqlite3.OperationalError('db_locked_secret'),
            RuntimeError('unexpected_internal_runtime_bug'),
            IndexError('list_index_leak'),
        ]
        idx = [0]
        reg, handle = self._make_registry(lambda _p: internal_cases[idx[0]])
        try:
            for i, exc in enumerate(internal_cases):
                idx[0] = i
                code, body = reg.handle({
                    'action': 'turn',
                    'handle': handle,
                    'message': {'session_id': 's1', 'message_id': f'int-{i}', 'raw_text': 'hi'},
                })
                self.assertEqual(code, 500, type(exc).__name__)
                self.assertEqual(body.get('error'), 'REPLAY_INTERNAL_ERROR')
                self.assertNotIn('secret', json.dumps(body, ensure_ascii=False))
                self.assertNotIn('leak', json.dumps(body, ensure_ascii=False))
                self.assertEqual(reg.scopes[handle].users, 0)
        finally:
            reg.close()

        dify_cases = [
            DifyRunError('workflow_failed', run_id='run-1'),
            ConnectionResetError('conn reset'),
            TimeoutError('read timeout'),
            RuntimeError('DIFY_WORKFLOW_STATE_INCOMPLETE'),
        ]
        idx2 = [0]
        reg2, handle2 = self._make_registry(lambda _p: dify_cases[idx2[0]])
        try:
            for i, exc in enumerate(dify_cases):
                idx2[0] = i
                code, body = reg2.handle({
                    'action': 'turn',
                    'handle': handle2,
                    'message': {'session_id': 's2', 'message_id': f'dify-{i}', 'raw_text': 'hi'},
                })
                self.assertEqual(code, 502, type(exc).__name__)
                self.assertEqual(body.get('error'), 'REPLAY_FAILED')
                self.assertEqual(reg2.scopes[handle2].users, 0)
        finally:
            reg2.close()

    def test_p0_f1_replay_500_raises_batch_program_error_and_aborts_without_fallback(self):
        class _Gateway:
            def call(self, method, path, payload, *, timeout=30):
                action = payload.get('action')
                if action == 'begin':
                    return 200, {'handle': 'h-500', 'timeout': 10, 'wait_seconds': 30}
                if action == 'close':
                    return 200, {'ok': True}
                return 500, {'error': 'REPLAY_INTERNAL_ERROR', 'run_id': '', 'workflow_id': ''}

        parser = ReceiverReplayParser(_Gateway(), 'spot_bond')
        items = [_make_item('m1', seq=1), _make_item('m2', seq=2)]
        parser.begin(items)
        with self.assertRaises(BatchProgramError):
            parser({'session_id': 's1', 'message_id': 'job-m1', 'raw_text': 'hi'})

        job = BatchJob('raw', items, domain='spot_bond', allow_dify_fallback=True)
        job.start(lambda: ReceiverReplayParser(_Gateway(), 'spot_bond'), threading.Semaphore(1))
        self.assertTrue(job.finished_event.wait(5))
        self.assertEqual(job.phase, 'failed')
        self.assertFalse(job.degraded)
        self.assertIn('内部程序', job.error)

    def test_p0_f1_409_conflict_and_keyerror_typeerror_never_degrade_or_complete(self):
        # 1) 409 配置变更冲突：即使 allow_dify_fallback=True 也绝不降级，必须 failed
        class _Gateway409:
            def call(self, method, path, payload, *, timeout=30):
                if payload.get('action') == 'begin':
                    return 200, {'handle': 'h-409', 'timeout': 10, 'wait_seconds': 30}
                if payload.get('action') == 'close':
                    return 200, {'ok': True}
                return 409, {'error': 'REPLAY_WORKFLOW_CHANGED', 'run_id': 'r1', 'workflow_id': 'wf2'}

        items = [_make_item('m1', seq=1), _make_item('m2', seq=2)]
        job_409 = BatchJob('raw', items, domain='spot_bond', allow_dify_fallback=True)
        job_409.start(lambda: ReceiverReplayParser(_Gateway409(), 'spot_bond'), threading.Semaphore(1))
        self.assertTrue(job_409.finished_event.wait(5))
        self.assertEqual(job_409.phase, 'failed')
        self.assertFalse(job_409.degraded)
        self.assertIn('工作流版本', job_409.error)

        # 2) 单行抛出 KeyError / TypeError 必须置 fatal -> phase='failed'
        for exc_cls in (KeyError, TypeError):
            with self.subTest(exc=exc_cls.__name__):
                job = BatchJob('raw', [_make_item('m1'), _make_item('m2', seq=2)], domain='spot_bond')
                job.start(lambda c=exc_cls: (lambda _m: (_ for _ in ()).throw(c('boom'))), threading.Semaphore(1))
                self.assertTrue(job.finished_event.wait(5))
                self.assertEqual(job.phase, 'failed')

    def test_p0_f1_fuzzy_program_error_and_all_es_failed_mark_failed(self):
        fuzzy_items = [
            {'mid': f'm{i}', 'session': f'm{i}', 'seq': i, 'row': i + 1, 'tab': 0, 'sheet': 'S1',
             'text': f'券{i}', 'gold_text': '', 'sender': '', 'receiver': '', 'time': '', 'gold': []}
            for i in (1, 2)
        ]
        # (a) 模糊匹配程序异常（TypeError / KeyError / sqlite3.Error / BatchProgramError）直接置 failed
        for exc in (TypeError('bad'), KeyError('k'), sqlite3.OperationalError('db'), BatchProgramError('prog')):
            with self.subTest(exc=type(exc).__name__):
                job = BatchJob('raw', [dict(it) for it in fuzzy_items], domain=FUZZY_DOMAIN)
                job.start(lambda e=exc: (lambda _t: (_ for _ in ()).throw(e)), threading.Semaphore(1))
                self.assertTrue(job.finished_event.wait(5))
                self.assertEqual(job.phase, 'failed')

        # (b) ES 完全不可用导致整批全败（finished==0 and failed==total>0）必须标 failed 而非 completed
        job_es_down = BatchJob('raw', [dict(it) for it in fuzzy_items], domain=FUZZY_DOMAIN)
        job_es_down.start(
            lambda: (lambda _t: (_ for _ in ()).throw(BatchError(503, 'ES 不可用'))),
            threading.Semaphore(1),
        )
        self.assertTrue(job_es_down.finished_event.wait(5))
        self.assertEqual(job_es_down.phase, 'failed')
        self.assertEqual((job_es_down.finished, job_es_down.failed), (0, 2))
        self.assertIn('ES 不可用', job_es_down.error)

        # (c) 部分失败（1 成功 1 失败）仍正常 completed
        calls = [0]

        def _half_fail(_t):
            calls[0] += 1
            if calls[0] == 1:
                return {'matches': []}
            raise BatchError(503, 'ES 繁忙')

        job_partial = BatchJob('raw', [dict(it) for it in fuzzy_items], domain=FUZZY_DOMAIN)
        job_partial.start(lambda: _half_fail, threading.Semaphore(1))
        self.assertTrue(job_partial.finished_event.wait(5))
        self.assertEqual(job_partial.phase, 'completed')
        self.assertEqual((job_partial.finished, job_partial.failed), (1, 1))


# ---------------------------------------------------------------------------
# P0-F2: batch_engine/records.py 确认修订回执、市场后缀与 counts_as_deal
# ---------------------------------------------------------------------------
class P0F2WorkflowRecordsTests(unittest.TestCase):
    def test_p0_f2_confirmed_receipts_revisions_market_suffix_and_counts_as_deal(self):
        turn = {
            'domain': 'spot_bond',
            'message': {'message_id': 'm1', 'message_direction': 'received', 'raw_text': 'ok'},
            'business_rows': [
                {
                    'intent_category': '成交',
                    'bond_code': '240210.IB',
                    'bond_name': '24国开10',
                    'our_direction': 'bid',
                    'yield_pct': 2.15,
                    'counts_as_deal': False,
                },
            ],
            'engine_result': {
                'message_intents': ['DEAL_CONFIRM'],
                'message_analysis': {
                    'receipt_confirmations': [
                        {
                            'deal_id': 'D-UNCONFIRMED',
                            'status': 'pending',
                            'counts_as_deal': False,
                            'fields': {'bond_code': '240001', 'market': 'IB', 'yield_pct': 2.0, 'volume_wan': 1000},
                        },
                        {
                            'deal_id': 'D-CONF-RC',
                            'status': 'confirmed',
                            'counts_as_deal': False,
                            'version': 2,
                            'fields': {
                                'bond_code': '240215',
                                'market': 'IB',
                                'bond_name': '24国开15',
                                'our_direction': 'bid',
                                'yield_pct': 2.21,
                                'volume_wan': 3000,
                            },
                        },
                    ],
                    'deal_revisions': [
                        # 有 rev['fields'] 优先覆盖 state['deals']
                        {
                            'deal_id': 'D-REV-OK',
                            'status': 'confirmed',
                            'version': 3,
                            'fields': {
                                'bond_code': '110066',
                                'market': 'SH',
                                'bond_name': '99上海城建债',
                                'our_direction': 'ofr',
                                'yield_pct': 2.35,
                                'volume_wan': 2000,
                            },
                        },
                        # rev['fields'] 为空且 state['deals'] 无此单 -> 绝不生成全空幽灵行
                        {
                            'deal_id': 'D-GHOST',
                            'status': 'confirmed',
                            'version': 2,
                        },
                    ],
                },
                'state': {
                    'deals': [
                        {
                            'deal_id': 'D-REV-OK',
                            'version': 2,
                            'fields': {'bond_code': '110066', 'market': 'SH', 'volume_wan': 1000},
                        },
                    ],
                },
            },
        }
        records = _workflow_records(turn)
        by_did = {r.get('deal_id'): r for r in records if r.get('deal_id')}
        # 1) business_rows 的 counts_as_deal=False 完整透传
        biz_rec = next(r for r in records if not r.get('deal_id'))
        self.assertIs(biz_rec.get('counts_as_deal'), False)
        # 2) 未确认 receipt_confirmations 与空字段修订均被过滤
        self.assertNotIn('D-UNCONFIRMED', by_did)
        self.assertNotIn('D-GHOST', by_did)
        # 3) 确认回执与确认修订保留 .IB / .SH 市场后缀，own_qty=None，counts_as_deal=False
        self.assertEqual(by_did['D-CONF-RC']['code'], '240215.IB')
        self.assertIsNone(by_did['D-CONF-RC']['own_qty'])
        self.assertIs(by_did['D-CONF-RC']['counts_as_deal'], False)
        self.assertEqual(by_did['D-CONF-RC']['deal_volume_wan'], 3000)

        self.assertEqual(by_did['D-REV-OK']['code'], '110066.SH')
        self.assertEqual(by_did['D-REV-OK']['deal_volume_wan'], 2000)
        self.assertIsNone(by_did['D-REV-OK']['own_qty'])
        self.assertIs(by_did['D-REV-OK']['counts_as_deal'], False)


# ---------------------------------------------------------------------------
# P0-F3: LocalPureRuleBatchParser 隔离参数与初始化异常防线程泄漏
# ---------------------------------------------------------------------------
class P0F3LocalPureRuleIsolationTests(unittest.TestCase):
    def test_p0_f3_hub_isolation_params_and_close_on_init_failure(self):
        captured_kwargs = {}
        closed = []

        class _SpyHub:
            def __init__(self, **kwargs):
                captured_kwargs.update(kwargs)

            def update_own_identity(self, prof):
                raise RuntimeError('simulated identity init failure')

            def close(self):
                closed.append(True)

        with patch('huaxia.msg_receiver_service.SessionEngineHub', _SpyHub):
            with self.assertRaisesRegex(RuntimeError, 'simulated identity init failure'):
                LocalPureRuleBatchParser('spot_bond', identity_profile={'canonical_name': '华夏理财'})

        self.assertEqual(captured_kwargs['kafka_bootstrap_servers'], '')
        self.assertEqual(captured_kwargs['max_sessions'], 50_000)
        self.assertEqual(captured_kwargs['max_turns_per_session'], 8)
        self.assertEqual(captured_kwargs['max_workers'], 1)
        self.assertEqual(captured_kwargs['spot_engine_driver'], 'dsl')
        self.assertEqual(captured_kwargs['repo_engine_driver'], 'dsl')
        self.assertIsInstance(captured_kwargs['source_auth'], SourceAuthRegistry)
        self.assertIsInstance(captured_kwargs['parser_router'], ParserMasterRouter)
        self.assertEqual(closed, [True], '初始化异常时必须关闭已创建的 SessionEngineHub')


# ---------------------------------------------------------------------------
# P0-F4: _run 退出与 rerun 竞态 + 前端 loadTaskList & panelToken 守卫
# ---------------------------------------------------------------------------
class P0F4RerunRaceAndFrontendGuardTests(unittest.TestCase):
    def test_p0_f4_rerun_rejects_during_cleanup_and_restores_flags(self):
        items = [_make_item('m1')]
        job = BatchJob('raw', items, domain='spot_bond', halt_session_on_error=False)
        # 模拟 _run 已置 phase='completed' 但尚未执行 finally 中的 finished_event.set()
        job.phase = 'completed'
        job.receiver_replay = True
        job.halt_session_on_error = True
        self.assertFalse(job.finished_event.is_set())
        with self.assertRaises(BatchError) as ctx:
            job.reset_for_rerun()
        self.assertEqual(ctx.exception.status, 409)
        self.assertIn('正在清理资源', str(ctx.exception))

        # 清理完成后允许 reset_for_rerun，并还原初始 halt_session_on_error 与 receiver_replay=False
        job.finished_event.set()
        job.reset_for_rerun()
        self.assertEqual(job.phase, 'ready')
        self.assertFalse(job.halt_session_on_error)
        self.assertFalse(job.receiver_replay)
        self.assertFalse(job.finished_event.is_set())

    def test_p0_f4_run_finally_only_clears_matching_fuzzy_and_sets_own_event(self):
        items = [_make_item('m1')]
        job = BatchJob('raw', items, domain='spot_bond')
        old_fuzzy = Mock()
        new_fuzzy = Mock()
        old_event = job.finished_event
        new_event = threading.Event()

        class _Parser:
            _owns_fuzzy_service = True
            fuzzy_service = old_fuzzy

            def __call__(self, _msg):
                # 模拟并发边界：运行期间若外部字段指向新对象，旧 finally 不可误清
                job.fuzzy_service = new_fuzzy
                job.finished_event = new_event
                return [], 'r1'

            def close(self):
                return None

        job.fuzzy_service = old_fuzzy
        job._run(_Parser(), threading.Semaphore(1), already_acquired=True)
        self.assertTrue(old_event.is_set())
        self.assertFalse(new_event.is_set())
        self.assertIs(job.fuzzy_service, new_fuzzy)

    def test_p0_f4_frontend_fixed_fetchTaskList_and_panelToken_guards(self):
        html = (ROOT / 'huaxia' / 'tester_batch_ui.html').read_text(encoding='utf-8')
        self.assertNotIn('loadTaskList(', html)
        self.assertIn('fetchTaskList({ silent: true });', html)
        self.assertIn('let panelToken = 0, actionController = null;', html)
        self.assertIn('if (token !== panelToken || (!creating && task?.id !== id)) return;', html)
        self.assertIn('if (token !== panelToken || task?.id !== id) return;', html)
        # leave() 与 resetForNewTask() 均自增 panelToken、中止 actionController 并归零 busy
        reset_block = html[html.index('function resetForNewTask('):html.index('function openTask(')]
        leave_block = html[html.index('function leave()'):html.index('return {domain:normalized')]
        for blk in (reset_block, leave_block):
            self.assertIn('++panelToken;', blk)
            self.assertIn('actionController?.abort();', blk)
            self.assertIn('busy = false;', blk)


# ---------------------------------------------------------------------------
# P1-F1 & P1-F2: 降级会话预热 O(1) 缓存 + 局部降级 phase 与 partial_degraded
# ---------------------------------------------------------------------------
class P1F1AndP1F2FallbackPerformanceAndStateTests(unittest.TestCase):
    def test_p1_f1_is_session_warmed_and_cached_session_index(self):
        items = [
            _make_item('m1', session='sA', seq=1, text='a1'),
            _make_item('m2', session='sB', seq=1, text='b1'),
            _make_item('m3', session='sA', seq=2, text='a2'),
            _make_item('m4', session='sA', seq=3, text='a3'),
        ]
        job = BatchJob('raw', items, domain='spot_bond')
        job.rows['m1']['state'] = 'done'
        job.rows['m2']['state'] = 'done'
        job.rows['m3']['state'] = 'done'

        class _FakeFallback:
            def __init__(self):
                self.warmed = set()
                self.warmup_calls = []

            def is_session_warmed(self, sid):
                return sid in self.warmed

            def build_payload(self, jid, it):
                return {'session_id': it['session'], 'message_id': f'{jid}-{it["mid"]}', 'raw_text': it['text']}

            def warmup_session(self, sid, prior):
                self.warmed.add(sid)
                self.warmup_calls.append((sid, [p['raw_text'] for p in prior]))

        fb = _FakeFallback()
        job._ensure_fallback_session_warmed(fb, 'sA', 4)
        self.assertEqual(fb.warmup_calls, [('sA', ['a1', 'a2'])])
        # 第二次调用命中 is_session_warmed 快速路径，不再扫描或重复预热
        job._ensure_fallback_session_warmed(fb, 'sA', 4)
        self.assertEqual(len(fb.warmup_calls), 1)
        self.assertIsNotNone(job._session_items_cache)

    def test_p1_f2_partial_degraded_keeps_degraded_running_and_preserves_dify_engine(self):
        items = [
            _make_item('m1', session='s1', seq=1, text='s1-1'),
            _make_item('m2', session='s1', seq=2, text='s1-2'),
            _make_item('m3', session='s2', seq=1, text='s2-1'),
        ]
        job = BatchJob('raw', items, domain='spot_bond', allow_dify_fallback=True)
        job.phase = 'degraded_running'
        job.degraded = True
        job._degraded_sessions.add('s1')
        job.rows['m1']['state'] = 'done'
        job.rows['m2']['state'] = 'pending'  # s1 仍有未完结消息
        job.rows['m3']['state'] = 'done'

        # s2 单条 Dify 成功，但 s1 仍有未完结降级消息 -> phase 保持 degraded_running
        job._record_dify_turn_success(is_probe=False)
        self.assertEqual(job.phase, 'degraded_running')

        # s1 全部完结后，另一会话 Dify 成功 -> phase 恢复为 running
        job.rows['m2']['state'] = 'done'
        job._record_dify_turn_success(is_probe=False)
        self.assertEqual(job.phase, 'running')

        # 结束态：单会话 1/2 条降级（非全部降级）-> engine 保持 dify，partial_degraded=True
        single_sess_items = [_make_item('m1', session='s1', seq=1), _make_item('m2', session='s1', seq=2)]
        job2 = BatchJob('raw', single_sess_items, domain='spot_bond', allow_dify_fallback=True)
        turn_no = [0]

        class _PartialReplay(ReceiverReplayParser):
            def begin(self, _items):
                self.handle = 'h-partial'
                self.last_messages = {'s1': 'm2'}

            def close(self):
                return None

            def __call__(self, payload):
                turn_no[0] += 1
                if turn_no[0] == 1:
                    self.local.turn = {'domain': 'spot_bond', 'workflow_id': 'wf-1', 'workflow_run_id': 'run-1', 'used_llm': True}
                    return [], 'run-1'
                raise DifyRunError('workflow_failed', run_id='run-2')

        class _StubFb:
            def __init__(self, *a, **kw):
                self.turn = {'domain': 'spot_bond', 'degraded_to_rules': True, 'used_llm': False, 'workflow_id': 'local-pure-rules'}

            def is_session_warmed(self, _sid):
                return True

            def build_payload(self, jid, it):
                return {'session_id': it['session'], 'message_id': f'{jid}-{it["mid"]}', 'raw_text': it['text']}

            def warmup_session(self, _sid, _prior):
                return None

            def __call__(self, _payload):
                return [], ''

            def close(self):
                return None

        with patch('huaxia.tester_batch.LocalPureRuleBatchParser', _StubFb):
            job2.start(lambda: _PartialReplay(None, 'spot_bond'), threading.Semaphore(1))
            self.assertTrue(job2.finished_event.wait(5))

        snap = job2.snapshot()
        self.assertEqual(snap['phase'], 'completed')
        self.assertTrue(snap['degraded'])
        self.assertTrue(snap['partial_degraded'])
        self.assertEqual(snap['engine'], 'dify')
        self.assertEqual(snap['degraded_rows'], 1)
        self.assertTrue(job2.list_summary()['partial_degraded'])

        # 结束态：全部已执行行均为降级（2/2）-> engine 置为 dsl_fallback，partial_degraded=False
        full_deg_items = [_make_item('m1', session='s1', seq=1), _make_item('m2', session='s1', seq=2)]
        job3 = BatchJob('raw', full_deg_items, domain='spot_bond', allow_dify_fallback=True)

        class _AlwaysFailReplay(ReceiverReplayParser):
            def begin(self, _items):
                self.handle = 'h-full-deg'
                self.last_messages = {'s1': 'm2'}

            def close(self):
                return None

            def __call__(self, _payload):
                raise DifyRunError('workflow_failed', run_id='run-x')

        with patch('huaxia.tester_batch.LocalPureRuleBatchParser', _StubFb):
            job3.start(lambda: _AlwaysFailReplay(None, 'spot_bond'), threading.Semaphore(1))
            self.assertTrue(job3.finished_event.wait(5))

        snap3 = job3.snapshot()
        self.assertEqual(snap3['phase'], 'completed')
        self.assertTrue(snap3['degraded'])
        self.assertFalse(snap3['partial_degraded'])
        self.assertEqual(snap3['engine'], 'dsl_fallback')
        self.assertEqual(snap3['degraded_rows'], 2)


# ---------------------------------------------------------------------------
# P1-F4: 双模板三处缺口（7/8/9 列 terminal_text_messages、our_org 导出/展示、资金 _money_parties）
# ---------------------------------------------------------------------------
class P1F4DualTemplateGapTests(unittest.TestCase):
    def test_p1_f4_terminal_text_messages_7_and_9_cols_and_corpus_io(self):
        header_7 = ['角色', '姓名', '机构', '对方姓名', '对方机构', '消息时间', '消息内容']
        row_7 = ['发送', '交易员甲', '自营机构A', '对手乙', '国泰君安', '2026-12-23 10:00:00', '240210.IB 2.15 bid']
        msgs_7 = terminal_text_messages([row_7], header=header_7)
        self.assertEqual(len(msgs_7), 1)
        self.assertEqual(msgs_7[0]['our_institution'], '自营机构A')
        self.assertEqual(msgs_7[0]['our_party'], '交易员甲')
        self.assertEqual(msgs_7[0]['counterparty_institution'], '国泰君安')

        header_9 = ['角色', '姓名', '机构', '对方用户类型', '对方姓名', '备注名', '对方机构', '消息时间', '消息内容']
        row_9 = ['接收', '交易员丙', '自营机构B', '外部', '对手丁', '丁总', '招商银行', '2026-12-23 10:01:00', 'done']
        msgs_9 = rows_to_batch_messages([header_9, row_9])
        self.assertEqual(len(msgs_9), 1)
        self.assertEqual(msgs_9[0]['role'], 'received')
        self.assertEqual(msgs_9[0]['our_institution'], '自营机构B')
        self.assertEqual(msgs_9[0]['counterparty_remark'], '丁总')

    def test_p1_f4_export_includes_our_org_and_ui_displays_it(self):
        header_7 = ('角色', '姓名', '机构', '对方姓名', '对方机构', '消息时间', '消息内容')
        raw = _xlsx_bytes(header_7, [('发送', '交易员甲', '测试自营机构X', '对手乙', '中信证券', '2026-12-23 10:00:00', '早')])
        _, items = import_workbook('org7.xlsx', raw, mode='raw')
        job = BatchJob('raw', items, domain='spot_bond')
        job.phase = 'completed'
        job.rows['m1'].update(state='done', seconds=0.05)
        job.details['m1'] = [{'actual': {'意图': '行情'}}]
        exported = export_batch(job.export_snapshot())
        ws = openpyxl.load_workbook(io.BytesIO(exported)).active
        headers = [c.value for c in ws[1]]
        self.assertIn('本方机构', headers)
        self.assertEqual(ws.cell(2, headers.index('本方机构') + 1).value, '测试自营机构X')

        html = (ROOT / 'huaxia' / 'tester_batch_ui.html').read_text(encoding='utf-8')
        self.assertIn("['本方机构',row.our_org]", html)

    def test_p1_f4_money_parties_uses_institution_tier(self):
        prof = {
            'canonical_name': '华夏理财',
            'org_aliases': ['华夏理财', '华理'],
            'own_traders': [],
            'external_lookalikes': ['华夏银行'],
        }
        s1, r1, d1 = _money_parties(
            {'sender': '未登记甲', 'receiver': '未登记乙', 'sender_org': '华夏理财', 'receiver_org': '招商银行'},
            None, 0, 2, identity_profile=prof,
        )
        self.assertEqual((s1, r1, d1), ('未登记甲', '未登记乙', 'sent'))

        s2, r2, d2 = _money_parties(
            {'sender': '未登记乙', 'receiver': '未登记甲', 'sender_org': '招商银行', 'receiver_org': '华理'},
            None, 0, 3, identity_profile=prof,
        )
        self.assertEqual((s2, r2, d2), ('未登记乙', '未登记甲', 'received'))

        with self.assertRaises(ValueError):
            _money_parties(
                {'sender': '甲', 'receiver': '乙', 'sender_org': '华夏理财', 'receiver_org': '华理'},
                None, 0, 4, identity_profile=prof,
            )


# ---------------------------------------------------------------------------
# P1-F5: 消息时间正序全路径统一（旧五列带标注、attach、分页与前端 1970 倒挂修复）
# ---------------------------------------------------------------------------
class P1F5ChronologicalUnifiedTests(unittest.TestCase):
    def test_p1_f5_legacy_five_gold_sorts_chronologically_and_paginated_snapshot_aligns_time_only(self):
        header = (
            '发送方', '接收方', '序号', '消息时间', '消息内容',
            '意图', '证券代码', '证券简称', '本方方向', '本方价格', '本方数量',
            '市场bid', '市场bid量', '市场ofr', '市场ofr量', '成交价', '清算日期', '对手方',
        )
        rows = [
            ('我方', '对方', 1, '2026-12-23 10:05:00', 'LATE', '询价', '240210.IB') + (None,) * 11,
            ('我方', '对方', 2, '2026-12-23 09:58:00', 'EARLY', '询价', '240210.IB') + (None,) * 11,
            ('对方', '我方', 3, '2026-12-23 10:01:00', 'MID', '询价', '240210.IB') + (None,) * 11,
        ]
        mode, items = import_workbook('gold5.xlsx', _xlsx_bytes(header, rows), mode='gold')
        self.assertEqual(mode, 'gold')
        self.assertEqual([it['text'] for it in items], ['EARLY', 'MID', 'LATE'])
        self.assertEqual([it['source_order'] for it in items], [1, 2, 3])

        # 服务端分页 snapshot(page=1) 对纯时分秒行与带日期行对齐，不产生 1970 倒挂
        mixed_items = [
            _make_item('m1', seq=1, time_str='2026-12-23T10:05:00+08:00', text='LATE', source_order=1),
            _make_item('m2', seq=2, time_str='10:01:00', text='MID-TIME-ONLY', source_order=2),
            _make_item('m3', seq=3, time_str='2026-12-23T09:58:00+08:00', text='EARLY', source_order=3),
        ]
        job = BatchJob('raw', mixed_items, domain='spot_bond')
        page_snap = job.snapshot(page=1, page_size=10, filter='all')
        self.assertEqual([r['text'] for r in page_snap['rows']], ['EARLY', 'MID-TIME-ONLY', 'LATE'])

    @unittest.skipUnless(NODE, 'requires node')
    def test_p1_f5_frontend_parseRowTimeMs_aligns_time_only_without_1970_inversion(self):
        html = (ROOT / 'huaxia' / 'tester_batch_ui.html').read_text(encoding='utf-8')
        idx_start = html.index('    const rowIndex = {')
        idx_end = html.index('    let busy = false', idx_start)
        fn_start = html.index('    function group(row) {')
        fn_end = html.index('    function rowMeta(row) {', fn_start)
        js = html[idx_start:idx_end] + '\n' + html[fn_start:fn_end]
        script = f"""
import assert from 'node:assert/strict';
const rows = new Map();
let task = {{ phase: 'completed', domain: 'spot_bond' }}, filter = 'all', current = null;
let keys = [], activeKey = null;
const filterButtons = ['all','matched','fail','bank','remaining','unlabeled','unparsed'].map(f => ({{
  dataset: {{ filter: f }}, setAttribute() {{}}
}}));
const $ = id => id === 'filters' ? {{ children: filterButtons }} : {{ textContent: '' }};
{js}
const sample = [
  {{ key: 'm1', time: '2026-12-23T10:05:00+08:00', state: 'done', verdict: 'pass', source_order: 1 }},
  {{ key: 'm2', time: '10:01:00', state: 'done', verdict: 'unlabeled', source_order: 2 }},
  {{ key: 'm3', time: '2026-12-23T09:58:00+08:00', state: 'done', verdict: 'pass', source_order: 3 }},
];
for (const r of sample) rows.set(r.key, r);
indexRows({{ reset: true, rows: sample }});
assert.deepEqual(keys, ['m3', 'm2', 'm1']);
"""
        proc = subprocess.run([NODE, '--input-type=module'], input=script, text=True, capture_output=True, timeout=15)
        self.assertEqual(proc.returncode, 0, proc.stderr)


# ---------------------------------------------------------------------------
# P1-F6: 标注对比表 pending / empty / 意图 不再误标绿色「一致」
# ---------------------------------------------------------------------------
class P1F6FieldVerdictTupleTests(unittest.TestCase):
    @unittest.skipUnless(NODE, 'requires node')
    def test_p1_f6_fieldVerdictTuple_handles_pending_empty_and_intent_mismatch(self):
        html = (ROOT / 'huaxia' / 'tester_batch_ui.html').read_text(encoding='utf-8')
        start = html.index('    const moneyRateFields =')
        end = html.index('    function compareTable(', start)
        snippet = html[start:end]
        script = f"""
import assert from 'node:assert/strict';
const verdicts = {{pass:['一致','good'], fail:['不一致','bad'], unlabeled:['未标注','warn'], unparsed:['未解析','warn'], excluded:['不计分','']}};
const present = v => v != null && String(v).trim() !== '';
let money = false;
{snippet}
// 1) pending -> ['待核对', '']
assert.deepEqual(fieldVerdictTuple({{status:'pending', gold:{{'本方价格':'2.15'}}, actual:{{}}}}, '本方价格', false), ['待核对', '']);
// 2) empty -> ['不计分', '']
assert.deepEqual(fieldVerdictTuple({{status:'empty', gold:{{'意图':'行情'}}, actual:{{}}}}, '意图', false), ['不计分', '']);
// 3) 意图不等（预期=行情，实测=询价）-> 绝不标绿色一致
assert.deepEqual(fieldVerdictTuple({{status:'passed', gold:{{'意图':'行情'}}, actual:{{'意图':'询价'}}}}, '意图', false), ['不一致(不计分)', 'diff']);
// 4) 意图实测为空 -> 不一致(不计分)
assert.deepEqual(fieldVerdictTuple({{status:'passed', gold:{{'意图':'行情'}}, actual:{{}}}}, '意图', false), ['不一致(不计分)', 'diff']);
// 5) 意图相等 -> 中性灰 ['一致', '']（兼容既有 Playwright 断言，且不含绿色 good）
assert.deepEqual(fieldVerdictTuple({{status:'passed', gold:{{'意图':'询价'}}, actual:{{'意图':'询价'}}}}, '意图', false), ['一致', '']);
// 6) 资金意图同义归一（市场行情 == 行情）
money = true;
assert.deepEqual(fieldVerdictTuple({{status:'passed', gold:{{'意图':'市场行情'}}, actual:{{'意图':'行情'}}}}, '意图', false), ['一致', '']);
// 7) 正常计分字段一致仍返回绿色 ['一致', 'good']
assert.deepEqual(fieldVerdictTuple({{status:'passed', gold:{{'本方价格':'2.15'}}, actual:{{'本方价格':'2.15'}}}}, '本方价格', false), ['一致', 'good']);
"""
        proc = subprocess.run([NODE, '--input-type=module'], input=script, text=True, capture_output=True, timeout=15)
        self.assertEqual(proc.returncode, 0, proc.stderr)


# ---------------------------------------------------------------------------
# P1-F7: 模糊匹配跑批判分边界与补标保持源序
# ---------------------------------------------------------------------------
class P1F7FuzzyScoringAndAttachTests(unittest.TestCase):
    def test_p1_f7_fuzzy_hit_matches_gold_boundaries(self):
        # 1) 空白归一 & 去内部空白
        self.assertTrue(fuzzy_hit_matches_gold([{'short_name': '中信证券'}], '中信  证券'))
        self.assertTrue(fuzzy_hit_matches_gold([{'short_name': '中信 证券'}], '中信证券'))
        # 2) 顿号与换行多标注分隔
        self.assertTrue(fuzzy_hit_matches_gold([{'short_name': '99上海城建债'}], '浦发转债、99上海城建债'))
        self.assertTrue(fuzzy_hit_matches_gold([{'short_name': '99上海城建债'}], '浦发转债\n99上海城建债'))
        # 3) 标注含 .IB/.SH/.SZ/.BJ 时对称去后缀比对
        self.assertTrue(fuzzy_hit_matches_gold([{'code': '110066'}], '110066.IB'))
        self.assertTrue(fuzzy_hit_matches_gold([{'code': '110066'}], '110066.SH'))
        self.assertTrue(fuzzy_hit_matches_gold([{'code': '110066'}], '110066.SZ'))
        self.assertTrue(fuzzy_hit_matches_gold([{'code': '110066'}], '110066.BJ'))
        # 4) 命中原词 m.get('text') 纳入候选
        self.assertTrue(fuzzy_hit_matches_gold([{'full_name': '招商银行股份有限公司', 'text': '招行'}], '招行'))

    def test_p1_f7_fuzzy_attach_preserves_source_order(self):
        raw_xlsx = _xlsx_bytes(('输入文本',), [('A',), ('B',), ('C',)])
        gold_xlsx = _xlsx_bytes(('输入文本', '匹配结果'), [('C', '命中C'), ('A', '命中A')])
        _, items = import_fuzzy_workbook('raw.xlsx', raw_xlsx, mode='raw')
        _, labels = import_fuzzy_workbook('gold.xlsx', gold_xlsx, mode='gold')
        job = BatchJob('raw', items, domain=FUZZY_DOMAIN)
        job.phase = 'completed'
        for idx, letter in enumerate(('A', 'B', 'C'), 1):
            k = f'm{idx}'
            job.rows[k].update(state='done', seconds=0.01, matched_text=f'命中{letter}', match_count=1)
            job.results[k] = [{'short_name': f'命中{letter}'}]
        attached = job.attach(labels)
        self.assertEqual([r['text'] for r in attached['rows']], ['A', 'B', 'C'])
        self.assertEqual([r['verdict'] for r in attached['rows']], ['pass', 'unlabeled', 'pass'])


# ---------------------------------------------------------------------------
# P1-F8: Excel 导出防公式注入（quotePrefix="1"）+ msg_tester_web 可配置 CORS/OPTIONS
# ---------------------------------------------------------------------------
class P1F8ExportFormulaDefenseAndCorsTests(unittest.TestCase):
    def test_p1_f8_export_quote_prefix_protects_formula_cells_without_mutating_text(self):
        # 1) 模糊匹配导出
        fuzzy_items = [
            {'mid': f'm{i}', 'session': f'm{i}', 'seq': i, 'row': i + 1, 'tab': 0, 'sheet': 'S1',
             'text': txt, 'gold_text': '', 'sender': '', 'receiver': '', 'time': '', 'gold': []}
            for i, txt in enumerate(('=SUM(A1:A2)', '@cmd|calc', '+1+1', '-cmd|x', '\t=1', '--/5000', '-12.5', '正常文本'), 1)
        ]
        fjob = BatchJob('raw', fuzzy_items, domain=FUZZY_DOMAIN)
        fjob.phase = 'completed'
        for it in fuzzy_items:
            fjob.rows[it['mid']].update(state='done', matched_text=it['text'], match_count=1)
        f_ws = openpyxl.load_workbook(io.BytesIO(export_batch(fjob.export_snapshot()))).active
        for r_idx, (txt, expect_qp) in enumerate((
            ('=SUM(A1:A2)', True),
            ('@cmd|calc', True),
            ('+1+1', True),
            ('-cmd|x', True),
            ('\t=1', True),
            ('--/5000', False),
            ('-12.5', False),
            ('正常文本', False),
        ), 2):
            c = f_ws.cell(r_idx, 1)
            self.assertEqual(c.data_type, 's')
            self.assertEqual(c.value, txt)
            self.assertEqual(bool(c.quotePrefix), expect_qp, (txt, c.quotePrefix))

        # 2) 现券导出（含公式消息内容、非公式盘口 --/5000）
        spot_items = [
            _make_item('m1', seq=1, text='=HYPERLINK("http://evil")'),
            _make_item('m2', seq=2, text='--*/1000*+4000*'),
        ]
        sjob = BatchJob('raw', spot_items, domain='spot_bond')
        sjob.phase = 'completed'
        for k in ('m1', 'm2'):
            sjob.rows[k].update(state='done', seconds=0.01)
            sjob.details[k] = [{'actual': {'意图': '行情'}}]
        s_ws = openpyxl.load_workbook(io.BytesIO(export_batch(sjob.export_snapshot()))).active
        s_headers = [c.value for c in s_ws[1]]
        text_col = s_headers.index('消息内容') + 1
        c1 = s_ws.cell(2, text_col)
        c2 = s_ws.cell(3, text_col)
        self.assertEqual(c1.value, '=HYPERLINK("http://evil")')
        self.assertTrue(c1.quotePrefix)
        self.assertEqual(c2.value, '--*/1000*+4000*')
        self.assertFalse(c2.quotePrefix)

    def test_p1_f8_tester_web_configurable_cors_and_options(self):
        svc = BatchService(parser_factory=lambda: (lambda _m: ([], 'r1')), domain='spot_bond')
        raw = _xlsx_bytes(('发送方', '接收方', '序号', '消息时间', '消息内容'), [('我方', '对方', 1, '2026-12-23 10:00:00', 'hi')])
        snap = svc.load('cors.xlsx', raw, mode='raw')
        svc.start(snap['id'])
        self.assertTrue(svc.get(snap['id']).finished_event.wait(5))

        gateway = web.ReceiverGatewayClient('http://127.0.0.1:1')
        handler = web.make_tester_handler(gateway, web.MockDownstreamStore(), {}, preset_catalog=[], batch_service=svc)
        server = web.TesterWebHTTPServer(('127.0.0.1', 0), handler)
        thread = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01}, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.shutdown)

        def req(method: str, path: str, origin: str | None = None):
            conn = http.client.HTTPConnection(*server.server_address, timeout=5)
            try:
                hdrs = {'Origin': origin} if origin is not None else {}
                conn.request(method, path, headers=hdrs)
                resp = conn.getresponse()
                resp.read()
                return resp.status, {k.lower(): v for k, v in resp.getheaders()}
            finally:
                conn.close()

        # 1) 未配置环境变量时 fail-closed，不返回 Access-Control-Allow-Origin
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop('MSG_TESTER_CORS_ORIGINS', None)
            st, hdrs = req('OPTIONS', '/api/batch/tasks', 'https://allowed.internal:8443')
            self.assertEqual(st, 204)
            self.assertNotIn('access-control-allow-origin', hdrs)

        # 2) 配置白名单后，命中来源在 OPTIONS / GET / export.xlsx 均返回完整 CORS 与 Expose-Headers
        with patch.dict(os.environ, {'MSG_TESTER_CORS_ORIGINS': 'https://allowed.internal:8443, http://ui.local:3000'}):
            st_opt, h_opt = req('OPTIONS', '/api/batch/tasks', 'https://allowed.internal:8443')
            self.assertEqual(st_opt, 204)
            self.assertEqual(h_opt.get('access-control-allow-origin'), 'https://allowed.internal:8443')
            self.assertIn('OPTIONS', h_opt.get('access-control-allow-methods', ''))
            self.assertIn('X-Batch-Version', h_opt.get('access-control-expose-headers', ''))
            self.assertIn('X-Request-ID', h_opt.get('access-control-expose-headers', ''))
            self.assertEqual(h_opt.get('vary'), 'Origin')

            st_exp, h_exp = req('GET', f"/api/batch/{snap['id']}/export.xlsx", 'http://ui.local:3000')
            self.assertEqual(st_exp, 200)
            self.assertEqual(h_exp.get('access-control-allow-origin'), 'http://ui.local:3000')
            self.assertIn('X-Batch-Version', h_exp.get('access-control-expose-headers', ''))
            self.assertIn('X-Request-ID', h_exp.get('access-control-expose-headers', ''))

            # 非白名单外部站点被拒绝回显
            st_evil, h_evil = req('GET', '/api/batch/tasks', 'https://evil.attacker.com')
            self.assertEqual(st_evil, 200)
            self.assertNotIn('access-control-allow-origin', h_evil)


if __name__ == '__main__':
    unittest.main()
