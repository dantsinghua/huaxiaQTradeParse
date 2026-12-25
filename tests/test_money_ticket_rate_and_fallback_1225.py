"""资金单笔起量(方向解耦+优先识别)、少量丢价修复及跑批会话级 Dify 降级/冷却恢复回归测试。

全部案例均取材自真实日常资金交易台话术（含生产批跑截图复现案例）：
1. 带方向与无方向多行单笔起量报价（图 2 / 图 3 / 早！/ 出：/ 起量 / 起步 / 中文金额 / 无单位起量）
2. 质性修饰词不污染利率（图 4「早安 出宽松7d少量 1.53」及有量/小量/大量/余量/放量/限量）
3. 早盘顿号/换行/还出播报与单行起量（保留原单行改量逻辑，不误设 independent_offer）
4. 反向边界：同消息一借一出、真实「量 5000」、总量+起量并存、无方向报价后次轮「借7d 5000万」不冲突
5. 跑批会话级 Dify 降级隔离、连续故障冷却 + 单探针自动恢复 + 冷却期会话防脑裂、18185 安全诊断透传
6. Playwright 端到端 UI 展示验收（对方报价同时渲染利率与单笔≥阈值标签）
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
import unittest
import unittest.mock
from pathlib import Path
from urllib.parse import quote, urlencode

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia import context_engine, repo_rules, source_evidence
from huaxia.context_client import DifyRunError
from huaxia.money_fields import MONEY_DOMAIN
from huaxia.quote_conditions import _qc_tiers
from huaxia.tester_batch import (
    BatchJob,
    LocalPureRuleBatchParser,
    ReceiverReplayParser,
)
from huaxia.tester_replay import ReplayRegistry, ReplayScope

try:
    from playwright.sync_api import expect, sync_playwright
except Exception:  # pragma: no cover
    sync_playwright = None
    expect = None


def _parse_money_turns(turns: list[dict], session_id: str = 's-ticket-1225') -> list[dict]:
    parser = LocalPureRuleBatchParser(MONEY_DOMAIN)
    outputs = []
    for idx, t in enumerate(turns, 1):
        direction = t.get('direction', 'received')
        sender = t.get('sender_name', '鹏华基金001' if direction == 'received' else '交易员B')
        sender_org = t.get('sender_org', '鹏华基金' if direction == 'received' else '华夏理财')
        receiver = t.get('receiver_name', '交易员B' if direction == 'received' else '鹏华基金001')
        receiver_org = t.get('receiver_org', '华夏理财' if direction == 'received' else '鹏华基金')
        item = {
            'domain': MONEY_DOMAIN,
            'session_id': session_id,
            'session_date': '2025-12-03',
            'message_id': f'{session_id}-m-{idx}',
            'sequence': idx,
            'message_time': f'2025-12-03T08:38:{idx:02d}+08:00',
            'direction': direction,
            'sender_name': sender,
            'sender_org': sender_org,
            'receiver_name': receiver,
            'receiver_org': receiver_org,
            'content': t['content'],
        }
        outputs.append(parser.hub.parse_message(item))
    return outputs


def _ui_rows(turn: dict) -> list[dict]:
    return ((turn or {}).get('ui_view') or {}).get('money_rows') or []


class MoneyRateAndTicketParsingTests(unittest.TestCase):
    """日常资金报价单笔起量、方向优先级与防丢价回归。"""

    def test_qualitative_volume_modifiers_do_not_poison_bare_rate(self):
        """图 4：早安 出宽松7d少量 1.53 及同类质性修饰词绝不吞掉裸利率。"""
        samples = [
            ('早安 出宽松7d少量 1.53', 1.53),
            ('早安 出7d有量 1.52', 1.52),
            ('出7d小量 1.51', 1.51),
            ('出7d大量 1.50', 1.50),
            ('出7d余量 1.54', 1.54),
            ('出7d放量 1.52', 1.52),
            ('出7d限量 1.55', 1.55),
        ]
        for text, expected_rate in samples:
            with self.subTest(text=text):
                # 底层证据层：amount_expression_spans 不得误吞裸利率，numeric_source_values 须识别出利率
                accepted, rejected = repo_rules.amount_expression_spans(text)
                self.assertEqual(accepted, [], text)
                self.assertEqual(rejected, [], text)
                ev = source_evidence.numeric_source_values(text, 'rate_pct')
                self.assertIn(expected_rate, ev, f'{text} -> {ev}')

                # 端到端纯规则工作流输出：完整保留利率与方向
                turn = _parse_money_turns([{'content': text}], session_id=f's-qual-{expected_rate}')[0]
                rows = _ui_rows(turn)
                self.assertEqual(len(rows), 1, rows)
                self.assertEqual(rows[0].get('期限'), '7D')
                self.assertEqual(rows[0].get('交易方向'), '借')
                self.assertEqual(rows[0].get('回购方向'), '正回购')
                self.assertAlmostEqual(float(rows[0].get('对方报价')), expected_rate, places=4)
                self.assertIsNone(rows[0].get('对方报量'))

    def test_real_liang_field_amount_still_parsed_cleanly(self):
        """反向边界：真正「量 5000」报量字段不能被质性修饰词豁免误伤。"""
        turn = _parse_money_turns([{'content': '出7d 量 5000 1.53'}], session_id='s-real-liang')[0]
        rows = _ui_rows(turn)
        self.assertEqual(len(rows), 1, rows)
        self.assertEqual(rows[0].get('交易方向'), '借')
        self.assertEqual(rows[0].get('期限'), '7D')
        self.assertAlmostEqual(float(rows[0].get('对方报价')), 1.53, places=4)
        self.assertAlmostEqual(float(rows[0].get('对方报量')), 5000.0, places=2)
        self.assertIsNone(rows[0].get('ticket_label'))

    def test_screenshot2_directed_multiline_ticket_offers(self):
        """图 2：1.53出7d单笔5kw起 / 1.52出7d 单笔1e起 稳定识别方向、利率与单笔起量。"""
        turn = _parse_money_turns(
            [{'content': '1.53出7d单笔5kw起\n1.52出7d 单笔1e起'}],
            session_id='s-pic2',
        )[0]
        rows = _ui_rows(turn)
        self.assertEqual(len(rows), 2, rows)
        self.assertEqual([r.get('意图') for r in rows], ['行情', '行情'])
        self.assertEqual([r.get('交易方向') for r in rows], ['借', '借'])
        self.assertEqual([r.get('回购方向') for r in rows], ['正回购', '正回购'])
        self.assertEqual([r.get('期限') for r in rows], ['7D', '7D'])
        self.assertEqual([r.get('对方报价') for r in rows], [1.53, 1.52])
        self.assertEqual([r.get('ticket_label') for r in rows], ['单笔≥5000万', '单笔≥1亿'])
        self.assertEqual([r.get('对方报量') for r in rows], [None, None])

    def test_screenshot3_directionless_multiline_ticket_offers(self):
        """图 3：无交易方向多行报价「7d 1.5 单笔5k起\\n14d 1.51 单笔3k起」照常识别量价与起量，不臆造方向。"""
        tiers = _qc_tiers('7d 1.5 单笔5k起\n14d 1.51 单笔3k起', {'_tenor': context_engine._tenor})
        self.assertIsNotNone(tiers)
        self.assertEqual(len(tiers), 2)
        self.assertTrue(all(t.get('funding_direction') is None for t in tiers))

        turn = _parse_money_turns(
            [{'content': '7d 1.5 单笔5k起\n14d 1.51 单笔3k起'}],
            session_id='s-pic3',
        )[0]
        rows = _ui_rows(turn)
        self.assertEqual(len(rows), 2, rows)
        self.assertEqual([r.get('意图') for r in rows], ['行情', '行情'])
        self.assertEqual([r.get('交易方向') for r in rows], [None, None])
        self.assertEqual([r.get('回购方向') for r in rows], [None, None])
        self.assertEqual([r.get('期限') for r in rows], ['7D', '14D'])
        self.assertEqual([r.get('对方报价') for r in rows], [1.5, 1.51])
        self.assertEqual([r.get('ticket_label') for r in rows], ['单笔≥5000万', '单笔≥3000万'])
        self.assertEqual([r.get('对方报量') for r in rows], [None, None])

    def test_directionless_quote_followed_by_our_inquiry_has_no_conflict(self):
        """无方向条件报价之后，我方下轮发「借7d 5000万」正常新开询价，不触发 REFERENCE_TARGET_CONFLICT。"""
        turns = _parse_money_turns(
            [
                {'direction': 'received', 'content': '7d 1.5 单笔5k起\n14d 1.51 单笔3k起'},
                {'direction': 'sent', 'content': '借7d 5000万'},
            ],
            session_id='s-dirless-followup',
        )
        turn2 = turns[1]
        wf2 = turn2.get('workflow_output') or {}
        self.assertFalse(wf2.get('needs_review'), wf2)
        self.assertNotIn('REFERENCE_TARGET_CONFLICT', wf2.get('review_reasons') or [])
        rows2 = _ui_rows(turn2)
        self.assertEqual(len(rows2), 1, rows2)
        self.assertEqual(rows2[0].get('意图'), '询价')
        self.assertEqual(rows2[0].get('交易方向'), '借')
        self.assertEqual(rows2[0].get('期限'), '7D')
        self.assertAlmostEqual(float(rows2[0].get('我方报量')), 5000.0, places=2)

    def test_direction_priority_and_morning_header_broadcast(self):
        """有方向时优先识别并下传至各档（含早盘寒暄、出：表头、还出、顿号分隔）。"""
        cases = [
            ('早！出7d 1.5 单笔5k起\n14d 1.51 单笔3k起', [('7D', 1.5, '单笔≥5000万'), ('14D', 1.51, '单笔≥3000万')]),
            ('出：\n7d 1.5 单笔5k起\n14d 1.51 单笔3k起', [('7D', 1.5, '单笔≥5000万'), ('14D', 1.51, '单笔≥3000万')]),
            ('早上好~出7d 1.5、14d 1.51~', [('7D', 1.5, None), ('14D', 1.51, None)]),
            ('还出\n7d 1.5\n14d 1.52', [('7D', 1.5, None), ('14D', 1.52, None)]),
            ('早早！出隔夜 1.48 7D 1.5~', [('1D', 1.48, None), ('7D', 1.5, None)]),
        ]
        for idx, (text, expected) in enumerate(cases):
            with self.subTest(text=text):
                turn = _parse_money_turns([{'content': text}], session_id=f's-hdr-{idx}')[0]
                rows = _ui_rows(turn)
                self.assertEqual(len(rows), len(expected), rows)
                for row, (exp_tenor, exp_rate, exp_ticket) in zip(rows, expected):
                    self.assertEqual(row.get('交易方向'), '借', row)
                    self.assertEqual(row.get('回购方向'), '正回购', row)
                    self.assertEqual(row.get('期限'), exp_tenor, row)
                    self.assertAlmostEqual(float(row.get('对方报价')), exp_rate, places=4)
                    self.assertEqual(row.get('ticket_label'), exp_ticket, row)
                    self.assertIsNone(row.get('对方报量'), row)

    def test_ticket_wording_variants_do_not_pollute_amount(self):
        """起量 / 起步 / 中文金额 / 无单位起量均正确归口为单笔≥5000万，不误填对方报量。"""
        turn = _parse_money_turns(
            [{'content': '7d 1.5 5k起量\n14d 1.52 单笔五千万起\n21d 1.55 单笔5000起步'}],
            session_id='s-ticket-variants',
        )[0]
        rows = _ui_rows(turn)
        self.assertEqual(len(rows), 3, rows)
        self.assertEqual([r.get('期限') for r in rows], ['7D', '14D', '21D'])
        self.assertEqual([r.get('对方报价') for r in rows], [1.5, 1.52, 1.55])
        self.assertEqual([r.get('ticket_label') for r in rows], ['单笔≥5000万', '单笔≥5000万', '单笔≥5000万'])
        self.assertEqual([r.get('对方报量') for r in rows], [None, None, None])

    def test_single_line_ticket_and_mixed_directions_and_total_plus_ticket(self):
        """单行起量（有/无方向）、同消息一借一出、总量+单笔起量并存均互不干扰。"""
        # 1) 单行有方向起量：透传 ticket_label，且保持 independent_offer=False（不改变原有单行盘中减量契约）
        t_single = _parse_money_turns([{'content': '出隔夜 1.5% 单笔5000万起'}], session_id='s-single-dir')[0]
        r_single = _ui_rows(t_single)
        self.assertEqual(len(r_single), 1)
        self.assertEqual(r_single[0].get('交易方向'), '借')
        self.assertEqual(r_single[0].get('期限'), '1D')
        self.assertAlmostEqual(float(r_single[0].get('对方报价')), 1.5, places=4)
        self.assertEqual(r_single[0].get('ticket_label'), '单笔≥5000万')
        self.assertFalse(bool(r_single[0].get('independent_offer')))
        self.assertIsNone(r_single[0].get('对方报量'))

        # 2) 单行无方向起量
        t_nodir = _parse_money_turns([{'content': '7d 1.5 单笔5k起'}], session_id='s-single-nodir')[0]
        r_nodir = _ui_rows(t_nodir)
        self.assertEqual(len(r_nodir), 1)
        self.assertIsNone(r_nodir[0].get('交易方向'))
        self.assertEqual(r_nodir[0].get('期限'), '7D')
        self.assertAlmostEqual(float(r_nodir[0].get('对方报价')), 1.5, places=4)
        self.assertEqual(r_nodir[0].get('ticket_label'), '单笔≥5000万')
        self.assertIsNone(r_nodir[0].get('对方报量'))

        # 3) 同消息一借一出混写：各自保留独立方向与起量，不得交叉覆盖
        t_mixed = _parse_money_turns(
            [{'content': '出7d 1.5 单笔5k起\n借14d 1.55 单笔3k起'}],
            session_id='s-mixed-dir',
        )[0]
        r_mixed = _ui_rows(t_mixed)
        self.assertEqual(len(r_mixed), 2, r_mixed)
        self.assertEqual(r_mixed[0].get('交易方向'), '借')
        self.assertEqual(r_mixed[0].get('期限'), '7D')
        self.assertEqual(r_mixed[0].get('ticket_label'), '单笔≥5000万')
        self.assertEqual(r_mixed[1].get('交易方向'), '出')
        self.assertEqual(r_mixed[1].get('期限'), '14D')
        self.assertEqual(r_mixed[1].get('ticket_label'), '单笔≥3000万')

        # 4) 单行同时报总量与单笔起量：总量进对方报量，单笔起量进 ticket_label
        t_both = _parse_money_turns([{'content': '出7d 1.5 1e 单笔5k起'}], session_id='s-total-and-ticket')[0]
        r_both = _ui_rows(t_both)
        self.assertEqual(len(r_both), 1, r_both)
        self.assertAlmostEqual(float(r_both[0].get('对方报量')), 10000.0, places=2)
        self.assertEqual(r_both[0].get('ticket_label'), '单笔≥5000万')


class _FakeDifyReplayParser(ReceiverReplayParser):
    """继承 ReceiverReplayParser（视为真实 Dify 解析器），按会话/轮次精准注入可控成功或 Dify 失败。"""

    def __init__(self, handler, *, begin_error=None):
        super().__init__(gateway=None, domain=MONEY_DOMAIN)
        self._handler = handler
        self._begin_error = begin_error
        self.calls: list[dict] = []

    @property
    def last_used_llm(self):
        return True

    @property
    def last_workflow_id(self):
        return 'wf-real-dify'

    def begin(self, items, *, identity_profile=None, deal_condition_rule=None):
        if self._begin_error is not None:
            raise self._begin_error
        self.handle = 'replay-fake-handle'

    def close(self):
        return None

    def release_session(self, session_id: str):
        return None

    def __call__(self, msg: dict):
        self.calls.append(dict(msg))
        return self._handler(msg)


def _make_money_batch_items(sessions: list[tuple[str, list[str]]]) -> list[dict]:
    from huaxia.tester_batch_io import import_workbook
    from tests.test_batch_task_list_and_fuzzy import TERMINAL_EIGHT, make_xlsx

    rows = [TERMINAL_EIGHT]
    seq = 0
    for sess_name, texts in sessions:
        for text in texts:
            seq += 1
            rows.append((
                '接收', '交易员B', '外部', f'对手_{sess_name}', f'对手_{sess_name}', f'机构_{sess_name}',
                f'2025-12-03 08:{30 + seq // 60:02d}:{seq % 60:02d}', text,
            ))
    _mode, items = import_workbook('fallback-test.xlsx', make_xlsx(rows), mode='raw', domain=MONEY_DOMAIN)
    return items


class BatchSessionScopedFallbackAndReplayDiagnosticsTests(unittest.TestCase):
    """跑批会话级 Dify 降级隔离、冷却单探针恢复、冷却会话防脑裂及 18185 安全诊断透传。"""

    def _run_job(self, job: BatchJob, parser) -> dict:
        with unittest.mock.patch.dict(os.environ, {'BATCH_MAX_WORKERS': '1'}):
            job.start(lambda: parser, threading.Lock())
            self.assertTrue(job.finished_event.wait(30), 'BatchJob did not finish within 30s')
        return job.snapshot()

    def test_single_session_dify_failure_does_not_degrade_other_sessions(self):
        """会话 s1 第 1 轮 Dify 失败时，仅 s1 切换本地纯规则；s2/s3 仍全部正常走 Dify 工作流。"""
        items = _make_money_batch_items([
            ('s1', ['7d 1.5 单笔5k起\n14d 1.51 单笔3k起', '早安 出宽松7d少量 1.53']),
            ('s2', ['出隔夜 1.48', '还出\n7d 1.5\n14d 1.52']),
            ('s3', ['1.53出7d单笔5kw起\n1.52出7d 单笔1e起', '出14d 1.55% AA+']),
        ])

        def handler(msg: dict):
            if str(msg.get('counterparty') or '') == '对手_s1':
                err = DifyRunError('workflow_failed', run_id='run-fail-s1')
                err.http_status = 502
                err.dify_code = 'workflow_failed'
                raise err
            return ([{'intent': '行情', 'tenor': '7D', 'counter_rate': 1.5}], f'run-ok-{msg["message_id"]}')

        parser = _FakeDifyReplayParser(handler)
        job = BatchJob('raw', items, domain=MONEY_DOMAIN, filename='session-iso.xlsx', allow_dify_fallback=True)
        snap = self._run_job(job, parser)
        self.assertEqual(snap['phase'], 'completed', snap)
        self.assertTrue(snap['degraded'])
        self.assertEqual(snap['metrics']['completed'], 6)
        self.assertEqual(snap['metrics']['failed'], 0)
        # 仅 s1 的 2 条走纯规则降级，s2/s3 的 4 条全部由真实 Dify 解析
        self.assertEqual(snap.get('degraded_rows'), 2)
        self.assertEqual(snap.get('degraded_sessions'), 1)

        # s1 只在第 1 条尝试 Dify 失败，第 2 条直接走本地纯规则；s2/s3 全部 4 条都调了 Dify
        self.assertEqual(len(parser.calls), 5, parser.calls)
        s1_keys = [it['mid'] for it in items if it['sender'] == '对手_s1']
        other_keys = [it['mid'] for it in items if it['sender'] != '对手_s1']
        rows_by_key = {r['key']: r for r in snap['rows']}
        for k in s1_keys:
            self.assertTrue(rows_by_key[k].get('degraded'), k)
        for k in other_keys:
            self.assertFalse(rows_by_key[k].get('degraded'), k)
            self.assertTrue(job.run_ids[k].startswith('run-ok-'), k)

    def test_consecutive_failures_enter_cooldown_probe_and_prevent_split_brain(self):
        """连续失败达阈值进入冷却，冷却期内会话永久留在纯规则防脑裂；冷却期满单探针成功自动恢复 Dify。"""
        items = _make_money_batch_items([
            ('s1', ['出7d 1.5']),
            ('s2', ['出7d 1.51']),
            ('s3', ['出7d 1.52', '早安 出宽松7d少量 1.53']),  # 冷却期内启动 -> 两轮都应走纯规则防脑裂
            ('s4', ['出7d 1.54']),  # 冷却过期后单探针成功恢复 Dify
            ('s5', ['出7d 1.55']),  # 恢复后正常走 Dify
        ])

        def handler(msg: dict):
            peer = str(msg.get('counterparty') or '')
            if peer in ('对手_s1', '对手_s2'):
                raise DifyRunError('workflow_failed', run_id='run-cooldown-fail')
            return ([{'intent': '行情', 'tenor': '7D', 'counter_rate': 1.55}], f'run-ok-{msg["message_id"]}')

        parser = _FakeDifyReplayParser(handler)
        job = BatchJob('raw', items, domain=MONEY_DOMAIN, filename='cooldown-probe.xlsx', allow_dify_fallback=True)
        job._dify_cooldown_threshold = 2
        job._dify_cooldown_seconds = 0.08

        # 在 s4 执行前等待冷却期满，确保 s4 触发单探针恢复
        orig_run_one = job._run_one_item

        def paced_run_one(p, ordinal, item, *args, **kwargs):
            if item.get('sender') == '对手_s4':
                time.sleep(0.12)
            return orig_run_one(p, ordinal, item, *args, **kwargs)

        job._run_one_item = paced_run_one
        snap = self._run_job(job, parser)

        self.assertEqual(snap['phase'], 'completed', snap)
        self.assertEqual(snap['metrics']['completed'], 6)
        self.assertEqual(snap['metrics']['failed'], 0)
        # s1(1) + s2(1) + s3(2) 共 4 条纯规则降级；s4(1) 探针恢复 + s5(1) 共 2 条走 Dify
        self.assertEqual(snap.get('degraded_rows'), 4)
        self.assertEqual(snap.get('degraded_sessions'), 3)
        called_peers = [c.get('counterparty') for c in parser.calls]
        self.assertEqual(called_peers, ['对手_s1', '对手_s2', '对手_s4', '对手_s5'])
        rows_by_key = {r['key']: r for r in snap['rows']}
        for it in items:
            k = it['mid']
            if it['sender'] in ('对手_s1', '对手_s2', '对手_s3'):
                self.assertTrue(rows_by_key[k].get('degraded'), (k, it['sender']))
            else:
                self.assertFalse(rows_by_key[k].get('degraded'), (k, it['sender']))
                self.assertTrue(job.run_ids[k].startswith('run-ok-'), (k, it['sender']))

    def test_begin_failure_sets_permanent_batch_fallback(self):
        """begin() 启动即失败（如 Dify 未配置/彻底不可达）直接全批永久降级，不再每条空撞 Dify。"""
        items = _make_money_batch_items([
            ('s1', ['7d 1.5 单笔5k起\n14d 1.51 单笔3k起']),
            ('s2', ['早安 出宽松7d少量 1.53']),
        ])
        parser = _FakeDifyReplayParser(
            lambda msg: ([], ''),
            begin_error=ConnectionRefusedError('18185/Dify unavailable'),
        )
        job = BatchJob('raw', items, domain=MONEY_DOMAIN, filename='begin-fail.xlsx', allow_dify_fallback=True)
        snap = self._run_job(job, parser)
        self.assertEqual(snap['phase'], 'completed', snap)
        self.assertTrue(snap['degraded'])
        self.assertEqual(snap['engine'], 'dsl_fallback')
        self.assertEqual(snap.get('degraded_rows'), 2)
        self.assertEqual(parser.calls, [])

    def test_replay_forwards_whitelisted_http_status_and_dify_code_without_leaking_text(self):
        """18185 ReplayRegistry 透传白名单 http_status/dify_code，且绝不泄露未受控原始异常文本。"""
        class _Engine:
            def __init__(self, exc):
                self._exc = exc

            def parse_message(self, msg):
                raise self._exc

        # (a) 白名单 dify_code + http_status 完整透传，敏感正文被剥离
        err_safe = DifyRunError('SECRET_SENSITIVE_CORPUS_TEXT_XYZ', run_id='run-diag-1')
        err_safe.workflow_id = 'wf-diag-1'
        err_safe.http_status = 504
        err_safe.dify_code = 'payload_too_large'

        registry = ReplayRegistry(None, None)
        registry.scopes['s-ok'] = ReplayScope(MONEY_DOMAIN, 1, {}, _Engine(err_safe))
        code, body = registry.handle({'action': 'turn', 'handle': 's-ok', 'message': {'message_id': 'm1', 'session_id': 's1'}})
        self.assertEqual(code, 502)
        self.assertEqual(body['error'], 'REPLAY_FAILED')
        self.assertEqual(body.get('http_status'), 504)
        self.assertEqual(body.get('dify_code'), 'payload_too_large')
        self.assertNotIn('SECRET_SENSITIVE_CORPUS_TEXT_XYZ', json.dumps(body, ensure_ascii=False))

        # ReceiverReplayParser 自动将白名单 http_status/dify_code 还原到 DifyRunError
        class _Gw:
            def call(self, method, path, payload, *, timeout):
                return code, body

        rp = ReceiverReplayParser(_Gw(), MONEY_DOMAIN)
        rp.handle = 's-ok'
        rp.last_messages = {'s1': 'prev'}
        with self.assertRaises(DifyRunError) as caught:
            rp({'message_id': 'm1', 'session_id': 's1'})
        self.assertEqual(getattr(caught.exception, 'http_status', None), 504)
        self.assertEqual(getattr(caught.exception, 'dify_code', None), 'payload_too_large')

        # (b) 非白名单 dify_code 与非法 http_status 不得透传
        err_unsafe = DifyRunError('untrusted error', run_id='run-diag-2')
        err_unsafe.http_status = 200
        err_unsafe.dify_code = 'internal_traceback_secret'
        registry.scopes['s-bad'] = ReplayScope(MONEY_DOMAIN, 1, {}, _Engine(err_unsafe))
        code2, body2 = registry.handle({'action': 'turn', 'handle': 's-bad', 'message': {'message_id': 'm2', 'session_id': 's2'}})
        self.assertEqual(code2, 502)
        self.assertNotIn('http_status', body2)
        self.assertNotIn('dify_code', body2)
        self.assertNotIn('internal_traceback_secret', json.dumps(body2, ensure_ascii=False))


@unittest.skipUnless(sync_playwright is not None, '需要 Playwright 才可运行浏览器端到端测试')
class PlaywrightMoneyTicketAndRateDisplayTests(unittest.TestCase):
    """Playwright 端到端验证资金跑批详情页：单笔≥起量（多行无方向 + 单行）与少量利率展示。"""

    def test_playwright_money_batch_renders_ticket_labels_and_rates(self):
        import secrets
        import urllib.request
        from huaxia import msg_tester_web as web
        from huaxia.msg_receiver_service import MsgReceiverHTTPServer, SessionEngineHub, make_receiver_handler
        from huaxia.tester_batch import BatchRowBudget, BatchService, configured_parser
        from tests.test_batch_task_list_and_fuzzy import (
            TERMINAL_EIGHT,
            _get_shared_es_service,
            _resolve_linux_chromium,
            make_xlsx,
        )

        token = secrets.token_hex(16)
        hub = SessionEngineHub(
            engine_mode='dsl',
            llm_enabled=False,
            es_service=_get_shared_es_service(),
            start_background_workers=False,
            tester_sandbox=True,
        )
        self.addCleanup(hub.close)
        hub.dify_client = None
        hub.spot_dify_client = None

        rec_server = MsgReceiverHTTPServer(
            ('127.0.0.1', 0),
            make_receiver_handler(hub, api_token=token, tester_private=True),
        )
        rec_thread = threading.Thread(target=rec_server.serve_forever, kwargs={'poll_interval': 0.01}, daemon=True)
        rec_thread.start()
        self.addCleanup(rec_server.server_close)
        self.addCleanup(rec_thread.join, 3)
        self.addCleanup(rec_server.shutdown)

        gateway = web.ReceiverGatewayClient(f'http://127.0.0.1:{rec_server.server_port}', api_key=token, timeout=30)
        gateway.private_test_backend = True
        budget = BatchRowBudget()
        money_batches = BatchService(
            lambda: configured_parser(tester_gateway=gateway, domain=MONEY_DOMAIN),
            domain=MONEY_DOMAIN,
            row_budget=budget,
            replay_gateway=gateway,
        )
        web_server = web.TesterWebHTTPServer(
            ('127.0.0.1', 0),
            web.make_tester_handler(
                gateway,
                web.MockDownstreamStore(),
                {},
                preset_catalog=[],
                money_batch_service=money_batches,
            ),
        )
        web_thread = threading.Thread(target=web_server.serve_forever, kwargs={'poll_interval': 0.01}, daemon=True)
        web_thread.start()
        self.addCleanup(web_server.server_close)
        self.addCleanup(web_thread.join, 3)
        self.addCleanup(web_server.shutdown)
        base_url = f'http://127.0.0.1:{web_server.server_port}'

        def _web_json(path: str, data: bytes | None = None) -> dict:
            req = urllib.request.Request(base_url + path, data=data, method='POST' if data is not None else 'GET')
            if data is not None:
                req.add_header('Content-Type', 'application/octet-stream')
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.loads(resp.read().decode('utf-8'))

        money_wb = make_xlsx([
            TERMINAL_EIGHT,
            ('接收', '交易员B', '外部', '兴银理财002', '兴银理财002', '兴银理财', '2025-12-03 08:32:36',
             '1.53出7d单笔5kw起\n1.52出7d 单笔1e起'),
            ('接收', '交易员B', '外部', '鹏华基金001', '鹏华基金001', '鹏华基金', '2025-12-03 08:37:40',
             '7d 1.5 单笔5k起\n14d 1.51 单笔3k起'),
            ('接收', '交易员H', '外部', '李中慧', '李中慧', '某资管', '2025-12-03 08:38:21',
             '早安 出宽松7d少量 1.53'),
            ('接收', '交易员B', '外部', '招银理财002', '招银理财002', '招银理财', '2025-12-03 08:39:05',
             '出隔夜 1.5% 单笔5000万起'),
        ])
        started = _web_json(
            '/api/batch/money/import?' + urlencode({'filename': 'money-ticket-rate-1225.xlsx', 'auto_start': '1'}),
            money_wb,
        )
        deadline = time.monotonic() + 30
        done = {}
        while time.monotonic() < deadline:
            done = _web_json(f"/api/batch/money/{started['id']}")
            if done.get('phase') in ('completed', 'failed', 'stopped'):
                break
            time.sleep(0.05)
        self.assertEqual(done.get('phase'), 'completed', done)
        self.assertEqual(done['metrics']['completed'], 4)

        save_dir = os.environ.get('HUAXIA_SAVE_TICKET_SCREENSHOTS_DIR', '').strip()
        with sync_playwright() as pw:
            executable = _resolve_linux_chromium(pw) if os.name != 'nt' else None
            options = {'channel': 'msedge'} if os.name == 'nt' else ({'executable_path': executable} if executable else {})
            browser = pw.chromium.launch(headless=True, **options)
            context = browser.new_context(viewport={'width': 1440, 'height': 960})
            page = context.new_page()
            page_errors: list[str] = []
            page.on('pageerror', lambda exc: page_errors.append(str(exc)))
            try:
                page.goto(f"{base_url}/batch#money/{started['id']}", wait_until='networkidle')
                expect(page.locator('#rows .message')).to_have_count(4, timeout=10000)

                # 第 2 条：无方向多行起量（图 3）-> 逐笔报价与底部资金结果「量价」对方报价列均展示 1.50% 单笔≥5000万 与 1.51% 单笔≥3000万
                page.locator('#rows .message').nth(1).click()
                expect(page.locator('#details')).to_have_attribute('aria-busy', 'false', timeout=10000)
                page.locator('#details button:has-text("量价")').first.click()
                bottom_table = page.locator('#details .money-result').last
                expect(bottom_table).to_contain_text('单笔≥5000万', timeout=10000)
                expect(bottom_table).to_contain_text('单笔≥3000万', timeout=10000)
                expect(bottom_table).to_contain_text('1.50%', timeout=10000)
                expect(bottom_table).to_contain_text('1.51%', timeout=10000)
                if save_dir:
                    Path(save_dir).mkdir(parents=True, exist_ok=True)
                    page.locator('#details').locator('text=资金结果').first.scroll_into_view_if_needed()
                    page.screenshot(path=str(Path(save_dir) / '28_money_directionless_ticket_tiers.png'), full_page=False)

                # 第 3 条：早安 出宽松7d少量 1.53（图 4）-> 底部资金结果对方报价列展示 1.53%
                page.locator('#rows .message').nth(2).click()
                expect(page.locator('#details')).to_have_attribute('aria-busy', 'false', timeout=10000)
                page.locator('#details button:has-text("量价")').first.click()
                bottom_table = page.locator('#details .money-result').last
                expect(bottom_table).to_contain_text('1.53%', timeout=10000)
                expect(bottom_table).to_contain_text('正回购', timeout=10000)
                if save_dir:
                    page.locator('#details').locator('text=资金结果').first.scroll_into_view_if_needed()
                    page.screenshot(path=str(Path(save_dir) / '29_money_shaoliang_rate_153.png'), full_page=False)

                # 第 4 条：单行出隔夜 1.5% 单笔5000万起 -> 非 independent_offer 在底部资金结果同样展示 单笔≥5000万
                page.locator('#rows .message').nth(3).click()
                expect(page.locator('#details')).to_have_attribute('aria-busy', 'false', timeout=10000)
                page.locator('#details button:has-text("量价")').first.click()
                bottom_table = page.locator('#details .money-result').last
                expect(bottom_table).to_contain_text('单笔≥5000万', timeout=10000)
                expect(bottom_table).to_contain_text('1.5%', timeout=10000)
                if save_dir:
                    page.locator('#details').locator('text=资金结果').first.scroll_into_view_if_needed()
                    page.screenshot(path=str(Path(save_dir) / '30_money_single_line_ticket.png'), full_page=False)

                self.assertEqual(page_errors, [])
            finally:
                browser.close()


class SpotBondPic2AndDifyInputSlimmingTests(unittest.TestCase):
    """图二现券两处解析修复、双层 Dify 输入瘦身、结构化输出重试及模型重绑定专项回归。"""

    def test_spot_pic2_cd_list_trailing_group_pricing_does_not_create_fake_48chu_bond(self):
        """图二消息 A：7 行存单 + 尾行「大行47 股份475出 江苏成都48出」精确产出 7 条存单，绝不多解析 48出。"""
        from huaxia.spot_bond_workflow import prepare_spot_context

        msg = {
            'message_id': 'pic2-cd-1', 'conversation_id': 'c-pic2-cd', 'source_account_id': 'trader-a',
            'conversation_type': 'single', 'sender_id': 'peer-1', 'message_direction': 'received',
            'message_time': '2025-12-03T16:47:26+08:00', 'content_type': 'text', 'source_text_complete': True,
            'raw_text': (
                '112606102.IB 26交通银行CD102 245D 17,500.00 卖出 2027-03-03\n'
                '112602037.IB 26工商银行CD037 246D 10,000.00 卖出 2027-03-04\n'
                '112608149.IB 26中信银行CD149 250D 10,000.00 卖出 2027-03-08\n'
                '112608152.IB 26中信银行CD152 251D 10,000.00 卖出 2027-03-09\n'
                '112614106.IB 26江苏银行CD106 253D 20,000.00 卖出 2027-03-11\n'
                '112696838.IB 26成都银行CD123 253D 20,000.00 卖出 2027-03-11\n'
                '112606114.IB 26交通银行CD114 257D 30,000.00 卖出 2027-03-15\n'
                '大行47 股份475出 江苏成都48出'
            ),
        }
        out = prepare_spot_context(json.dumps(msg, ensure_ascii=False), '{}', '[]')
        self.assertEqual(out['fast'], 'yes')
        res = json.loads(out['result_json'])
        quotes = res.get('quote_results') or []
        self.assertEqual(len(quotes), 7, quotes)
        self.assertEqual(len(res.get('current_results') or []), 0)
        names = [q['fields'].get('bond_name') for q in quotes]
        self.assertNotIn('48出', names)
        self.assertEqual([q['fields'].get('bond_code') for q in quotes], [
            '112606102', '112602037', '112608149', '112608152', '112614106', '112696838', '112606114',
        ])
        # 尾行口语按机构类型筛选后回填价格：大行(交通/工商)=1.47，股份(中信)=1.475，江苏成都=1.48
        self.assertEqual([q['fields'].get('ofr_yield_pct') for q in quotes],
                         [1.47, 1.47, 1.475, 1.475, 1.48, 1.48, 1.47])
        self.assertEqual([q['fields'].get('ofr_volume_wan') for q in quotes],
                         [17500.0, 10000.0, 10000.0, 10000.0, 20000.0, 20000.0, 30000.0])

    def test_spot_pic2_terminal_board_with_explicit_ofr_parsed_while_pure_screen_still_filtered(self):
        """图二消息 B：单行终端盘口末尾手工追加 ofr 正常解析为行情，不带 ofr 的纯终端播报仍按 MARKET_SCREEN 拦截。"""
        from huaxia.spot_bond_workflow import prepare_spot_context

        base = {
            'conversation_id': 'c-pic2-b', 'source_account_id': 'trader-a', 'conversation_type': 'single',
            'sender_id': 'peer-1', 'message_direction': 'received', 'message_time': '2025-12-03T16:48:20+08:00',
            'content_type': 'text', 'source_text_complete': True,
        }
        with_ofr = dict(
            base, message_id='pic2-b-ofr',
            raw_text='2.52Y(休2) 102681199.IB 26赣国资MTN003 1.6500(*)/1.6400(*) 2000*/3000* 成交价 -- AAA/-- AA+ 中债估值 1.6462 10.00 20290331 13:16:07 ofr',
        )
        out1 = prepare_spot_context(json.dumps(with_ofr, ensure_ascii=False), '{}', '[]')
        res1 = json.loads(out1['result_json'])
        self.assertEqual(out1['fast'], 'yes')
        self.assertNotIn('MARKET_SCREEN', (res1.get('message_analysis') or {}).get('gate_reasons') or [])
        q1 = res1.get('quote_results') or []
        self.assertEqual(len(q1), 1, res1)
        self.assertEqual(q1[0]['fields'].get('bond_code'), '102681199')
        self.assertEqual(q1[0]['fields'].get('bond_name'), '26赣国资MTN003')
        self.assertAlmostEqual(float(q1[0]['fields'].get('bid_yield_pct')), 1.65, places=4)
        self.assertAlmostEqual(float(q1[0]['fields'].get('ofr_yield_pct')), 1.64, places=4)

        # 反例对照：完全同一行，去掉末尾 ofr，仍必须严格按 MARKET_SCREEN 拦截
        pure_screen = dict(
            base, message_id='pic2-b-pure',
            raw_text='2.52Y(休2) 102681199.IB 26赣国资MTN003 1.6500(*)/1.6400(*) 2000*/3000* 成交价 -- AAA/-- AA+ 中债估值 1.6462 10.00 20290331 13:16:07',
        )
        out2 = prepare_spot_context(json.dumps(pure_screen, ensure_ascii=False), '{}', '[]')
        res2 = json.loads(out2['result_json'])
        self.assertIn('MARKET_SCREEN', (res2.get('message_analysis') or {}).get('gate_reasons') or [])
        self.assertEqual(res2.get('quote_results') or [], [])

    def test_bond_year_range_and_quote_keyword_segmentation(self):
        """券名年份覆盖 11~(当前年后两位+2) 及超长老国债/政金债；年份后独立量价关键词为价格尾数，真实发行人词分词保留。"""
        from datetime import date
        from huaxia.spot_bond_parser import _bond_name_matches, _bond_year_pat

        # P0-D6: 2026-12-25 覆盖 11..28（含次年/后年跨年新债 27/28，共 18 个年份），拦截 29/48 等越界年份
        self.assertEqual(_bond_year_pat(date(2026, 12, 25)).count('|') + 1, 18)  # 11..28
        self.assertIn('27', _bond_year_pat(date(2026, 12, 25)))
        self.assertNotIn('29', _bond_year_pat(date(2026, 12, 25)))
        cases = {
            '25进出口，14出': ['25进出口'],
            '14出': [], '26点': [], '18收': [], '48出': [], '江苏成都48出': [],
            '29国开01': [],
            '10国债05': ['10国债05'], '27国开01': ['27国开01'],
            '19国开05': ['19国开05'], '23国开1 2.1出': ['23国开1'],
            '21有色01 2.3出': ['21有色01'], '23能建01 2.1': ['23能建01'],
            '24来宾城抉01': ['24来宾城抉01'],
        }
        for text, expected in cases.items():
            with self.subTest(text=text):
                self.assertEqual([m[0] for m in _bond_name_matches(text)], expected)

    def test_group_price_line_filters_by_institution_type_and_is_atomic(self):
        """大行/股份行/连写发行人组价：只更新筛选命中的券；任一组无法归属或方向冲突时整句不处理。"""
        from huaxia.spot_bond_parser import parse_market_quotes

        base = ('112602037.IB 26工商银行CD037 246D 10,000.00 卖出 2027-03-04\n'
                '112608149.IB 26招商银行CD149 250D 10,000.00 卖出 2027-03-08\n'
                '112614106.IB 26宁波银行CD106 253D 20,000.00 卖出 2027-03-11\n')
        quotes, rest = parse_market_quotes(base + '大行47 股份行1.49出 宁波48出')
        self.assertEqual(rest, '')
        self.assertEqual([q['ofr_yield_pct'] for q in quotes], [1.47, 1.49, 1.48])
        # 「杭州」在本条没有对应券 -> 整句不处理，不得部分落价
        quotes, rest = parse_market_quotes(base + '大行47 杭州48出')
        self.assertTrue(all(q['ofr_yield_pct'] is None for q in quotes))
        self.assertIn('杭州48出', rest)
        # 卖出报价下口语写「收」与报价方向冲突 -> 整句不处理
        quotes, rest = parse_market_quotes(base + '大行47收')
        self.assertTrue(all(q['ofr_yield_pct'] is None for q in quotes))

    def test_dify_input_slimming_lossless_state_merge_and_prompt_size_reduction(self):
        """双层瘦身：资金 LLM payload_json 大幅降容、identity_profile 差异传输无损、18181 状态裁剪返回后 100% 无损合回。"""
        from huaxia.context_client import _slim_identity_profile_for_wire
        from huaxia.context_workflow import prepare_context, prepare_prompt
        from huaxia.identity import DEFAULT_OWN_IDENTITY_PROFILE, normalize_identity_profile
        from huaxia.msg_receiver_service import SessionEngineHub

        # 1) identity_profile 差异化瘦身与无损还原
        full_id = dict(
            DEFAULT_OWN_IDENTITY_PROFILE,
            enable_test_mask_aliases=False,
            own_traders=[{'uin': 'u-bank-1', 'name': '张三', 'enabled': True, 'is_test': False}],
            own_trader_uins=['u-bank-1'],
        )
        slim_id = _slim_identity_profile_for_wire(full_id)
        self.assertLess(len(json.dumps(slim_id, ensure_ascii=False)), 300)
        restored_id = normalize_identity_profile(slim_id)
        self.assertEqual(restored_id['peer_wealth_managers'], full_id['peer_wealth_managers'])
        self.assertFalse(restored_id['enable_test_mask_aliases'])
        self.assertEqual(restored_id['own_trader_uins'], ['u-bank-1'])

        # 2) 15 轮资金会话：LLM payload_json 显著降容，且 18181 宿主裁剪后返回状态 100% 无损合回
        state = {}
        history = []
        base = {
            'conversation_id': 'c-slim-15', 'source_account_id': 'a-slim', 'conversation_type': 'single',
            'content_type': 'text', 'source_text_complete': True,
        }
        samples = [
            ('received', '1.53出7d单笔5kw起\n1.52出7d 单笔1e起'),
            ('received', '出隔夜 1.48 7D 1.50 14D 1.52'),
            ('sent', '借隔夜 5000万 1.48'),
            ('received', '好的 发外贸信托3号 周美'),
            ('sent', '发华夏合盈46号'),
            ('received', '再来1亿 7d 1.50 押利率'),
            ('sent', '借7d 1亿 1.50'),
            ('received', '14d 1.52 也可以出 押AA+'),
            ('received', '出隔夜 1.47 少量'),
            ('sent', '再借隔夜 4000万'),
            ('received', '好的 发汇鑫15号'),
            ('received', '现在还有7d 1.51 14d 1.53 21d 1.55'),
        ]
        for idx, (d, txt) in enumerate(samples, 1):
            m = dict(base, message_id=f'ms-{idx}', sender_id='p' if d == 'received' else 'me',
                     message_direction=d, message_time=f'2025-12-03T09:{idx:02d}:00+08:00', raw_text=txt)
            out = prepare_context(json.dumps(m, ensure_ascii=False), json.dumps(state, ensure_ascii=False), json.dumps(history[-16:], ensure_ascii=False))
            if out['fast'] == 'yes':
                state = json.loads(out['state_json'])
            history.append(m)

        m_next = dict(base, message_id='ms-99', sender_id='p', message_direction='received',
                      message_time='2025-12-03T10:30:00+08:00', raw_text='这笔改到6000万发中粮信托吧')
        wire_state, wire_hist, pruned = SessionEngineHub._prepare_dify_money_wire(m_next, state, history)
        self.assertLessEqual(len(wire_hist), 8)
        pp = prepare_prompt(json.dumps(m_next, ensure_ascii=False), json.dumps(wire_state, ensure_ascii=False), json.dumps(wire_hist, ensure_ascii=False), model_refs={})
        self.assertLess(len(pp['payload_json']), 5500)
        self.assertNotIn('additional_conditions', pp['payload_json'])

        # 模拟远端 Dify 基于裁剪态返回更新后状态，宿主无损合并不得丢失任何早期报价或来源
        orig_q_ids = {q['quote_id'] for q in state.get('quotes') or []}
        orig_src_ids = set((state.get('sources') or {}).keys())
        returned_state = json.loads(json.dumps(wire_state))
        if pruned:
            SessionEngineHub._merge_restored_money_state(state, returned_state, pruned)
        self.assertEqual({q['quote_id'] for q in returned_state.get('quotes') or []}, orig_q_ids)
        self.assertTrue(orig_src_ids.issubset(set((returned_state.get('sources') or {}).keys())))

    def test_dify_client_retries_once_on_structured_output_validation_failed(self):
        """图三：Dify 报 Structured output validation failed 时自动重试 1 次，重试成功则正常返回，绝不触发熔断。"""
        from huaxia.context_client import DifyContextClient

        calls = [0]

        class _FlakySchemaClient(DifyContextClient):
            def _request(self, route, data, content_type='application/json'):
                calls[0] += 1
                if calls[0] == 1:
                    return {
                        'workflow_run_id': 'run-drift-1',
                        'data': {
                            'id': 'run-drift-1',
                            'workflow_id': 'wf-money',
                            'status': 'failed',
                            'error': "Structured output validation failed (stage=result, path=$.events[1]): 'reason' is not of type 'object'",
                        },
                    }
                return {
                    'workflow_run_id': 'run-ok-2',
                    'data': {
                        'id': 'run-ok-2',
                        'workflow_id': 'wf-money',
                        'status': 'succeeded',
                        'outputs': {
                            'result_json': json.dumps({'message_id': 'm-drift', 'conversation_id': 'c-drift', 'processing_status': 'ok'}),
                            'state_json': json.dumps({'conversation_id': 'c-drift'}),
                        },
                    },
                }

        client = _FlakySchemaClient('http://127.0.0.1:9999/v1', api_key='app-schema-retry-key')
        res, ev = client.parse({'message_id': 'm-drift', 'conversation_id': 'c-drift', 'raw_text': '测试'}, state={}, history=[])
        self.assertEqual(calls[0], 2)
        self.assertEqual(res['processing_status'], 'ok')
        self.assertEqual(ev['workflow_run_id'], 'run-ok-2')
        self.assertEqual(client._circuit_breaker.snapshot()['consecutive_failures'], 0)

    def test_rebind_dify_model_preserves_schema_and_updates_all_llm_nodes(self):
        """图一：scripts/rebind_dify_model.py 一键切换行内模型，100% 保留 structured_output.schema 与连线。"""
        import yaml
        from scripts.rebind_dify_model import rebind_dsl_models

        doc = yaml.safe_load((ROOT / 'dify' / 'huaxia-context.yml').read_text(encoding='utf-8'))
        edges_before = list(doc['workflow']['graph']['edges'])
        updated, changes = rebind_dsl_models(
            doc,
            provider='langgenius/vllm/vllm',
            model_name='Bank-Qwen3-32B',
            vision_model_name='Bank-Qwen2.5-VL-32B',
            structured_output='keep',
            disable_thinking=True,
        )
        self.assertGreaterEqual(len(changes), 3)
        self.assertEqual(updated['workflow']['graph']['edges'], edges_before)
        for ch in changes:
            self.assertEqual(ch['after']['provider'], 'langgenius/vllm/vllm')
            self.assertFalse(ch['after']['completion_params'].get('enable_thinking'))
            if ch['is_vision']:
                self.assertEqual(ch['after']['name'], 'Bank-Qwen2.5-VL-32B')
            else:
                self.assertEqual(ch['after']['name'], 'Bank-Qwen3-32B')
                self.assertTrue(ch['after']['has_schema'])
                self.assertTrue(ch['after']['structured_output_enabled'])


if __name__ == '__main__':
    unittest.main()
