"""资金核心引擎与 8,192 提示词 Code Review P0 (8项) / P1 (6项) / P1-A3 回归测试。"""
from __future__ import annotations

import copy
import json
from pathlib import Path
import unittest
from unittest import mock

from huaxia import context_engine as ce
from huaxia import context_workflow as cw
from huaxia import conversation_state
from huaxia import model_json_check as mjc
from huaxia import quote_conditions as qc
from huaxia import repo_rules
from huaxia import source_evidence as se
from huaxia import utterance
from huaxia import workflow_wire as ww
from huaxia.context_collateral import attach_collateral
from huaxia.context_guards import (
    CG_CONDITION,
    CG_CONDITIONAL,
    CG_DEAL_NEGATION,
    cg_nonassertive_instruction,
)
from huaxia.funding_blocks_pkg import inquiries as fb_inquiries
from huaxia.funding_blocks_pkg import structured as fb_structured
from huaxia.money_workflow import compaction as mw_compaction
from huaxia.money_workflow import orchestration as mw_orch
from huaxia.money_workflow import rules_bridge as mw_bridge
from huaxia.repo_parser.rules import sync_repo_deals

ROOT = Path(__file__).resolve().parents[1]


def _msg(mid: str, raw: str, *, direction: str = 'received', minute: int = 0,
         conv: str = 'cr-money-p0-p1', **extra) -> dict:
    hh = 9 + (minute // 60)
    mm = minute % 60
    return {
        'message_id': mid,
        'conversation_id': conv,
        'source_account_id': 'desk-ours',
        'conversation_type': 'single',
        'sender_id': 'ours-1' if direction == 'sent' else 'peer-1',
        'message_direction': direction,
        'message_time': f'2026-12-25T{hh:02d}:{mm:02d}:00+08:00',
        'content_type': 'text',
        'source_text_complete': True,
        'raw_text': raw,
        **extra,
    }


def _prep(msg: dict, state: dict | None = None, history: list | None = None) -> tuple[dict, dict, dict]:
    packed = cw.prepare_context(
        json.dumps(msg, ensure_ascii=False),
        json.dumps(state or {}, ensure_ascii=False),
        json.dumps(history or [], ensure_ascii=False),
    )
    res = ww.loads_workflow_object(packed['result_json'], 'result') if packed.get('result_json') and packed['result_json'] != '{}' else {}
    st = ww.loads_workflow_object(packed['state_json'], 'state') if packed.get('state_json') else {}
    return packed, res, st


class TestP0E1AndP1E5Prompts(unittest.TestCase):
    """P0-E1 + P1-E5: 资金提示词方向口径修复、关键边界与 7 条回购规则补回、字数与小额口径对齐。"""

    def test_prompts_direction_split_boundaries_and_length(self):
        events_txt = (ROOT / 'prompts/context-events.txt').read_text(encoding='utf-8')
        collat_txt = (ROOT / 'prompts/context-collateral-events.txt').read_text(encoding='utf-8')

        for name, txt in (('context-events.txt', events_txt), ('context-collateral-events.txt', collat_txt)):
            with self.subTest(prompt=name):
                # P0-E1: 拆回准确双句，严禁再把 received "X借/出" 一概写成方向为出
                self.assertNotIn('received说“X借/出…”', txt)
                self.assertIn('received说“X借…”→', txt)
                self.assertIn('本方方向为出', txt)
                self.assertIn('received说“X出…”→', txt)
                self.assertIn('本方方向为借', txt)

                # 3 条关键边界
                self.assertIn('跨日私聊明确引用修改原业务日状态，日期变化不构成新建理由', txt)
                self.assertIn('引用内容本身不属于当前发送人的新指令或新报价', txt)
                self.assertIn('resolve_issues', txt)
                self.assertIn('严禁滥用', txt)

                # 保留既有单测精确字句
                self.assertIn('华夏银行', txt)
                self.assertIn('华夏基金', txt)
                self.assertIn('严禁把对手(received)自称的“我方/本方”', txt)

                # P0-E8: 不再写死低于 1 万元一律丢弃
                self.assertNotIn('低于1万元不作为有效金额', txt)
                self.assertNotIn('低于1万元不落地', txt)
                self.assertNotIn('所有面额/金额不低于1万元', txt)
                self.assertIn('0.1万', txt)
                self.assertIn('5000元', txt)

                # 远低于 8,192 上限
                self.assertLess(len(txt), 5500)

        # P1-E5: context-collateral-events.txt 补回 7 条核心回购规则且控制在 ~4,800 字以内
        self.assertLessEqual(len(collat_txt), 4800)
        for phrase in (
            '7天3000万，出不？',
            '无既有询价时“金额+期限”亦open',
            '裸数字/裸户名依上文问题判读',
            '市场广播不自动覆盖已议价',
            '46给你吧',
            '只改第一笔，第二笔保持',
            '明确改户名/机构/交易员须update提新值',
            '产品名不自动充账户名',
        ):
            self.assertIn(phrase, collat_txt)


class TestP0E2BareSubOneMoney(unittest.TestCase):
    """P0-E2: 资金快路径无单位裸小数 0<v<1 亿元金额识别与低利率保护。"""

    def test_bare_sub_one_parsed_as_yi_and_low_rate_protected(self):
        r1 = repo_rules.parse_repo('出隔夜 0.2')
        self.assertIsNotNone(r1)
        it1 = r1['items'][0]
        self.assertEqual(it1['amount_wan'], 2000.0)
        self.assertIsNone(it1.get('rate_pct'))
        self.assertEqual(it1['tenor'], '1D')
        self.assertEqual(it1['funding_direction'], '出')

        r2 = repo_rules.parse_repo('出隔夜 0.2 1.5')
        self.assertIsNotNone(r2)
        it2 = r2['items'][0]
        self.assertEqual(it2['amount_wan'], 2000.0)
        self.assertEqual(it2['rate_pct'], 1.5)

        r3 = repo_rules.parse_repo('出隔夜 0.5 1.5')
        self.assertIsNotNone(r3)
        it3 = r3['items'][0]
        self.assertEqual(it3['amount_wan'], 5000.0)
        self.assertEqual(it3['rate_pct'], 1.5)

        # 低利率保护：已有明确金额时 0.85 为利率而非金额
        r_low = repo_rules.parse_repo('出隔夜 0.85 5000万')
        self.assertIsNotNone(r_low)
        it_low = r_low['items'][0]
        self.assertEqual(it_low['rate_pct'], 0.85)
        self.assertEqual(it_low['amount_wan'], 5000.0)

        # 无其他金额和利率时 0.85 仍为低利率
        r_low_only = repo_rules.parse_repo('出隔夜 0.85')
        self.assertIsNotNone(r_low_only)
        self.assertEqual(r_low_only['items'][0]['rate_pct'], 0.85)
        self.assertIsNone(r_low_only['items'][0].get('amount_wan'))

        # 带百分号 0.2% 仍为利率
        r_pct = repo_rules.parse_repo('出隔夜 0.2%')
        self.assertIsNotNone(r_pct)
        self.assertEqual(r_pct['items'][0]['rate_pct'], 0.2)
        self.assertIsNone(r_pct['items'][0].get('amount_wan'))


class TestP0E3ConditionalDealGuard(unittest.TestCase):
    """P0-E3: 条件句成交拦截全覆盖对齐。"""

    def test_conditional_deals_blocked_and_nonconditional_preserved(self):
        m0 = _msg('cond-0', '青禾2号借7D 3000万 1.5%', direction='sent', minute=0, conv='cr-cond')
        st0 = ce.apply_events(
            m0, ce.initial_state(m0),
            [{'event_type': 'open', 'fields': {
                'our_account_raw': '青禾2号', 'funding_direction': '借',
                'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5,
            }}],
        )['state']

        blocked_cases = [
            '只要明天利率不变，成交',
            '等领导审批通过，成交',
            '万一明天降息，done',
            '除非今天清算，成交',
            '一旦批准，成交',
            '没通过，成交',
            '未批准，done',
            '等风控回话，成交',
            '待定，成交',
            '考虑一下，成交',
        ]
        for text in blocked_cases:
            with self.subTest(blocked=text):
                self.assertTrue(cg_nonassertive_instruction(text), text)
                self.assertTrue(bool(CG_CONDITIONAL.search(text) or CG_CONDITION.search(text)), text)
                self.assertTrue(bool(CG_DEAL_NEGATION.search(text) or CG_CONDITION.search(text)), text)
                # utterance.py 不把条件前件与成交拆散
                plan = conversation_state.conversation_plan(_msg('u-1', text, conv='cr-cond'), 'money')
                self.assertEqual(len(plan), 1, (text, plan))
                # sync_repo_deals 绝不签出成交单
                m_c = _msg('cond-1', text, direction='received', minute=1, conv='cr-cond')
                st_cur = copy.deepcopy(st0)
                res_cur = {
                    'message_id': 'cond-1', 'processing_status': 'ok', 'changes': [],
                    'current_results': copy.deepcopy(st_cur['inquiries']), 'message_analysis': {},
                }
                deals = sync_repo_deals(st_cur, res_cur, m_c, deal_condition_rule='oral_required')
                self.assertEqual(deals, [], text)
                self.assertEqual(st_cur['deals'], [], text)

        # 对照：无条件口头成交正常签单；非条件「我只要3000万」不误拦
        self.assertFalse(cg_nonassertive_instruction('价格不变，成交'))
        self.assertFalse(bool(CG_CONDITIONAL.search('我只要3000万')))
        self.assertFalse(bool(CG_CONDITION.search('我只要3000万')))
        m_ok = _msg('cond-ok', '价格不变，成交', direction='received', minute=2, conv='cr-cond')
        st_ok = copy.deepcopy(st0)
        res_ok = {
            'message_id': 'cond-ok', 'processing_status': 'ok', 'changes': [],
            'current_results': copy.deepcopy(st_ok['inquiries']), 'message_analysis': {},
        }
        deals_ok = sync_repo_deals(st_ok, res_ok, m_ok, deal_condition_rule='oral_required')
        self.assertEqual(len(deals_ok), 1)


class TestP0E4QuoteLimitsAndStartDate(unittest.TestCase):
    """P0-E4: 起息/起算不误触发起量门槛，支持千分位逗号金额，无单位数字须 >=50 或接单笔。"""

    def test_start_date_not_threshold_and_comma_ticket_supported(self):
        for txt in ('出7D 1亿 1.5% T+0起息', '出7D 1亿 1.5% 20261225起息',
                    '出7D 1亿 1.5% 20261225起算'):
            with self.subTest(txt=txt):
                lim = ce._quote_limits(txt)
                self.assertIsNone(lim['min_ticket_wan'])
                self.assertFalse(lim['unresolved_quote_conditions'])
                self.assertTrue(ce._exact_money_terms(txt, [10000.0], [1.5]))
        # T+0 中的 0 < 50 且无单笔前缀，不触发 _quote_limits 的起量 marker
        lim_t0 = ce._quote_limits('出7D 1亿 1.5% T+0 起')
        self.assertIsNone(lim_t0['min_ticket_wan'])
        self.assertFalse(lim_t0['unresolved_quote_conditions'])

        lim_comma = ce._quote_limits('出7D 1.5% 单笔5,000万起')
        self.assertEqual(lim_comma['min_ticket_wan'], 5000.0)
        self.assertFalse(lim_comma['unresolved_quote_conditions'])

        lim_comma_unitless = ce._quote_limits('出7D 1.5% 单笔5,000起')
        self.assertEqual(lim_comma_unitless['min_ticket_wan'], 5000.0)
        self.assertFalse(lim_comma_unitless['unresolved_quote_conditions'])

        # 真实不可解析门槛仍标记 unresolved
        lim_unres = ce._quote_limits('出7D 1.5% 最低量另议')
        self.assertIsNone(lim_unres['min_ticket_wan'])
        self.assertTrue(lim_unres['unresolved_quote_conditions'])
        self.assertFalse(ce._exact_money_terms('出7D 1.5% 单笔5,000万起', [5000.0], [1.5]))


class TestP0E5TotalAmountWithMinTicket(unittest.TestCase):
    """P0-E5: 总报量 + 单笔起量并存时绝不抹除总报量。"""

    def test_total_plus_ticket_preserved_across_engine_and_funding_blocks(self):
        # 1) 端到端 prepare_context: 出7d 2e 1.5 单笔5000起
        m = _msg('tpt-1', '出7d 2e 1.5 单笔5000起', direction='received', conv='cr-p0e5')
        packed, res, _ = _prep(m)
        self.assertEqual(packed['fast'], 'yes')
        q = res['quote_results'][0]
        self.assertEqual(q['fields']['amount_wan'], 20000.0)
        self.assertEqual(q['min_ticket_wan'], 5000.0)
        self.assertEqual(q['fields']['ticket_label'], '单笔≥5000万')

        # 2) context_engine.apply_events 直接非结构化 quote 事件
        ev = {'event_type': 'quote', 'fields': {
            'funding_direction': '借', 'tenor': '7D', 'amount_wan': 20000.0, 'rate_pct': 1.5,
        }}
        out = ce.apply_events(m, ce.initial_state(m), [ev])
        self.assertEqual(out['processing_status'], 'ok')
        self.assertEqual(out['quote_results'][0]['fields']['amount_wan'], 20000.0)
        self.assertEqual(out['quote_results'][0]['min_ticket_wan'], 5000.0)

        # 3) 总量与单笔起量数值相同（5000万总报量 + 单笔5000万起）仍保留总报量
        m_eq = _msg('tpt-eq', '出7d 5000万 1.5 单笔5000万起', direction='received', conv='cr-p0e5-eq')
        out_eq = ce.apply_events(m_eq, ce.initial_state(m_eq), [{
            'event_type': 'quote',
            'fields': {'funding_direction': '借', 'tenor': '7D', 'amount_wan': 5000.0, 'rate_pct': 1.5},
        }])
        self.assertEqual(out_eq['quote_results'][0]['fields']['amount_wan'], 5000.0)
        self.assertEqual(out_eq['quote_results'][0]['min_ticket_wan'], 5000.0)

        # 4) 仅有单笔起量、无总报量时仍剥除误填的 amount_wan
        m_only = _msg('tpt-only', '出7d 1.5 单笔5000万起', direction='received', conv='cr-p0e5-only')
        out_only = ce.apply_events(m_only, ce.initial_state(m_only), [{
            'event_type': 'quote',
            'fields': {'funding_direction': '借', 'tenor': '7D', 'amount_wan': 5000.0, 'rate_pct': 1.5},
        }])
        self.assertIsNone(out_only['quote_results'][0]['fields']['amount_wan'])
        self.assertEqual(out_only['quote_results'][0]['min_ticket_wan'], 5000.0)

        # 5) fb_offer_events 剥除起量后保留总报量
        eng = vars(ce)
        m_grade = _msg('tpt-g', '出7d 2e 1.5 单笔5000起 AA+', direction='received', conv='cr-p0e5-g')
        evs = fb_structured.fb_offer_events(m_grade, ce.initial_state(m_grade), eng)
        self.assertIsNotNone(evs)
        self.assertEqual(evs[0]['fields']['amount_wan'], 20000.0)
        m_grade2 = _msg('tpt-g2', '出7d 2e 1.5 单笔5000万起 AA+', direction='received', conv='cr-p0e5-g2')
        evs2 = fb_structured.fb_offer_events(m_grade2, ce.initial_state(m_grade2), eng)
        self.assertIsNotNone(evs2)
        self.assertEqual(evs2[0]['fields']['amount_wan'], 20000.0)

        # 6) fb_offers_with_conditions 剥除起量后保留总报量
        m_cond = _msg('tpt-c', '出7d 2e 1.5 单笔5000起\n出14d 1e 1.51 单笔3000万起\n宽松对券',
                      direction='received', conv='cr-p0e5-c')
        lines = [x.strip() for x in m_cond['raw_text'].splitlines() if x.strip()]
        res_c = fb_inquiries.fb_offers_with_conditions(m_cond, ce.initial_state(m_cond), eng, lines, mw_bridge._guard_handler)
        self.assertIsNotNone(res_c)
        self.assertEqual([q['fields']['amount_wan'] for q in res_c['quote_results']], [20000.0, 10000.0])
        self.assertEqual([q['min_ticket_wan'] for q in res_c['quote_results']], [5000.0, 3000.0])


class TestP0E6DeclaredCountListSpan(unittest.TestCase):
    """P0-E6: 声明总笔数前缀与 >=3 笔产品清单合并为同一 ticket 块，触发笔数守恒拒收。"""

    def test_declared_count_mismatch_rejected_atomically(self):
        for raw in (
            '四笔资金：青禾1号借隔夜1亿；青禾2号借7D 2亿；青禾3号借14D 3亿',
            '四笔资金：\n青禾1号借隔夜1亿\n青禾2号借7D 2亿\n青禾3号借14D 3亿',
            '共4笔：青禾1号借隔夜1亿；青禾2号借7D 2亿；青禾3号借14D 3亿',
        ):
            with self.subTest(raw=raw):
                spans = utterance.money_document_spans(raw)
                self.assertEqual(spans, [(0, len(raw), 'ticket')])
                m = _msg('cnt-bad', raw, direction='sent', conv='cr-p0e6')
                packed, res, st = _prep(m)
                self.assertEqual(packed['fast'], 'yes')
                self.assertEqual(res['processing_status'], 'needs_clarification')
                self.assertEqual((res.get('message_analysis') or {}).get('fact_kind'), 'UNCONFIRMED_LIST')
                self.assertEqual(st.get('inquiries') or [], [])

        # 对照：笔数一致时正常建立 3 笔询价
        ok_raw = '三笔资金：青禾1号借隔夜1亿；青禾2号借7D 2亿；青禾3号借14D 3亿'
        self.assertEqual(utterance.money_document_spans(ok_raw), [(0, len(ok_raw), 'ticket')])
        packed_ok, res_ok, st_ok = _prep(_msg('cnt-ok', ok_raw, direction='sent', conv='cr-p0e6-ok'))
        self.assertEqual(packed_ok['fast'], 'yes')
        self.assertEqual(res_ok['processing_status'], 'ok')
        self.assertEqual(len(st_ok['inquiries']), 3)


class TestP0E7MultiUnitHistoricalSource(unittest.TestCase):
    """P0-E7: 多句后置 _money_unit_evidence 不误回滚合法跨消息引用字段，仍拦截伪造字段。"""

    def test_cross_message_referenced_field_allowed_and_forged_rejected(self):
        # 第 1 轮：对手报 7D 1.6% 行情（我方可承接方向为借）
        m1 = _msg('m1', '出7D 1.6%', direction='received', minute=0, conv='cr-p0e7')
        st1 = ce.apply_events(m1, ce.initial_state(m1), [{
            'event_type': 'quote',
            'fields': {'funding_direction': '借', 'tenor': '7D', 'rate_pct': 1.6},
        }])['state']

        # 第 2 轮：多句慢路消息（单位1按 m1 报价承接 7D 3000万并给户名；单位2另开 14D 5000万）
        m2 = _msg('m2', '青禾1号借7D 3000万 帮我记下；另开青禾2号借14D 5000万 1.55% 帮我记下',
                  direction='sent', minute=1, conv='cr-p0e7')
        plan = mw_orch._money_plan(m2, st1, vars(ce))
        self.assertEqual(len(plan), 2, plan)

        refs = {'msg-0': 'm2', 'msg-1': 'm1'}
        parsed_ok = {
            'events': [
                {
                    'event_type': 'open',
                    'fields': {
                        'our_account_raw': '青禾1号', 'funding_direction': '借',
                        'tenor': '7D', 'amount_wan': 3000.0, 'rate_pct': 1.6,
                    },
                    'field_sources': {
                        'our_account_raw': ['msg-0'], 'funding_direction': ['msg-0'],
                        'tenor': ['msg-0'], 'amount_wan': ['msg-0'], 'rate_pct': ['msg-1'],
                    },
                },
                {
                    'event_type': 'open',
                    'fields': {
                        'our_account_raw': '青禾2号', 'funding_direction': '借',
                        'tenor': '14D', 'amount_wan': 5000.0, 'rate_pct': 1.55,
                    },
                    'field_sources': {
                        'our_account_raw': ['msg-0'], 'funding_direction': ['msg-0'],
                        'tenor': ['msg-0'], 'amount_wan': ['msg-0'], 'rate_pct': ['msg-0'],
                    },
                },
            ],
        }
        ungrounded = []
        answers = mw_orch._money_unit_evidence(
            parsed_ok, plan, vars(ce), ungrounded=ungrounded, current_mid='m2', refs=refs,
        )
        self.assertEqual(ungrounded, [])
        self.assertEqual(len(answers[0]['events']), 1)
        self.assertEqual(len(answers[1]['events']), 1)

        # 端到端 _money_post_units 校验通过并成功落账两笔询价（含跨消息引用利率 1.6%）
        merged = mw_orch._money_post_units(m2, copy.deepcopy(st1), plan, vars(ce), '[]', parsed_ok, refs, False)
        self.assertEqual(merged['processing_status'], 'ok', merged.get('issues'))
        self.assertEqual(len(merged['state']['inquiries']), 2)
        self.assertEqual(merged['state']['inquiries'][0]['fields']['rate_pct'], 1.6)
        self.assertEqual(merged['state']['inquiries'][1]['fields']['rate_pct'], 1.55)

        # 反例1：声称来自历史 msg-1 但数值 9.99 在 m1 不存在 -> apply_events 拒绝并原子回滚
        parsed_forged_hist = copy.deepcopy(parsed_ok)
        parsed_forged_hist['events'][0]['fields']['rate_pct'] = 9.99
        rolled1 = mw_orch._money_post_units(m2, copy.deepcopy(st1), plan, vars(ce), '[]', parsed_forged_hist, refs, False)
        self.assertEqual(rolled1['processing_status'], 'needs_clarification')
        self.assertEqual(len(rolled1['state']['inquiries']), 0)

        # 反例2：声称来自当句 msg-0 但数值 9.99 未出现 -> _money_unit_evidence 直接拦截并回滚
        parsed_forged_local = copy.deepcopy(parsed_ok)
        parsed_forged_local['events'][1]['fields']['rate_pct'] = 9.99
        ungrounded2 = []
        mw_orch._money_unit_evidence(
            parsed_forged_local, plan, vars(ce), ungrounded=ungrounded2, current_mid='m2', refs=refs,
        )
        self.assertIn('NUMBER_NOT_IN_SOURCE', ungrounded2)


class TestP0E8ExplicitUnitSmallAmounts(unittest.TestCase):
    """P0-E8: 明示单位正数小额金额一律放行，无单位裸数保留 >=1 约束。"""

    def test_explicit_unit_small_amounts_and_deltas_and_collateral_face(self):
        for txt, amt in (
            ('青禾1号出7D 0.1万 1.5%', 0.1),
            ('青禾1号出7D 0.5万 1.5%', 0.5),
            ('青禾1号出7D 5000元 1.5%', 0.5),
            ('青禾1号出7D 1000元 1.5%', 0.1),
            ('青禾1号出7D 1亿+0.1万 1.5%', 10000.1),
        ):
            with self.subTest(txt=txt):
                self.assertTrue(ce._exact_money_terms(txt, [amt], [1.5]))
                m = _msg(f'sm-{amt}', txt, direction='sent', conv='cr-p0e8')
                out = ce.apply_events(m, ce.initial_state(m), [{
                    'event_type': 'open',
                    'fields': {
                        'our_account_raw': '青禾1号', 'funding_direction': '出',
                        'tenor': '7D', 'amount_wan': amt, 'rate_pct': 1.5,
                    },
                }])
                self.assertEqual(out['processing_status'], 'ok', out.get('issues'))
                self.assertAlmostEqual(out['current_results'][0]['fields']['amount_wan'], amt, places=4)

        # 非正数仍拒收
        self.assertFalse(ce._exact_money_terms('出7D 0万 1.5%', [0.0], [1.5]))
        self.assertFalse(ce._exact_money_terms('出7D -0.5万 1.5%', [], [1.5]))

        # amount_delta_wan 放行带单位小额增量（加0.5万 / 加5000元），拒绝无单位小额（加0.5）和 0
        m0 = _msg('d0', '青禾1号出7D 1000万 1.5%', direction='sent', minute=0, conv='cr-p0e8-d')
        st0 = ce.apply_events(m0, ce.initial_state(m0), [{
            'event_type': 'open',
            'fields': {'our_account_raw': '青禾1号', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 1000.0, 'rate_pct': 1.5},
        }])['state']
        iid = st0['inquiries'][0]['inquiry_id']

        for mid, txt in (('d1', '加0.5万'), ('d2', '加5000元')):
            out_d = ce.apply_events(_msg(mid, txt, direction='sent', minute=1, conv='cr-p0e8-d'), copy.deepcopy(st0), [{
                'event_type': 'update', 'target_id': iid, 'amount_delta_wan': 0.5, 'fields': {},
            }])
            self.assertEqual(out_d['processing_status'], 'ok', (txt, out_d.get('issues')))
            self.assertAlmostEqual(out_d['current_results'][0]['fields']['amount_wan'], 1000.5, places=4)

        out_bare = ce.apply_events(_msg('d3', '加0.5', direction='sent', minute=1, conv='cr-p0e8-d'), copy.deepcopy(st0), [{
            'event_type': 'update', 'target_id': iid, 'amount_delta_wan': 0.5, 'fields': {},
        }])
        self.assertEqual(out_bare['processing_status'], 'needs_clarification')

        # 押券面额修改放行带明确单位的小额正数（0.5万 / 5000元）
        c1 = _msg('cf-1', '验券\n240205.IB 5000万', direction='sent', minute=0, conv='cr-p0e8-cf')
        o1 = attach_collateral(ce.apply_events(c1, ce.initial_state(c1), [{'event_type': 'collateral'}]), c1)
        self.assertEqual(len(o1['state']['collateral_records']), 1)
        for mid, txt in (('cf-2', '240205.IB 面额改为0.5万'), ('cf-3', '240205.IB 面额改为5000元')):
            cm = _msg(mid, txt, direction='sent', minute=1, conv='cr-p0e8-cf', reply_to_message_id='cf-1')
            o2 = attach_collateral(ce.apply_events(cm, copy.deepcopy(o1['state']), [{'event_type': 'collateral'}]), cm)
            self.assertEqual(o2['processing_status'], 'ok', (txt, o2.get('issues')))
            self.assertAlmostEqual(o2['state']['collateral_records'][0]['bond_items'][0]['face_amount_wan'], 0.5, places=4)


class TestP1E1StandaloneOnesNotAmount(unittest.TestCase):
    """P1-E1: 单独 1/11/111 严禁当金额。"""

    def test_presence_ones_never_parsed_as_amount(self):
        self.assertEqual(se.numeric_source_values('11，出7d', 'amount_wan', contextual=True), [])
        self.assertEqual(se.numeric_source_values('111，出隔夜 1.5%', 'amount_wan', contextual=True), [])
        self.assertEqual(se.numeric_source_values('1，借7d', 'amount_wan'), [])
        # 明示单位 11万 正常保留
        self.assertEqual(se.numeric_source_values('11万 出7d', 'amount_wan'), [11.0])
        # repo_rules 不把 11 当金额
        self.assertIsNone(repo_rules.parse_repo('11 出7d 1.5'))

        # pending_question=amount_wan 下，1 / 11 / 111 / 11? 严禁落地为金额
        m0 = _msg('p1e1-0', '借7D', direction='sent', minute=0, conv='cr-p1e1')
        st0 = ce.apply_events(m0, ce.initial_state(m0), [
            {'event_type': 'open', 'fields': {'funding_direction': '借', 'tenor': '7D'}},
        ])['state']
        iid = st0['inquiries'][0]['inquiry_id']
        st0['pending_question'] = {'question_field': 'amount_wan', 'target_id': iid, 'message_id': 'q0', 'asked_by': 'received'}

        for tok, val in (('1', 1.0), ('11', 11.0), ('111', 111.0), ('11?', 11.0)):
            with self.subTest(tok=tok):
                m_ans = _msg(f'p1e1-{tok}', tok, direction='sent', minute=1, conv='cr-p1e1')
                out = ce.apply_events(m_ans, copy.deepcopy(st0), [{
                    'event_type': 'update', 'target_id': iid, 'fields': {'amount_wan': val},
                }])
                self.assertEqual(out['processing_status'], 'needs_clarification')
                self.assertIsNone(out['state']['inquiries'][0]['fields']['amount_wan'])

        # 对照：真实裸数字 2000 仍正常作答
        m_real = _msg('p1e1-2000', '2000', direction='sent', minute=2, conv='cr-p1e1')
        out_real = ce.apply_events(m_real, copy.deepcopy(st0), [{
            'event_type': 'update', 'target_id': iid, 'fields': {'amount_wan': 2000.0},
        }])
        self.assertEqual(out_real['processing_status'], 'ok')
        self.assertEqual(out_real['state']['inquiries'][0]['fields']['amount_wan'], 2000.0)


class TestP1E2RepriceTicketAndYield(unittest.TestCase):
    """P1-E2: 行情改价保留 ticket_condition/ticket_label/max_ticket_exclusive_wan + 裸 7d 1.55 退让给改价链。"""

    def test_qc_extra_and_reprice_preserves_ticket_and_bare_reprice_yields(self):
        for k in ('ticket_condition', 'ticket_label', 'max_ticket_exclusive_wan'):
            self.assertIn(k, qc.QC_EXTRA)

        # 1) 先报含起量行情，再报 7d涨1.55 -> 继承 ticket_condition / ticket_label / min_ticket_wan
        m1 = _msg('rp-1', '出7d 1.5 单笔5k起', direction='received', minute=0, conv='cr-p1e2')
        _, res1, st1 = _prep(m1)
        q1 = res1['quote_results'][0]
        self.assertEqual(q1['fields']['ticket_label'], '单笔≥5000万')

        m2 = _msg('rp-2', '7d涨1.55', direction='received', minute=1, conv='cr-p1e2')
        _, res2, st2 = _prep(m2, st1)
        q2 = res2['quote_results'][0]
        self.assertEqual(q2['fields']['rate_pct'], 1.55)
        self.assertEqual(q2['fields']['ticket_label'], '单笔≥5000万')
        self.assertEqual(q2['fields']['ticket_condition']['value'], 5000.0)
        self.assertEqual(q2['replaces_quote_id'], q1['quote_id'])

        # 2) 裸 '7d 1.55' 命中同发件人同期限活跃报价 -> structured_quote_events 退让返回 None
        m3 = _msg('rp-3', '7d 1.55', direction='received', minute=2, conv='cr-p1e2')
        self.assertIsNone(qc.structured_quote_events(m3, vars(ce), st1))
        # 由 apply_events 改价链执行：正确恢复方向、继承起量与 ticket_label 并取代原报价
        out3 = ce.apply_events(m3, copy.deepcopy(st1), [{
            'event_type': 'quote', 'fields': {'funding_direction': '借', 'tenor': '7D', 'rate_pct': 1.55},
        }])
        self.assertEqual(out3['processing_status'], 'ok', out3.get('issues'))
        q3 = out3['quote_results'][0]
        self.assertEqual(q3['fields']['funding_direction'], '借')
        self.assertEqual(q3['fields']['ticket_label'], '单笔≥5000万')
        self.assertEqual(q3['min_ticket_wan'], 5000.0)
        self.assertEqual(q3['replaces_quote_id'], q1['quote_id'])

        # 3) 空状态下裸 '7d 1.55' 仍由 structured_quote_events 正常解析
        evs_empty = qc.structured_quote_events(m3, vars(ce), ce.initial_state(m3))
        self.assertIsNotNone(evs_empty)
        self.assertEqual(evs_empty[0]['fields']['rate_pct'], 1.55)

        # 4) 含 max_ticket_exclusive_wan 的档位改价同样继承上限与标签
        parent_lt = {
            'quote_id': 'q-lt', 'source_message_id': 'm0',
            'fields': {
                'tenor': '7D', 'rate_pct': 1.5, 'funding_direction': '借',
                'max_ticket_exclusive_wan': 50000.0,
                'ticket_condition': {'field': 'single_amount_wan', 'operator': 'lt', 'value': 50000.0, 'unit': '万元'},
                'ticket_label': '单笔<5亿',
                'additional_conditions': {}, 'pricing_conditions': [],
            },
        }
        details = qc.qc_reprice_details(parent_lt, 1.55, m3)
        self.assertEqual(details['max_ticket_exclusive_wan'], 50000.0)
        self.assertEqual(details['ticket_label'], '单笔<5亿')
        self.assertEqual(details['ticket_condition']['operator'], 'lt')


class TestP1E3BusinessRecordsRefMeta(unittest.TestCase):
    """P1-E3: business_records 瘦身在 ref_mid 命中时强制保留 message_ids。"""

    def test_ref_mid_hit_preserves_message_ids_in_business_records(self):
        m1 = _msg('br-m1', '青禾1号出7D 5000万 1.5%', direction='sent', minute=0, conv='cr-p1e3')
        st1 = ce.apply_events(m1, ce.initial_state(m1), [{
            'event_type': 'open',
            'fields': {'our_account_raw': '青禾1号', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 5000.0, 'rate_pct': 1.5},
        }])['state']

        m2 = _msg('br-m2', '这笔发哪户？', direction='received', minute=1, conv='cr-p1e3', reply_to_message_id='br-m1')
        refs = {}
        pp = mw_orch.prepare_prompt(json.dumps(m2), json.dumps(st1), '[]', model_refs=refs)
        payload = json.loads(pp['payload_json'])
        biz = payload.get('business_records') or []
        self.assertEqual(len(biz), 1)
        self.assertIn('message_ids', biz[0])
        ref_alias = payload['reference']['reply_to_message_id']
        self.assertIn(ref_alias, biz[0]['message_ids'])


class TestP1E4GreetingAndMultiLineTotalTicketPublication(unittest.TestCase):
    """P1-E4: 问候前缀、还出及含总报量多行起量行情标 publication=True，_qc_tier_line 跳过总报量取起量。"""

    def test_publications_and_qc_tier_line(self):
        for txt, expected_count in (
            ('早安 出宽松7d少量 1.53', 1),
            ('早上好~出7d 1.5、14d 1.51~', 2),
            ('还出\n7d 1.5\n14d 1.52', 2),
            ('出7d 2e 1.5 单笔5k起\n出14d 1e 1.51 单笔3k起', 2),
            ('出7d 2e 1.5 单笔5k起\n借14d 1e 1.51 单笔3k起', 2),
        ):
            with self.subTest(txt=txt):
                m = _msg(f'pub-{expected_count}', txt, direction='received', conv=f'cr-p1e4-{hash(txt)}')
                packed, res, _ = _prep(m)
                self.assertEqual(packed['fast'], 'yes')
                quotes = res.get('quote_results') or []
                self.assertEqual(len(quotes), expected_count)
                self.assertTrue(all(q.get('publication') for q in quotes), quotes)
                self.assertEqual([r['intent'] for r in res['money_rows']], ['行情'] * expected_count)

        # 核实 _qc_tier_line 与多行总报量+起量同时保留总报量与单笔门槛
        t_item = qc._qc_tier_line('出7d 2e 1.5 单笔5k起')
        self.assertIsNotNone(t_item)
        self.assertEqual(t_item['amount_wan'], 20000.0)
        self.assertEqual(t_item['_gate'], ('gte', 5000.0))
        self.assertEqual(t_item['rate_pct'], 1.5)

        _, res_multi, _ = _prep(_msg('pub-m', '出7d 2e 1.5 单笔5k起\n出14d 1e 1.51 单笔3k起', conv='cr-p1e4-m'))
        self.assertEqual([q['fields']['amount_wan'] for q in res_multi['quote_results']], [20000.0, 10000.0])
        self.assertEqual([q['fields']['ticket_label'] for q in res_multi['quote_results']], ['单笔≥5000万', '单笔≥3000万'])


class TestP1E6UnifiedJsonStripping(unittest.TestCase):
    """P1-E6: model_json_check.py 与 money_workflow/compaction.py JSON 剥离口径完全一致。"""

    def test_consistent_accept_and_reject(self):
        schema = {
            'type': 'object', 'additionalProperties': False, 'required': ['events'],
            'properties': {'events': {'type': 'array', 'items': {'type': 'object', 'additionalProperties': False, 'properties': {}}}},
        }
        good_cases = [
            '<DETAILS open><summary>Thinking</summary>abc</details>\n<THINK>xyz</think>\n{"events":[]}',
            '<think mode="fast">step1</THINK><details>step2</DETAILS>```JSON\n{"events":[]}\n```',
            '```json\n{"events":[]}\n```',
            '{"events":[]}`',
            '{"events":[]}``',
        ]
        for raw in good_cases:
            with self.subTest(good=raw):
                chk = mjc.check_json(raw, schema)
                self.assertEqual(chk['ok'], 'yes', chk)
                unwrapped = mw_compaction._unwrap_model_json_text(raw)
                self.assertEqual(json.loads(unwrapped), {'events': []})

        bad_cases = [
            '<details open>unclosed {"events":[]}',
            '<THINK>unclosed {"events":[]}',
            '```json\n{"events":[]}',
            '{"events":[]}\n```',
            '{"events":[]}```',
            '{"events":[]}````',
        ]
        for raw in bad_cases:
            with self.subTest(bad=raw):
                chk = mjc.check_json(raw, schema)
                self.assertEqual(chk['ok'], 'no', (raw, chk))
                with self.assertRaises((ValueError, json.JSONDecodeError)):
                    json.loads(mw_compaction._unwrap_model_json_text(raw))


class TestP1A3SandboxGuard(unittest.TestCase):
    """P1-A3: _money_ignored 在 Dify 沙箱缺少 cc_withdraw / project_money_workflow_rows 时安全降级。"""

    def test_money_ignored_degrades_safely_in_sandbox(self):
        m_w = _msg('sb-w', '[withdraw msg] 验券', direction='sent', minute=1, conv='cr-p1a3')
        st = ce.initial_state(m_w)
        st['collateral_records'] = [{
            'record_id': 'c-1', 'source_message_ids': ['m-orig'],
            'request_sender_id': 'ours-1', 'request_direction': 'sent', 'bond_items': [],
        }]

        with mock.patch.dict(mw_bridge.__dict__, {'_DIFY_SANDBOX': True}, clear=False):
            mw_bridge.__dict__.pop('cc_withdraw', None)
            mw_bridge.__dict__.pop('project_money_workflow_rows', None)
            out1 = mw_bridge._money_ignored(copy.deepcopy(m_w), copy.deepcopy(st), 'WITHDRAWN_COPY', withdrawal_ref='m-orig')
            self.assertEqual(out1['processing_status'], 'needs_clarification')
            res1 = ww.loads_workflow_object(out1['result_json'], 'result')
            self.assertEqual(res1['issues'][0]['code'], 'REFERENCE_UNRESOLVED')

            out2 = mw_bridge._money_ignored(copy.deepcopy(m_w), copy.deepcopy(st), 'REFERENCE_SCOPE_MISMATCH')
            self.assertEqual(out2['processing_status'], 'needs_clarification')
            res2 = ww.loads_workflow_object(out2['result_json'], 'result')
            self.assertEqual(res2['issues'][0]['code'], 'REFERENCE_SCOPE_MISMATCH')


if __name__ == '__main__':
    unittest.main()
