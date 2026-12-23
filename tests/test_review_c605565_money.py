"""c605565 资金解析核心回归测试：3 项业务新规 + 审查 P0(8)/P1(10)/P2(1) 全覆盖。"""
import copy
import json
import random
import string
import time
import unittest

from huaxia import collateral_rules
from huaxia import context_amendments as ca
from huaxia import context_collateral as cc
from huaxia import context_engine as ce
from huaxia import context_fast_rules as cfr
from huaxia import context_guards as cg
from huaxia import context_workflow as cw
from huaxia import funding_blocks as fb
from huaxia import guard
from huaxia import quote_conditions as qc
from huaxia import repo_rules
from huaxia import source_evidence as se
from huaxia import workflow_wire as ww
from huaxia.repo_parser import contracts as repo_contracts
from huaxia.repo_parser import fuzzy_enrichment as fe
from huaxia.repo_parser import money_rows as mr
from huaxia.repo_parser import mq_format
from huaxia.repo_parser import ocr_projection as op
from huaxia.repo_parser import pipeline as repo_pipeline
from huaxia.repo_parser import rules as repo_parser_rules
from huaxia.repo_parser import targets as repo_targets


def _msg(mid, text, direction='sent', minute=0, conv='c-review', **extra):
    base = {
        'message_id': mid,
        'conversation_id': conv,
        'source_account_id': 'desk-hx',
        'sender_id': 'hx-trader' if direction == 'sent' else 'peer-trader',
        'message_direction': direction,
        'message_time': f'2026-12-22T10:{minute:02d}:00+08:00',
        'raw_text': text,
    }
    base.update(extra)
    return base


def _run_fast(msg, state=None):
    st_json = json.dumps(state, ensure_ascii=False) if isinstance(state, dict) else (state or '{}')
    out = cw.prepare_context(json.dumps(msg, ensure_ascii=False), st_json)
    if out.get('fast') == 'yes':
        res = ww.loads_workflow_object(out['result_json'], 'result')
        st = ww.loads_workflow_object(out['state_json'], 'state')
        return res, st, out
    return None, ww.loads_workflow_object(out['state_json'], 'state'), out


def _run_turn(msg, state=None):
    """按完整工作流口径执行单轮：先 prepare_context，未走快路径时以 noop 事件收尾（与真实口头成交/应答链路一致）。"""
    res, st, out = _run_fast(msg, state)
    if res is not None:
        return res, st, out
    st_json = json.dumps(state, ensure_ascii=False) if isinstance(state, dict) else (state or '{}')
    fin = cw.contextual_result(
        json.dumps({'events': [{'event_type': 'noop'}]}, ensure_ascii=False),
        json.dumps(msg, ensure_ascii=False),
        st_json,
    )
    res = ww.loads_workflow_object(fin['result_json'], 'result')
    st = ww.loads_workflow_object(fin['state_json'], 'state')
    return res, st, fin


def _open_two_inquiries(conv='c-two'):
    m1 = _msg('m1', '华夏合盈46号 出 7D 5000万 1.80%', 'sent', 1, conv=conv)
    _, st1, _ = _run_fast(m1)
    m2 = _msg('m2', '华夏合盈47号 出 7D 3000万 1.82%', 'sent', 2, conv=conv)
    _, st2, _ = _run_fast(m2, st1)
    return st2


class UserRule1UnitKAndMinAmountTests(unittest.TestCase):
    """用户新规 #1：3K = 3000万；全链路金额/面额不低于 1 万元。"""

    def test_k_equals_1000_wan_across_all_parsers(self):
        eng = vars(ce)
        self.assertEqual(ce._amounts('出隔夜 3K'), [3000.0])
        self.assertEqual(ce._amounts('出隔夜 5k'), [5000.0])
        self.assertEqual(cfr.fast_number('3K', eng), 3000.0)
        self.assertEqual(ca.am_amount('3', 'K', eng), 3000.0)
        self.assertEqual(qc.qc_wan('3K'), 3000.0)
        self.assertEqual(guard.amount_to_wan('3K'), 3000.0)
        self.assertEqual(guard.amount_to_wan('0.3亿'), 3000.0)
        self.assertEqual(guard.amount_to_wan('1万'), 1.0)
        self.assertEqual(guard.amount_to_wan('10000元'), 1.0)
        self.assertIn(3000.0, se.numeric_source_values('再来3K可以不', 'amount_wan'))

        parsed_repo = repo_rules.parse_repo('出隔夜3K 1.51%')
        self.assertIsNotNone(parsed_repo)
        self.assertEqual(parsed_repo['items'][0]['amount_wan'], 3000.0)

        parsed_col = collateral_rules.parse_collateral('102101540 21湖南发展MTN002 73k 95折')
        self.assertIsNotNone(parsed_col)
        self.assertEqual(parsed_col['items'][0]['bond_items'][0]['face_amount_wan'], 73000.0)

    def test_amounts_below_one_wan_rejected_everywhere(self):
        eng = vars(ce)
        # 2026-12-23 业务裁决：原文明确带单位的正数金额（5000元=0.5万、0.5万、0.1万）一律放行；
        # 仅 0/负数/无单位越界被拦截；无单位裸小数 0.1=1000万（0.1e）。
        self.assertEqual(ce._amounts('出隔夜 5000元'), [0.5])
        self.assertEqual(ce._amounts('出隔夜 0.5万'), [0.5])
        self.assertEqual(ce._amounts('出隔夜 0.3万'), [0.3])
        self.assertEqual(cfr.fast_number('5000元', eng), 0.5)
        self.assertEqual(cfr.fast_number('0.5万', eng), 0.5)
        self.assertEqual(ca.am_amount('0.5', '万', eng), 0.5)
        self.assertEqual(guard.amount_to_wan('5000元'), 0.5)
        self.assertEqual(guard.amount_to_wan('0.5万'), 0.5)
        self.assertEqual(guard.amount_to_wan('0.00005亿'), 0.5)
        for bad in ('0元', '0万', '-1万'):
            with self.assertRaises(ValueError):
                guard.amount_to_wan(bad)
        parsed_sub = repo_rules.parse_repo('出隔夜 5000元 1.50%')
        self.assertIsNotNone(parsed_sub)
        self.assertEqual(parsed_sub['items'][0]['amount_wan'], 0.5)
        parsed_col = collateral_rules.parse_collateral('102101540 21湖南发展MTN002 5000元 95折')
        self.assertIsNotNone(parsed_col)
        self.assertEqual(parsed_col['items'][0]['bond_items'][0]['face_amount_wan'], 0.5)

        # 利率 (<1%) 与折扣率 (<1) 不受干扰
        parsed_repo = repo_rules.parse_repo('出隔夜 5000万 0.85%')
        self.assertIsNotNone(parsed_repo)
        self.assertEqual(parsed_repo['items'][0]['rate_pct'], 0.85)
        self.assertEqual(parsed_repo['items'][0]['amount_wan'], 5000.0)

        # 模型误给 0 金额被拒绝落地
        m1 = _msg('m-sub', '出隔夜 0万 1.50%')
        out = ce.apply_events(m1, None, [{
            'event_type': 'open',
            'fields': {'funding_direction': '出', 'tenor': '1D', 'amount_wan': 0, 'rate_pct': 1.5},
        }])
        self.assertTrue(
            out['processing_status'] != 'ok'
            or not out['current_results']
            or out['current_results'][0]['fields'].get('amount_wan') is None
        )

        # 改量 <= 0 明确拦截，不得静默改写其他字段
        st1 = ce.apply_events(
            _msg('s1', '华夏合盈46号 出 7D 5000万 1.80%', 'sent', 1, conv='c-sub2'),
            None,
            [{'event_type': 'open', 'fields': {
                'our_account_raw': '华夏合盈46号', 'funding_direction': '出',
                'tenor': '7D', 'amount_wan': 5000, 'rate_pct': 1.80,
            }}],
        )['state']
        res_bad = ca.am_special(_msg('s2', '金额改为0万，利率改为1.99%', 'sent', 2, conv='c-sub2'), st1, eng)
        self.assertIsNotNone(res_bad)
        self.assertEqual(res_bad['processing_status'], 'needs_clarification')
        self.assertEqual(res_bad['state']['inquiries'][0]['fields']['amount_wan'], 5000.0)
        self.assertEqual(res_bad['state']['inquiries'][0]['fields']['rate_pct'], 1.80)

    def test_follow_on_3k_yields_3000_wan(self):
        parent = ce.apply_events(
            _msg('p1', '华夏合盈46号 出 4D 6050万 1.6%', 'sent', 1, conv='c-3k'),
            None,
            [{'event_type': 'open', 'fields': {
                'our_account_raw': '华夏合盈46号', 'funding_direction': '出',
                'tenor': '4D', 'amount_wan': 6050, 'rate_pct': 1.6,
            }}],
        )
        target = parent['current_results'][0]['inquiry_id']
        out = ce.apply_events(
            _msg('p2', '再来3K可以不', 'received', 2, conv='c-3k'),
            parent['state'],
            [{'event_type': 'update', 'target_id': target,
              'fields': {'amount_wan': 3000, 'tenor': '4D', 'funding_direction': '出', 'rate_pct': 1.6}}],
        )
        self.assertEqual(out['processing_status'], 'ok')
        self.assertEqual(out['current_results'][1]['fields']['amount_wan'], 3000.0)


class UserRule2CollateralDiscountAndDedupeTests(unittest.TestCase):
    """用户新规 #2：验券/对券质押率(打折-5/打折-10)保留 + 债券代码/简称配对去重。"""

    def test_discount_minus_5_and_10_with_and_without_spaces(self):
        cases = [
            ('102101540   21湖南发展MTN002 打折-5', '打折-5', 0.95),
            ('102101540   21湖南发展MTN002 打折 -5', '打折 -5', 0.95),
            ('102101540   21湖南发展MTN002 打折-10', '打折-10', 0.9),
            ('102101540   21湖南发展MTN002打折-5', '打折-5', 0.95),
        ]
        for raw, exp_raw, exp_ratio in cases:
            with self.subTest(raw=raw):
                parsed = collateral_rules.parse_collateral(raw)
                self.assertIsNotNone(parsed)
                bonds = parsed['items'][0]['bond_items']
                self.assertEqual(len(bonds), 1)
                bond = bonds[0]
                self.assertEqual(bond['bond_code'], '102101540')
                self.assertEqual(bond['bond_name_raw'], '21湖南发展MTN002')
                self.assertEqual(bond['discount_raw'], exp_raw)
                self.assertAlmostEqual(bond['discount_ratio'], exp_ratio, places=4)
                # 必须通过逐字证据校验
                self.assertIn(bond['discount_raw'], raw)

    def test_unresolved_multi_history_collateral_preserves_discount_to_money_rows(self):
        # 两条历史对券单导致回复目标未唯一确定
        m1 = _msg('c1', '帮忙看下券\n102101540 21湖南发展MTN002 5000万', 'sent', 1, conv='c-col')
        _, st1, _ = _run_fast(m1)
        m2 = _msg('c2', '再看下这组\n102101540 21湖南发展MTN002 3000万', 'sent', 2, conv='c-col')
        _, st2, _ = _run_fast(m2, st1)
        m3 = _msg('c3', '102101540   21湖南发展MTN002 打折-5\n102280123   22测试MTN001 打折-10', 'received', 3, conv='c-col')
        r3, st3, _ = _run_fast(m3, st2)
        self.assertIsNotNone(r3)
        msg_items = r3.get('message_items') or []
        self.assertEqual(len(msg_items), 1)
        self.assertIn('COLLATERAL_REPLY_TARGET_UNRESOLVED', msg_items[0].get('issues', []))
        bonds = msg_items[0]['bond_items']
        self.assertEqual(len(bonds), 2)
        self.assertEqual(bonds[0]['reported_discount_raw'], '打折-5')
        self.assertAlmostEqual(bonds[0]['reported_discount_ratio'], 0.95)
        self.assertEqual(bonds[1]['reported_discount_raw'], '打折-10')
        self.assertAlmostEqual(bonds[1]['reported_discount_ratio'], 0.9)

        # money_rows 展示层也必须透出质押折扣率
        col_rows = [row for row in (r3.get('money_rows') or []) if row.get('bond_code') in ('102101540', '102280123')]
        self.assertEqual(len(col_rows), 2)
        by_code = {row['bond_code']: row for row in col_rows}
        self.assertEqual(by_code['102101540']['discount'], 95.0)
        self.assertEqual(by_code['102280123']['discount'], 90.0)

    def test_bond_code_and_name_paired_deduplication(self):
        raw = '102101540   21湖南发展MTN002 打折-5'

        # 1) fuzzy_enrichment._collateral_mentions 过滤嵌套 span + 配对产出 1 条
        class _FakeBondSvc:
            def fuzzy_match_cached(self, payload, **kwargs):
                return {'matches': [{
                    'entity_id': 'B-1', 'entity_type': 'bond', 'code': '102101540.IB',
                    'short_name': '21湖南发展MTN002', 'score': 1.0,
                }]}

        hits = [
            {'start': 0, 'end': 9, 'repo_role': 'collateral_bond', 'entity_type': 'bond'},
            {'start': 12, 'end': 24, 'repo_role': 'collateral_bond', 'entity_type': 'bond'},
            # 嵌套子串（不含年份前缀）
            {'start': 14, 'end': 24, 'repo_role': 'collateral_bond', 'entity_type': 'bond'},
        ]
        mentions = fe._collateral_mentions(raw, hits, _FakeBondSvc(), [])
        self.assertEqual(len(mentions), 1)
        self.assertEqual(mentions[0]['code'], '102101540.IB')
        self.assertEqual(mentions[0]['short_name'], '21湖南发展MTN002')

        # 2) context_collateral 去重同源行拆分的代码+简称+合并 3 条为 1 条
        dup_bonds = [
            {'bond_code': '102101540', 'bond_name_raw': None, 'evidence_text': '102101540'},
            {'bond_code': None, 'bond_name_raw': '21湖南发展MTN002', 'evidence_text': '21湖南发展MTN002'},
            {'bond_code': '102101540', 'bond_name_raw': '21湖南发展MTN002', 'discount_raw': '打折-5', 'discount_ratio': 0.95, 'evidence_text': raw},
        ]
        deduped = cc._cc_dedupe_paired_bonds(dup_bonds, raw)
        self.assertEqual(len(deduped), 1)
        self.assertEqual(deduped[0]['bond_code'], '102101540')
        self.assertEqual(deduped[0]['bond_name_raw'], '21湖南发展MTN002')
        self.assertAlmostEqual(deduped[0]['discount_ratio'], 0.95)


class UserRule3SummedAmountsTests(unittest.TestCase):
    """用户新规 #3：加总金额合并为一笔询价 + 冗余兼容多余 + 号。"""

    def test_summed_with_trailing_unit_opens_single_inquiry(self):
        text = '出隔夜 5.24+1.25+10亿'
        parsed = repo_rules.parse_repo(text)
        self.assertIsNotNone(parsed)
        self.assertEqual(len(parsed['items']), 1)
        item = parsed['items'][0]
        self.assertEqual(item['funding_direction'], '出')
        self.assertEqual(item['tenor'], '1D')
        self.assertEqual(item['amount_wan'], 164900.0)
        self.assertEqual(item['amount_parts_wan'], [52400.0, 12500.0, 100000.0])
        self.assertIsNone(item.get('rate_pct'))

        res, st, out = _run_fast(_msg('sum1', text, 'sent', 1, conv='c-sum1'))
        self.assertEqual(out['fast'], 'yes')
        self.assertEqual(len(st['inquiries']), 1)
        inq = st['inquiries'][0]
        self.assertEqual(inq['fields']['funding_direction'], '出')
        self.assertEqual(inq['fields']['tenor'], '1D')
        self.assertEqual(inq['fields']['amount_wan'], 164900.0)
        self.assertEqual(inq['fields']['amount_parts_wan'], [52400.0, 12500.0, 100000.0])
        self.assertIsNone(inq['fields'].get('rate_pct'))

    def test_summed_unitless_decimal_with_independent_rate_and_double_plus(self):
        text = '1.48出隔夜 1.878++0.861+1.538'
        self.assertEqual(ce._rates(text), [1.48])
        self.assertEqual(ce._amounts(text), [42770.0])
        self.assertIn(42770.0, se.numeric_source_values(text, 'amount_wan'))
        self.assertNotIn(1.878, se.numeric_source_values(text, 'rate_pct'))

        parsed = repo_rules.parse_repo(text)
        self.assertIsNotNone(parsed)
        self.assertEqual(len(parsed['items']), 1)
        item = parsed['items'][0]
        self.assertEqual(item['rate_pct'], 1.48)
        self.assertEqual(item['amount_wan'], 42770.0)
        self.assertEqual(item['amount_parts_wan'], [18780.0, 8610.0, 15380.0])

        res, st, out = _run_fast(_msg('sum2', text, 'sent', 1, conv='c-sum2'))
        self.assertEqual(out['fast'], 'yes')
        self.assertEqual(len(st['inquiries']), 1)
        inq = st['inquiries'][0]
        self.assertEqual(inq['fields']['funding_direction'], '出')
        self.assertEqual(inq['fields']['tenor'], '1D')
        self.assertEqual(inq['fields']['rate_pct'], 1.48)
        self.assertEqual(inq['fields']['amount_wan'], 42770.0)
        self.assertEqual(inq['fields']['amount_parts_wan'], [18780.0, 8610.0, 15380.0])

    def test_per_part_units_pure_ints_and_negative_guards(self):
        p1 = repo_rules.parse_repo('出7D 5000万++3000万')['items'][0]
        self.assertEqual(p1['amount_wan'], 8000.0)
        self.assertEqual(p1['amount_parts_wan'], [5000.0, 3000.0])

        p2 = repo_rules.parse_repo('出隔夜 1亿+5000万')['items'][0]
        self.assertEqual(p2['amount_wan'], 15000.0)
        self.assertEqual(p2['amount_parts_wan'], [10000.0, 5000.0])

        p3 = repo_rules.parse_repo('出隔夜 1327+1793')['items'][0]
        self.assertEqual(p3['amount_wan'], 3120.0)
        self.assertEqual(p3['amount_parts_wan'], [1327.0, 1793.0])

        # 无独立利率且无金额单位 -> 仍走 COMPOSITE_RATE_REVIEW
        res_comp, _, out_comp = _run_fast(_msg('sum-comp', '出 7D 1.84+0.14+1.23+1.65', 'sent', 1, conv='c-comp'))
        self.assertEqual(out_comp['fast'], 'yes')
        self.assertEqual(res_comp['processing_status'], 'needs_clarification')
        self.assertIn('COMPOSITE_RATE_REVIEW', {i['code'] for i in res_comp.get('issues', [])})

        # 不与清算速度、基点冲突
        self.assertEqual(ce._amounts('今天+0 明天+1 T+0 12.23+0 +5bp'), [])


class ReviewP0FixesTests(unittest.TestCase):
    """审查报告 P0-12 ~ P0-19 全覆盖。"""

    def test_p0_12_local_exception_variants_and_ordinal_selector(self):
        st = _open_two_inquiries(conv='c-p012')
        blocked_texts = [
            '除第一笔外改1.9%',
            '第一笔以外改1.9%',
            '第一笔不要，剩下改1.9%',
            '除了第一笔，其余改1.9%',
            '除了第一笔，都改回原来的1.85%',
        ]
        for idx, text in enumerate(blocked_texts, 1):
            with self.subTest(text=text):
                res, st_after, out = _run_fast(_msg(f'ex-{idx}', text, 'sent', 10 + idx, conv='c-p012'), copy.deepcopy(st))
                self.assertEqual(out['fast'], 'yes')
                self.assertEqual(res['processing_status'], 'needs_clarification')
                self.assertEqual([i['fields']['rate_pct'] for i in st_after['inquiries']], [1.80, 1.82])

        # 序数带动作前缀（am_target 传 selector 而非整句 raw）
        res_ord, st_ord, out_ord = _run_fast(_msg('ord-1', '调整第二笔利率为1.88%', 'sent', 20, conv='c-p012'), copy.deepcopy(st))
        self.assertEqual(out_ord['fast'], 'yes')
        self.assertEqual(res_ord['processing_status'], 'ok')
        self.assertEqual(st_ord['inquiries'][0]['fields']['rate_pct'], 1.80)
        self.assertEqual(st_ord['inquiries'][1]['fields']['rate_pct'], 1.88)

        # 不误拦第三方比较语境
        res_ok, st_ok, out_ok = _run_fast(
            _msg('ok-1', '其他机构都出1.85%，华夏合盈46号改为1.85%', 'sent', 21, conv='c-p012'),
            copy.deepcopy(st),
        )
        self.assertEqual(out_ok['fast'], 'yes')
        self.assertEqual(res_ok['processing_status'], 'ok')
        self.assertEqual(st_ok['inquiries'][0]['fields']['rate_pct'], 1.85)

    def test_p0_13_no_problem_deal_not_negated(self):
        self.assertIsNone(cg.CG_NEGATED.search('没问题，成交'))
        self.assertIsNone(cg.CG_NEGATED.search('没问题，done'))
        self.assertIsNone(cg.CG_NEGATED.search('没有问题，成交'))
        self.assertIsNotNone(cg.CG_NEGATED.search('没法成交'))
        self.assertIsNotNone(cg.CG_NEGATED.search('不行，不成交'))

        m1 = _msg('np1', '华夏合盈46号 出 7D 5000万 1.80% 给你', 'sent', 1, conv='c-p013')
        r1 = ce.apply_events(m1, None, [{
            'event_type': 'open',
            'fields': {'our_account_raw': '华夏合盈46号', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 5000, 'rate_pct': 1.80},
        }])
        for idx, reply in enumerate(('没问题，成交', '没问题，done'), 1):
            with self.subTest(reply=reply):
                st = copy.deepcopy(r1['state'])
                st['last_content'] = {'kind': 'deal_intent', 'message_id': 'np1', 'proposer_direction': 'sent', 'inquiry_id': st['inquiries'][0]['inquiry_id']}
                m2 = _msg(f'np2-{idx}', reply, 'received', 2, conv='c-p013')
                res2, st2, _ = _run_turn(m2, st)
                self.assertEqual(res2['processing_status'], 'ok')
                deals = res2.get('deal_results') or st2.get('deals') or []
                self.assertEqual(len(deals), 1)

        # 两笔时 "没问题，全部done" 也不得丢成交
        st_two = _open_two_inquiries(conv='c-p013-two')
        m_all = _msg('np-all', '没问题，全部done', 'received', 5, conv='c-p013-two')
        res_all, st_all, _ = _run_turn(m_all, st_two)
        deals_all = res_all.get('deal_results') or []
        self.assertEqual(len(deals_all), 2)

    def test_p0_14_ack_consumes_last_content_and_blocks_prefixed_self_ack(self):
        # 1) 消费 proposal 后，对手紧接 "好的，成交" 正常成交
        m1 = _msg('p14-1', '华夏合盈46号 出 7D 5000万 1.80%', 'sent', 1, conv='c-p014')
        r1 = ce.apply_events(m1, None, [{
            'event_type': 'open',
            'fields': {'our_account_raw': '华夏合盈46号', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 5000, 'rate_pct': 1.80},
        }])
        m2 = _msg('p14-2', '1.90%行吗', 'received', 2, conv='c-p014')
        r2, st2, _ = _run_fast(m2, r1['state'])
        m3 = _msg('p14-3', '好的', 'sent', 3, conv='c-p014')
        r3, st3, _ = _run_fast(m3, st2)
        self.assertEqual(st3['inquiries'][0]['fields']['rate_pct'], 1.90)
        self.assertEqual((st3.get('last_content') or {}).get('kind'), 'other')

        m4 = _msg('p14-4', '好的，成交', 'received', 4, conv='c-p014')
        r4, st4, _ = _run_turn(m4, st3)
        deals = r4.get('deal_results') or st4.get('deals') or []
        self.assertEqual(len(deals), 1)
        self.assertEqual(deals[0]['fields']['rate_pct'], 1.90)

        # 2) 前导应答+目标指代的提议方自确认全拦截
        st_self = copy.deepcopy(r1['state'])
        st_self['last_content'] = {
            'kind': 'deal_intent', 'message_id': 'p14-1', 'proposer_direction': 'sent',
            'proposer_id': 'hx-trader', 'inquiry_id': st_self['inquiries'][0]['inquiry_id'],
        }
        for idx, text in enumerate(('好的，这笔成交', '第一笔，成交', '7D，成交', '华夏合盈46号，成交'), 1):
            with self.subTest(text=text):
                msg_self = _msg(f'self-{idx}', text, 'sent', 10 + idx, conv='c-p014')
                res_s, st_s, _ = _run_turn(msg_self, copy.deepcopy(st_self))
                self.assertEqual((res_s.get('message_analysis') or {}).get('ack_resolution', {}).get('effect'), 'proposer_self_ack')
                reconciled = repo_targets.reconcile_money_target(msg_self, copy.deepcopy(st_self), copy.deepcopy(res_s))
                deals_s = repo_parser_rules.sync_repo_deals(st_s, reconciled, msg_self, force=True)
                self.assertEqual(len(deals_s), 0)

    def test_p0_15_settlement_today_plus_1_not_amount_delta(self):
        m1 = _msg('p15-1', '华夏合盈46号 出 7D 5000万 1.80%', 'sent', 1, conv='c-p015')
        r1 = ce.apply_events(m1, None, [{
            'event_type': 'open',
            'fields': {'our_account_raw': '华夏合盈46号', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 5000, 'rate_pct': 1.80},
        }])
        m2 = _msg('p15-2', '清算改为今日+1', 'sent', 2, conv='c-p015')
        r2, st2, out2 = _run_fast(m2, r1['state'])
        self.assertEqual(out2['fast'], 'yes')
        f = st2['inquiries'][0]['fields']
        self.assertEqual(f['amount_wan'], 5000.0)
        self.assertEqual(f['settlement_speed'], 'T+1')
        self.assertEqual(f['settlement_raw'], '今日+1')
        self.assertEqual(f['settlement_base_date'], '2026-12-22')

        # 明日+0 也正常生效
        m3 = _msg('p15-3', '清算改为明日+0', 'sent', 3, conv='c-p015')
        r3, st3, out3 = _run_fast(m3, copy.deepcopy(r1['state']))
        self.assertEqual(out3['fast'], 'yes')
        f3 = st3['inquiries'][0]['fields']
        self.assertEqual(f3['settlement_speed'], 'T+0')
        self.assertEqual(f3['settlement_raw'], '明日+0')
        self.assertEqual(f3['settlement_base_date'], '2026-12-23')

    def test_p0_16_modification_ack_never_emits_deal_created_mq(self):
        # 草稿 -> 修改挂起(needs_clarification) -> 对方纯应答 "好的" -> 只确认修改不签单、不发 deal.created
        m1 = _msg('p16-1', '华夏合盈46号 出 7D 5000万', 'sent', 1, conv='c-p016')
        r1 = ce.apply_events(m1, None, [{
            'event_type': 'open',
            'fields': {'our_account_raw': '华夏合盈46号', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 5000},
        }])
        m2 = _msg('p16-2', '利率改为1.85%，换券', 'received', 2, conv='c-p016')
        r2, st2, _ = _run_fast(m2, r1['state'])
        m3 = _msg('p16-3', '好的', 'sent', 3, conv='c-p016')
        r3, st3, _ = _run_fast(m3, st2)
        deals = repo_parser_rules.sync_repo_deals(st3, r3, m3, deal_condition_rule='confirmed_or_oral', force=True)
        self.assertEqual(deals, [])
        r3['state'] = st3
        mq_events = mq_format.build_repo_mq_messages(r3, message=m3, session_id='c-p016')
        self.assertFalse(any(ev.get('event_type') == 'deal.created' for ev in mq_events))

    def test_p0_17_external_trust_and_licensed_orgs_blocked_from_our_account(self):
        for ext in ('中信信托', '中信信托稳健1号', '华润信托', '上海国际信托有限公司', '某某财务公司', '杭州农商行'):
            with self.subTest(ext=ext):
                self.assertTrue(ca.am_explicitly_external(ext))
                self.assertTrue(cfr._fast_is_explicitly_external(ext))
        # 本方及带本方受托系列词的信托产品不被判为外部
        for own in ('华夏合盈46号', '中信信托汇鑫49号'):
            with self.subTest(own=own):
                self.assertFalse(ca.am_explicitly_external(own))
                self.assertFalse(cfr._fast_is_explicitly_external(own))

        # 端到端双户转发识别：本方账户=华夏合盈1号，对手账户=中信信托稳健1号
        msg_relay = _msg(
            'p17-1',
            '本方账户：华夏合盈1号\n对手账户：中信信托稳健1号\n方向：借\n金额：2kw\n期限：7D\n利率：1.62',
            'received', 1, conv='c-p017',
        )
        res_r, st_r, out_r = _run_fast(msg_relay)
        self.assertEqual(out_r['fast'], 'yes')
        f = st_r['inquiries'][0]['fields']
        self.assertEqual(f['our_account_raw'], '华夏合盈1号')
        self.assertEqual(f['counterparty_account_raw'], '中信信托稳健1号')
        self.assertEqual(f['funding_direction'], '借')

    def test_p0_18_vision_ocr_assist_uses_effective_ocr_message(self):
        m1 = _msg('v1', '华夏合盈46号 出 7D 5000万 1.80%', 'sent', 1, conv='c-p018')
        r1 = ce.apply_events(m1, None, [{
            'event_type': 'open',
            'fields': {'our_account_raw': '华夏合盈46号', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 5000, 'rate_pct': 1.80},
        }])

        class _FakeVisionClient:
            def parse(self, message, state, history, *, image_paths=None):
                st_out = copy.deepcopy(state)
                st_out['last_message_id'] = message['message_id']
                return (
                    {
                        'processing_status': 'ok',
                        'message_id': message['message_id'],
                        'current_results': copy.deepcopy(st_out['inquiries']),
                        'final_results': copy.deepcopy(st_out['inquiries']),
                        'message_analysis': {
                            'intent': 'OTHER',
                            'ocr_text_raw': '好的，成交',
                            'ocr_text_normalized': '好的，成交',
                        },
                        'state': st_out,
                    },
                    {'workflow_run_id': 'vision-run-1'},
                )

        pipe = repo_pipeline.RepoPipeline(
            llm_client=_FakeVisionClient(),
            llm_enabled=True,
            policy_mode='assist',
            money_mode='dsl',
            deal_condition_rule='oral_required',
        )
        req = repo_contracts.RepoParseRequest(
            message=_msg('v2', '[/pic/deal.png]', 'received', 2, conv='c-p018', content_type='image'),
            state=r1['state'],
            history=[],
        )
        # 传入空的只读快照跳过真实 ES 连接
        resp = pipe.parse(
            req,
            image_paths=[{'type': 'image', 'local_path': '/tmp/deal.png'}],
            fuzzy_service=fe._MoneyMasterSnapshot({}, req.message),
        )
        self.assertEqual(len(resp.result.get('deal_results') or []), 1)

    def test_p0_19_five_redos_regexes_linear_time(self):
        n = 1200
        # 1) cg_question_offer_text
        t0 = time.perf_counter()
        cg.cg_question_offer_text({'raw_text': '1.85%' + ' ' * n + 'a?'}, {'inquiries': [{'status': 'draft'}]}, vars(ce))
        self.assertLess((time.perf_counter() - t0) * 1000, 50.0)
        # 2) AM_PLEDGE_TYPES
        t0 = time.perf_counter()
        ca.AM_PLEDGE_TYPES.search('押券' + ' ' * n + 'X')
        self.assertLess((time.perf_counter() - t0) * 1000, 50.0)
        # 3) _REPO_COLLECTIVE_ORAL_RE
        t0 = time.perf_counter()
        repo_parser_rules._REPO_COLLECTIVE_ORAL_RE.search('都' + ' ' * n + 'X')
        self.assertLess((time.perf_counter() - t0) * 1000, 50.0)
        # 4) _INLINE_COLLATERAL_REQ_RE
        t0 = time.perf_counter()
        repo_parser_rules._INLINE_COLLATERAL_REQ_RE.search('押' + ' ' * n + 'X')
        self.assertLess((time.perf_counter() - t0) * 1000, 50.0)
        # 5) CC_REPLACE
        t0 = time.perf_counter()
        cc.CC_REPLACE.search('换券' + ' ' * n + 'X')
        self.assertLess((time.perf_counter() - t0) * 1000, 50.0)


class ReviewP1AndP2FixesTests(unittest.TestCase):
    """审查报告 P1-15, P1-23 ~ P1-31, P2-13 全覆盖。"""

    def test_p1_23_collective_cancel_count_check_and_oral_words(self):
        st = _open_two_inquiries(conv='c-p123')
        # 笔数不符拒收
        res_bad, st_bad, _ = _run_fast(_msg('cc-bad', '三笔都撤单', 'sent', 5, conv='c-p123'), copy.deepcopy(st))
        self.assertEqual(res_bad['processing_status'], 'needs_clarification')
        self.assertTrue(all(i['status'] != 'cancelled' for i in st_bad['inquiries']))

        # 笔数相符逐笔撤单
        res_ok, st_ok, _ = _run_fast(_msg('cc-ok', '两笔都撤单', 'sent', 6, conv='c-p123'), copy.deepcopy(st))
        self.assertEqual(res_ok['processing_status'], 'ok')
        self.assertTrue(all(i['status'] == 'cancelled' for i in st_ok['inquiries']))

        # 多重前导应答 + 好吧/行吧 + 发前台/定了
        for idx, text in enumerate(('好吧，好的，全部成交', '行吧，全部发前台', '都定了'), 1):
            with self.subTest(text=text):
                msg_c = _msg(f'cc-deal-{idx}', text, 'received', 10 + idx, conv='c-p123')
                res_d, st_d, _ = _run_fast(msg_c, copy.deepcopy(st))
                self.assertEqual(res_d['processing_status'], 'ok')
                deals = res_d.get('deal_results') or []
                self.assertEqual(len(deals), 2)

    def test_p1_24_unified_settlement_triple_across_all_paths(self):
        # 1) 首条建单保留完整三元组
        m1 = _msg('s24-1', '华夏合盈46号 出 7D 5000万 1.80% 明天+0', 'sent', 1, conv='c-p124')
        res1, st1, _ = _run_fast(m1)
        f1 = st1['inquiries'][0]['fields']
        self.assertEqual((f1['settlement_speed'], f1['settlement_raw'], f1['settlement_base_date']), ('T+0', '明天+0', '2026-12-23'))

        # 2) 单笔修改：改+1 / 清算改为明天 / 清算调整为+1
        res2, st2, _ = _run_fast(_msg('s24-2', '改+1', 'sent', 2, conv='c-p124'), copy.deepcopy(st1))
        f2 = st2['inquiries'][0]['fields']
        self.assertEqual((f2['settlement_speed'], f2['settlement_raw'], f2['settlement_base_date']), ('T+1', '+1', '2026-12-22'))

        res3, st3, _ = _run_fast(_msg('s24-3', '清算改为明天', 'sent', 3, conv='c-p124'), copy.deepcopy(st1))
        f3 = st3['inquiries'][0]['fields']
        self.assertEqual((f3['settlement_speed'], f3['settlement_raw'], f3['settlement_base_date']), ('T+0', '明天', '2026-12-23'))

        # 3) 成交同步不产生矛盾三元组
        m_deal = _msg('s24-4', '成交，今天+1', 'received', 4, conv='c-p124')
        res4, st4, _ = _run_turn(m_deal, copy.deepcopy(st1))
        deals = res4.get('deal_results') or st4.get('deals') or []
        self.assertEqual(len(deals), 1)
        df = deals[0]['fields']
        self.assertEqual((df['settlement_speed'], df['settlement_raw'], df['settlement_base_date']), ('T+1', '今天+1', '2026-12-22'))

        # 4) 整组修改：都12.30+0
        st_two = _open_two_inquiries(conv='c-p124-all')
        res_all, st_all, _ = _run_fast(_msg('s24-5', '都12.30+0', 'sent', 5, conv='c-p124-all'), st_two)
        self.assertEqual(res_all['processing_status'], 'ok')
        for inq in st_all['inquiries']:
            self.assertEqual(inq['fields']['settlement_speed'], 'T+0')
            self.assertEqual(inq['fields']['settlement_raw'], '12.30+0')
            self.assertEqual(inq['fields']['settlement_base_date'], '2026-12-30')

    def test_p1_25_deal_ledger_no_default_t0(self):
        m1 = _msg('p25-1', '华夏合盈46号 出 7D 5000万 1.80%', 'sent', 1, conv='c-p125')
        r1 = ce.apply_events(m1, None, [{
            'event_type': 'open',
            'fields': {'our_account_raw': '华夏合盈46号', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 5000, 'rate_pct': 1.80},
        }])
        m2 = _msg('p25-2', 'done', 'received', 2, conv='c-p125')
        r2, st2, _ = _run_turn(m2, r1['state'])
        deals = r2.get('deal_results') or st2.get('deals') or []
        self.assertEqual(len(deals), 1)
        self.assertIsNone(deals[0]['fields'].get('settlement_speed'))

    def test_p1_26_llm_arbitration_blocks_tier0_and_writes_field_sources(self):
        m1 = _msg('p26-1', '兴银理财2号 借 7D 5000万 1.72%', 'received', 1, conv='c-p126')
        r1 = ce.apply_events(m1, None, [{
            'event_type': 'open',
            'fields': {'funding_direction': '出', 'tenor': '7D', 'amount_wan': 5000},
        }])
        pipe = repo_pipeline.RepoPipeline(llm_enabled=False)
        rule_out = repo_parser_rules.RepoRuleOutcome(
            result=copy.deepcopy(r1),
            state_before={},
            state_after=copy.deepcopy(r1['state']),
            fast_path=False,
            exec_tag='test',
        )
        llm_parsed = {
            'current_results': [{
                'inquiry_id': r1['state']['inquiries'][0]['inquiry_id'],
                'fields': {'our_account_raw': '兴银理财2号', 'rate_pct': 1.72},
            }],
        }
        res_out, st_out, decisions, _, _ = pipe._arbitrate_llm_result(m1, rule_out, llm_parsed, policy_mode='assist')
        inq = st_out['inquiries'][0]
        self.assertIsNone(inq['fields'].get('our_account_raw'))
        self.assertEqual(inq['fields'].get('rate_pct'), 1.72)
        self.assertIn('rate_pct', inq.get('field_sources') or {})
        self.assertEqual(inq['field_sources']['rate_pct'].get('kind'), 'llm_assist')
        bq_id = inq.get('business_quote_id')
        self.assertIn(bq_id, st_out.get('business_quotes') or {})
        self.assertEqual(st_out['business_quotes'][bq_id]['fields'].get('rate_pct'), 1.72)

    def test_p1_27_account_assignment_label_old_to_new(self):
        m1 = _msg('p27-1', '华夏合盈46号 出 7D 5000万 1.80%', 'sent', 1, conv='c-p127')
        r1 = ce.apply_events(m1, None, [{
            'event_type': 'open',
            'fields': {'our_account_raw': '华夏合盈46号', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 5000, 'rate_pct': 1.80},
        }])
        m2 = _msg('p27-2', '本方户华夏合盈46号改为华夏合盈47号', 'sent', 2, conv='c-p127')
        r2, st2, out2 = _run_fast(m2, r1['state'])
        self.assertEqual(out2['fast'], 'yes')
        self.assertEqual(st2['inquiries'][0]['fields']['our_account_raw'], '华夏合盈47号')

    def test_p1_28_fuzzy_enrichment_does_not_resurrect_cleared_account(self):
        msg = _msg('p28-2', '清空本方户华夏合盈46号', 'sent', 2, conv='c-p128')
        result = {
            'processing_status': 'ok',
            'current_results': [{
                'inquiry_id': 'i-1',
                'status': 'draft',
                'updated_message_id': 'p28-2',
                'fields': {'our_account_raw': None, 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 5000},
                'field_sources': {},
            }],
            'final_results': [],
            'changes': [{'inquiry_id': 'i-1', 'changed_fields': {'our_account_raw': {'old': '华夏合盈46号', 'new': None}}}],
            'state': {
                'last_message_id': 'p28-2',
                'inquiries': [{
                    'inquiry_id': 'i-1',
                    'status': 'draft',
                    'updated_message_id': 'p28-2',
                    'fields': {'our_account_raw': None, 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 5000},
                    'field_sources': {},
                }],
            },
        }

        snap = fe._MoneyMasterSnapshot(
            {
                'fuzzy_matches': [{
                    'entity_type': 'plan',
                    'entity_id': 'PK-46',
                    'short_name': '华夏合盈46号',
                    'full_name': '华夏合盈46号',
                    'text': '华夏合盈46号',
                    'start': 5,
                    'end': 12,
                    'score': 0.99,
                    'match_status': 'matched',
                }],
                'es_warnings': [],
            },
            msg,
        )
        enriched, es_resolved = fe.enrich_repo_result_with_fuzzy_entities(result, message=msg, fuzzy_service=snap)
        self.assertIsNone(enriched['state']['inquiries'][0]['fields'].get('our_account_raw'))
        self.assertIsNone(es_resolved.get('our_account_entity'))

    def test_p1_29_unified_negated_direction_filter(self):
        negated = [
            '不融出7D', '不能出隔夜', '不再出7D', '不要借7D',
            '没法出隔夜', '无法出7D', '别借隔夜',
            '7D借不到', '隔夜借不了', '7D借不出去', '隔夜出不出去',
        ]
        for text in negated:
            with self.subTest(text=text):
                self.assertEqual(guard._detect_directions(text), set())
                self.assertIsNone(repo_rules._direction(text))
                self.assertIsNone(ce._direction_from_source(_msg('neg', text, 'sent'), 'sender'))
                self.assertEqual(fb._fb_dir_subject('华夏理财' + text, _msg('neg', '华夏理财' + text, 'received')), 'sender')
        # 合法正反问句保留方向
        self.assertIn('借', guard._detect_directions('7D借不借'))
        self.assertIn('出', guard._detect_directions('隔夜出不出'))
        self.assertEqual(ce._direction_from_source(_msg('q1', '7D借不借', 'sent'), 'sender'), '出')
        self.assertEqual(ce._direction_from_source(_msg('q2', '隔夜出不出', 'received'), 'sender'), '出')

    def test_p1_30_collateral_bond_name_and_rating_row(self):
        text = '24万科融资MTN001 5000万 95折\n24交投融资Y1 3000万 90折\n102480001 AAA 票面利率2.5% 2000万'
        msg_col = _msg('p30-1', text, 'sent', 1, conv='c-p130')
        cand = cc.cc_candidate(msg_col)
        self.assertIsNotNone(cand)
        bonds = [b for item in cand['items'] for b in item.get('bond_items', [])]
        names_or_codes = [(b.get('bond_code'), b.get('bond_name_raw')) for b in bonds]
        self.assertTrue(any(n == '24万科融资MTN001' for _, n in names_or_codes))
        self.assertTrue(any(n == '24交投融资Y1' for _, n in names_or_codes))
        self.assertTrue(any(c == '102480001' for c, _ in names_or_codes))

        # 融资动作短句不误判为押券
        self.assertIsNone(cc.cc_candidate(_msg('p30-2', '20借入信用债 利率1.8%', 'sent', 2, conv='c-p130')))

    def test_p1_31_compact_money_state_lossless_first_and_protects_deals(self):
        # 1) 21 笔 confirmed + deals 在 preserve_input=False 下优先无损压缩，不驱逐任何一笔
        inqs, deals, sources = [], [], {}
        for n in range(1, 22):
            iid = f'i-{n}'
            mid = f'm-{n}'
            inqs.append({
                'inquiry_id': iid,
                'status': 'confirmed',
                'created_message_id': mid,
                'updated_message_id': mid,
                'fields': {'our_account_raw': f'华夏合盈{n}号', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 5000.0, 'rate_pct': 1.8},
                'field_sources': {'amount_wan': {'message_ids': [mid]}},
                'history': [{'version': 1, 'message_id': mid, 'note': '历史明细记录' * 400}],
            })
            deals.append({'deal_id': f'd-{n}', 'inquiry_id': iid, 'status': 'confirmed', 'source_message_id': mid})
            sources[mid] = {'message_id': mid, 'raw_text': f'华夏合盈{n}号 出 7D 5000万 1.8% ' + ('确认回执说明' * 200)}
        state = {
            'schema_version': 'context-1.0',
            'version': 21,
            'conversation_id': 'c-p131',
            'source_account_id': 'desk',
            'business_date': '2026-12-22',
            'inquiries': inqs,
            'deals': deals,
            'quotes': [],
            'sources': sources,
            'seen_message_ids': [f'm-{n}' for n in range(1, 22)],
            'last_message_id': 'm-21',
            'issues': [],
        }
        raw_len = len(json.dumps(state, ensure_ascii=False, separators=(',', ':')))
        self.assertGreater(raw_len, 74000)
        compacted = cw._compact_money_state(copy.deepcopy(state), current_mid='m-21', max_chars=74000, preserve_input=False)
        self.assertLessEqual(len(compacted), 74000)
        restored = ww.loads_workflow_object(compacted, 'state')
        self.assertEqual(len(restored['inquiries']), 21)
        self.assertEqual(len(restored['deals']), 21)

        # 2) 即使不可压缩触发降级裁剪，活跃 deals/last_content/ack_proposals/blocked_inquiries/collateral_records 仍受保护
        rng = random.Random(42)
        inqs2, sources2 = [], {}
        for n in range(1, 35):
            iid = f'inc-{n}'
            mid = f'im-{n}'
            noise = ''.join(rng.choices(string.ascii_letters + string.digits, k=900))
            inqs2.append({
                'inquiry_id': iid,
                'status': 'confirmed',
                'created_message_id': mid,
                'updated_message_id': mid,
                'fields': {'tenor': '7D', 'note': noise},
                'field_sources': {},
                'history': [],
            })
            sources2[mid] = {'message_id': mid, 'raw_text': f'msg-{n}'}
        state2 = {
            'schema_version': 'context-1.0',
            'version': 34,
            'conversation_id': 'c-p131-b',
            'source_account_id': 'desk',
            'business_date': '2026-12-22',
            'inquiries': inqs2,
            'deals': [{'deal_id': 'd-1', 'inquiry_id': 'inc-1', 'status': 'confirmed'}],
            'last_content': {'kind': 'proposal', 'inquiry_id': 'inc-2', 'message_id': 'im-2'},
            'ack_proposals': [{'inquiry_id': 'inc-3', 'message_id': 'im-3'}],
            'blocked_inquiries': {'inc-4': 'hold'},
            'collateral_records': [{'collateral_id': 'col-1', 'target_inquiry_id': 'inc-5', 'source_message_id': 'im-5'}],
            'quotes': [],
            'sources': sources2,
            'seen_message_ids': [f'im-{n}' for n in range(1, 35)],
            'last_message_id': 'im-34',
            'issues': [],
        }
        compacted2 = cw._compact_money_state(copy.deepcopy(state2), current_mid='im-34', max_chars=24000, preserve_input=False)
        restored2 = ww.loads_workflow_object(compacted2, 'state')
        kept = {i['inquiry_id'] for i in restored2['inquiries']}
        self.assertLess(len(kept), 34)
        for must_keep in ('inc-1', 'inc-2', 'inc-3', 'inc-4', 'inc-5'):
            self.assertIn(must_keep, kept)

    def test_p1_15_restore_pre_side_outputs_decodes_archive_and_strips_truncated(self):
        archived_ma = ww.pack_workflow_object(
            {'intent': 'NEW_QUOTE', 'target_quote_id': 'q-1', 'pad': 'a' * 500},
            'side', 300, field_only=True,
        )
        pre = {
            'message_analysis_json': archived_ma,
            'amendment_results_json': json.dumps([{'amendment_id': 'a1'}, {'_side_truncated': True, 'omitted_items': 5}]),
            'collateral_results_json': json.dumps([{'collateral_id': 'c1'}, {'_side_truncated': True, 'omitted_items': 2}]),
        }
        res_obj = {}
        repo_parser_rules._restore_pre_side_outputs(res_obj, pre)
        self.assertEqual(res_obj['message_analysis']['intent'], 'NEW_QUOTE')
        self.assertEqual(len(res_obj['amendment_results']), 1)
        self.assertEqual(res_obj['amendment_results'][0]['amendment_id'], 'a1')
        self.assertEqual(len(res_obj['collateral_results']), 1)

    def test_p2_13_ocr_projection_flags_business_rows_and_duplicate_codes(self):
        res = {
            'processing_status': 'ok',
            'collateral_results': [{
                'record_id': 'col-1',
                'bond_items': [
                    {
                        'bond_code': '102101540',
                        'bond_name_raw': '21湖南发展MTN002',
                        'bond_code_standard': '102101540.IB',
                        'bond_name_standard': '21湖南发展MTN002',
                        'es_warnings': ['BOND_IDENTITY_UNRESOLVED'],
                    },
                    {
                        'bond_code': '102101540',
                        'bond_name_raw': '21湖南发展MTN002',
                        'bond_code_standard': '102101540.IB',
                        'bond_name_standard': '21湖南发展MTN002',
                        'es_warnings': ['MASTER_LOOKUP_AMBIGUOUS'],
                    },
                ],
            }],
            'money_rows': [
                {'collateral_id': 'col-1', 'bond_code': '102101540', 'bond_name': '21湖南发展MTN002', 'review_flags': []},
                {'collateral_id': 'col-1', 'bond_code': '102101540', 'bond_name': '21湖南发展MTN002', 'review_flags': []},
            ],
            'money_row_links': [
                {'collateral_id': 'col-1'},
                {'collateral_id': 'col-1'},
            ],
            'business_rows': [
                {'collateral_id': 'col-1', 'bond_code': '102101540', 'risk_flags': []},
                {'collateral_id': 'col-1', 'bond_code': '102101540', 'risk_flags': []},
            ],
        }
        resolved = {
            'risk_flags': [{'code': 'BOND_IDENTITY_UNRESOLVED', 'target_ref': 'col-1#1', 'reason': 'BOND_IDENTITY_UNRESOLVED'}],
            'es_warnings': [{'code': 'ES_TIMEOUT', 'reason': 'ES_TIMEOUT'}],
        }
        op.complete_ocr_rows(res, resolved)
        self.assertEqual(res['money_rows'][0]['bond_code_standard'], '102101540.IB')
        self.assertEqual(res['money_rows'][1]['bond_code_standard'], '102101540.IB')
        self.assertIn('BOND_IDENTITY_UNRESOLVED', res['money_rows'][0]['review_flags'])
        self.assertIn('ES_TIMEOUT', res['money_rows'][0]['review_flags'])
        self.assertIn('MASTER_LOOKUP_AMBIGUOUS', res['money_rows'][1]['review_flags'])
        self.assertIn('BOND_IDENTITY_UNRESOLVED', res['business_rows'][0]['risk_flags'])
        self.assertIn('ES_TIMEOUT', res['business_rows'][0]['risk_flags'])
        self.assertIn('MASTER_LOOKUP_AMBIGUOUS', res['business_rows'][1]['risk_flags'])
        self.assertIn('BOND_IDENTITY_UNRESOLVED', res['business_rows'][0].get('risk_flags_text', ''))


class AdversarialAuditClosureTests(unittest.TestCase):
    """增量对抗审查与全量回归收口验证：P0-1 / P0-3 / P1-5 / P1-7 / P1-8 / P2-10~13 / master_data_json。"""

    def test_p0_1_sub_one_wan_standalone_and_direction_question_never_crash(self):
        cases = [
            '0.5万 隔夜',
            '隔夜 0.5万 你出吗',
            '0万 隔夜',
            '0.0005k 隔夜',
            '隔夜 0万 你出吗',
            '隔夜 0.0005k 你出吗',
        ]
        for idx, text in enumerate(cases, 1):
            with self.subTest(text=text):
                out = cw.prepare_context(json.dumps(_msg(f'p01-{idx}', text, 'received', idx, conv=f'c-p01-{idx}'), ensure_ascii=False))
                self.assertIn(out['fast'], ('yes', 'no'))
                st = ww.loads_workflow_object(out['state_json'], 'state')
                for inq in st.get('inquiries') or []:
                    amt = (inq.get('fields') or {}).get('amount_wan')
                    if amt is not None:
                        self.assertGreater(amt, 0.0)

    def test_p0_3_fb_account_terms_blocks_external_peer_and_non_trader_words(self):
        def _base_state(conv):
            q1 = cw.prepare_context(json.dumps(_msg('r1', '出隔夜 1.48%', 'sent', 1, conv=conv), ensure_ascii=False))
            q2 = cw.prepare_context(json.dumps(_msg('r2', '1D 5500w', 'received', 2, conv=conv), ensure_ascii=False), q1['state_json'])
            return q2['state_json']

        # 1) Tier-0 外部同业机构 / 近邻 / 裸信托不得写入 our_account_raw
        for idx, ext_acct in enumerate(('招银理财招睿1号', '兴银理财稳利1号', '华夏银行稳健1号', '中信证券资管1号', '中信信托'), 1):
            with self.subTest(ext_acct=ext_acct):
                st_json = _base_state(f'c-p03-ext-{idx}')
                out = cw.prepare_context(
                    json.dumps(_msg('r3', f'0.55亿隔夜发{ext_acct} 冯晓一 1.48%', 'sent', 3, conv=f'c-p03-ext-{idx}'), ensure_ascii=False),
                    st_json,
                )
                st_after = ww.loads_workflow_object(out['state_json'], 'state')
                self.assertIsNone(st_after['inquiries'][0]['fields'].get('our_account_raw'))

        # 2) 回购修饰词/礼貌语/市场词绝不得写入 our_trader_raw
        for idx, bad_word in enumerate(('宽松', '早还', '上清', '中债', '存单', '非银', '谢谢', '好的', '可以', '辛苦', '押券', '质押', '直连', '收到', '行不'), 1):
            with self.subTest(bad_word=bad_word):
                st_json = _base_state(f'c-p03-tr-{idx}')
                out = cw.prepare_context(
                    json.dumps(_msg('r3', f'0.55亿隔夜发华夏合盈46号 {bad_word} 1.48%', 'sent', 3, conv=f'c-p03-tr-{idx}'), ensure_ascii=False),
                    st_json,
                )
                st_after = ww.loads_workflow_object(out['state_json'], 'state')
                self.assertNotEqual(st_after['inquiries'][0]['fields'].get('our_trader_raw'), bad_word)

        # 3) 真实交易员名（张林 / 冯晓一）与本方户/受托通道产品继续正常提取
        for idx, (acct, trader) in enumerate((('华夏合盈46号', '张林'), ('中粮信托未央5号', '冯晓一')), 1):
            with self.subTest(acct=acct, trader=trader):
                st_json = _base_state(f'c-p03-ok-{idx}')
                out = cw.prepare_context(
                    json.dumps(_msg('r3', f'0.55亿隔夜发{acct} {trader} 1.48%', 'sent', 3, conv=f'c-p03-ok-{idx}'), ensure_ascii=False),
                    st_json,
                )
                self.assertEqual(out['fast'], 'yes')
                res = ww.loads_workflow_object(out['result_json'], 'result')
                f = res['current_results'][0]['fields']
                self.assertEqual(f['our_account_raw'], acct)
                self.assertEqual(f['our_trader_raw'], trader)

    def test_p1_5_collateral_discount_forms_tabs_colons_and_amendments(self):
        # 1) _discount 与 guard.discount_to_ratio 统一支持 打折-5% / 打95折 / 打9.5折
        for raw_disc, exp in (('打折-5%', 0.95), ('打折-5％', 0.95), ('打95折', 0.95), ('打9.5折', 0.95)):
            with self.subTest(raw_disc=raw_disc):
                self.assertAlmostEqual(guard.discount_to_ratio(raw_disc), exp, places=4)
                parsed = collateral_rules.parse_collateral(f'102101540 21湖南发展MTN002 {raw_disc}')
                self.assertIsNotNone(parsed)
                b = parsed['items'][0]['bond_items'][0]
                self.assertAlmostEqual(b['discount_ratio'], exp, places=4)
                checked = guard.validate(parsed, raw_text=f'102101540 21湖南发展MTN002 {raw_disc}')
                self.assertEqual(checked['processing_status'], 'success', checked['issues'])

        # 2) Tab 粘连行与 Tab 同格判词+折扣（保留准入结论，绝不静默丢 不通过）
        p_tab1 = collateral_rules.parse_collateral('102101540\t21湖南发展MTN002打折-5')
        self.assertIsNotNone(p_tab1)
        b1 = p_tab1['items'][0]['bond_items'][0]
        self.assertEqual(b1['bond_code'], '102101540')
        self.assertEqual(b1['bond_name_raw'], '21湖南发展MTN002')
        self.assertAlmostEqual(b1['discount_ratio'], 0.95, places=4)

        for verdict in ('通过', '不通过'):
            raw_tab = f'102101540\t21湖南发展MTN002\t{verdict} 打折-5'
            p_tab = collateral_rules.parse_collateral(raw_tab)
            self.assertIsNotNone(p_tab, raw_tab)
            bt = p_tab['items'][0]['bond_items'][0]
            self.assertEqual(bt['eligibility'], verdict)
            self.assertAlmostEqual(bt['discount_ratio'], 0.95, places=4)
            checked = guard.validate(p_tab, raw_text=raw_tab)
            self.assertEqual(checked['processing_status'], 'success', checked['issues'])

        # 3) 冒号紧接打折
        p_colon = collateral_rules.parse_collateral('102101540:打折-5')
        self.assertIsNotNone(p_colon)
        self.assertEqual(p_colon['items'][0]['bond_items'][0]['bond_code'], '102101540')
        self.assertAlmostEqual(p_colon['items'][0]['bond_items'][0]['discount_ratio'], 0.95, places=4)

        # 4) 改成交/修改语境下 "改为打折-5" / "折扣改为打折-5" / "量改为2亿，打折-5" 不把 -5 误扣 5 万本金
        eng = vars(ce)
        for txt in ('改为打折-5', '折扣改为打折-5'):
            ops = ca.am_operations(_msg('am-d', txt), eng)
            self.assertFalse(any(op['field'] == 'amount_wan' for op in ops), (txt, ops))
            col_ops = [op for op in ops if op['field'] == 'collateral_conditions']
            self.assertEqual(len(col_ops), 1)
            self.assertAlmostEqual(col_ops[0]['value'].get('discount_ratio'), 0.95, places=4)

        ops_mix = ca.am_operations(_msg('am-dm', '量改为2亿，打折-5'), eng)
        amt_ops = [op for op in ops_mix if op['field'] == 'amount_wan']
        self.assertEqual(len(amt_ops), 1)
        self.assertEqual(amt_ops[0]['operation'], 'set')
        self.assertEqual(amt_ops[0]['value'], 20000.0)
        self.assertFalse(any(op['operation'] == 'delta' for op in amt_ops))

    def test_p1_7_summed_inquiry_amend_clears_parts_accounts_collateral_and_sub_1_wan_mask(self):
        # 1) 后续改量 "改为20亿" / "改量为20亿" 同步清空旧 amount_parts_wan
        for idx, amend_txt in enumerate(('改为20亿', '改量为20亿'), 1):
            with self.subTest(amend_txt=amend_txt):
                conv = f'c-p17-cl-{idx}'
                _, st1, out1 = _run_fast(_msg('s1', '出隔夜 5.24+1.25+10亿', 'sent', 1, conv=conv))
                self.assertEqual(out1['fast'], 'yes')
                self.assertEqual(st1['inquiries'][0]['fields']['amount_parts_wan'], [52400.0, 12500.0, 100000.0])
                res2, st2, out2 = _run_fast(_msg('s2', amend_txt, 'sent', 2, conv=conv), st1)
                self.assertEqual(out2['fast'], 'yes')
                self.assertEqual(res2['processing_status'], 'ok')
                f2 = st2['inquiries'][0]['fields']
                self.assertEqual(f2['amount_wan'], 200000.0)
                self.assertEqual(f2.get('amount_parts_wan'), [])

        # 2) 加总金额携带押品要求、前置/后置本方户名均建 1 笔询价
        sum_cases = [
            ('出隔夜 5.24+1.25+10亿 押利率债', None, 164900.0, [52400.0, 12500.0, 100000.0], None),
            ('华夏合盈46号 1.48出隔夜 1.878++0.861+1.538', '华夏合盈46号', 42770.0, [18780.0, 8610.0, 15380.0], 1.48),
            ('1.48出隔夜 1.878++0.861+1.538 华夏合盈46号', '华夏合盈46号', 42770.0, [18780.0, 8610.0, 15380.0], 1.48),
        ]
        for idx, (txt, exp_acct, exp_total, exp_parts, exp_rate) in enumerate(sum_cases, 1):
            with self.subTest(txt=txt):
                res, st, out = _run_fast(_msg(f'sum-p17-{idx}', txt, 'sent', idx, conv=f'c-p17-s-{idx}'))
                self.assertEqual(out['fast'], 'yes')
                self.assertEqual(len(st['inquiries']), 1)
                self.assertEqual(len(st['quotes']), 0)
                f = st['inquiries'][0]['fields']
                self.assertEqual(f['amount_wan'], exp_total)
                self.assertEqual(f['amount_parts_wan'], exp_parts)
                self.assertEqual(f.get('our_account_raw'), exp_acct)
                self.assertEqual(f.get('rate_pct'), exp_rate)

        # 3) 含 0/无效子项的非法加总式整体遮罩，尾项 1亿 不得漏网；明示单位 0.5万+1亿 正常放行
        self.assertEqual(ce._amounts('出隔夜 0.00005+1亿'), [])
        self.assertEqual(ce._rates('出隔夜 0.00005+1亿'), [])
        self.assertFalse(ce._exact_money_terms('出隔夜 0.00005+1亿'))
        self.assertEqual(ce._amounts('出隔夜 0万+1亿'), [])
        self.assertFalse(ce._exact_money_terms('出隔夜 0万+1亿'))
        self.assertEqual(ce._amounts('出隔夜 0.5万+1亿'), [10000.5])

    def test_p1_8_meiyouwenti_not_negated_without_comma(self):
        for ok_txt in ('没有问题 改为2亿', '没有问题 成交', '没有毛病 成交', '没有关系 成交', '没事 改为2亿'):
            with self.subTest(ok_txt=ok_txt):
                self.assertIsNone(cg.CG_NEGATED.search(ok_txt))
        for neg_txt in ('没有成交', '没有改', '没法成交', '没改'):
            with self.subTest(neg_txt=neg_txt):
                self.assertIsNotNone(cg.CG_NEGATED.search(neg_txt))

        # 端到端："没有问题 改为2亿" 成功修改金额
        _, st1, _ = _run_fast(_msg('p18-1', '华夏合盈46号 出 7D 5000万 1.80%', 'sent', 1, conv='c-p18'))
        res2, st2, out2 = _run_fast(_msg('p18-2', '没有问题 改为2亿', 'sent', 2, conv='c-p18'), st1)
        self.assertEqual(out2['fast'], 'yes')
        self.assertEqual(res2['processing_status'], 'ok')
        self.assertEqual(st2['inquiries'][0]['fields']['amount_wan'], 20000.0)

    def test_p2_10_follow_on_strips_broker_prefix(self):
        p1 = cw.prepare_context(json.dumps(_msg('b1', '华夏合盈46号 出 4D 6050万 1.6%', 'sent', 1, conv='c-p210'), ensure_ascii=False))
        self.assertEqual(p1['fast'], 'yes')
        p2 = cw.prepare_context(json.dumps(_msg('b2', '【国利】再来3K可以不', 'received', 2, conv='c-p210'), ensure_ascii=False), p1['state_json'])
        self.assertEqual(p2['fast'], 'yes')
        res2 = ww.loads_workflow_object(p2['result_json'], 'result')
        self.assertEqual(len(res2['current_results']), 2)
        self.assertEqual(res2['current_results'][1]['fields']['amount_wan'], 3000.0)

    def test_p2_11_single_question_bare_how_much_and_cheap_bargain(self):
        # 1) 已有 amount_wan 仅缺 rate_pct 时，"多少？" 绝不误标 amount_wan（应标 rate_pct）
        p1 = cw.prepare_context(json.dumps(_msg('q1', '华夏合盈46号 出 7D 5000万', 'sent', 1, conv='c-p211a'), ensure_ascii=False))
        self.assertEqual(p1['fast'], 'yes')
        q_out = cw.prepare_context(json.dumps(_msg('q2', '多少？', 'received', 2, conv='c-p211a'), ensure_ascii=False), p1['state_json'])
        self.assertEqual(q_out['fast'], 'yes')
        st_q = ww.loads_workflow_object(q_out['state_json'], 'state')
        self.assertEqual((st_q.get('pending_question') or {}).get('question_field'), 'rate_pct')

        # 2) amount_wan 与 rate_pct 均已齐备时，"多少？" 交回模型（不盲标 amount_wan）
        p_full = cw.prepare_context(json.dumps(_msg('q3', '华夏合盈46号 出 7D 5000万 1.80%', 'sent', 1, conv='c-p211b'), ensure_ascii=False))
        q_full = cw.prepare_context(json.dumps(_msg('q4', '多少？', 'received', 2, conv='c-p211b'), ensure_ascii=False), p_full['state_json'])
        self.assertEqual(q_full['fast'], 'no')

        # 3) "便宜点" / "能便宜点吗" / "便宜一点" 不再被单字 "点" 屏蔽，直出 rate_pct 追问
        for idx, phrase in enumerate(('便宜点', '便宜一点', '能便宜点吗', '便宜吗', '便宜？'), 1):
            with self.subTest(phrase=phrase):
                out_c = cw.prepare_context(json.dumps(_msg(f'c{idx}', phrase, 'received', 2, conv='c-p211b'), ensure_ascii=False), p_full['state_json'])
                self.assertEqual(out_c['fast'], 'yes', phrase)
                st_c = ww.loads_workflow_object(out_c['state_json'], 'state')
                self.assertEqual((st_c.get('pending_question') or {}).get('question_field'), 'rate_pct')

        # 4) 纯陈述词 "便宜" / "便宜！" 不误触发追问
        for idx, stmt in enumerate(('便宜', '便宜！', '便宜。'), 1):
            with self.subTest(stmt=stmt):
                out_s = cw.prepare_context(json.dumps(_msg(f's{idx}', stmt, 'received', 2, conv='c-p211b'), ensure_ascii=False), p_full['state_json'])
                self.assertEqual(out_s['fast'], 'no', stmt)

    def test_p2_12_compound_chu_words_not_blocked_as_partial_exception(self):
        for benign in ('扣除手续费后全部成交', '解除质押，全部改1.5%', '免除费用后全部成交', '消除顾虑，全部改1.5%'):
            with self.subTest(benign=benign):
                self.assertFalse(cg.cg_partial_exception(benign))
        # 真实局部例外仍拦停
        for real_excl in ('除了第一笔都成交', '除第一笔外改1.9%', '除去第一笔都成交'):
            with self.subTest(real_excl=real_excl):
                self.assertTrue(cg.cg_partial_exception(real_excl))

        # 端到端："解除质押，全部改1.5%" 不被局部例外拦停
        st_two = _open_two_inquiries(conv='c-p212')
        res = ca.am_partial_exception(_msg('p212-1', '解除质押，全部改1.5%', 'sent', 5, conv='c-p212'), st_two, vars(ce))
        self.assertIsNone(res)

    def test_p2_13_cc_review_discounts_and_hidden_reject_guard_and_4col_minus(self):
        # 1) 无标题四列兼容 打折-5 / 打折 -5% / 打95折
        m1 = _msg('c1', '帮忙看下券\n660101.IB 26甲研01 5000万', 'sent', 1, conv='c-p213-a')
        _, st1, _ = _run_fast(m1)
        m2 = _msg('c2', '帮忙看下券\n660101.IB 26甲研01 3000万', 'sent', 2, conv='c-p213-a')
        _, st2, _ = _run_fast(m2, st1)
        self.assertEqual(len(st2.get('collateral_records') or []), 2)
        for idx, (txt, exp_elig, exp_raw) in enumerate((
            ('660101.IB 26甲研01 打折-5 通过', '通过', '打折-5'),
            ('660101.IB\t26甲研01\t打折 -5%\t通过', '通过', '打折 -5%'),
            ('660101.IB 26甲研01 打95折 不通过', '不通过', '打95折'),
        ), 3):
            with self.subTest(txt=txt):
                r3, _, _ = _run_fast(_msg(f'c{idx}', txt, 'received', idx, conv='c-p213-a'), copy.deepcopy(st2))
                item3 = r3['message_items'][0]
                self.assertTrue((item3.get('table') or {}).get('headerless'))
                self.assertEqual(item3['bond_items'][0]['reported_eligibility'], exp_elig)
                self.assertEqual(item3['bond_items'][0]['reported_discount_raw'], exp_raw)
                self.assertAlmostEqual(item3['bond_items'][0]['reported_discount_ratio'], 0.95, places=4)

        # 2) 不通过且结论被隐藏时，绝不单独透出误导性折扣；同时同行无结论单券的 95折 / 95% 保留
        mixed_item = {
            'kind': 'COLLATERAL_RESULT',
            'evidence_text': '102101540 21湖南发展MTN002 不通过 打折-5\n102280123 22测试MTN001 95折\n102280124 22测试MTN002 95%',
            'bond_items': [
                {'bond_code': '102101540', 'bond_name_raw': '21湖南发展MTN002', 'eligibility': '不通过', 'discount_raw': '打折-5', 'discount_ratio': 0.95},
                {'bond_code': '102280123', 'bond_name_raw': '22测试MTN001', 'discount_raw': '95折', 'discount_ratio': 0.95},
                {'bond_code': '102280124', 'bond_name_raw': '22测试MTN002', 'discount_raw': '95%', 'discount_ratio': 0.95},
            ],
        }
        _, reviewed, _ = cc.cc_review(mixed_item, ['COLLATERAL_REPLY_TARGET_UNRESOLVED'])
        rb0, rb1, rb2 = reviewed['bond_items']
        self.assertNotIn('reported_discount_raw', rb0)
        self.assertNotIn('reported_discount_ratio', rb0)
        self.assertEqual(rb1['reported_discount_raw'], '95折')
        self.assertAlmostEqual(rb1['reported_discount_ratio'], 0.95, places=4)
        self.assertEqual(rb2['reported_discount_raw'], '95%')
        self.assertAlmostEqual(rb2['reported_discount_ratio'], 0.95, places=4)


if __name__ == '__main__':
    unittest.main()
