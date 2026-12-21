"""P0/P1/P2 资金身份判定、方向透视、规则边界与大对象传输回归测试。"""
from __future__ import annotations

import copy
import json
from pathlib import Path
import unittest

from huaxia import context_engine as ce
from huaxia import context_workflow as cw
from huaxia import guard
from huaxia import repo_rules
from huaxia import workflow_wire as ww
from huaxia.context_amendments import am_account_role_supported
from huaxia.context_fast_rules import context_fast_events
from huaxia.context_guards import (
    cg_guard_events,
    cg_is_ack,
    cg_is_single_term_ack,
    cg_nonassertive_instruction,
    cg_strip_broker,
)
from huaxia.repo_parser.fuzzy_enrichment import _classify_repo_entity_role, _supports_bond_cache
from huaxia.repo_parser.mq_format import build_repo_mq_messages
from huaxia.repo_parser.pipeline import RepoPipeline
from huaxia.repo_parser.rules import RepoRuleOutcome, sync_repo_deals

ROOT = Path(__file__).resolve().parents[1]


def _msg(mid: str, raw: str, *, direction: str = 'sent', minute: int = 0, conv: str = 'p0-p1-money', **extra) -> dict:
    hh = 10 + (minute // 60)
    mm = minute % 60
    return {
        'message_id': mid,
        'conversation_id': conv,
        'source_account_id': 'desk-ours',
        'sender_id': 'ours-1' if direction == 'sent' else 'peer-1',
        'message_direction': direction,
        'message_time': f'2026-12-19T{hh:02d}:{mm:02d}:00+08:00',
        'raw_text': raw,
        **extra,
    }


def _money_step(msg: dict, st: dict, events: list[dict] | None = None) -> tuple[dict, dict]:
    out = cw.prepare_context(json.dumps(msg, ensure_ascii=False), json.dumps(st, ensure_ascii=False))
    if out.get('fast') == 'yes':
        return ww.loads_workflow_object(out['result_json'], 'result'), ww.loads_workflow_object(out['state_json'], 'state')
    o2 = cw.contextual_result(
        json.dumps({'events': events or []}, ensure_ascii=False),
        out['message_json'],
        out['state_json'],
        '[]',
        out['security_base_state_json'],
    )
    return ww.loads_workflow_object(o2['result_json'], 'result'), ww.loads_workflow_object(o2['state_json'], 'state')


def _open_inquiry(rate: float = 1.5, amount: float = 3000.0, tenor: str = '7D', direction: str = '出') -> dict:
    m = _msg('o1', f'青禾2号{direction}{tenor}{int(amount)}万{rate}%', direction='sent', minute=0)
    out = ce.apply_events(
        m,
        ce.initial_state(m),
        [{
            'event_type': 'open',
            'fields': {
                'our_account_raw': '青禾2号',
                'funding_direction': direction,
                'tenor': tenor,
                'amount_wan': amount,
                'rate_pct': rate,
            },
        }],
    )
    return out['state']


class DirP05ContextEngineTests(unittest.TestCase):
    def test_zheng_ni_huigou_directions_and_perspective(self):
        self.assertEqual(ce._direction_from_source(_msg('d1', '正回购 7D 5000万 1.65%', direction='sent'), 'sender'), '借')
        self.assertEqual(ce._direction_from_source(_msg('d2', '逆回购 7D 5000万 1.65%', direction='sent'), 'sender'), '出')
        self.assertEqual(ce._direction_from_source(_msg('d3', '我方做正回购 7D 5000万', direction='received'), 'sender'), '出')
        self.assertEqual(ce._direction_from_source(_msg('d4', '我方做逆回购 7D 5000万', direction='received'), 'sender'), '借')
        self.assertEqual(ce._direction_from_source(_msg('d5', '华夏理财 正回购 7D 5000万', direction='received'), 'local'), '借')
        self.assertEqual(ce._direction_from_source(_msg('d6', '华夏理财 逆回购 7D 5000万', direction='received'), 'local'), '出')

    def test_asked_question_regex_expanded_and_unanchored(self):
        for text in (
            '有老板出7D 1亿吗',
            '谁出隔夜2亿',
            '求出7D 5000万',
            '你们出隔夜吗',
            '7D 3000万 你出吗 今天+0',
            '7天 3000万 出不出？',
            '能出7D 1亿吗',
        ):
            with self.subTest(sent=text):
                self.assertEqual(ce._direction_from_source(_msg('q', text, direction='sent'), 'sender'), '借')
        for text, expected in (
            ('你们出7D 1亿吗', '出'),
            ('有老板出7D 1亿吗', '出'),
            ('7天 3000万 出不出？', '出'),
            ('7天 3000万 借不借？', '借'),
            ('7D 3000万 你出吗 今天+0', '出'),
        ):
            with self.subTest(received=text):
                self.assertEqual(ce._direction_from_source(_msg('q', text, direction='received'), 'sender'), expected)
        # 问对方借不借与问对方借吗镜像对称
        self.assertEqual(ce._direction_from_source(_msg('q', '7天 3000万 借不借？', direction='sent'), 'sender'), '出')
        # 本方自述问句不被错翻成向对方询出
        self.assertEqual(ce._direction_from_source(_msg('q', '我出7D 1亿可以吗', direction='sent'), 'sender'), '出')
        self.assertEqual(ce._direction_from_source(_msg('q', '我借7D 3000万行吗', direction='sent'), 'sender'), '借')

    def test_shou_with_digit_aligned_with_repo_rules(self):
        self.assertEqual(ce._direction_from_source(_msg('s1', '收7D 1亿', direction='sent'), 'sender'), '借')
        self.assertEqual(ce._direction_from_source(_msg('s2', '收7D 1亿', direction='received'), 'sender'), '出')
        self.assertIsNone(ce._direction_from_source(_msg('s3', '收到', direction='received'), 'sender'))

    def test_local_subject_grounding_strict_on_received(self):
        # sent: 我方 / 本方 / 华夏理财 均合法
        for text in ('我方借7D 1亿', '本方出隔夜1亿', '华夏理财出隔夜1亿'):
            self.assertIn(ce._direction_from_source(_msg('ok', text, direction='sent'), 'local'), ('借', '出'))
        # received: 裸我方/本方 及 外部近邻/独立「华夏」一律拒绝
        for bad in (
            '我方借7D 1亿',
            '本方出隔夜1亿',
            '华夏银行出隔夜1亿',
            '华夏基金借7D 5000万',
            '华夏久盈出隔夜1亿',
            '华夏 出隔夜1亿',
        ):
            with self.subTest(bad=bad):
                with self.assertRaisesRegex(ce.ContextError, 'LOCAL_SUBJECT_WITHOUT_EVIDENCE'):
                    ce._direction_from_source(_msg('bad', bad, direction='received'), 'local')
        # received: 显式本方机构或本方产品合法
        self.assertEqual(ce._direction_from_source(_msg('g1', '【国利】华夏理财 出 7D 2亿 1.65%', direction='received'), 'local'), '出')
        self.assertEqual(ce._direction_from_source(_msg('g2', '华夏合盈46号 借 7D 5000万', direction='received'), 'local'), '借')

    def test_custom_identity_profile_in_direction_and_prompt_payload(self):
        prof = {'canonical_name': '测试理财', 'org_aliases': ['测试理财'], 'own_product_prefixes': ['测试合盈']}
        m = _msg('cp1', '测试理财 出 7D 1亿', direction='received', identity_profile=prof)
        self.assertEqual(ce._direction_from_source(m, 'local'), '出')
        payload = ce.model_prompt_payload(m, ce.initial_state(m))
        self.assertEqual(payload['local_institution'], '测试理财')

    def test_p1_4_borrowing_quote_price_inheritance(self):
        # 1) 我方发借入报价，对手承接 -> 继承 1.62%
        q1 = _msg('q1', '借7D 1.62%', direction='sent', minute=0)
        st1 = ce.apply_events(q1, ce.initial_state(q1), [{'event_type': 'quote', 'fields': {'funding_direction': '借', 'tenor': '7D', 'rate_pct': 1.62}}])['state']
        r1 = _msg('r1', '可以出7D 5000万', direction='received', minute=1)
        out1 = ce.apply_events(r1, st1, [{'event_type': 'open', 'fields': {'funding_direction': '借', 'tenor': '7D', 'amount_wan': 5000}}])
        self.assertEqual(out1['processing_status'], 'ok')
        self.assertEqual(out1['current_results'][0]['fields']['rate_pct'], 1.62)

        # 2) 对手发借入报价，我方出资承接 -> 继承 1.58%
        q2 = _msg('q2', '借7D 1.58%', direction='received', minute=0, conv='p1-4-b')
        st2 = ce.apply_events(q2, ce.initial_state(q2), [{'event_type': 'quote', 'fields': {'funding_direction': '出', 'tenor': '7D', 'rate_pct': 1.58}}])['state']
        r2 = _msg('r2', '青禾2号 出7D 5000万', direction='sent', minute=1, conv='p1-4-b')
        out2 = ce.apply_events(r2, st2, [{'event_type': 'open', 'fields': {'our_account_raw': '青禾2号', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 5000}}])
        self.assertEqual(out2['processing_status'], 'ok')
        self.assertEqual(out2['current_results'][0]['fields']['rate_pct'], 1.58)

        # 3) 我方未获接纳的自报借入价不会遮盖对手早先的出资报价
        qa = _msg('qa', '出7D 1.60%', direction='received', minute=0, conv='p1-4-c')
        st3 = ce.apply_events(qa, ce.initial_state(qa), [{'event_type': 'quote', 'fields': {'funding_direction': '借', 'tenor': '7D', 'rate_pct': 1.60}}])['state']
        qb = _msg('qb', '借7D 1.50%', direction='sent', minute=1, conv='p1-4-c')
        st3 = ce.apply_events(qb, st3, [{'event_type': 'quote', 'fields': {'funding_direction': '借', 'tenor': '7D', 'rate_pct': 1.50}}])['state']
        rc = _msg('rc', '青禾2号 借7D 5000万', direction='sent', minute=2, conv='p1-4-c')
        out3 = ce.apply_events(rc, st3, [{'event_type': 'open', 'fields': {'our_account_raw': '青禾2号', 'funding_direction': '借', 'tenor': '7D', 'amount_wan': 5000}}])
        self.assertEqual(out3['current_results'][0]['fields']['rate_pct'], 1.60)


class DirP05FastPathsAndPromptTests(unittest.TestCase):
    def test_fast_terms_received_broker_echo_vs_counterparty_template(self):
        eng = vars(ce)
        # 1) 中介回传我方要素单：本方账户是华夏合盈46号 -> 保持账户侧位且不翻方向
        echo_txt = '本方账户：华夏合盈46号\n对手账户：招银理财1号\n方向：借\n金额：2kw\n期限：7D\n利率：1.62'
        m_echo = _msg('ft1', echo_txt, direction='received')
        st0 = ce.initial_state(m_echo)
        evs = context_fast_events(m_echo, st0, eng)
        self.assertIsNotNone(evs)
        self.assertEqual(evs[0]['direction_subject'], 'local')
        self.assertEqual(evs[0]['fields']['funding_direction'], '借')
        self.assertEqual(evs[0]['fields']['our_account_raw'], '华夏合盈46号')
        self.assertEqual(evs[0]['fields']['counterparty_account_raw'], '招银理财1号')
        applied = ce.apply_events(m_echo, st0, evs)
        self.assertEqual(applied['processing_status'], 'ok')
        self.assertEqual(applied['current_results'][0]['fields']['funding_direction'], '借')

        # 2) 对手自带模板：本方账户是招银理财1号、对手账户是华夏合盈46号 -> 互换账户并翻方向
        cp_txt = '本方账户：招银理财1号\n对手账户：华夏合盈46号\n方向：借\n金额：2kw\n期限：7D\n利率：1.62'
        m_cp = _msg('ft2', cp_txt, direction='received', conv='ft-2')
        st_cp = ce.initial_state(m_cp)
        evs_cp = context_fast_events(m_cp, st_cp, eng)
        self.assertIsNotNone(evs_cp)
        self.assertEqual(evs_cp[0]['fields']['funding_direction'], '出')
        self.assertEqual(evs_cp[0]['fields']['our_account_raw'], '华夏合盈46号')
        self.assertEqual(evs_cp[0]['fields']['counterparty_account_raw'], '招银理财1号')
        applied_cp = ce.apply_events(m_cp, st_cp, evs_cp)
        self.assertEqual(applied_cp['processing_status'], 'ok')
        self.assertEqual(applied_cp['current_results'][0]['fields']['funding_direction'], '出')

        # 3) 外部同名近邻华夏银行不得当本方
        lookalike_txt = '本方账户：华夏银行1号\n对手账户：华夏理财稳健1号\n方向：出\n金额：2kw\n期限：7D\n利率：1.62'
        m_lk = _msg('ft3', lookalike_txt, direction='received', conv='ft-3')
        evs_lk = context_fast_events(m_lk, ce.initial_state(m_lk), eng)
        self.assertIsNotNone(evs_lk)
        self.assertEqual(evs_lk[0]['fields']['our_account_raw'], '华夏理财稳健1号')
        self.assertEqual(evs_lk[0]['fields']['counterparty_account_raw'], '华夏银行1号')
        self.assertEqual(evs_lk[0]['fields']['funding_direction'], '借')

    def test_broker_relay_own_subject_in_fast_quote_and_funding_blocks(self):
        eng = vars(ce)
        m_relay = _msg('br1', '【国利】华夏理财 出 7D 2亿 1.65%', direction='received')
        evs = context_fast_events(m_relay, ce.initial_state(m_relay), eng)
        self.assertIsNotNone(evs)
        self.assertEqual(evs[0]['event_type'], 'quote')
        self.assertEqual(evs[0]['direction_subject'], 'local')
        self.assertEqual(evs[0]['fields']['funding_direction'], '出')
        res = ce.apply_events(m_relay, ce.initial_state(m_relay), evs)
        self.assertEqual(res['processing_status'], 'ok')
        self.assertEqual(res['quote_results'][0]['fields']['funding_direction'], '出')

        # 外部近邻华夏银行不走 local
        m_bank = _msg('br2', '【国利】华夏银行 出 7D 2亿 1.65%', direction='received')
        self.assertIsNone(context_fast_events(m_bank, ce.initial_state(m_bank), eng))

        # 多行本方产品中介转发：fb_list 保持 our_account_raw 且方向不翻转
        m_list = _msg('br3', '【国利】华夏合盈46号 出 7D 2亿 1.65%\n【国利】华夏固收10号 出 14D 1亿 1.75%', direction='received', conv='br-list')
        out = cw.prepare_context(json.dumps(m_list, ensure_ascii=False))
        self.assertEqual(out['fast'], 'yes')
        parsed = ww.loads_workflow_object(out['result_json'], 'result')
        self.assertEqual(len(parsed['current_results']), 2)
        self.assertEqual(parsed['current_results'][0]['fields']['funding_direction'], '出')
        self.assertEqual(parsed['current_results'][0]['fields']['our_account_raw'], '华夏合盈46号')
        self.assertEqual(parsed['current_results'][1]['fields']['our_account_raw'], '华夏固收10号')

    def test_amendment_account_role_received_benfang_requires_own_evidence(self):
        record = {'fields': {'funding_direction': '出', 'our_account_raw': '青禾2号', 'counterparty_account_raw': '海岳8号'}}
        m_cp = _msg('am1', '本方账户改为招银稳健1号', direction='received')
        self.assertFalse(am_account_role_supported('our_account_raw', '招银稳健1号', m_cp, record))
        self.assertTrue(am_account_role_supported('counterparty_account_raw', '招银稳健1号', m_cp, record))

        m_own = _msg('am2', '本方账户改为华夏合盈46号', direction='received')
        self.assertTrue(am_account_role_supported('our_account_raw', '华夏合盈46号', m_own, record))

        m_bank = _msg('am3', '华夏银行的账户改为华夏银行专户1号', direction='received')
        self.assertFalse(am_account_role_supported('our_account_raw', '华夏银行专户1号', m_bank, record))

        m_sent = _msg('am4', '本方账户改为青禾20号', direction='sent')
        self.assertTrue(am_account_role_supported('our_account_raw', '青禾20号', m_sent, record))

    def test_prompt_forbids_received_benfang_and_lookalikes_as_local(self):
        prompt = (ROOT / 'prompts/context-events.txt').read_text(encoding='utf-8')
        self.assertIn('华夏银行', prompt)
        self.assertIn('华夏基金', prompt)
        self.assertIn('严禁把对手(received)自称的“我方/本方”', prompt)


class DirP05RepoRulesAndGuardTests(unittest.TestCase):
    def test_repo_rules_zheng_ni_and_no_lookalike_huaxia(self):
        r1 = repo_rules.parse_repo('正回购 7D 5000万 1.65%')
        self.assertIsNotNone(r1)
        self.assertEqual(r1['items'][0]['funding_direction'], '借')
        r2 = repo_rules.parse_repo('逆回购 7D 5000万 1.65%')
        self.assertIsNotNone(r2)
        self.assertEqual(r2['items'][0]['funding_direction'], '出')
        r3 = repo_rules.parse_repo('华夏理财 出 7D 5000万 1.65%')
        self.assertIsNotNone(r3)
        self.assertEqual(r3['items'][0]['direction_subject'], 'huaxia')
        for bad in ('华夏银行 出 7D 5000万 1.65%', '华夏 出 7D 5000万 1.65%'):
            parsed = repo_rules.parse_repo(bad)
            if parsed is not None:
                self.assertNotEqual(parsed['items'][0]['direction_subject'], 'huaxia')

    def test_guard_zheng_ni_and_rejects_lookalike_huaxia_subject(self):
        doc_pos = {'intents': ['REPO_QUOTE'], 'items': [{'kind': 'REPO_QUOTE', 'evidence_text': '正回购 7D 5000万 1.65%', 'funding_direction': '借'}]}
        out_pos = guard.validate(doc_pos, 'g1', '正回购 7D 5000万 1.65%', 'sent')
        self.assertEqual(out_pos['processing_status'], 'success')
        self.assertEqual(out_pos['items'][0]['huaxia_repo_direction'], '正回购')

        doc_rev = {'intents': ['REPO_QUOTE'], 'items': [{'kind': 'REPO_QUOTE', 'evidence_text': '逆回购 7D 5000万 1.65%', 'funding_direction': '出'}]}
        out_rev = guard.validate(doc_rev, 'g2', '逆回购 7D 5000万 1.65%', 'received')
        self.assertEqual(out_rev['processing_status'], 'success')
        self.assertEqual(out_rev['items'][0]['huaxia_repo_direction'], '正回购')

        # 华夏理财 -> huaxia
        doc_hx = {'intents': ['REPO_QUOTE'], 'items': [{'kind': 'REPO_QUOTE', 'evidence_text': '华夏理财出隔夜1亿', 'funding_direction': '出'}]}
        out_hx = guard.validate(doc_hx, 'g3', '华夏理财出隔夜1亿', 'received')
        self.assertEqual(out_hx['processing_status'], 'success')
        self.assertEqual((out_hx['items'][0]['direction_subject'], out_hx['items'][0]['huaxia_repo_direction']), ('huaxia', '逆回购'))

        # 华夏银行 / 裸华夏 -> 绝不当作 huaxia
        for bad in ('华夏银行出隔夜1亿', '华夏 出隔夜1亿'):
            with self.subTest(bad=bad):
                doc_s = {'intents': ['REPO_QUOTE'], 'items': [{'kind': 'REPO_QUOTE', 'evidence_text': bad, 'funding_direction': '出'}]}
                out_s = guard.validate(doc_s, 'g4', bad, 'received')
                self.assertEqual(out_s['processing_status'], 'success')
                self.assertEqual(out_s['items'][0]['direction_subject'], 'sender')
                self.assertEqual(out_s['items'][0]['huaxia_repo_direction'], '正回购')
                doc_claim = {'intents': ['REPO_QUOTE'], 'items': [{'kind': 'REPO_QUOTE', 'evidence_text': bad, 'funding_direction': '出', 'direction_subject': 'huaxia'}]}
                out_claim = guard.validate(doc_claim, 'g5', bad, 'received')
                self.assertEqual(out_claim['processing_status'], 'parse_error')


class FuzzyEnrichmentAndPipelineTests(unittest.TestCase):
    def test_fa_lender_and_borrower_lender_prefix_roles(self):
        # 发XX户 按 funding_direction（出借方槽位）绑定
        raw_out = '3.82亿 7天 发中粮信托未央5号'
        m_out = {'start': raw_out.index('中粮信托未央5号'), 'end': len(raw_out), 'entity_type': 'plan'}
        self.assertEqual(_classify_repo_entity_role(raw_out, m_out, message_direction='sent', funding_direction='出'), 'our_account')

        raw_in = '好，发海岳信托锦程8号'
        m_in = {'start': raw_in.index('海岳信托锦程8号'), 'end': len(raw_in), 'entity_type': 'plan'}
        self.assertEqual(_classify_repo_entity_role(raw_in, m_in, message_direction='received', funding_direction='借'), 'counterparty_account')

        # 方向未知时回落收发角色
        self.assertEqual(_classify_repo_entity_role(raw_out, m_out, message_direction='sent', funding_direction=None), 'counterparty_account')

        # 借入户 / 借出户 分别按借入方与出借方绑定
        raw_b = '借入户：甲产品1号'
        mb = {'start': raw_b.index('甲产品1号'), 'end': len(raw_b), 'entity_type': 'plan'}
        self.assertEqual(_classify_repo_entity_role(raw_b, mb, message_direction='received', funding_direction='借'), 'our_account')
        self.assertEqual(_classify_repo_entity_role(raw_b, mb, message_direction='sent', funding_direction='出'), 'counterparty_account')
        # 完全相同的文本和位置，错类 product 不能取得本方或对手账户角色。
        wrong_class = dict(mb, entity_type='product')
        self.assertEqual(_classify_repo_entity_role(raw_b, wrong_class, message_direction='received', funding_direction='借'), 'mentioned')
        self.assertEqual(_classify_repo_entity_role(raw_b, wrong_class, message_direction='sent', funding_direction='出'), 'mentioned')


        raw_l = '借出户：乙产品2号'
        ml = {'start': raw_l.index('乙产品2号'), 'end': len(raw_l), 'entity_type': 'plan'}
        self.assertEqual(_classify_repo_entity_role(raw_l, ml, message_direction='received', funding_direction='出'), 'our_account')
        self.assertEqual(_classify_repo_entity_role(raw_l, ml, message_direction='sent', funding_direction='借'), 'counterparty_account')
        # 完全相同的文本和位置，错类 product 不能取得本方或对手账户角色。
        wrong_class = dict(ml, entity_type='product')
        self.assertEqual(_classify_repo_entity_role(raw_l, wrong_class, message_direction='received', funding_direction='出'), 'mentioned')
        self.assertEqual(_classify_repo_entity_role(raw_l, wrong_class, message_direction='sent', funding_direction='借'), 'mentioned')


    def test_supports_bond_cache_without_inspect_signature(self):
        class WithCache:
            def resolve_corpus_entities(self, domain, msg, res, *, precomputed_fuzzy=None, bond_cache=None):
                return {}

        class WithoutCache:
            def resolve_corpus_entities(self, domain, msg, res, *, precomputed_fuzzy=None):
                return {}

        self.assertTrue(_supports_bond_cache(WithCache()))
        self.assertFalse(_supports_bond_cache(WithoutCache()))

    def test_p1_2_and_p1_6_arbitrate_validates_direction_account_and_forces_deal_sync(self):
        pipe = RepoPipeline(llm_enabled=True, policy_mode='assist', money_mode='dsl')
        # 1) 拒绝模型臆造方向与非账户形态
        m_nodir = _msg('p12-1', '7D 5000万 1.65% 信用债', direction='sent')
        inq = {
            'inquiry_id': 'i-1',
            'status': 'draft',
            'version': 1,
            'fields': {'funding_direction': None, 'tenor': '7D', 'amount_wan': 5000.0, 'rate_pct': 1.65, 'our_account_raw': None},
            'missing_fields': ['our_account_raw', 'funding_direction'],
            'issues': [],
        }
        base_st = {'inquiries': [copy.deepcopy(inq)], 'quotes': [], 'deals': [], 'deal_seq': 0}
        outcome = RepoRuleOutcome(
            result={'processing_status': 'ok', 'current_results': [copy.deepcopy(inq)], 'final_results': [], 'deal_results': [], 'deals_synced': True, 'state': copy.deepcopy(base_st)},
            state_before={'deals': [], 'deal_seq': 0},
            state_after=copy.deepcopy(base_st),
            fast_path=False,
            exec_tag='test',
        )
        llm_bad = {'events': [{'target_id': 'i-1', 'fields': {'funding_direction': '借', 'our_account_raw': '信用债'}}]}
        res_bad, _, decs_bad, _, _ = pipe._arbitrate_llm_result(m_nodir, outcome, llm_bad, policy_mode='assist')
        by_field = {d['field']: d['reject_code'] for d in decs_bad}
        self.assertEqual(by_field['funding_direction'], 'G3_DIRECTION_NOT_GROUNDED')
        self.assertEqual(by_field['our_account_raw'], 'G4_INVALID_ACCOUNT_SHAPE')
        self.assertEqual(res_bad['final_results'], [])

        # 2) RULE-P1-6: 模型合法补齐最后缺失字段后，刷新 final_results 且 force=True 同步出 rd- 成交单
        m_ok = _msg('p16-1', '青禾稳健19号 出 7D 5000万 1.65%', direction='sent')
        inq2 = {
            'inquiry_id': 'i-2',
            'status': 'draft',
            'version': 1,
            'created_message_id': 'p16-1',
            'fields': {'funding_direction': '出', 'tenor': '7D', 'amount_wan': 5000.0, 'rate_pct': 1.65, 'our_account_raw': None},
            'missing_fields': ['our_account_raw'],
            'issues': [],
        }
        st2 = {'inquiries': [copy.deepcopy(inq2)], 'quotes': [], 'deals': [], 'deal_seq': 0}
        outcome2 = RepoRuleOutcome(
            result={'processing_status': 'ok', 'current_results': [copy.deepcopy(inq2)], 'final_results': [], 'deal_results': [], 'deals_synced': True, 'state': copy.deepcopy(st2)},
            state_before={'deals': [], 'deal_seq': 0},
            state_after=copy.deepcopy(st2),
            fast_path=False,
            exec_tag='test',
        )
        llm_good = {'events': [{'target_id': 'i-2', 'fields': {'our_account_raw': '青禾稳健19号'}}]}
        res_ok, st_ok, _, _, _ = pipe._arbitrate_llm_result(m_ok, outcome2, llm_good, policy_mode='assist')
        self.assertEqual(len(res_ok['final_results']), 1)
        self.assertEqual(res_ok['final_results'][0]['fields']['our_account_raw'], '青禾稳健19号')
        self.assertEqual(len(res_ok['deal_results']), 1)
        self.assertTrue(res_ok['deal_results'][0]['deal_id'].startswith('rd-'))
        self.assertEqual(len(st_ok['deals']), 1)

    def test_p1_1_mq_format_does_not_match_opposite_direction_quote(self):
        state = {
            'inquiries': [{
                'inquiry_id': 'i-borrow',
                'status': 'draft',
                'fields': {'funding_direction': '借', 'tenor': '7D', 'amount_wan': 5000.0, 'rate_pct': None},
            }],
            '_repo_mq_ledger': {
                'quotes': {
                    'QT-OPP': {
                        'quote_id': 'QT-OPP',
                        'source_message_id': 'm-q1',
                        'direction': '出',
                        'tenor': '7D',
                        'last_snapshot': {'status': 'active'},
                    },
                },
                'inquiries': {},
                'counters': {},
            },
        }
        msg = _msg('m-inq', '我方借7D 5000万', direction='sent', minute=2)
        state2 = copy.deepcopy(state)
        items = build_repo_mq_messages({'state': state, 'current_results': state['inquiries'], 'processing_status': 'ok'}, message=msg, session_id='p1-1')
        inq_ev = [it['payload']['data'] for it in items if it['payload']['eventType'] == 'inquiry.created']
        self.assertEqual(len(inq_ev), 1)
        self.assertEqual(inq_ev[0]['sourceQuoteId'], '')

        # 同向有效行情则正常关联
        state2['_repo_mq_ledger']['quotes']['QT-SAME'] = {
            'quote_id': 'QT-SAME',
            'source_message_id': 'm-q2',
            'direction': '借',
            'tenor': '7D',
            'last_snapshot': {'status': 'active'},
        }
        items2 = build_repo_mq_messages({'state': state2, 'current_results': state2['inquiries'], 'processing_status': 'ok'}, message=msg, session_id='p1-1-b')
        inq_ev2 = [it['payload']['data'] for it in items2 if it['payload']['eventType'] == 'inquiry.created']
        self.assertEqual(inq_ev2[0]['sourceQuoteId'], 'QT-SAME')


class Phase2MoneyRulesAndWireTests(unittest.TestCase):
    def test_p1_7_conditional_oral_deal_does_not_confirm(self):
        # 构造 draft 询价（缺对手户，若非口头成交则不生成 rd- 成交单）
        m0 = _msg('c0', '青禾2号借7D 3000万 1.5%', direction='sent', minute=0, conv='p1-7')
        st0 = ce.apply_events(
            m0, ce.initial_state(m0),
            [{'event_type': 'open', 'fields': {'our_account_raw': '青禾2号', 'funding_direction': '借', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5}}],
        )['state']
        for cond_text in ('如果明天利率不变，成交', '要是价格不动，成交', '利率不变的话，成交', '前提是今天清算，成交'):
            with self.subTest(text=cond_text):
                self.assertTrue(cg_nonassertive_instruction(cond_text))
                m_c = _msg('c1', cond_text, direction='received', minute=1, conv='p1-7')
                st_cur = copy.deepcopy(st0)
                res_cur = {'message_id': 'c1', 'processing_status': 'ok', 'changes': [], 'current_results': copy.deepcopy(st_cur['inquiries']), 'message_analysis': {}}
                deals = sync_repo_deals(st_cur, res_cur, m_c, deal_condition_rule='oral_required')
                self.assertEqual(deals, [])
                self.assertEqual(st_cur['deals'], [])

        # 对照：无条件口头成交正常生成 rd- 成交单
        m_real = _msg('c2', '价格不变，成交', direction='received', minute=2, conv='p1-7')
        st_real = copy.deepcopy(st0)
        res_real = {'message_id': 'c2', 'processing_status': 'ok', 'changes': [], 'current_results': copy.deepcopy(st_real['inquiries']), 'message_analysis': {}}
        deals_real = sync_repo_deals(st_real, res_real, m_real, deal_condition_rule='oral_required')
        self.assertEqual(len(deals_real), 1)
        self.assertTrue(deals_real[0]['deal_id'].startswith('rd-'))

    def test_p1_8_and_p2_2_single_term_ack_media_tags_and_broker_noise(self):
        for text in ('价格合适', '价格可以的', '利率没问题的', '价格认可', '利率能接受', '金额满足', '[/pic/1.png]\n利率OK', '利率OK 【国利】', '利率OK 国利'):
            with self.subTest(single_term=text):
                self.assertTrue(cg_is_single_term_ack(text))
        # G11 同时否决模型输出的 ack 事件
        guarded, actions = cg_guard_events([{'event_type': 'ack'}], _msg('g11', '价格合适'), {'inquiries': []})
        self.assertEqual(guarded, [])
        self.assertIn('G11_SINGLE_TERM_ACK:ack', actions)

        # P2-2: cg_strip_broker 支持行内/行尾/多行中介标签，且保留户名中诚汇鑫15
        self.assertEqual(cg_strip_broker('好的 【国利】'), '好的')
        self.assertEqual(cg_strip_broker('利率OK 【国利】'), '利率OK')
        self.assertEqual(cg_strip_broker('好的 国利'), '好的')
        self.assertEqual(cg_strip_broker('【国利】借7D 5000万\n【平安】1.65%'), '借7D 5000万\n1.65%')
        self.assertEqual(cg_strip_broker('中诚汇鑫15 借7D 5000万'), '中诚汇鑫15 借7D 5000万')
        self.assertEqual(cg_strip_broker('中诚汇鑫15 【国利】'), '中诚汇鑫15')
        self.assertTrue(cg_is_ack('好的 【国利】'))
        self.assertTrue(cg_is_ack('[/pic/1.png]\n好的'))
        self.assertFalse(cg_is_ack('[/pic/1.png]'))

    def test_p1_9_proposal_accepted_by_ack_deal_updates_and_confirms_deal(self):
        st0 = _open_inquiry(rate=1.5, amount=3000.0, tenor='7D', direction='出')
        # 对手提议改价 1.52
        _, st1 = _money_step(_msg('p1', '1.52行吗', direction='received', minute=1), st0)
        self.assertEqual(st1['inquiries'][0]['fields']['rate_pct'], 1.5)
        # 我方回复“好的，成交” -> 既改价为 1.52 又生成/确认成交
        res2, st2 = _money_step(_msg('p2', '好的，成交', direction='sent', minute=2), st1)
        self.assertEqual(st2['inquiries'][0]['fields']['rate_pct'], 1.52)
        ack_res = (res2.get('message_analysis') or {}).get('ack_resolution') or {}
        self.assertEqual(ack_res.get('effect'), 'deal_confirmed')
        self.assertEqual(len(res2.get('deal_results') or []), 1)
        self.assertEqual(res2['deal_results'][0]['fields']['rate_pct'], 1.52)
        self.assertEqual(res2['deal_results'][0]['confirmation_stage'], 'oral_done')

    def test_p1_10_deal_intent_proposer_self_ack_rejected(self):
        st0 = _open_inquiry(rate=1.5, amount=3000.0, tenor='7D', direction='出')
        # 对手发出成交意向，对手自己回“好的” -> 绝不确认成交
        _, st1 = _money_step(_msg('d1', '47给你吧', direction='received', minute=1), st0)
        res_self, _ = _money_step(_msg('d2', '好的', direction='received', minute=2), st1)
        ack_self = (res_self.get('message_analysis') or {}).get('ack_resolution') or {}
        self.assertEqual(ack_self.get('effect'), 'proposer_self_ack')
        self.assertEqual(res_self.get('deal_results') or [], [])

        # 对照：我方（对侧）回“好的”正常确认成交
        res_opp, _ = _money_step(_msg('d3', '好的', direction='sent', minute=3), st1)
        ack_opp = (res_opp.get('message_analysis') or {}).get('ack_resolution') or {}
        self.assertEqual(ack_opp.get('effect'), 'deal_confirmed')

    def test_p1_11_model_prompt_payload_pins_focus_and_referenced_items_in_order(self):
        m_init = _msg('m0', '初始', direction='sent', minute=0, conv='p1-11')
        st = ce.initial_state(m_init)
        for i in range(25):
            st['inquiries'].append({
                'inquiry_id': f'i-{i}',
                'business_quote_id': f'qi-{i}',
                'version': 1,
                'status': 'draft',
                'created_message_id': f'm-{i}',
                'updated_message_id': f'm-{i}',
                'fields': {'tenor': '7D', 'amount_wan': 1000.0 + i},
                'missing_fields': ['rate_pct'],
                'issues': [],
                'field_sources': {},
                'history': [],
            })
            st['quotes'].append({
                'quote_id': f'q-{i}',
                'source_message_id': f'mq-{i}',
                'message_time': f'2026-12-19T10:{i:02d}:00+08:00',
                'message_direction': 'received',
                'sender_id': 'peer-1',
                'fields': {'funding_direction': '借', 'tenor': '7D', 'rate_pct': 1.5 + i * 0.01},
                'field_sources': {},
            })
            st['message_quote_links'] = st.get('message_quote_links') or {}
            st['message_quote_links'][f'm-{i}'] = [f'qi-{i}']
        st['focus_id'] = 'i-1'
        cur = _msg('m-cur', '按这笔做', direction='sent', minute=30, conv='p1-11', reply_to_message_id='m-0', target_quote_id='q-0')
        payload = ce.model_prompt_payload(cur, st)
        inq_ids = [x['inquiry_id'] for x in payload['inquiries']]
        q_ids = [x['quote_id'] for x in payload['quotes']]
        self.assertEqual(inq_ids[:2], ['i-0', 'i-1'])
        self.assertEqual(inq_ids[-1], 'i-24')
        self.assertEqual(q_ids[0], 'q-0')
        self.assertEqual(q_ids[-1], 'q-24')

    def test_p1_12_workflow_side_json_handles_large_lookups_and_ocr_dicts(self):
        lookups = [
            {'ref': f'i-{i}#our', 'role': 'our_account', 'raw_text': f'华夏合盈产品{i}号' + '长名' * 20, 'code': f'{100000+i}', 'market': 'IB', 'name': f'产品{i}', 'entity_types': ['product', 'plan']}
            for i in range(600)
        ]
        packed_list = ww.workflow_side_json(lookups, limit=74999)
        self.assertLessEqual(len(packed_list), 74999)
        parsed_list = json.loads(packed_list)
        self.assertIsInstance(parsed_list, list)
        self.assertTrue(len(parsed_list) > 0)
        self.assertIn('role', parsed_list[0])

        huge_ocr = '出7D 1.65% 押国债 ' * 4000
        ma = {
            'intent': 'NEW_QUOTE',
            'target_quote_id': 'q-1',
            'ocr_text_raw': huge_ocr,
            'ocr_text_normalized': huge_ocr,
            'transcription': huge_ocr,
            'ocr_replacements': [{'original': '0fr', 'replacement': 'ofr'}] * 100,
        }
        self.assertGreater(len(json.dumps(ma, ensure_ascii=False)), 75000)
        packed_dict = ww.workflow_side_json(ma, limit=74999)
        self.assertLessEqual(len(packed_dict), 74999)
        parsed_dict = json.loads(packed_dict)
        self.assertEqual(parsed_dict['intent'], 'NEW_QUOTE')
        self.assertEqual(parsed_dict['target_quote_id'], 'q-1')

    def test_p2_3_compact_money_state_attempts_lossless_archive_before_truncation(self):
        long_text = '华夏合盈46号 借 7D 5000万 1.65% ' + ('明细说明' * 160)
        self.assertGreater(len(long_text), 500)
        st = {
            'schema_version': 'context-1.0',
            'version': 5,
            'conversation_id': 'p2-3',
            'source_account_id': 'desk',
            'business_date': '2026-12-19',
            'inquiries': [{
                'inquiry_id': 'i-1',
                'status': 'draft',
                'created_message_id': 'm-1',
                'updated_message_id': 'm-1',
                'fields': {'tenor': '7D'},
                'field_sources': {'tenor': {'message_ids': ['m-1']}},
                'history': [],
            }],
            'quotes': [],
            'sources': {f'm-{k}': {'message_id': f'm-{k}', 'raw_text': long_text + f'#{k}'} for k in range(1, 20)},
            'seen_message_ids': [f'm-{k}' for k in range(1, 20)],
            'last_message_id': 'm-19',
            'issues': [],
        }
        raw_len = len(json.dumps(st, ensure_ascii=False, separators=(',', ':')))
        self.assertGreater(raw_len, 12000)
        compacted = cw._compact_money_state(copy.deepcopy(st), current_mid='m-19', max_chars=12000)
        self.assertLessEqual(len(compacted), 12000)
        restored = ww.loads_workflow_object(compacted, 'state')
        # 压缩后未超预算，来源正文必须 100% 无损保留（不被提前截断到 240 字）
        self.assertEqual(restored['sources']['m-1']['raw_text'], long_text + '#1')
        self.assertEqual(restored['sources']['m-19']['raw_text'], long_text + '#19')

    def test_dsl_builders_inline_identity_and_pass_sandbox_verification(self):
        from scripts import build_context_workflow, build_workflow

        ctx_doc = build_context_workflow.build()
        pre_code = next(n['data']['code'] for n in ctx_doc['workflow']['graph']['nodes'] if n['id'] == 'pre')
        self.assertIn('OWN_IDENTITY_SCHEMA_VERSION', pre_code)

        single_doc, _ = build_workflow.build(
            build_workflow.DIFY_118_PROVIDER,
            'Qwen3.8-27B',
            'Qwen3.8-27B',
            build_workflow.DIFY_118_DSL_VERSION,
        )
        textguard_code = next(n['data']['code'] for n in single_doc['workflow']['graph']['nodes'] if n['id'] == 'textguard')
        self.assertIn('OWN_IDENTITY_SCHEMA_VERSION', textguard_code)


if __name__ == '__main__':
    unittest.main()
