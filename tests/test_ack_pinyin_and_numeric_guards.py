"""高置信拼音应答白名单、单要素拼音拒收、独立 1/11/111 数值防漏与 ReDoS 回归测试套件。

覆盖四层（utterance / workflow_candidates / spot_bond_context / context_guards & context_workflow）
及端到端现券、资金归约链路，100% 纯离线、零外网依赖。
"""
from __future__ import annotations

import copy
import json
import sys
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia import context_engine as ce
from huaxia.context_guards import CG_RATE_SHORTHAND, cg_detect_proposal, cg_is_ack, cg_is_single_term_ack
from huaxia.context_workflow import contextual_result, prepare_context
from huaxia.spot_bond_context import _is_partial_element_ack, _is_pure_ack, process_spot_message
from huaxia.utterance import _cv_action
from huaxia.workflow_candidates import (
    _PURE_ACK_SINGLE,
    _is_ack_unit,
    _is_pure_ack_or_chitchat,
    _is_spot_non_bond_short_phrase,
)

PINYIN_ACKS = (
    'hao', 'haode', 'haod', 'haole', 'haoda', 'haoba', 'haoya',
    'okde', 'oka', 'okla', 'okay', 'ouke',
    'xing', 'xingde', 'xingba',
    'keyi', 'keyide', 'shoudao', 'meiwenti', 'enen',
)

ASCII_COLLISION_BLACKLIST = (
    '1ok', 'ok1', '1hao', 'hao1', 'xinghao', 'haoxing',
    'HAO123', 'OK2000', 'taken', 'given', '1111111',
    'en', 'ba', 'hh', 'oo',
)

SINGLE_ELEMENT_PINYIN_ACKS = (
    '价格haode', '价okde', '量keyi', '数量meiwenti', '利率haode', '金额okde',
)

SPOT_BASE_TURNS = [
    ('sent', '102580580.IB 25滹沱新投MTN002B 2.70 bid 2000'),
    ('received', '2.71 2000'),
]


def _spot_run(conv: str, turns: list[tuple[str, str]], state: dict | None = None):
    st = state
    outs = []
    for k, (direction, text) in enumerate(turns):
        out = process_spot_message(
            {
                'message_id': f'{conv}-{k}',
                'conversation_id': conv,
                'sender_id': 'our' if direction == 'sent' else 'peer',
                'message_direction': direction,
                'message_time': f'2026-12-23T10:{k:02d}:00+08:00',
                'raw_text': text,
            },
            st,
        )
        st = out['state']
        outs.append(out)
    return outs, st


def _spot_snapshot(st: dict) -> dict:
    return {
        'inquiries': [
            (i['inquiry_id'], i['status'], copy.deepcopy(i['fields']))
            for i in st.get('inquiries') or []
        ],
        'deals': [
            (d['deal_id'], d['status'], copy.deepcopy(d['fields']))
            for d in st.get('deals') or []
        ],
    }


def _money_msg(mid: str, text: str, direction: str = 'sent', minute: int = 0, conv: str = 'ack-pinyin-money') -> dict:
    return {
        'message_id': mid,
        'raw_text': text,
        'source_account_id': 'ours',
        'conversation_id': conv,
        'sender_id': 'ours' if direction == 'sent' else 'peer',
        'message_direction': direction,
        'message_time': f'2026-11-25T10:{minute:02d}:00+08:00',
    }


def _money_open(*, rate_pct: float = 1.5, amount_wan: float | None = 3000, conv: str = 'ack-pinyin-money') -> dict:
    amt_str = f'{int(amount_wan)}万' if amount_wan is not None else ''
    msg = _money_msg('m-open', f'青禾2号出7天{amt_str}{rate_pct}%', 'sent', 0, conv=conv)
    fields = {
        'our_account_raw': '青禾2号',
        'funding_direction': '出',
        'tenor': '7D',
        'rate_pct': rate_pct,
    }
    if amount_wan is not None:
        fields['amount_wan'] = amount_wan
    return ce.apply_events(msg, ce.initial_state(msg), [{'event_type': 'open', 'fields': fields}])['state']


def _money_step(msg: dict, state: dict, events: list[dict] | None = None):
    out = prepare_context(json.dumps(msg, ensure_ascii=False), json.dumps(state, ensure_ascii=False))
    if out.get('fast') == 'yes':
        return json.loads(out['result_json']), json.loads(out['state_json']), out
    o2 = contextual_result(
        {'events': events or []},
        json.dumps(msg, ensure_ascii=False),
        json.dumps(state, ensure_ascii=False),
    )
    return json.loads(o2['result_json']), json.loads(o2['state_json']), o2


def _money_snapshot(st: dict) -> dict:
    return {
        'inquiries': [
            (i['inquiry_id'], i['status'], copy.deepcopy(i['fields']))
            for i in st.get('inquiries') or []
        ],
        'quotes': len(st.get('quotes') or []),
        'deals': len(st.get('deals') or []),
    }


class PinyinAckWhitelistFourLayerTests(unittest.TestCase):
    """1. 高置信拼音应答白名单在四层全部识别 + 现券/资金端到端确认与防自确认。"""

    def test_whitelist_recognized_across_all_four_layers(self):
        for tok in PINYIN_ACKS:
            with self.subTest(token=tok):
                # Layer 1: utterance._cv_action
                self.assertEqual(_cv_action(tok, 'spot'), 'ack')
                self.assertEqual(_cv_action(tok, 'money'), 'ack')
                self.assertEqual(_cv_action(tok.upper(), 'spot'), 'ack')
                self.assertEqual(_cv_action(tok + '！', 'money'), 'ack')

                # Layer 2: workflow_candidates
                self.assertIn(tok, _PURE_ACK_SINGLE)
                self.assertTrue(_is_ack_unit(tok, allow_one=True))
                self.assertTrue(_is_pure_ack_or_chitchat(tok))
                self.assertTrue(_is_pure_ack_or_chitchat(tok.upper() + '~~'))

                # Layer 3: spot_bond_context._is_pure_ack
                self.assertTrue(_is_pure_ack(tok))
                self.assertTrue(_is_pure_ack(tok.upper()))
                self.assertTrue(_is_pure_ack(f'【国利】 {tok}~~'))

                # Layer 4: context_guards.cg_is_ack
                self.assertTrue(cg_is_ack(tok))
                self.assertTrue(cg_is_ack(tok.upper()))
                self.assertTrue(cg_is_ack(f'国利 1) {tok}!'))

    def test_spot_e2e_546_isomorphic_confirm_and_self_confirm_guard(self):
        # 对手发出成交意向（还要吗），我方回复 hao / haode -> 确认成交并落量
        for ack in ('hao', 'haode'):
            with self.subTest(direction='peer_proposes_our_acks', ack=ack):
                outs, st = _spot_run('sp-546-a', SPOT_BASE_TURNS + [('received', '还要吗'), ('sent', ack)])
                inq = st['inquiries'][0]
                self.assertEqual(inq['status'], 'matched')
                self.assertEqual(inq['fields']['volume_wan'], 2000.0)
                self.assertEqual(inq['fields']['yield_pct'], 2.71)
                self.assertIn('MATCH_CONFIRM', outs[-1]['message_intents'])

        # 我方发出成交意向（2.70 2000 卖不卖），对手回复 hao / haode -> 确认成交并落量
        for ack in ('hao', 'haode'):
            with self.subTest(direction='our_proposes_peer_acks', ack=ack):
                outs, st = _spot_run('sp-546-b', SPOT_BASE_TURNS + [('sent', '2.70 2000 卖不卖'), ('received', ack)])
                inq = st['inquiries'][0]
                self.assertEqual(inq['status'], 'matched')
                self.assertEqual(inq['fields']['volume_wan'], 2000.0)
                self.assertEqual(inq['fields']['yield_pct'], 2.70)
                self.assertIn('MATCH_CONFIRM', outs[-1]['message_intents'])

        # RULE-P1-4 防提议方自确认：对手自发 haode 必须拦截
        outs_self_peer, st_self_peer = _spot_run('sp-546-self-p', SPOT_BASE_TURNS + [('received', '还要吗'), ('received', 'haode')])
        self.assertEqual(st_self_peer['inquiries'][0]['status'], 'negotiating')
        self.assertNotIn('MATCH_CONFIRM', outs_self_peer[-1]['message_intents'])
        self.assertIn('ACK_NO_CONTEXT', (outs_self_peer[-1].get('message_analysis') or {}).get('gate_reasons') or [])

        # RULE-P1-4 防提议方自确认：我方自发 haode 必须拦截
        outs_self_our, st_self_our = _spot_run('sp-546-self-o', SPOT_BASE_TURNS + [('sent', '2.70 2000 卖不卖'), ('sent', 'haode')])
        self.assertEqual(st_self_our['inquiries'][0]['status'], 'negotiating')
        self.assertNotIn('MATCH_CONFIRM', outs_self_our[-1]['message_intents'])
        self.assertIn('ACK_NO_CONTEXT', (outs_self_our[-1].get('message_analysis') or {}).get('gate_reasons') or [])

    def test_money_e2e_opposite_confirm_self_guard_and_standalone_noop(self):
        # 1) 资金成交意向：对手提出「要了」，我方回复 haode / keyi -> 确认成交
        for ack in ('haode', 'keyi'):
            with self.subTest(scenario='deal_intent', ack=ack):
                st0 = _money_open(conv=f'mm-di-{ack}')
                _, st1, _ = _money_step(_money_msg('m1', '要了', 'received', 1, conv=f'mm-di-{ack}'), st0)
                self.assertEqual(len(st1.get('deals') or []), 0)
                res2, st2, out2 = _money_step(_money_msg('m2', ack, 'sent', 2, conv=f'mm-di-{ack}'), st1)
                self.assertEqual(out2['fast'], 'yes')
                self.assertEqual((res2.get('message_analysis') or {}).get('ack_resolution', {}).get('effect'), 'deal_confirmed')
                self.assertEqual(len(st2.get('deals') or []), 1)

        # 同方自确认必须拦截
        st0 = _money_open(conv='mm-di-self')
        _, st1, _ = _money_step(_money_msg('m1', '要了', 'received', 1, conv='mm-di-self'), st0)
        res_self, st_self, _ = _money_step(_money_msg('m2', 'haode', 'received', 2, conv='mm-di-self'), st1)
        self.assertEqual((res_self.get('message_analysis') or {}).get('ack_resolution', {}).get('effect'), 'proposer_self_ack')
        self.assertEqual(len(st_self.get('deals') or []), 0)

        # 2) 资金待应答提议：对手提出「1.52行吗」，我方回复 haode / keyi -> 提议生效
        for ack in ('haode', 'keyi'):
            with self.subTest(scenario='pending_proposal', ack=ack):
                st_p0 = _money_open(conv=f'mm-pr-{ack}')
                _, st_p1, _ = _money_step(_money_msg('p1', '1.52行吗', 'received', 1, conv=f'mm-pr-{ack}'), st_p0)
                self.assertEqual(st_p1['inquiries'][0]['fields']['rate_pct'], 1.5)
                res_p2, st_p2, out_p2 = _money_step(_money_msg('p2', ack, 'sent', 2, conv=f'mm-pr-{ack}'), st_p1)
                self.assertEqual(out_p2['fast'], 'yes')
                self.assertEqual(st_p2['inquiries'][0]['fields']['rate_pct'], 1.52)
                self.assertTrue(
                    any(
                        a.get('processing_status') == 'applied' and a.get('source') == 'ack_confirmation'
                        for a in res_p2.get('amendment_results') or []
                    )
                )

        # 3) 独立 haode（无成交意向 / 闲聊上文 / 空会话）必须是 no-op
        st_idle = _money_open(conv='mm-noop-1')
        _, st_chat, _ = _money_step(_money_msg('c1', '今天资金面怎么样', 'received', 1, conv='mm-noop-1'), st_idle)
        snap_before = _money_snapshot(st_chat)
        res_noop, st_noop, out_noop = _money_step(_money_msg('c2', 'haode', 'sent', 2, conv='mm-noop-1'), st_chat)
        self.assertEqual(out_noop['fast'], 'yes')
        self.assertEqual(_money_snapshot(st_noop), snap_before)
        self.assertEqual(res_noop.get('amendment_results') or [], [])
        self.assertEqual(st_noop.get('deals') or [], [])

        empty_msg = _money_msg('e1', 'haode', 'received', 1, conv='mm-noop-empty')
        out_empty = prepare_context(json.dumps(empty_msg, ensure_ascii=False), '{}')
        st_empty = json.loads(out_empty['state_json'])
        self.assertEqual(out_empty['fast'], 'yes')
        self.assertEqual(st_empty.get('inquiries') or [], [])
        self.assertEqual(st_empty.get('deals') or [], [])


class AsciiBoundaryAndBlacklistTests(unittest.TestCase):
    """2. ASCII 双向词边界防碰撞、黑名单及保留 2 位短券尾号 '11'。"""

    def test_ascii_collision_blacklist_rejected_everywhere(self):
        for tok in ASCII_COLLISION_BLACKLIST:
            with self.subTest(token=tok):
                self.assertFalse(_is_pure_ack(tok), f'_is_pure_ack({tok!r}) must be False')
                self.assertFalse(cg_is_ack(tok), f'cg_is_ack({tok!r}) must be False')
                self.assertFalse(
                    _is_ack_unit(tok.casefold(), allow_one=True),
                    f'_is_ack_unit({tok!r}, allow_one=True) must be False',
                )
                self.assertNotEqual(_cv_action(tok, 'spot'), 'ack')
                self.assertNotEqual(_cv_action(tok, 'money'), 'ack')

    def test_11_preserved_out_of_pure_ack_single_for_short_bond_es_lookup(self):
        self.assertNotIn('11', _PURE_ACK_SINGLE)
        self.assertFalse(_is_pure_ack_or_chitchat('11'))
        self.assertFalse(_is_spot_non_bond_short_phrase('11'))


class SingleElementPinyinAckTests(unittest.TestCase):
    """3. 单要素拼音应答（价格haode / 利率haode 等）在现券与资金一律拒收。"""

    def test_single_element_pinyin_ack_detectors(self):
        for text in SINGLE_ELEMENT_PINYIN_ACKS:
            with self.subTest(text=text):
                self.assertTrue(_is_partial_element_ack(text))
                self.assertTrue(cg_is_single_term_ack(text))
                self.assertTrue(_is_partial_element_ack(f'[/pic/a.png] {text}'))
                self.assertTrue(cg_is_single_term_ack(f'[/pic/a.png] {text}'))

    def test_spot_single_element_pinyin_ack_never_confirms_or_mutates(self):
        _, pre = _spot_run('sp-pe-base', SPOT_BASE_TURNS + [('received', '还要吗')])
        snap_before = _spot_snapshot(pre)
        for idx, text in enumerate(SINGLE_ELEMENT_PINYIN_ACKS):
            with self.subTest(text=text):
                out = process_spot_message(
                    {
                        'message_id': f'sp-pe-{idx}',
                        'conversation_id': 'sp-pe-base',
                        'sender_id': 'our',
                        'message_direction': 'sent',
                        'message_time': f'2026-12-23T10:{10 + idx:02d}:00+08:00',
                        'raw_text': text,
                    },
                    copy.deepcopy(pre),
                )
                self.assertEqual(_spot_snapshot(out['state']), snap_before)
                self.assertNotIn('MATCH_CONFIRM', out['message_intents'])
                gates = (out.get('message_analysis') or {}).get('gate_reasons') or []
                self.assertIn('PARTIAL_ELEMENT_ACK', gates)

    def test_money_single_element_pinyin_ack_never_confirms_or_mutates(self):
        st0 = _money_open(conv='mm-pe')
        _, st_prop, _ = _money_step(_money_msg('p1', '1.52行吗', 'received', 1, conv='mm-pe'), st0)
        snap_prop = _money_snapshot(st_prop)
        inq_id = st_prop['inquiries'][0]['inquiry_id']

        for idx, text in enumerate(SINGLE_ELEMENT_PINYIN_ACKS):
            with self.subTest(scenario='proposal', text=text):
                # 即使模型误判输出 confirm/ack，规则层也必须否决
                res, st_after, _ = _money_step(
                    _money_msg(f'pe-{idx}', text, 'sent', 2 + idx, conv='mm-pe'),
                    copy.deepcopy(st_prop),
                    events=[{'event_type': 'confirm', 'target_id': inq_id}],
                )
                self.assertEqual(_money_snapshot(st_after), snap_prop)
                self.assertEqual(st_after['inquiries'][0]['fields']['rate_pct'], 1.5)
                self.assertEqual(res.get('amendment_results') or [], [])
                self.assertEqual(st_after.get('deals') or [], [])


class StandaloneOnesNumericGuardTests(unittest.TestCase):
    """4. 独立 1 / 11 / 111（1{1,6}）绝不解析为价格、数量、收益率尾数或资金利率简写。"""

    def test_money_11_question_never_creates_1_11_rate_proposal(self):
        self.assertIsNone(CG_RATE_SHORTHAND.match('11?'))
        self.assertIsNone(CG_RATE_SHORTHAND.match('11？'))

        st0 = _money_open(rate_pct=1.80, amount_wan=3000, conv='mm-11q')
        engine = {
            '_rates': ce._rates,
            '_amounts': ce._amounts,
            '_source_tenors': ce._source_tenors,
            '_exact_money_terms': ce._exact_money_terms,
        }
        for idx, text in enumerate(('11?', '11？', '11吗')):
            with self.subTest(text=text):
                msg1 = _money_msg(f'q-{idx}', text, 'received', 1, conv='mm-11q')
                self.assertIsNone(cg_detect_proposal(msg1, st0, engine))
                _, st1, _ = _money_step(msg1, copy.deepcopy(st0))
                lc = st1.get('last_content') or {}
                self.assertNotEqual(lc.get('kind'), 'proposal')
                self.assertNotEqual((lc.get('terms') or {}).get('rate_pct'), 1.11)
                self.assertIsNone(st1.get('pending_proposal'))
                self.assertEqual(st1['inquiries'][0]['fields']['rate_pct'], 1.80)

                # 随后对手再发「好的」，也不得落出 1.11%
                _, st2, _ = _money_step(_money_msg(f'q-ack-{idx}', '好的', 'sent', 2, conv='mm-11q'), st1)
                self.assertEqual(st2['inquiries'][0]['fields']['rate_pct'], 1.80)

    def test_money_ones_with_pending_amount_question_routes_to_ack_only(self):
        st0 = _money_open(rate_pct=1.80, amount_wan=None, conv='mm-pq-amt')
        inq_id = st0['inquiries'][0]['inquiry_id']
        st0['pending_question'] = {'question_field': 'amount_wan', 'target_id': inq_id}

        for idx, text in enumerate(('1', '11', '111', '11?', '11？')):
            with self.subTest(text=text):
                msg = _money_msg(f'pq-{idx}', text, 'received', 1 + idx, conv='mm-pq-amt')
                out = prepare_context(json.dumps(msg, ensure_ascii=False), json.dumps(st0, ensure_ascii=False))
                self.assertEqual(out['fast'], 'yes')
                st_after = json.loads(out['state_json'])
                self.assertIsNone(st_after['inquiries'][0]['fields'].get('amount_wan'))
                self.assertEqual(st_after['inquiries'][0]['fields']['rate_pct'], 1.80)

    def test_spot_leading_11_with_wait_phrase_never_leaks_to_counter_yield(self):
        _, st0 = _spot_run('sp-11-wait', [('sent', '102580580.IB 25滹沱新投MTN002B 2.25 bid 2000')])
        self.assertEqual(st0['inquiries'][0]['fields']['yield_pct'], 2.25)

        for idx, text in enumerate(('11，稍等', '11，我问问', '111，我看下', '11 我看看', '1', '11', '111', '111111')):
            with self.subTest(text=text):
                out = process_spot_message(
                    {
                        'message_id': f'sp-w-{idx}',
                        'conversation_id': 'sp-11-wait',
                        'sender_id': 'peer',
                        'message_direction': 'received',
                        'message_time': f'2026-12-23T10:{10 + idx:02d}:00+08:00',
                        'raw_text': text,
                    },
                    copy.deepcopy(st0),
                )
                inq = out['state']['inquiries'][0]
                self.assertIsNone(inq['fields'].get('counter_yield_pct'))
                self.assertEqual(inq['fields']['yield_pct'], 2.25)
                self.assertFalse(out.get('shorthands'))


class LegalNumbersZeroFalsePositiveTests(unittest.TestCase):
    """5. 合法数字、单位、结算日、简写报价及带 1/11/111 券名零误杀。"""

    def test_spot_legal_volumes_yields_settlement_shorthand_and_bond_names(self):
        cases = [
            ('102580580.IB 25滹沱新投MTN002B 2.25 bid 1k', '25滹沱新投MTN002B', 2.25, 1000.0, None),
            ('102580580.IB 25滹沱新投MTN002B 2.25 bid 1kw', '25滹沱新投MTN002B', 2.25, 1000.0, None),
            ('102580580.IB 25滹沱新投MTN002B 2.25 bid 1e', '25滹沱新投MTN002B', 2.25, 10000.0, None),
            ('102580580.IB 25滹沱新投MTN002B 1.5 bid 2000', '25滹沱新投MTN002B', 1.5, 2000.0, None),
            ('102580580.IB 25滹沱新投MTN002B 2.25 bid 2000 11.05+0', '25滹沱新投MTN002B', 2.25, 2000.0, '11.05+0'),
            ('24国开11 2.15 bid 3000', '24国开11', 2.15, 3000.0, None),
            ('25长金1优先 2.30 bid 1000', '25长金1优先', 2.30, 1000.0, None),
        ]
        for idx, (text, bond_name, exp_yield, exp_vol, exp_settle) in enumerate(cases):
            with self.subTest(text=text):
                _, st = _spot_run(f'sp-leg-{idx}', [('sent', text)])
                self.assertEqual(len(st['inquiries']), 1)
                f = st['inquiries'][0]['fields']
                self.assertEqual(f['bond_name'], bond_name)
                self.assertEqual(f['yield_pct'], exp_yield)
                self.assertEqual(f['volume_wan'], exp_vol)
                if exp_settle is not None:
                    self.assertEqual(f.get('settlement_raw'), exp_settle)

        # 115 bid 在锚点 1.18 下按三位简写解析为 1.115%
        _, st_115 = _spot_run('sp-leg-115', [('received', '24国开11 1.18 ofr 2000'), ('sent', '115 bid')])
        self.assertEqual(st_115['inquiries'][0]['fields']['yield_pct'], 1.115)

        # 7 位全 1 券码（1111111.IB）与 7 位全 1 约定号均作为合法数字正常解析
        _, st_code = _spot_run('sp-leg-1111111', [('sent', '1111111.IB 2.20 bid 2000')])
        self.assertEqual(len(st_code['inquiries']), 1)
        self.assertEqual(st_code['inquiries'][0]['fields']['bond_code'], '1111111')
        self.assertEqual(st_code['inquiries'][0]['fields']['yield_pct'], 2.20)
        self.assertEqual(st_code['inquiries'][0]['fields']['volume_wan'], 2000.0)

        # 含 11/111/1 的券名与 7 位数字串绝不被误判为纯应答或跳过 ES 查券
        for tok in ('24国开11', '西藏111', '25长金1优先', '1111111'):
            with self.subTest(workflow_candidate_token=tok):
                self.assertFalse(_is_pure_ack_or_chitchat(tok))
                self.assertFalse(_is_spot_non_bond_short_phrase(tok))
                self.assertFalse(_is_pure_ack(tok))
                self.assertFalse(cg_is_ack(tok))

    def test_money_legal_amounts_rates_and_settlement(self):
        cases = [
            ('青禾2号出隔夜 1k 1.5%', 1000.0, 1.5, None, None),
            ('青禾2号出隔夜 1kw 1.5%', 1000.0, 1.5, None, None),
            ('青禾2号出隔夜 1e 1.5%', 10000.0, 1.5, None, None),
            ('青禾2号出7天 5000万 1.5 11.05+0', 5000.0, 1.5, '2026-11-05', 'T+0'),
        ]
        for idx, (text, exp_amt, exp_rate, exp_base, exp_speed) in enumerate(cases):
            with self.subTest(text=text):
                msg = {
                    'message_id': f'mm-leg-{idx}',
                    'conversation_id': f'mm-leg-c-{idx}',
                    'source_account_id': 'ours',
                    'sender_id': 'ours',
                    'message_direction': 'sent',
                    'message_time': '2026-11-04T10:00:00+08:00',
                    'raw_text': text,
                }
                out = prepare_context(json.dumps(msg, ensure_ascii=False), '{}')
                self.assertEqual(out['fast'], 'yes')
                st = json.loads(out['state_json'])
                self.assertEqual(len(st['inquiries']), 1)
                f = st['inquiries'][0]['fields']
                self.assertEqual(f['amount_wan'], exp_amt)
                self.assertEqual(f['rate_pct'], exp_rate)
                if exp_base is not None:
                    self.assertEqual(f.get('settlement_base_date'), exp_base)
                    self.assertEqual(f.get('settlement_speed'), exp_speed)


class AckReDoSGuardTests(unittest.TestCase):
    """6. ReDoS 线性时间护栏：60+ 字符重复应答串全量评估总耗时 < 50 ms。"""

    def test_worst_case_repeated_ack_strings_stay_under_50ms(self):
        payloads = (
            'haode ' * 10 + 'X',
            'ok ' * 20 + 'X',
            '1 ' * 30 + 'X',
            '好滴' * 30 + 'X',
            'haode' * 15 + 'X',
            '11' * 35 + 'X',
        )
        t0 = time.perf_counter()
        for text in payloads:
            self.assertFalse(_is_pure_ack(text))
            self.assertFalse(cg_is_ack(text))
            self.assertNotEqual(_cv_action(text, 'spot'), 'ack')
            self.assertNotEqual(_cv_action(text, 'money'), 'ack')
            self.assertFalse(_is_pure_ack_or_chitchat(text))
            self.assertFalse(_is_partial_element_ack(text))
            self.assertFalse(cg_is_single_term_ack(text))
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        self.assertLess(elapsed_ms, 50.0, f'ReDoS guard exceeded budget: {elapsed_ms:.2f} ms')


if __name__ == '__main__':
    unittest.main()
