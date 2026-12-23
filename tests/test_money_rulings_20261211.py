"""2026-12-11 资金逻辑改造（W4，口径 M1–M5）回归用例。

依据：计划 M1–M5、W4 报告 money_w4_report.md「给测试 agent 的验收点」、业务裁决（2026-12-11）：
- 增量修改直接生效（业务已确认 2026-12-11）；
- 账户更正在目标唯一时直接生效，目标不唯一仍需澄清；两条路径（规则/模型）直接生效时都要有 amendment_results=applied 审计记录。

只调本地代码（context_workflow / context_guards / context_amendments / context_client / build_context_workflow / mq_format），
不连 Dify / Kafka / MySQL。
"""
from __future__ import annotations

import copy
import json
import unittest
from unittest.mock import patch

from huaxia import context_client
from huaxia.context_amendments import am_intent
from huaxia.context_engine import apply_events, initial_state
from huaxia.context_guards import cg_full_restatement, cg_guard_events
from huaxia.context_workflow import contextual_result, prepare_context

ACC_A, ACC_B = '青禾2号', '青禾5号'


def m(mid, text, direction='sent', minute=0, conv='money-rulings', **extra):
    msg = dict(message_id=mid, raw_text=text, source_account_id='ours', conversation_id=conv,
               sender_id='ours' if direction == 'sent' else 'peer', message_direction=direction,
               message_time=f'2026-11-25T10:{minute:02d}:00+08:00')
    msg.update(extra)
    return msg


def opened(text='青禾2号出7天3000万1.5%', fields=None, mid='open', state=None, minute=0):
    f = fields or {'our_account_raw': ACC_A, 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5}
    msg = m(mid, text, minute=minute)
    return apply_events(msg, state if state is not None else initial_state(msg), [{'event_type': 'open', 'fields': f}])['state']


def two_inquiries():
    st = opened()
    return opened('青禾5号出14天5000万1.6%', {'our_account_raw': ACC_B, 'funding_direction': '出', 'tenor': '14D', 'amount_wan': 5000, 'rate_pct': 1.6},
                  mid='open2', state=st, minute=1)


def fast(msg, state=None):
    out = prepare_context(json.dumps(msg, ensure_ascii=False), json.dumps(state if state is not None else initial_state(msg), ensure_ascii=False))
    res = json.loads(out['result_json']) if out.get('fast') == 'yes' else None
    return out, res


def model(events, msg, state):
    out = contextual_result({'events': events}, json.dumps(msg, ensure_ascii=False), json.dumps(state, ensure_ascii=False))
    return json.loads(out['result_json']), json.loads(out['state_json'])


def run_any(msg, state, events):
    """先走规则快路；不在快路时按“模型给出 events”走 contextual_result。"""
    out, res = fast(msg, state)
    if res is not None:
        return res, json.loads(out['state_json']), 'fast'
    res, st = model(events, msg, state)
    return res, st, 'model'


def inq(result, account):
    return next(c for c in result['current_results'] if c['fields'].get('our_account_raw') == account)


def guards(result):
    return (result.get('message_analysis') or {}).get('model_guard_actions') or []


# ---------------------------------------------------------------------------
# M1 后置守卫 G1–G9
# ---------------------------------------------------------------------------
class ModelGuardTests(unittest.TestCase):
    OPEN_CORE = {'funding_direction': '借', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5}

    def test_g1_sender_says_x_borrow_account_goes_to_sender_slot_with_trader(self):
        r, _ = model([{'event_type': 'open', 'fields': {**self.OPEN_CORE, 'counterparty_account_raw': ACC_A, 'counterparty_trader_raw': '张三'}}],
                     m('g1', '青禾2号借7天3000万1.5%，张三'), initial_state(m('x', 'x')))
        self.assertIn('G1_ACCOUNT_SLOT:counterparty_account_raw->our_account_raw', guards(r))
        f = r['current_results'][0]['fields']
        self.assertEqual((f['our_account_raw'], f['counterparty_account_raw']), (ACC_A, None))
        self.assertEqual((f['our_trader_raw'], f['counterparty_trader_raw']), ('张三', None), '交易员跟着账户走')

    def test_g1_received_x_lend_goes_to_counterparty_slot(self):
        r, _ = model([{'event_type': 'open', 'fields': {**self.OPEN_CORE, 'our_account_raw': '丰裕3号'}}],
                     m('g1b', '丰裕3号出7天3000万1.5%', 'received'), initial_state(m('x', 'x')))
        self.assertIn('G1_ACCOUNT_SLOT:our_account_raw->counterparty_account_raw', guards(r))
        f = r['current_results'][0]['fields']
        self.assertEqual((f['our_account_raw'], f['counterparty_account_raw']), (None, '丰裕3号'))

    def test_g1_transfer_instruction_account_goes_to_lender_slot(self):
        # 我方借入，“发X”=资金划入对手（出借方）户
        r, _ = model([{'event_type': 'open', 'fields': {**self.OPEN_CORE, 'our_account_raw': '丰裕3号'}}],
                     m('g1c', '借7天3000万1.5%，发丰裕3号'), initial_state(m('x', 'x')))
        self.assertEqual(r['current_results'][0]['fields']['counterparty_account_raw'], '丰裕3号')
        self.assertIsNone(r['current_results'][0]['fields']['our_account_raw'])

    def test_g2_unknown_fields_dropped(self):
        r, _ = model([{'event_type': 'open', 'fields': {'funding_direction': '出', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5,
                                                         'foo': 'bar', 'huaxia_repo_direction': '逆回购'}}],
                     m('g2', '出7天3000万1.5%'), initial_state(m('x', 'x')))
        self.assertIn('G2_DROP_UNKNOWN_FIELD:foo', guards(r))
        self.assertIn('G2_DROP_UNKNOWN_FIELD:huaxia_repo_direction', guards(r))
        self.assertEqual(r['processing_status'], 'ok', '白名单外字段不得让整条消息被拒')
        self.assertNotIn('UNKNOWN_INQUIRY_FIELDS', json.dumps(r, ensure_ascii=False))

    def test_g4_ack_word_is_not_account(self):
        r, _ = model([{'event_type': 'open', 'fields': {'our_account_raw': '好', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5}}],
                     m('g4', '好 出7天3000万1.5%'), initial_state(m('x', 'x')))
        self.assertIn('G4_DROP_GARBAGE_ACCOUNT:our_account_raw', guards(r))
        self.assertNotIn('好', [c['fields'].get('our_account_raw') for c in r['current_results']])

    def test_g5_identity_only_open_does_not_create_inquiry(self):
        r, st = model([{'event_type': 'open', 'fields': {'our_account_raw': ACC_A, 'counterparty_account_raw': '丰裕3号'}}],
                      m('g5', '青禾2号 对手丰裕3号'), initial_state(m('x', 'x')))
        self.assertIn('G5_DROP_IDENTITY_ONLY_OPEN', guards(r))
        self.assertEqual(r['current_results'], [])
        self.assertEqual(st['inquiries'], [])

    def test_g6_third_party_open_becomes_quote(self):
        r, st = model([{'event_type': 'open', 'fields': {'counterparty_account_raw': '丰裕3号', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5}}],
                      m('g6', '另一家 出7天3000万1.5%', 'received'), initial_state(m('x', 'x')))
        self.assertIn('G6_THIRD_PARTY_TO_QUOTE', guards(r))
        self.assertEqual(st['inquiries'], [])
        self.assertEqual(len(r['quote_results']), 1)
        self.assertIsNone(r['quote_results'][0]['fields'].get('counterparty_account_raw'))

    def test_g3_restatement_update_dropped(self):
        st = opened()
        iid = st['inquiries'][0]['inquiry_id']
        r, st2 = model([{'event_type': 'update', 'target_id': iid, 'fields': {'amount_wan': 3000, 'rate_pct': 1.5}}], m('g3', '嗯嗯 就这样'), st)
        self.assertIn('G3_DROP_RESTATEMENT', guards(r))
        self.assertEqual(r['changes'], [])
        self.assertEqual(st2['inquiries'][0]['version'], st['inquiries'][0]['version'])

    def test_g7_cross_side_account_dropped_other_fields_kept(self):
        st = opened('青禾2号出7天3000万1.5% 对手户丰裕3号',
                    {'our_account_raw': ACC_A, 'counterparty_account_raw': '丰裕3号', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5})
        iid = st['inquiries'][0]['inquiry_id']
        r, _ = model([{'event_type': 'update', 'target_id': iid, 'fields': {'our_account_raw': '丰裕3号', 'rate_pct': 1.6}}], m('g7', '1.6吧'), st)
        self.assertIn('G7_DROP_CROSS_SIDE_ACCOUNT:our_account_raw', guards(r))
        f = r['current_results'][0]['fields']
        self.assertEqual((f['our_account_raw'], f['counterparty_account_raw'], f['rate_pct']), (ACC_A, '丰裕3号', 1.6))

    def test_g8_no_numeric_question_does_not_open(self):
        # rc10#2「信用隔夜还出？」：模型把问句建成询价导致后续 10 轮连锁失败
        r, st = model([{'event_type': 'open', 'fields': {'funding_direction': '出', 'tenor': '1D'}}],
                      m('g8', '信用隔夜还出？', 'received'), initial_state(m('x', 'x')))
        self.assertTrue(any(a.startswith('G8') for a in guards(r)), guards(r))
        self.assertEqual(st['inquiries'], [])
        # 对照：带数值的问句仍可建单
        r2, st2 = model([{'event_type': 'open', 'fields': {'funding_direction': '出', 'tenor': '1D', 'amount_wan': 5000}}],
                        m('g8b', '隔夜还出5000万？', 'received'), initial_state(m('x', 'x')))
        self.assertEqual(len(st2['inquiries']), 1)

    def test_g9_no_numeric_volume_change_is_keep(self):
        # rc10#17「我加量 稍等」：无数值加量只当 keep
        st = opened()
        iid = st['inquiries'][0]['inquiry_id']
        for ev in ({'event_type': 'ambiguous', 'target_id': iid, 'reason': 'x'}, {'event_type': 'update', 'target_id': iid, 'fields': {'amount_wan': 5000}}):
            with self.subTest(event=ev['event_type']):
                r, st2 = model([ev], m('g9', '我加量 稍等'), st)
                self.assertTrue(any(a.startswith('G9') for a in guards(r)), guards(r))
                self.assertEqual(r['processing_status'], 'ok')
                self.assertEqual(r['current_results'][0]['status'], 'confirmed')
                self.assertEqual(r['current_results'][0]['fields']['amount_wan'], 3000)

    def test_guard_function_contract(self):
        events, actions = cg_guard_events('not-a-list', m('c', 'x'), {})
        self.assertEqual((events, actions), ('not-a-list', []))
        ev = [{'event_type': 'noop'}, 'raw', {'event_type': 'open', 'fields': {'funding_direction': '出', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5}}]
        out, actions = cg_guard_events(copy.deepcopy(ev), m('c', '出7天3000万1.5%'), {})
        self.assertEqual(out[:2], ev[:2], '非 open/update 与非 dict 事件原样透传')
        self.assertEqual(out[2]['fields'], ev[2]['fields'])
        self.assertEqual(actions, [])
        r, _ = model(ev[2:], m('c2', '出7天3000万1.5%'), initial_state(m('x', 'x')))
        self.assertNotIn('model_guard_actions', r.get('message_analysis') or {})


# ---------------------------------------------------------------------------
# M4 修改口径
# ---------------------------------------------------------------------------
class M4AmendmentPolicyTests(unittest.TestCase):
    def _assert_applied(self, r, field, value, label=''):
        self.assertEqual(r['processing_status'], 'ok', label)
        self.assertTrue(r['amendment_results'], f'{label}: 直接生效也要有 amendment_results 审计记录')
        a = r['amendment_results'][0]
        self.assertEqual(a['processing_status'], 'applied', label)
        self.assertEqual(a.get('issues') or [], [], label)
        self.assertIn((field, value), [(o['field'], o.get('new_value')) for o in a['operations']], label)
        row = r['current_results'][0]
        self.assertEqual(row['status'], 'confirmed', label)
        self.assertEqual(row['fields'][field], value, label)

    def test_rate_correction_unique_target_applies(self):
        st = opened()
        r, _, path = run_any(m('p1', '利率更正为1.52'), st, [{'event_type': 'update', 'target_id': st['inquiries'][0]['inquiry_id'], 'fields': {'rate_pct': 1.52}}])
        self._assert_applied(r, 'rate_pct', 1.52, path)
        self.assertEqual([x['fields']['rate_pct'] for x in r['final_results']], [1.52])

    def test_tenor_correction_unique_target_applies(self):
        st = opened()
        r, _, path = run_any(m('p1t', '期限更正为14天'), st, [{'event_type': 'update', 'target_id': st['inquiries'][0]['inquiry_id'], 'fields': {'tenor': '14D'}}])
        self._assert_applied(r, 'tenor', '14D', path)

    def test_amount_take_as_final_model_path_applies_with_audit(self):
        # 「金额以4000万为准」走模型路径：守卫置 resolve_issues（M4_EXPLICIT_RESOLUTION），直接生效并留审计
        st = opened()
        r, _ = model([{'event_type': 'update', 'target_id': st['inquiries'][0]['inquiry_id'], 'fields': {'amount_wan': 4000}}], m('m4a', '金额以4000万为准'), st)
        self.assertIn('M4_EXPLICIT_RESOLUTION', guards(r))
        self._assert_applied(r, 'amount_wan', 4000, 'model')

    def test_model_rate_correction_applies_with_audit(self):
        st = opened()
        r, _ = model([{'event_type': 'update', 'target_id': st['inquiries'][0]['inquiry_id'], 'fields': {'rate_pct': 1.52}}], m('m4r', '利率更正为1.52'), st)
        self._assert_applied(r, 'rate_pct', 1.52, 'model')

    def test_incremental_change_applies_directly(self):
        # 业务已确认 2026-12-11：增量修改（目标唯一）直接生效
        st = opened()
        r, _, path = run_any(m('inc', '我加2000w'), st, [{'event_type': 'update', 'target_id': st['inquiries'][0]['inquiry_id'], 'amount_delta_wan': 2000, 'fields': {}}])
        self._assert_applied(r, 'amount_wan', 5000, path)

    def test_account_correction_unique_target_applies(self):
        # 业务裁决 2026-12-11：账户更正在目标唯一时直接生效（含 syn04#5「更正这笔本方户为青禾稳健20号」，P2 裸“户”标签）
        for text in ('账户更正为青禾稳健20号', '更正这笔本方户为青禾稳健20号'):
            with self.subTest(text=text):
                st = opened()
                ev = [{'event_type': 'update', 'target_id': st['inquiries'][0]['inquiry_id'], 'fields': {'our_account_raw': '青禾稳健20号'}}]
                r, _, path = run_any(m('acc', text), st, ev)
                self._assert_applied(r, 'our_account_raw', '青禾稳健20号', path)
                # 模型路径也要同样生效、同样留审计
                r2, _ = model(ev, m('accm', text), st)
                self._assert_applied(r2, 'our_account_raw', '青禾稳健20号', 'model')

    def test_account_correction_ambiguous_target_not_applied(self):
        st = two_inquiries()
        r, _, _ = run_any(m('acc2', '账户更正为青禾稳健20号', minute=2), st, [{'event_type': 'update', 'fields': {'our_account_raw': '青禾稳健20号'}}])
        self.assertEqual(r['processing_status'], 'needs_clarification')
        self.assertEqual(sorted(c['fields']['our_account_raw'] for c in r['current_results']), [ACC_A, ACC_B])
        self.assertFalse(any(a.get('processing_status') == 'applied' for a in r['amendment_results']))
        self.assertIn('TARGET_AMBIGUOUS', r['amendment_results'][0]['issues'])
        self.assertEqual(r['final_results'], [])

    def test_ambiguous_amendment_blocks_all_then_named_followup_applies(self):
        st = two_inquiries()
        out, r = fast(m('amb', '我加2000w', minute=2), st)
        self.assertIsNotNone(r)
        self.assertEqual(r['processing_status'], 'needs_clarification')
        self.assertTrue(all(c['status'] == 'needs_clarification' for c in r['current_results']))
        self.assertEqual(sorted(c['fields']['amount_wan'] for c in r['current_results']), [3000, 5000])
        held = json.loads(out['state_json'])
        self.assertEqual(len(held.get('blocked_inquiries') or {}), 2)
        _, r2 = fast(m('fu', '青禾2号那笔加2000w', minute=3), held)
        self.assertIsNotNone(r2)
        a = inq(r2, ACC_A)
        self.assertEqual((a['status'], a['fields']['amount_wan']), ('confirmed', 5000))
        self.assertEqual(r2['amendment_results'][0]['processing_status'], 'applied')
        self.assertEqual(inq(r2, ACC_B)['status'], 'needs_clarification', '没说保持时另一张仍被阻塞')

    def test_keep_releases_other_ambiguous_candidate(self):
        st = two_inquiries()
        out, _ = fast(m('amb', '我加2000w', minute=2), st)
        _, r = fast(m('fu', '青禾2号那笔加2000w，青禾5号那笔保持不变', minute=3), json.loads(out['state_json']))
        self.assertIsNotNone(r, '应走规则快路')
        a, b = inq(r, ACC_A), inq(r, ACC_B)
        self.assertEqual((a['status'], a['fields']['amount_wan']), ('confirmed', 5000))
        self.assertEqual((b['status'], b['fields']['amount_wan']), ('confirmed', 5000), '“保持”应解除另一候选的阻塞')
        self.assertEqual(r['processing_status'], 'ok')

    def test_full_restatement_lifts_review(self):
        st = two_inquiries()
        out, _ = fast(m('amb', '我加2000w', minute=2), st)
        held = json.loads(out['state_json'])
        iid_a = next(i['inquiry_id'] for i in held['inquiries'] if i['fields']['our_account_raw'] == ACC_A)
        r, st2 = model([], m('rs', '青禾2号出7天3000万1.5%', minute=3), held)
        self.assertEqual(r.get('restatement_confirmed_inquiry_ids'), [iid_a])
        self.assertEqual(inq(r, ACC_A)['status'], 'confirmed')
        self.assertNotIn('AMENDMENT_REVIEW_REQUIRED', inq(r, ACC_A).get('issues') or [])
        self.assertNotIn(iid_a, st2.get('blocked_inquiries') or {})
        self.assertEqual(inq(r, ACC_B)['status'], 'needs_clarification', '只复述甲，不得解除乙')

    def test_partial_restatement_does_not_lift(self):
        st = two_inquiries()
        out, _ = fast(m('amb', '我加2000w', minute=2), st)
        r, _ = model([], m('rs', '青禾2号出7天3000万', minute=3), json.loads(out['state_json']))
        self.assertFalse(r.get('restatement_confirmed_inquiry_ids'))
        self.assertEqual(inq(r, ACC_A)['status'], 'needs_clarification')

    def test_full_restatement_helper(self):
        from huaxia import context_engine
        eng = vars(context_engine)
        inquiry = {'fields': {'our_account_raw': ACC_A, 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5}}
        self.assertTrue(cg_full_restatement(inquiry, m('a', '青禾2号出7天3000万1.5%'), eng))
        self.assertFalse(cg_full_restatement(inquiry, m('b', '出7天3000万1.5%'), eng), '缺指令账户不算完整复述')
        self.assertFalse(cg_full_restatement(inquiry, m('c', '青禾2号出7天3000万1.6%'), eng), '利率不一致不算复述')


# ---------------------------------------------------------------------------
# M2 规则补丁 P1–P6 与 fast_market_move
# ---------------------------------------------------------------------------
class RulePatchTests(unittest.TestCase):
    def test_p3_market_move_and_numberless_volume_are_not_amendments(self):
        for text in ('7d涨1.52', '隔夜降1.3', '7天跌到1.45', '我加量 稍等', '稍后减量'):
            with self.subTest(text=text):
                self.assertIsNone(am_intent(m('x', text)))
        for text in ('我加2000w', '利率改为1.6', '利率更正为1.52'):
            with self.subTest(text=text):
                self.assertEqual(am_intent(m('y', text)), 'MODIFY')

    def test_fast_market_move_reprices_sender_quote(self):
        out, r0 = fast(m('fq1', '出7天 5亿 1.5%', 'received'))
        self.assertIsNotNone(r0)
        base = r0['quote_results'][0]['fields']
        _, r = fast(m('fq2', '7d涨1.52', 'received', 1), json.loads(out['state_json']))
        self.assertIsNotNone(r, '“7d涨1.52”应走规则快路记为行情')
        self.assertEqual(r['amendment_results'], [])
        self.assertEqual(r['current_results'], [])
        self.assertEqual(len(r['quote_results']), 1)
        q = r['quote_results'][0]['fields']
        self.assertEqual((q['tenor'], q['rate_pct'], q['funding_direction']), ('7D', 1.52, base['funding_direction']))

    def test_market_move_never_modifies_open_inquiry(self):
        st = opened()
        out, r = fast(m('mv', '7d涨1.52', 'received', 1), st)
        st2 = json.loads(out['state_json']) if r is not None else st
        self.assertEqual(st2['inquiries'][0]['fields']['rate_pct'], 1.5)
        if r is not None:
            self.assertEqual(r['amendment_results'], [])

    def test_p4_new_inquiry_sentence_extracts_accounts(self):
        st = opened()
        _, r = fast(m('p4', '另起一笔，青禾3号借隔夜5000万1.4%，发丰裕3号', minute=2), st)
        self.assertIsNotNone(r)
        self.assertEqual(r['message_analysis']['intent'], 'NEW_INQUIRY')
        new = inq(r, '青禾3号')
        self.assertEqual(new['fields']['counterparty_account_raw'], '丰裕3号', '我方借入时“发X”是出借方（对手）户')
        self.assertEqual((new['fields']['funding_direction'], new['fields']['tenor'], new['fields']['amount_wan'], new['fields']['rate_pct']), ('借', '1D', 5000, 1.4))
        old = inq(r, ACC_A)
        self.assertEqual(old['fields']['amount_wan'], 3000, '新开一笔不改原询价')

    def test_p5_one_rate_multiple_tenors_split_quotes(self):
        r, st = model([{'event_type': 'quote', 'fields': {'funding_direction': '出', 'tenor': '1D', 'rate_pct': 1.6}}],
                      m('p5', '1.6% 出隔夜、出4D', 'received'), initial_state(m('x', 'x')))
        qs = {q['fields']['tenor']: q for q in r['quote_results']}
        self.assertEqual(set(qs), {'1D', '4D'})
        # 2026-12-23 口径（funding_blocks._FB_SHARED_RATE）：多期限同价报价逐期限分配独立确定性 q- 编号，并通过 split_from_quote_id 关联首档。
        self.assertEqual(qs['4D']['split_from_quote_id'], qs['1D']['quote_id'])
        self.assertNotEqual(qs['4D']['quote_id'], qs['1D']['quote_id'])
        self.assertTrue(all(q['quote_id'].startswith('q-') for q in qs.values()))
        self.assertTrue(all(q['fields']['rate_pct'] == 1.6 for q in qs.values()))

    def test_p5_fast_rule_multi_tenor_quote_carries_rate_to_every_tenor(self):
        _, r = fast(m('p5f', '7天14天 1.6 出5亿', 'received'))
        self.assertIsNotNone(r)
        qs = {q['fields']['tenor']: q['fields'] for q in r['quote_results']}
        self.assertEqual(set(qs), {'7D', '14D'})
        for tenor, f in qs.items():
            self.assertEqual(f['rate_pct'], 1.6, f'{tenor}: 同一利率应适用于每个期限')

    def test_p6_explicitly_referenced_target_may_use_quoted_evidence(self):
        # 歧义确认：“金额改成5000万”目标不唯一；随后“青禾2号那笔改”点名目标，模型引用前序消息作数值证据 -> 生效
        st = two_inquiries()
        out, r0 = fast(m('amb', '金额改成5000万', minute=2), st)
        self.assertIsNotNone(r0)
        self.assertIn('TARGET_AMBIGUOUS', r0['amendment_results'][0]['issues'])
        held = json.loads(out['state_json'])
        iid_a = next(i['inquiry_id'] for i in held['inquiries'] if i['fields']['our_account_raw'] == ACC_A)
        r, _ = model([{'event_type': 'update', 'target_id': iid_a, 'fields': {'amount_wan': 5000}, 'field_sources': {'amount_wan': ['amb']}}],
                     m('p6', '青禾2号那笔改', minute=3), held)
        a = inq(r, ACC_A)
        self.assertEqual((a['status'], a['fields']['amount_wan']), ('confirmed', 5000))
        self.assertEqual(r['amendment_results'][0]['processing_status'], 'applied')
        self.assertEqual(inq(r, ACC_B)['status'], 'needs_clarification')
        # 对照：没有点名目标时，不得借用前序证据
        r2, _ = model([{'event_type': 'update', 'target_id': iid_a, 'fields': {'amount_wan': 5000}, 'field_sources': {'amount_wan': ['amb']}}],
                      m('p6b', '那笔改', minute=3), held)
        self.assertFalse(any(a.get('processing_status') == 'applied' for a in r2['amendment_results']))


# ---------------------------------------------------------------------------
# M5 Dify 客户端重试
# ---------------------------------------------------------------------------
class ContextClientRetryTests(unittest.TestCase):
    def _client(self):
        import tempfile, os
        fd, path = tempfile.mkstemp()
        os.write(fd, b'app-test')
        os.close(fd)
        self.addCleanup(os.unlink, path)
        return context_client.DifyContextClient('http://127.0.0.1:9/v1', path)

    @staticmethod
    def _ok():
        return {'workflow_run_id': 'r-ok', 'data': {'id': 'r-ok', 'status': 'succeeded', 'outputs': {'result_json': '{"processing_status":"ok"}', 'state_json': '{}'}}}

    @staticmethod
    def _failed(err):
        return {'workflow_run_id': 'r-bad', 'data': {'id': 'r-bad', 'status': 'failed', 'error': err}}

    def _run(self, responses):
        cli = self._client()
        seq = list(responses)
        calls = []

        def fake_request(route, data, content_type='application/json'):
            calls.append(route)
            return seq.pop(0)

        sleeps = []
        with patch.object(cli, '_request', side_effect=fake_request), patch.object(context_client.time, 'sleep', side_effect=sleeps.append):
            try:
                res = cli.parse(m('c', '出7天3000万1.5%'))
                return res, None, calls, sleeps
            except Exception as exc:  # noqa: BLE001
                return None, exc, calls, sleeps

    def test_default_attempts_and_backoff(self):
        import os
        if not os.environ.get('HUAXIA_DIFY_MAX_ATTEMPTS'):
            self.assertEqual(context_client.DIFY_MAX_ATTEMPTS, 3)
        if not os.environ.get('HUAXIA_DIFY_RETRY_BASE_SECONDS'):
            self.assertEqual([context_client._retry_delay(i) for i in range(3)], [0.2, 0.4, 0.8])
        self.assertEqual(context_client._retry_delay(20), 8.0, '退避封顶 8 秒')

    def test_operation_not_permitted_is_retried_until_success(self):
        n = context_client.DIFY_MAX_ATTEMPTS
        if n < 2:
            self.skipTest('HUAXIA_DIFY_MAX_ATTEMPTS<2')
        res, exc, calls, sleeps = self._run([self._failed('Run failed: operation not permitted')] * (n - 1) + [self._ok()])
        self.assertIsNone(exc)
        result, evidence = res
        self.assertEqual(result['processing_status'], 'ok')
        self.assertEqual(len(calls), n)
        self.assertEqual([a['status'] for a in evidence['attempts']], ['failed'] * (n - 1) + ['succeeded'])
        self.assertEqual(sleeps, [context_client._retry_delay(i) for i in range(n - 1)])

    def test_status_failed_retried_then_raises_with_attempts(self):
        n = context_client.DIFY_MAX_ATTEMPTS
        res, exc, calls, sleeps = self._run([self._failed('sandbox crashed')] * n)
        self.assertIsInstance(exc, context_client.DifyRunError)
        self.assertEqual(len(calls), n)
        self.assertEqual(len(exc.attempts), n)
        self.assertTrue(all(a['transient'] for a in exc.attempts))
        self.assertEqual(exc.status, 'failed')
        self.assertEqual(len(sleeps), n - 1)

    def test_upper_case_business_code_not_retried(self):
        res, exc, calls, sleeps = self._run([self._failed('INVALID_BUSINESS_INPUT'), self._ok()])
        self.assertIsInstance(exc, context_client.DifyRunError)
        self.assertEqual(len(calls), 1)
        self.assertEqual(sleeps, [])
        self.assertFalse(exc.attempts[0]['transient'])


# ---------------------------------------------------------------------------
# M5 工作流图
# ---------------------------------------------------------------------------
class ContextWorkflowGraphTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from scripts.build_context_workflow import build
        cls.graph = build()['workflow']['graph']
        cls.nodes = {n['id']: n['data'] for n in cls.graph['nodes']}

    def _edges(self, src):
        return {(e.get('sourceHandle'), e['target']) for e in self.graph['edges'] if e['source'] == src}

    def test_image_marker_nodes_removed_and_branches_join(self):
        self.assertFalse(set(self.nodes) & {'imgyes', 'imgno', 'imgflag'})
        self.assertEqual(self._edges('files'), {('true', 'preimg'), ('false', 'pre')})
        self.assertEqual(self._edges('preimg'), {('source', 'prejoin')})
        self.assertEqual(self._edges('pre'), {('source', 'prejoin')})
        self.assertEqual({t for _, t in self._edges('prejoin')}, {'fast'})
        pj = self.nodes['prejoin']
        self.assertEqual(pj['type'], 'variable-aggregator')
        self.assertTrue(pj['advanced_settings']['group_enabled'])
        groups = {g['group_name']: g['variables'] for g in pj['advanced_settings']['groups']}
        self.assertEqual(set(groups), set(self.nodes['pre']['outputs']))
        for name, sels in groups.items():
            self.assertEqual(sels, [['preimg', name], ['pre', name]])

    def test_preimg_and_pre_are_equivalent_except_image_flag(self):
        a, b = self.nodes['preimg'], self.nodes['pre']
        self.assertEqual(a['variables'], b['variables'])
        self.assertEqual(a['outputs'], b['outputs'])
        diff = [(x, y) for x, y in zip(a['code'].splitlines(), b['code'].splitlines()) if x != y]
        self.assertEqual(len(diff), 1, diff[:3])
        self.assertIn('True', diff[0][0])
        self.assertIn('False', diff[0][1])
        msg = json.dumps(m('eq', '出7天3000万1.5%'), ensure_ascii=False)
        outs = []
        for nid in ('preimg', 'pre'):
            ns = {}
            exec(compile(self.nodes[nid]['code'], nid, 'exec'), ns)
            outs.append(ns['main'](msg))
        self.assertEqual(outs[0]['result_json'], outs[1]['result_json'], '纯文本消息两条分支结果等价')
        self.assertEqual(outs[0]['state_json'], outs[1]['state_json'])

    def test_every_code_node_has_retry_config(self):
        code_nodes = [nid for nid, d in self.nodes.items() if d.get('type') == 'code']
        self.assertTrue(code_nodes)
        for nid in code_nodes:
            rc = self.nodes[nid].get('retry_config') or {}
            self.assertEqual((rc.get('retry_enabled'), rc.get('max_retries'), rc.get('retry_interval')), (True, 2, 500), nid)

    def test_no_downstream_reference_bypasses_prejoin(self):
        for nid, d in self.nodes.items():
            if nid in ('pre', 'preimg', 'prejoin'):
                continue
            blob = json.dumps({k: v for k, v in d.items() if k != 'code'}, ensure_ascii=False).replace(' ', '')
            self.assertNotIn('["pre",', blob, nid)
            self.assertNotIn('["preimg",', blob, nid)

    def test_published_yml_matches_builder(self):
        import yaml
        from pathlib import Path
        doc = yaml.safe_load((Path(__file__).resolve().parents[1] / 'dify' / 'huaxia-context.yml').read_text(encoding='utf-8'))
        g = doc['workflow']['graph']
        self.assertEqual({n['id'] for n in g['nodes']}, set(self.nodes))
        self.assertEqual({(e['source'], e.get('sourceHandle'), e['target']) for e in g['edges']},
                         {(e['source'], e.get('sourceHandle'), e['target']) for e in self.graph['edges']})


# ---------------------------------------------------------------------------
# mq_format：同消息多行行情、完整券码不被改写
# ---------------------------------------------------------------------------
class MqFormatTests(unittest.TestCase):
    @staticmethod
    def _norm(msg):
        from scripts.export_money_kafka_excel import normalize_message
        return normalize_message(msg)

    def test_same_message_two_same_side_same_tenor_lines_get_two_quote_ids(self):
        from huaxia.repo_parser.mq_format import build_repo_mq_messages
        msg = m('mq1', '出隔夜 2e AAA\n出隔夜 0.7e 押存单', 'received')
        out, r = fast(msg)
        self.assertIsNotNone(r)
        self.assertEqual(len(r['quote_results']), 2, r['quote_results'])
        r['state'] = json.loads(out['state_json'])
        items = build_repo_mq_messages(r, message=self._norm(msg), session_id=msg['conversation_id'])
        quotes = [it['payload'] for it in items if str(it['payload'].get('eventType', '')).startswith('quote.')]
        ids = {p['data']['quoteId'] for p in quotes}
        self.assertEqual(len(ids), 2, quotes)
        self.assertEqual(sorted(p['data']['amountWan'] for p in quotes), [7000, 20000])

    def _collateral_payload(self, es_entity, fuzzy=None):
        from huaxia.repo_parser.mq_format import build_repo_mq_messages
        msg = m('col1', '102400884.IB 24湖州城投MTN002 1000万', 'received')
        rec = {'record_id': 'c1', 'source_message_id': 'col1', 'kind': 'COLLATERAL_REQUEST',
               'bond_items': [{'bond_code': '102400884', 'market': 'IB', 'bond_name_raw': '24湖州城投MTN002', 'face_amount_wan': 1000,
                               'es_entity': es_entity}]}
        enriched = {'processing_status': 'ok', 'quote_results': [], 'current_results': [], 'deal_results': [],
                    'collateral_results': [rec], 'state': {}}
        items = build_repo_mq_messages(enriched, message=self._norm(msg), session_id=msg['conversation_id'], fuzzy_service=fuzzy)
        match = [it['payload'] for it in items if it['payload'].get('eventType', '').startswith('collateral.match')]
        self.assertEqual(len(match), 1)
        return match[0]['data']['bonds'][0]

    def test_full_bond_code_not_rewritten_by_mismatched_entity(self):
        wrong = {'code': '282131.SH', 'name': '26湖城02', 'match_status': 'matched', 'score': 0.9}

        class Fuzzy:
            def lookup_best_entity(self, q, types):
                return dict(wrong)

        bond = self._collateral_payload(dict(wrong), Fuzzy())
        self.assertEqual(bond['bondCode'], '102400884.IB')
        self.assertEqual(bond['bondName'], '24湖州城投MTN002')
        self.assertFalse(bond.get('bondId'))

    def test_consistent_entity_is_still_used(self):
        right = {'code': '102400884.IB', 'name': '24湖州城投MTN002', 'match_status': 'matched', 'id': 'B-1', 'score': 1.0}
        bond = self._collateral_payload(right)
        self.assertEqual(bond['bondCode'], '102400884.IB')

    def test_bond_code_consistency_helper(self):
        from huaxia.repo_parser.mq_format import _bond_code_consistent
        self.assertTrue(_bond_code_consistent('102400884.IB', {'code': '102400884.IB'}))
        self.assertFalse(_bond_code_consistent('102400884', {'code': '282131.SH'}))
        self.assertTrue(_bond_code_consistent('24湖州城投MTN002', {'code': '282131.SH'}), '原文无完整券码时不拦')


if __name__ == '__main__':
    unittest.main()
