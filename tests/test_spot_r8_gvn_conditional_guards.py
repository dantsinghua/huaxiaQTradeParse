"""现券 R8 双护栏、显式给量议价窄护栏、条件句加固与 remaining_volume_wan 非限制性回归测试。

覆盖业务裁决（Type IV + 条件句加固 + 实成结案口径）：
1. #491 R8 双护栏（Guard A 估值/价型保护 + Guard B 对手较新实盘焦点保护）及 #267 非回归。
2. #1048/#1049 私聊待问询后对手显式「给<量>」窄护栏正例与全部 6 类反例。
3. #886 / #889 / #955 无“就”条件句、前导问询+条件句、混合句保真与带价条件句禁止焦点回切。
4. remaining_volume_wan 仅作信息展示、不构成后续成交额限制。

全部在本地源码引擎执行，不连 Dify / MySQL / Kafka / ES。
"""
from __future__ import annotations

import unittest

from huaxia.spot_bond_context import process_spot_message


BOND1 = '281256.SH 26远沐02'
BOND2 = '281257.SH 26远沐03'


def _msg(
    conv: str,
    n: int,
    direction: str,
    text: str,
    *,
    conversation_type: str = 'single',
    **extra,
) -> dict:
    return {
        'message_id': f'{conv}-m{n}',
        'conversation_id': conv,
        'session_id': conv,
        'conversation_type': conversation_type,
        'message_time': f'2026-12-23T11:{n:02d}:00+08:00',
        'message_direction': direction,
        'sender_id': 'trader' if direction == 'sent' else 'peer',
        'raw_text': text,
        **extra,
    }


def _turn(prev: dict | None, conv: str, direction: str, text: str, **extra) -> dict:
    state = prev['state'] if prev is not None else None
    seq = int(state['turn_seq']) + 1 if state else 1
    return process_spot_message(_msg(conv, seq, direction, text, **extra), state)


class R8DualGuardrailTests(unittest.TestCase):
    """#491 R8 双护栏（Guard A / Guard B）与 #267 唯一待问单回切非回归。"""

    def _setup_bond1_pending_and_bond2_counter_offer(self, conv: str) -> tuple[dict, str, str]:
        # Turn A: Bond1 bid 2.25 5000 with has_pending_ask=True (last_proposer='our')
        r1 = _turn(None, conv, 'sent', f'{BOND1} 2.25 bid 5000')
        r2 = _turn(r1, conv, 'received', '问')
        inq1 = r2['state']['inquiries'][0]
        self.assertTrue(inq1.get('has_pending_ask'))
        self.assertEqual(inq1.get('last_proposer'), 'our')
        self.assertEqual(inq1['fields']['yield_pct'], 2.25)
        self.assertEqual(inq1['fields']['volume_wan'], 5000.0)

        # Turn B: Counterparty offers Bond2 ofr 2.26 2000 (with valuation 2.2306 -> 估值+3 == 2.26)
        r3 = _turn(r2, conv, 'sent', f'{BOND2} 看看')
        r4 = _turn(r3, conv, 'received', f'2.5Y {BOND2} 2.26 ofr 2000 中债估值:2.2306')
        inq1_after, inq2_after = r4['state']['inquiries']
        self.assertTrue(inq1_after.get('has_pending_ask'))
        self.assertEqual(inq1_after.get('last_proposer'), 'our')
        self.assertEqual(inq2_after.get('last_proposer'), 'counter')
        self.assertEqual(inq2_after['fields']['counter_yield_pct'], 2.26)
        self.assertEqual(inq2_after['fields']['counter_volume_wan'], 2000.0)
        self.assertGreater(int(inq2_after['updated_turn_seq']), int(inq1_after['updated_turn_seq']))
        return r4, inq1_after['inquiry_id'], inq2_after['inquiry_id']

    def test_491_r8_dual_guardrails_keep_valuation_and_take_on_bond2_without_bond1_ghost_deal(self) -> None:
        conv = 'r8-491-pos'
        after_b, bond1_id, bond2_id = self._setup_bond1_pending_and_bond2_counter_offer(conv)

        # Guard A check (also on sent 估值+3 branch): valuation expr must NOT hijack Bond1
        sent_val = _turn(after_b, conv, 'sent', '估值+3')
        self.assertEqual(sent_val['message_analysis']['target_inquiry_ids'], [bond2_id])
        b1_sv, b2_sv = sent_val['state']['inquiries']
        self.assertEqual(b1_sv['fields']['yield_pct'], 2.25)
        self.assertEqual(b2_sv['fields']['yield_pct'], 2.26)

        # Turn C: counterparty says 估值+3 -> stays on Bond2 (Guard A: has_price_expr blocks R8)
        after_c = _turn(after_b, conv, 'received', '估值+3')
        self.assertEqual(after_c['message_analysis']['target_inquiry_ids'], [bond2_id])
        b1_c, b2_c = after_c['state']['inquiries']
        self.assertEqual(b1_c['fields']['yield_pct'], 2.25)
        self.assertIsNone(b1_c['fields'].get('counter_yield_pct'))
        self.assertTrue(b1_c.get('has_pending_ask'))
        self.assertEqual(b2_c['fields']['counter_yield_pct'], 2.26)
        self.assertEqual(b2_c['fields']['counter_volume_wan'], 2000.0)
        self.assertEqual(b2_c.get('last_proposer'), 'counter')

        # Turn D: our side says 给我吧 -> stays on Bond2 2.26 / 2000 (Guard B: newer counter offer wins over R8)
        after_d = _turn(after_c, conv, 'sent', '给我吧')
        self.assertEqual(after_d['message_analysis']['target_inquiry_ids'], [bond2_id])
        self.assertEqual(after_d['deal_results'], [])
        b1_d, b2_d = after_d['state']['inquiries']
        self.assertEqual(b1_d['status'], 'inquiring')
        self.assertEqual(b1_d['fields']['yield_pct'], 2.25)
        self.assertEqual(b1_d['fields']['volume_wan'], 5000.0)
        self.assertEqual(b2_d['status'], 'matched')
        self.assertEqual(b2_d['fields']['yield_pct'], 2.26)
        self.assertEqual(b2_d['fields']['volume_wan'], 2000.0)

        # Turn E: counterparty confirms done -> confirms ONLY Bond2 2000; ZERO Bond1 5000 ghost deal!
        after_e = _turn(after_d, conv, 'received', 'done')
        self.assertEqual(len(after_e['deal_results']), 1)
        self.assertEqual(len(after_e['state']['deals']), 1)
        deal = after_e['deal_results'][0]
        self.assertEqual(deal['inquiry_id'], bond2_id)
        self.assertEqual(deal['fields']['bond_code'], '281257')
        self.assertEqual(deal['fields']['bond_name'], '26远沐03')
        self.assertEqual(deal['fields']['yield_pct'], 2.26)
        self.assertEqual(deal['fields']['volume_wan'], 2000.0)
        # Bond1 remains untouched and open
        b1_e = next(i for i in after_e['state']['inquiries'] if i['inquiry_id'] == bond1_id)
        self.assertEqual(b1_e['status'], 'inquiring')
        self.assertEqual(b1_e['fields']['volume_wan'], 5000.0)
        self.assertTrue(b1_e.get('has_pending_ask'))

    def test_267_single_pending_ask_still_falls_back_via_r8_after_unrelated_closed_deal(self) -> None:
        conv = 'r8-267-nonreg'
        r1 = _turn(None, conv, 'sent', f'{BOND1} 2.25 bid 5000')
        r2 = _turn(r1, conv, 'received', '问')
        bond1_id = r2['state']['inquiries'][0]['inquiry_id']
        self.assertTrue(r2['state']['inquiries'][0].get('has_pending_ask'))

        # Open and close an unrelated deal on Bond2
        r3 = _turn(r2, conv, 'sent', f'{BOND2} 2.30 bid 2000')
        bond2_id = r3['state']['inquiries'][1]['inquiry_id']
        r4 = _turn(r3, conv, 'received', 'done')
        self.assertEqual(len(r4['deal_results']), 1)
        self.assertEqual(r4['deal_results'][0]['inquiry_id'], bond2_id)

        # Now only Bond1 remains active with has_pending_ask=True -> undirected 给你 falls back via R8
        r5 = _turn(r4, conv, 'received', '给你')
        self.assertEqual(r5['message_analysis']['target_inquiry_ids'], [bond1_id])
        self.assertIn('回切待问询答复询价', r5['message_analysis']['attribution_reason'])
        b1_r5 = next(i for i in r5['state']['inquiries'] if i['inquiry_id'] == bond1_id)
        self.assertEqual(b1_r5['status'], 'matched')
        self.assertEqual(b1_r5['fields']['counter_yield_pct'], 2.25)
        self.assertEqual(b1_r5['fields']['counter_volume_wan'], 5000.0)

        # Our side confirms -> confirms Bond1 5000 cleanly
        r6 = _turn(r5, conv, 'sent', 'done')
        self.assertEqual(len(r6['deal_results']), 1)
        self.assertEqual(r6['deal_results'][0]['inquiry_id'], bond1_id)
        self.assertEqual(r6['deal_results'][0]['fields']['volume_wan'], 5000.0)


class ExplicitGvnNarrowGuardTests(unittest.TestCase):
    """#1048/#1049 私聊本方 bid 待问询后对手显式「给<量>」窄护栏正例与全部 6 类反例。"""

    def _setup_bid_pending_ask(self, conv: str, *, conversation_type: str = 'single') -> dict:
        r1 = _turn(
            None,
            conv,
            'received',
            f'3.0Y {BOND1} --/2.14 --/2000 中债估值:2.13',
            conversation_type=conversation_type,
        )
        r2 = _turn(
            r1,
            conv,
            'sent',
            '26远沐02 2.145 bid',
            conversation_type=conversation_type,
        )
        r3 = _turn(r2, conv, 'received', '问', conversation_type=conversation_type)
        inq = r3['state']['inquiries'][0]
        self.assertEqual(inq['fields']['our_direction'], 'bid')
        self.assertEqual(inq['fields']['yield_pct'], 2.145)
        self.assertEqual(inq['fields']['counter_yield_pct'], 2.14)
        self.assertEqual(inq['fields']['counter_market_ofr_yield_pct'], 2.14)
        self.assertEqual(inq['firm_counter_yield_pct'], 2.14)
        self.assertEqual(inq['last_proposer'], 'our')
        self.assertTrue(inq.get('has_pending_ask'))
        return r3

    def test_1048_1049_positive_explicit_gvn_adopts_our_yield_preserves_market_and_no_autodeal(self) -> None:
        conv = 'gvn-pos'
        before = self._setup_bid_pending_ask(conv)
        bid_mid = before['state']['inquiries'][0]['updated_message_id']

        reply = _turn(before, conv, 'received', '给 3k')
        inq = reply['state']['inquiries'][0]
        f = inq['fields']

        self.assertEqual(f['counter_yield_pct'], 2.145)
        self.assertEqual(f['counter_volume_wan'], 3000.0)
        basis = inq.get('counter_price_basis')
        self.assertIsInstance(basis, dict)
        self.assertEqual(basis['field'], 'yield_pct')
        self.assertEqual(basis['source_message_id'], bid_mid)
        self.assertEqual(basis['amount_reply_id'], reply['message_id'])
        # Original market book and firm counter yield strictly preserved
        self.assertEqual(f['counter_market_ofr_yield_pct'], 2.14)
        self.assertEqual(inq['firm_counter_yield_pct'], 2.14)
        # Negotiated counter-offer only: NO auto-deal
        self.assertEqual(reply['deal_results'], [])
        self.assertEqual(reply['state']['deals'], [])
        self.assertEqual(inq['status'], 'negotiating')

    def test_1048_1049_all_six_negative_cases_rejected(self) -> None:
        before_bid = self._setup_bid_pending_ask('gvn-neg-bid')
        bid_negative_phrases = (
            '能出 3k',
            '3k',
            '给3k行吗？',
            '不给3k',
            '不行就给3k',
        )
        for phrase in bid_negative_phrases:
            with self.subTest(case='bid', phrase=phrase):
                res = _turn(before_bid, 'gvn-neg-bid', 'received', phrase)
                inq = res['state']['inquiries'][0]
                self.assertEqual(inq['fields']['counter_yield_pct'], 2.14)
                self.assertIsNone(inq.get('counter_price_basis'))
                self.assertEqual(inq['firm_counter_yield_pct'], 2.14)
                self.assertEqual(inq['fields']['counter_market_ofr_yield_pct'], 2.14)
                self.assertEqual(res['deal_results'], [])

        # 6th negative case: our_direction == 'ofr' with '给 3k'
        with self.subTest(case='ofr', phrase='给 3k'):
            conv_ofr = 'gvn-neg-ofr'
            o1 = _turn(None, conv_ofr, 'received', f'3.0Y {BOND1} 2.14/-- 2000/-- 中债估值:2.13')
            o2 = _turn(o1, conv_ofr, 'sent', '26远沐02 2.135 ofr')
            o3 = _turn(o2, conv_ofr, 'received', '问')
            self.assertEqual(o3['state']['inquiries'][0]['fields']['our_direction'], 'ofr')
            self.assertTrue(o3['state']['inquiries'][0].get('has_pending_ask'))

            o4 = _turn(o3, conv_ofr, 'received', '给 3k')
            inq_o = o4['state']['inquiries'][0]
            self.assertEqual(inq_o['fields']['our_direction'], 'ofr')
            self.assertEqual(inq_o['fields']['counter_yield_pct'], 2.14)
            self.assertIsNone(inq_o.get('counter_price_basis'))
            self.assertEqual(o4['deal_results'], [])


class ConditionalHardeningTests(unittest.TestCase):
    """#886 / #889 / #955 条件句加固与带价条件句禁止跨券焦点回切。"""

    def _setup_negotiating_order(self, conv: str) -> dict:
        r1 = _turn(None, conv, 'received', f'3.0Y {BOND1} 2.30/2.26 3000/2000 中债估值:2.25')
        return _turn(r1, conv, 'sent', '26远沐02 2.28 bid 2000')

    def test_886_no_jiu_conditional_phrases_gated_with_zero_mutation(self) -> None:
        base = self._setup_negotiating_order('cond-886')
        before_inq = base['state']['inquiries'][0]

        for phrase in (
            '不给谈的话 点吧',
            '不给谈的话 26点吧',
            '不行的话 1200点',
            '谈不下来的话 2.26 拿',
        ):
            with self.subTest(phrase=phrase):
                res = _turn(base, 'cond-886', 'sent', phrase)
                self.assertIn('CONDITIONAL', res['message_analysis']['gate_reasons'])
                self.assertEqual(res['deal_results'], [])
                self.assertEqual(res['final_results'], [])
                self.assertEqual(res['amendment_results'], [])
                self.assertEqual(res['state']['deals'], [])
                after_inq = res['state']['inquiries'][0]
                self.assertEqual(after_inq['status'], before_inq['status'])
                self.assertEqual(after_inq['version'], before_inq['version'])
                self.assertEqual(after_inq['fields'], before_inq['fields'])

    def test_889_leading_ask_plus_conditional_gated_with_empty_targets(self) -> None:
        base = self._setup_negotiating_order('cond-889')
        before_inq = base['state']['inquiries'][0]

        res = _turn(base, 'cond-889', 'sent', '你问问啊 不行点了吧')
        self.assertIn('CONDITIONAL', res['message_analysis']['gate_reasons'])
        self.assertEqual(res['message_analysis']['target_inquiry_ids'], [])
        self.assertEqual(res['deal_results'], [])
        self.assertEqual(res['final_results'], [])
        self.assertEqual(res['state']['inquiries'][0]['fields'], before_inq['fields'])
        self.assertEqual(res['state']['inquiries'][0]['status'], before_inq['status'])

    def test_mixed_unconditional_head_kept_and_conditional_tail_dropped(self) -> None:
        conv = 'cond-mixed-79'
        r1 = _turn(None, conv, 'received', f'3.0Y {BOND1} 2.82/2.78 3000/2000 中债估值:2.80')
        r2 = _turn(r1, conv, 'sent', '26远沐02 2.80 bid 2000')

        r3 = _turn(r2, conv, 'sent', '79也行 不给谈的话 78点')
        inq = r3['state']['inquiries'][0]
        self.assertEqual(r3['deal_results'], [])
        self.assertEqual(r3['final_results'], [])
        self.assertEqual(inq['fields']['yield_pct'], 2.79)
        self.assertNotEqual(inq['fields']['yield_pct'], 2.78)
        self.assertNotIn(inq['status'], ('matched', 'filled'))

    def test_955_priced_conditional_does_not_switch_focus_while_digitless_still_does(self) -> None:
        conv = 'cond-955'
        r1 = _turn(None, conv, 'sent', f'{BOND1} 2.25 bid 5000')
        r2 = _turn(r1, conv, 'received', '问')
        bond1_id = r2['state']['inquiries'][0]['inquiry_id']
        self.assertTrue(r2['state']['inquiries'][0].get('has_pending_ask'))

        # Open a newer active inquiry on Bond2 -> focus moves to Bond2
        r3 = _turn(r2, conv, 'sent', f'{BOND2} 2.30 bid 2000')
        bond2_id = r3['state']['inquiries'][1]['inquiry_id']
        self.assertEqual(r3['state']['focus_inquiry_id'], bond2_id)

        # Priced conditional '不行就29点' (#955): gated CONDITIONAL, must NOT switch focus to Bond1
        res_priced = _turn(r3, conv, 'sent', '不行就29点')
        self.assertIn('CONDITIONAL', res_priced['message_analysis']['gate_reasons'])
        self.assertEqual(res_priced['deal_results'], [])
        self.assertEqual(res_priced['final_results'], [])
        self.assertEqual(res_priced['state']['focus_inquiry_id'], bond2_id)

        # Digit-less conditional '不行就点哈': gated CONDITIONAL, still switches focus to sole pending_ask Bond1
        res_digitless = _turn(r3, conv, 'sent', '不行就点哈')
        self.assertIn('CONDITIONAL', res_digitless['message_analysis']['gate_reasons'])
        self.assertEqual(res_digitless['deal_results'], [])
        self.assertEqual(res_digitless['final_results'], [])
        self.assertEqual(res_digitless['state']['focus_inquiry_id'], bond1_id)


class RemainingVolumeNonRestrictionTests(unittest.TestCase):
    """remaining_volume_wan=0 仅作信息展示，不构成同券后续成交或改量的额度上限。"""

    def test_subsequent_deal_tickets_not_blocked_after_partial_fill_closes_at_zero_remaining(self) -> None:
        conv = 'rem-non-restrict'
        r1 = _turn(None, conv, 'sent', f'{BOND1} 2.235 bid 9000')
        inq_id = r1['current_results'][0]['inquiry_id']

        t1 = f'{BOND1} 2.235 4000万 今天+0 青禾证券 卖给 华夏合盈31号 约定号801'
        r2 = _turn(r1, conv, 'received', t1)
        deal1, = r2['deal_results']
        inq_closed = r2['state']['inquiries'][0]

        # Inquiry closes once at actual filled volume 4000 (remaining=0, original 9000 kept in proposal snapshot)
        self.assertEqual(inq_closed['inquiry_id'], inq_id)
        self.assertEqual(inq_closed['status'], 'filled')
        self.assertTrue(inq_closed.get('deal_locked'))
        self.assertEqual(inq_closed['fields']['volume_wan'], 4000.0)
        self.assertEqual(inq_closed['fields']['filled_volume_wan'], 4000.0)
        self.assertEqual(inq_closed['fields']['remaining_volume_wan'], 0.0)
        self.assertEqual(deal1['proposal_before_confirmation']['volume_wan'], 9000.0)

        # Subsequent formal deal tickets (6000 and 10000) on the same bond open independent deals cleanly
        for extra_vol, ag in ((6000, '802'), (10000, '803')):
            with self.subTest(subsequent_volume=extra_vol):
                t_next = f'{BOND1} 2.235 {extra_vol}万 今天+0 青禾证券 卖给 华夏合盈31号 约定号{ag}'
                r3 = _turn(r2, conv, 'received', t_next)
                self.assertEqual(r3['issues'], [])
                self.assertEqual(len(r3['deal_results']), 1)
                self.assertEqual(len(r3['state']['deals']), 2)
                deal2 = r3['deal_results'][0]
                self.assertNotEqual(deal2['deal_id'], deal1['deal_id'])
                self.assertIsNone(deal2.get('inquiry_id'))
                self.assertEqual(deal2['fields']['bond_code'], '281256')
                self.assertEqual(deal2['fields']['yield_pct'], 2.235)
                self.assertEqual(deal2['fields']['volume_wan'], float(extra_vol))
                # Original closed inquiry stays strictly unchanged
                inq_after = r3['state']['inquiries'][0]
                self.assertEqual(inq_after['fields']['filled_volume_wan'], 4000.0)
                self.assertEqual(inq_after['fields']['remaining_volume_wan'], 0.0)

        # Explicit volume amendment on deal1 above original 9000 (1亿) also reuses deal1 without being capped
        r_amend = _turn(r2, conv, 'sent', '量改为1亿')
        self.assertEqual(r_amend['issues'], [])
        self.assertEqual(len(r_amend['state']['deals']), 1)
        amended_deal = r_amend['state']['deals'][0]
        self.assertEqual(amended_deal['deal_id'], deal1['deal_id'])
        self.assertEqual(amended_deal['fields']['volume_wan'], 10000.0)


if __name__ == '__main__':
    unittest.main()
