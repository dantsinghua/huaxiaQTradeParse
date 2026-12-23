"""合成回归，覆盖同一事实在询价、成交和出站三个阶段的一致性。"""
import json
import unittest

from huaxia.spot_bond_context import process_spot_message
from huaxia.spot_bond_workflow import _spot_output_pack


BOND = '230211.IB 23国开11'
ASK = (BOND + ' 2.31 bid 2400', 'sent')


def ticket(qty=2400, price='2.31', seller='甲银行', buyer='华夏理财'):
    return f'{BOND} {price} {qty} 12.17+0 {seller} 出给 {buyer}'


def replay(*turns):
    state = {}
    for n, turn in enumerate(turns, 1):
        text, direction, *ref = turn if isinstance(turn, tuple) else (turn, 'received')
        msg = dict(message_id=str(n), raw_text=text, message_direction=direction, conversation_id='decisions',
                   message_time=f'2026-12-15T10:00:{n:02d}+08:00')
        if ref:
            msg['reply_to_message_id'] = str(ref[0])
        result = process_spot_message(msg, state)
        state = result['state']
    return result


def amounts(result):
    return [d['fields']['volume_wan'] for d in result['state']['deals']]


class SpotDecisions(unittest.TestCase):
    def test_reference_means_specific_deal_not_its_parent(self):
        out = replay(ASK, ticket(), (ticket(3100), 'received', 1))
        self.assertEqual(amounts(out)[0], 2400)
        self.assertFalse(out['amendment_results'])

    def test_two_fills_same_reference_for_text_and_ticket(self):
        # 2026-12-23 口径（AGENTS.md）：首张 1200 回单即按实成量一次结案原询价，次张 1200 独立计笔；
        # 引用修改首笔成交量为 1000 后，原询价 filled_volume_wan 随首笔同步为 1000（remaining=0）。
        for correction in ('量改为1000', ticket(1000)):
            out = replay(ASK, ticket(1200) + ' 约定号: 81357001', ticket(1200) + ' 约定号: 81357002', (correction, 'received', 2))
            self.assertEqual({d['fields']['agreement_no'] for d in out['state']['deals']}, {'81357001', '81357002'})
            self.assertEqual(amounts(out), [1000, 1200])
            self.assertEqual(out['state']['inquiries'][0]['fields']['filled_volume_wan'], 1000)
            self.assertEqual(out['state']['inquiries'][0]['fields']['remaining_volume_wan'], 0)
            self.assertIsNone(out['state']['deals'][1]['inquiry_id'])
            self.assertEqual(out['amendment_results'][0]['deal_id'], out['deal_results'][0]['deal_id'])

    def test_ambiguous_reply_no_last_fill_default(self):
        out = replay(ASK, ticket(1200) + ' 约定号: 91357001' + '\n' + ticket(1200) + ' 约定号: 91357002', ('量改为1000', 'received', 2))
        self.assertEqual({d['fields']['agreement_no'] for d in out['state']['deals']}, {'91357001', '91357002'})
        self.assertEqual(amounts(out), [1200, 1200])
        self.assertEqual(out['processing_status'], 'needs_clarification')
        self.assertFalse(out['deal_results'])

    def test_identity_conflict_cannot_partially_modify(self):
        for new in (ticket(3700, '2.41'), ticket(3700, seller='华夏理财', buyer='乙银行')):
            out = replay(ticket(), (new, 'received', 1))
            self.assertEqual(amounts(out)[0], 2400)
            self.assertEqual(out['state']['deals'][0]['fields']['counterparty_name'], '甲银行')
            self.assertFalse(out['amendment_results'])

    def test_unrelated_ticket_cannot_overfill(self):
        # 2026-12-23 口径（AGENTS.md / docs/现券成交锁定与改成交-开发修改说明.md）：
        # 异价、异向回单绝不关联原询价；同券同向同价的唯一在谈询价不以询价量作额度上限，
        # 按正式回单 4100 实成结案并将原报量 2400 留存在 proposal_before_confirmation。
        for new in (ticket(2000, '2.45'), ticket(2000, seller='华夏理财', buyer='乙银行')):
            out = replay(ASK, new)
            self.assertIsNone(out['deal_results'][0]['inquiry_id'])
            self.assertFalse(out['state']['inquiries'][0]['fields'].get('filled_volume_wan'))
        larger = replay(ASK, ticket(4100))
        self.assertEqual(larger['deal_results'][0]['inquiry_id'], larger['state']['inquiries'][0]['inquiry_id'])
        self.assertEqual(larger['deal_results'][0]['proposal_before_confirmation']['volume_wan'], 2400)
        self.assertEqual(larger['state']['inquiries'][0]['fields']['filled_volume_wan'], 4100)
        self.assertEqual(larger['state']['inquiries'][0]['fields']['remaining_volume_wan'], 0)

    def test_recall_copy_preserves_both_deals_and_their_fills(self):
        initial_turns = (ASK, ticket(800), ticket(1600))
        before = replay(*initial_turns)['state']
        out = replay(*initial_turns, '[withdraw msg] ' + ticket(800))
        self.assertEqual(out['message_analysis']['ignored_reason'], 'WITHDRAWN_COPY')
        self.assertFalse(out.get('withdrawn_results'))
        self.assertFalse(out['deal_results'])
        self.assertEqual([d['status'] for d in out['state']['deals']], ['confirmed', 'confirmed'])
        self.assertEqual(out['state']['deals'], before['deals'])
        self.assertEqual(out['state']['inquiries'], before['inquiries'])
        fields = out['state']['inquiries'][0]['fields']
        # 2026-12-23 口径：首笔 800 一次结案原询价（次笔 1600 独立计笔，inquiry_id=None），撤回副本不改写两者。
        self.assertEqual(fields['filled_volume_wan'], 800.0)
        self.assertEqual(fields['remaining_volume_wan'], 0.0)
        self.assertIsNone(out['state']['deals'][1]['inquiry_id'])
        self.assertFalse(replay(ASK, ticket(), '[withdraw msg] ' + ticket(1234))['deal_results'])

    def test_repeat_after_detached_ticket_does_not_trade_an_unpriced_size(self):
        out = replay((BOND + ' 2.35 bid', 'sent'), ticket(), 'done')
        self.assertEqual(amounts(out), [2400])
        self.assertEqual(out['deal_results'][0]['fields']['yield_pct'], 2.31)
        self.assertEqual(out['state']['inquiries'][0]['fields']['yield_pct'], 2.35)
        self.assertFalse(out['state']['inquiries'][0]['fields']['filled_volume_wan'])

    def test_price_form_confirmation_and_second_broker(self):
        for price in ('2.31', '净价99.12', '全价100.21'):
            turns = ((f'{BOND} {price} bid 2400', 'sent'), 'done', ticket(price=price))
            self.assertEqual(amounts(replay(*turns)), [2400])
            repeated = replay(*turns, ticket(price=price))
            self.assertEqual(amounts(repeated), [2400])
            self.assertFalse(repeated['deal_results'])

    def test_reply_ticket_closes_oral_stage_and_repeat_preserves_fill(self):
        turns = (ASK, 'done', (ticket(), 'received', 2))
        out = replay(*turns)
        self.assertEqual(amounts(out), [2400])
        self.assertEqual(out['state']['deals'][0]['confirmation_stage'], 'broker_ticket')
        self.assertEqual(out['state']['inquiries'][0]['fields']['filled_volume_wan'], 2400)
        repeated = replay(*turns, ticket())
        self.assertEqual(repeated['state']['deals'], out['state']['deals'])
        self.assertEqual(repeated['state']['inquiries'][0]['fields']['filled_volume_wan'], 2400)
        self.assertFalse(repeated['deal_results'])

    def test_no_withdrawal_by_confirmation_echo_or_different_body(self):
        for turns in (
            (ticket(), 'done', ('[withdraw msg]', 'received', 2)),
            (ticket(), ('[withdraw msg] 240201.IB 24国开01 2.1 bid 1000', 'received', 1)),
        ):
            result = replay(*turns)
            self.assertEqual(result['state']['deals'][0]['status'], 'confirmed')
            self.assertFalse(result['deal_results'])

    def test_question_inside_corrected_ticket_cannot_amend(self):
        out = replay(ASK, ticket(), ('更正 ' + ticket(1600) + ' 可以吗', 'received', 2))
        self.assertEqual(amounts(out), [2400])
        self.assertFalse(out['amendment_results'])

    def test_withdraw_covered_summary_does_not_reverse_broker_fill(self):
        summary = f'单券汇总\n{BOND} 2.31 买入 900万'
        result = replay((BOND + ' 2.31 bid 3600', 'sent'), ticket(1200), summary,
                        ('[withdraw msg]', 'received', 3))
        self.assertEqual(result['state']['inquiries'][0]['fields']['filled_volume_wan'], 1200)
        self.assertEqual(result['state']['deals'][0]['status'], 'confirmed')

    def test_confirmation_and_amendment_respect_remaining_capacity(self):
        out = replay(ASK, 'done', ticket(900), ticket(2400))
        self.assertLessEqual(out['state']['inquiries'][0]['fields']['filled_volume_wan'], 2400)
        # 2026-12-23 口径（AGENTS.md）：询价量不构成额度上限，首笔 1200 结案原询价、次笔 1200 独立，
        # 明确引用原成交（reply_to=2）改量为 1400 时只更新对应成交，不影响独立次笔。
        out = replay(ASK, ticket(1200) + ' 约定号: 91357001', ticket(1200) + ' 约定号: 91357002', (ticket(1400), 'received', 2))
        self.assertEqual({d['fields']['agreement_no'] for d in out['state']['deals']}, {'91357001', '91357002'})
        self.assertEqual(amounts(out), [1400, 1200])
        self.assertEqual(out['state']['inquiries'][0]['fields']['filled_volume_wan'], 1400)
        self.assertEqual(out['state']['inquiries'][0]['fields']['remaining_volume_wan'], 0)

    def test_non_positive_ticket_cannot_create_or_change_deal(self):
        for amount in (0, -100):
            self.assertFalse(replay(ASK, ticket(amount))['state']['deals'])
            self.assertEqual(amounts(replay(ASK, ticket(), (ticket(amount), 'received', 2))), [2400])

    def test_ticket_consumes_the_entire_amount_before_posting(self):
        for token, value in (('12000000元', 1200), ('1.2k+0.8k', 2000), ('1200万+800万', 2000),
                             ('10万+20万', 30), ('1,200万元', 1200)):
            self.assertEqual(amounts(replay(ticket(token))), [value])
        for token in ('1200万/', '1200万+', '1200万+800X', '1200-1500万', '1200万至1600万'):
            self.assertFalse(amounts(replay(ticket(token))))
            self.assertEqual(amounts(replay(ticket(1200), (ticket(token), 'received', 1))), [1200])
            withdrawn = replay(ticket(1200), '[withdraw msg] ' + ticket(token))
            self.assertEqual(withdrawn['state']['deals'][0]['status'], 'confirmed')

    def test_other_line_is_not_a_question_about_the_receipt(self):
        for note in ('不着急', '另外一只还有吗', '如果还有，再谈'):
            self.assertEqual(amounts(replay(ticket() + '\n' + note)), [2400])

    def test_other_market_cannot_authorize_text_correction(self):
        out = replay(ASK, ticket(), (BOND.replace('.IB', '.SH') + ' 1500万', 'received', 2))
        self.assertEqual(amounts(out), [2400])

    def test_unrelated_inquiry_cannot_anchor_confirmation(self):
        out = replay(ASK, 'done', ('240201.IB 24国开01 2.1 bid 1000', 'sent'), (ticket(), 'received', 3))
        self.assertEqual(out['state']['deals'][0]['confirmation_stage'], 'oral_done')
        self.assertFalse(out['state']['inquiries'][0]['fields']['filled_volume_wan'])

    def test_explicit_settlement_pair_and_separate_ticket_dates(self):
        pair = ticket().replace('12.17+0', '12.16+1 / 12.17+0')
        legs = replay(pair + '\n' + ticket(1200).replace('12.17+0', '12.18+1'))['deal_results']
        self.assertEqual([leg['fields']['settlement_raw'] for leg in legs], ['12.17+0', '12.18+1'])
        self.assertEqual(legs[0]['fields']['volume_wan'], 2400)
        self.assertEqual(legs[0]['fields']['yield_pct'], 2.31)

    def test_confirmed_turn_does_not_request_unusable_model_patch(self):
        for raw in ('done', ticket()):
            a = replay(ASK, raw)['message_analysis']
            self.assertFalse(a['needs_llm_fallback'])
            self.assertFalse(a['llm_patch_allowed'])

    def test_tail_reprices_only_its_leg_and_does_not_copy_old_size(self):
        board = f'3.15Y {BOND} 2.33/2.30 2000/3000 中债2.32'
        result = replay(board + '\n2.34 bid')
        quote, = result['quote_results']
        self.assertEqual(quote['fields']['bid_yield_pct'], 2.34)
        self.assertIsNone(quote['fields'].get('bid_volume_wan'))
        self.assertEqual(quote['book_before_tail']['bid_volume_wan'], 2000)
        self.assertEqual(quote['book_before_tail']['ofr_yield_pct'], 2.30)
        self.assertNotIn('book_before_tail', result['state']['quotes'][0])
        self.assertFalse(result['deal_results'])

    def test_distinct_counterparty_not_substring(self):
        confirm = '债券代码:230211.IB 债券名称:23国开11 金额:2400 价格:2.31 交易方向:bid DONE 交易对手:甲银行 清算:12.17+0'
        matching = replay(confirm, ticket())
        self.assertEqual(len(amounts(matching)), 1)
        self.assertEqual(matching['state']['deals'][0]['confirmation_stage'], 'broker_ticket')
        conflict = replay(confirm, ticket(seller='甲银行理财'))
        self.assertEqual(len(conflict['state']['deals']), 2)
        self.assertEqual(conflict['state']['deals'][0], replay(confirm)['state']['deals'][0])
        first, second = conflict['state']['deals']
        self.assertEqual(conflict['deal_results'], [second])
        self.assertNotEqual(second['deal_id'], first['deal_id'])
        self.assertIsNone(second.get('inquiry_id'))
        self.assertIn('DEAL_COUNTERPARTY_CONFLICT', [i['code'] for i in conflict['issues']])

    def test_only_permitted_amendments_are_consumed_and_emitted(self):
        for text, changes_institution in (('清算改为12.18+0', False), ('对手改为乙银行', True)):
            out = replay(ticket(), text)
            if changes_institution:
                self.assertIn('DEAL_COUNTERPARTY_CONFLICT', [issue['code'] for issue in out['issues']])
                self.assertFalse(out['deal_results'])
                self.assertFalse(out['amendment_results'])
                self.assertEqual(out['state']['deals'][0]['fields']['counterparty_name'], replay(ticket())['state']['deals'][0]['fields']['counterparty_name'])
            else:
                self.assertEqual(len(out['amendment_results']), 1)
                self.assertEqual(len(out['deal_results']), 1)
            self.assertFalse(out['state'].get('pending_deal_amend_id'))
            self.assertEqual(amounts(replay(ticket(), text, ticket(3000))), [2400, 3000])

    def test_non_action_cannot_arm_or_amend(self):
        for text in ('无需改成交', '别改成交', '对手改为乙银行吗？', '如果清算改为12.19+1'):
            out = replay(ticket(), text)
            self.assertFalse(out['state'].get('pending_deal_amend_id'))
            self.assertFalse(out['amendment_results'])
        # 2026-12-23 口径（AGENTS.md / docs/现券成交锁定与改成交-开发修改说明.md 第 1 节）：
        # 当前焦点为唯一成交且无新话题时，“改3000”直接修改该成交的实际量。
        amended = replay(ticket(), '改3000')
        self.assertFalse(amended['state'].get('pending_deal_amend_id'))
        self.assertEqual(len(amended['amendment_results']), 1)
        self.assertEqual(amounts(amended), [3000])

    def test_broker_and_number_do_not_create_deals(self):
        for prefix in ('', '【国利】 ', '1) ', '信唐 1) '):
            self.assertFalse(replay(prefix + BOND + ' 2.31 2400 12.17+0')['deal_results'])
            self.assertEqual(len(replay(prefix + ticket())['deal_results']), 1)

    def test_duration_cannot_be_a_price(self):
        for wait in ('稍等', '稍等15分钟', '我问问15分钟', '等30秒'):
            out = replay(ASK, '2.32 2400', wait, ('收到', 'sent'))
            i = out['state']['inquiries'][0]
            self.assertEqual(i['status'], 'negotiating')
            self.assertEqual((i['fields']['yield_pct'], i['fields']['counter_yield_pct']), (2.31, 2.32))

    def test_large_active_set(self):
        out = replay(*[(f'{230200+n}.IB 23国开{n:02d} 2.31 bid 2400', 'sent') for n in range(1, 46)])
        payload = _spot_output_pack(out)
        self.assertLessEqual(len(payload['state_json']), 72000)
        self.assertLess(len(payload['result_json']), 75000)
        self.assertEqual(len(json.loads(payload['state_json'])['inquiries']), 45)
        self.assertEqual(len(json.loads(payload['result_json'])['current_results']), 45)
