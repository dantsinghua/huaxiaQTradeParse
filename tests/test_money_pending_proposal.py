"""资金“待应答提议”口径（2026-12-11，按应答语通用规则推导）。

一方以疑问式提出带数值的条款（「1.52行吗」「4000万可以吗」「隔夜1.6要不要」「这笔改成7天行不行」）：
- 发出当轮不生效，记为该询价的待应答提议；
- 对方随后的纯应答语（含经透明消息回溯）→ 按提议生效（applied 审计，source=ack_confirmation）；
- 对方否定/还价/有内容的其他话 → 提议失效；提议方自己再发应答语不算确认；
- 不带数值的疑问仍按 G8 处理；没有在谈询价时（如「46来5E？」）不是提议。
"""
from __future__ import annotations

import copy
import json
import unittest

from huaxia.context_engine import apply_events, initial_state
from huaxia.context_workflow import contextual_result, prepare_context

ACC_A, ACC_B = '青禾2号', '青禾5号'


def m(mid, text, direction='sent', minute=0):
    return dict(message_id=mid, raw_text=text, source_account_id='ours', conversation_id='money-proposal',
                sender_id='ours' if direction == 'sent' else 'peer', message_direction=direction,
                message_time=f'2026-11-25T10:{minute:02d}:00+08:00')


def step(msg, state, events=None):
    out = prepare_context(json.dumps(msg, ensure_ascii=False), json.dumps(state, ensure_ascii=False))
    if out.get('fast') == 'yes':
        return json.loads(out['result_json']), json.loads(out['state_json'])
    res = contextual_result({'events': events or []}, json.dumps(msg, ensure_ascii=False), json.dumps(state, ensure_ascii=False))
    return json.loads(res['result_json']), json.loads(res['state_json'])


def opened(two=False):
    msg = m('open', '青禾2号出7天3000万1.5%')
    st = apply_events(msg, initial_state(msg), [{'event_type': 'open', 'fields': {'our_account_raw': ACC_A, 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5}}])['state']
    if two:
        msg2 = m('open2', '青禾5号出14天5000万1.6%', minute=1)
        st = apply_events(msg2, st, [{'event_type': 'open', 'fields': {'our_account_raw': ACC_B, 'funding_direction': '出', 'tenor': '14D', 'amount_wan': 5000, 'rate_pct': 1.6}}])['state']
    return st


def row(res, account=ACC_A):
    return next(c for c in res['current_results'] if c['fields'].get('our_account_raw') == account)


def ack_of(res):
    return (res.get('message_analysis') or {}).get('ack_resolution') or {}


class PendingProposalTests(unittest.TestCase):
    def test_proposal_turn_changes_nothing(self):
        for text, field in (('1.52行吗', 'rate_pct'), ('4000万可以吗', 'amount_wan'), ('这笔改成14天行不行', 'tenor')):
            with self.subTest(text=text):
                st = opened()
                res, st2 = step(m('p', text, 'received', 2), st)
                self.assertEqual(row(res)['fields'][field], {'rate_pct': 1.5, 'amount_wan': 3000, 'tenor': '7D'}[field])
                self.assertEqual(res['amendment_results'], [])
                self.assertEqual(st2['last_content']['kind'], 'proposal')

    def test_other_side_ack_applies_with_audit(self):
        st = opened()
        _, st = step(m('p', '1.52行吗', 'received', 2), st)
        res, st = step(m('ack', '好的', 'sent', 3), st)
        self.assertEqual(ack_of(res).get('effect'), 'proposal_applied')
        self.assertEqual((row(res)['status'], row(res)['fields']['rate_pct']), ('confirmed', 1.52))
        audit = [a for a in res['amendment_results'] if a.get('source') == 'ack_confirmation']
        self.assertEqual(len(audit), 1)
        self.assertEqual(audit[0]['processing_status'], 'applied')
        self.assertEqual(audit[0]['confirmed_message_id'], 'p')
        self.assertIn(('rate_pct', 1.52), [(o['field'], o['new_value']) for o in audit[0]['operations']])

    def test_ack_through_invitation(self):
        st = opened()
        _, st = step(m('p', '原来那笔改成隔夜1.6可以吗？', 'received', 2), st)
        _, st = step(m('inv', '你看看', 'received', 3), st)
        res, _ = step(m('ack', 'OK', 'sent', 4), st)
        self.assertEqual(ack_of(res).get('effect'), 'proposal_applied')
        self.assertEqual((row(res)['fields']['tenor'], row(res)['fields']['rate_pct']), ('1D', 1.6))

    def test_independent_overnight_through_invitation(self):
        st = opened()
        before = copy.deepcopy(st['inquiries'][0])
        quoted, st = step(m('p', '隔夜1.6要不要', 'received', 2), st)
        self.assertEqual(len(st['quotes']), 1)
        quote = st['quotes'][0]
        self.assertTrue(quote['quote_id'])
        self.assertEqual(quoted['quote_results'][0]['quote_id'], quote['quote_id'])
        self.assertEqual((quote['fields']['tenor'], quote['fields']['rate_pct']), ('1D', 1.6))
        self.assertIs(quote.get('independent_offer'), True)
        self.assertEqual(st['inquiries'][0]['inquiry_id'], before['inquiry_id'])
        self.assertTrue(st['inquiries'][0]['fields'] == before['fields'])
        after_quote = copy.deepcopy(st)
        _, st = step(m('inv', '你看看', 'received', 3), st)
        res, st = step(m('ack', 'OK', 'sent', 4), st)
        self.assertNotEqual(ack_of(res).get('effect'), 'proposal_applied')
        self.assertFalse(res.get('amendment_results'))
        self.assertFalse(res.get('deal_results'))
        for key in ('inquiries', 'quotes', 'deals'):
            self.assertTrue(st[key] == after_quote[key], key)

    def test_proposer_self_ack_is_not_confirmation(self):
        st = opened()
        _, st = step(m('p', '4000万可以吗', 'received', 2), st)
        res, st = step(m('ack', '好', 'received', 3), st)
        self.assertEqual(ack_of(res).get('effect'), 'proposer_self_ack')
        self.assertEqual(row(res)['fields']['amount_wan'], 3000)
        # the proposal is still pending for the other side
        res2, _ = step(m('ack2', '好', 'sent', 4), st)
        self.assertEqual(row(res2)['fields']['amount_wan'], 4000)

    def test_other_content_makes_proposal_lapse(self):
        st = opened()
        _, st = step(m('p', '1.52行吗', 'received', 2), st)
        _, st = step(m('no', '这个价不行', 'sent', 3), st)
        res, _ = step(m('ack', '好', 'received', 4), st)
        self.assertNotEqual(ack_of(res).get('effect'), 'proposal_applied')
        self.assertEqual(row(res)['fields']['rate_pct'], 1.5)

    def test_target_only_cannot_revive_lapsed_proposal(self):
        st = opened()
        _, st = step(m('p', '1.52行吗', 'received', 2), st)
        _, st = step(m('chat', '今天资金面挺松', 'sent', 3), st)
        _, st = step(m('tgt', '青禾2号', 'received', 4), st)
        res, _ = step(m('ack', '好', 'sent', 5), st)
        self.assertEqual(row(res)['fields']['rate_pct'], 1.5)

    def test_named_target_among_two(self):
        st = opened(two=True)
        _, st = step(m('p', '青禾5号1.65行吗', 'received', 2), st)
        res, _ = step(m('ack', '可以', 'sent', 3), st)
        self.assertEqual(row(res, ACC_B)['fields']['rate_pct'], 1.65)
        self.assertEqual(row(res, ACC_A)['fields']['rate_pct'], 1.5)

    def test_not_a_proposal_without_open_inquiry_or_numbers(self):
        msg = m('x', '46来5E？', 'received')
        res, st = step(msg, initial_state(msg), [{'event_type': 'open', 'fields': {'funding_direction': '出', 'amount_wan': 50000}, 'field_sources': {'amount_wan': ['x']}}])
        self.assertNotEqual((res.get('message_analysis') or {}).get('target_resolution'), 'pending_proposal')
        st2 = opened()
        res2, st3 = step(m('q', '利率还能降吗？', 'received', 2), st2)
        self.assertNotEqual((res2.get('message_analysis') or {}).get('target_resolution'), 'pending_proposal')

    def test_follow_on_question_is_new_request(self):
        st = opened()
        res, _ = step(m('f', '再来3K可以不', 'received', 2), st)
        self.assertNotEqual((res.get('message_analysis') or {}).get('target_resolution'), 'pending_proposal')

    def test_unestablished_terms_are_the_proposers_offer(self):
        # 口径修正 2026-12-11：要素尚未确立（为空）时，疑问式带数值的条款就是报价，当轮写入
        msg = m('o', '我方借7D', 'sent')
        st = apply_events(msg, initial_state(msg), [{'event_type': 'open', 'fields': {'funding_direction': '借', 'tenor': '7D'}}])['state']
        res, _ = step(m('q', '这笔借7D做5000万，1.55%可以吗？', 'sent', 1), st,
                      [{'event_type': 'update', 'target_id': st['inquiries'][0]['inquiry_id'], 'fields': {'amount_wan': 5000, 'rate_pct': 1.55}}])
        self.assertNotEqual((res.get('message_analysis') or {}).get('target_resolution'), 'pending_proposal')
        f = res['current_results'][0]['fields']
        self.assertEqual((f['amount_wan'], f['rate_pct']), (5000, 1.55))

    def test_ack_plus_deal_word_accepts_proposal(self):
        for text in ('好的，成交', '可以，成交', 'done'):
            with self.subTest(text=text):
                st = opened()
                _, st = step(m('p', '1.52行吗', 'received', 2), st)
                res, _ = step(m('d', text, 'sent', 3), st)
                self.assertEqual(ack_of(res).get('effect'), 'deal_confirmed')
                self.assertEqual(row(res)['fields']['rate_pct'], 1.52)
                self.assertTrue(any(a.get('source') == 'ack_confirmation' for a in res['amendment_results']))


if __name__ == '__main__':
    unittest.main()
