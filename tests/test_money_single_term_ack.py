"""单要素应答不算成交（docs/应答语语义口径.md，2026-12-12 用户裁决）。

“利率OK/利率可以/金额OK/金额没问题/期限可以/价格OK”等“要素名+应答词”：
不算确认成交、不解除复核、不让待应答提议生效，不论前面是否已有其他要素谈妥；也不覆盖最近上文（透明）。
"""
from __future__ import annotations

import json
import unittest

from huaxia.context_engine import apply_events, initial_state
from huaxia.context_guards import cg_guard_events, cg_is_ack, cg_is_ack_deal, cg_is_single_term_ack
from huaxia.context_workflow import contextual_result, prepare_context

A = '青禾2号'


def m(mid, text, direction='sent', minute=0):
    return dict(message_id=mid, raw_text=text, source_account_id='ours', conversation_id='money-single-term',
                sender_id='ours' if direction == 'sent' else 'peer', message_direction=direction,
                message_time=f'2026-11-25T10:{minute:02d}:00+08:00')


def step(msg, state, events=None):
    out = prepare_context(json.dumps(msg, ensure_ascii=False), json.dumps(state, ensure_ascii=False))
    if out.get('fast') == 'yes':
        return json.loads(out['result_json']), json.loads(out['state_json'])
    res = contextual_result({'events': events or []}, json.dumps(msg, ensure_ascii=False), json.dumps(state, ensure_ascii=False))
    return json.loads(res['result_json']), json.loads(res['state_json'])


def opened():
    msg = m('open', '青禾2号出7天3000万1.5%')
    return apply_events(msg, initial_state(msg), [{'event_type': 'open', 'fields': {'our_account_raw': A, 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5}}])['state']


def row(res):
    return next(c for c in res['current_results'] if c['fields'].get('our_account_raw') == A)


class SingleTermAckTests(unittest.TestCase):
    TEXTS = ('利率OK', '利率可以', '金额OK', '金额没问题', '期限可以', '价格OK', '价格可以~', '量没问题', '【国利】利率ok的')

    def test_predicates(self):
        for t in self.TEXTS:
            with self.subTest(t=t):
                self.assertTrue(cg_is_single_term_ack(t))
                self.assertFalse(cg_is_ack(t))
                self.assertFalse(cg_is_ack_deal(t))
        for t in ('好的', 'OK', '利率1.6可以', '可以，成交', '利率改为1.6'):
            with self.subTest(t=t):
                self.assertFalse(cg_is_single_term_ack(t))

    def test_does_not_accept_pending_proposal(self):
        from copy import deepcopy

        st = opened()
        proposal = m('p', '1.52行吗', 'received', 1)
        _, st = step(proposal, st)
        for i, t in enumerate(self.TEXTS):
            with self.subTest(t=t):
                res, _ = step(m(f'a{i}', t, 'sent', 2), st, [{'event_type': 'update', 'target_id': st['inquiries'][0]['inquiry_id'], 'fields': {'rate_pct': 1.52}}])
                self.assertEqual(row(res)['fields']['rate_pct'], 1.5)
                self.assertFalse((res.get('message_analysis') or {}).get('ack_resolution'))
        # 单要素答复是最近上文，后续无引用短答不能追认此前的提议。
        before = st['inquiries'][0]
        partial_ack = m('a', '利率OK', 'sent', 3)
        final_ack = m('ok', '好的', 'sent', 4)
        partial_result, intermediate = step(partial_ack, deepcopy(st))
        final_result, final_state = step(final_ack, intermediate)
        for result in (partial_result, final_result):
            self.assertFalse(result['changes'])
            self.assertFalse(result['message_intents'])
            self.assertFalse(result.get('deal_results'))
            self.assertEqual(len(result['current_results']), 1)
            inquiry = result['current_results'][0]
            for field in ('inquiry_id', 'status', 'version', 'fields', 'history'):
                self.assertEqual(inquiry.get(field), before.get(field))
        self.assertEqual(len(final_state['inquiries']), 1)
        for field in ('inquiry_id', 'status', 'version', 'fields', 'history'):
            self.assertEqual(final_state['inquiries'][0].get(field), before.get(field))
        self.assertFalse(final_state.get('deals'))

        # 同一提议直接收到答复，或仅隔着请对方考虑的消息，均应只修改一次。
        requested_rate = 1.52
        self.assertNotEqual(before['fields']['rate_pct'], requested_rate)
        prompt = dict(partial_ack, sender_id=proposal['sender_id'],
                      message_direction=proposal['message_direction'], raw_text='你看看')
        for bridge in (None, prompt):
            pending = deepcopy(st)
            if bridge is not None:
                reminder, pending = step(bridge, pending)
                self.assertFalse(reminder['changes'])
            accepted, updated = step(final_ack, pending)
            self.assertEqual(len(accepted['changes']), 1)
            self.assertEqual(accepted['changes'][0]['inquiry_id'], before['inquiry_id'])
            self.assertNotIn('DEAL_CONFIRMED', accepted['message_intents'])
            self.assertEqual(len(updated['inquiries']), 1)
            self.assertFalse(updated.get('deals'))
            for inquiry in (accepted['current_results'][0], updated['inquiries'][0]):
                self.assertEqual(inquiry['inquiry_id'], before['inquiry_id'])
                self.assertEqual(inquiry['version'], before['version'] + 1)
                self.assertEqual(inquiry['fields']['rate_pct'], requested_rate)
                self.assertEqual(inquiry['fields']['amount_wan'], before['fields']['amount_wan'])

    def test_does_not_release_review(self):
        st = opened()
        res, st = step(m('mod', '这笔押品改为利率债', 'received', 1), st)
        self.assertEqual(res['processing_status'], 'needs_clarification')
        res, _ = step(m('a', '押品没问题', 'sent', 2), st, [{'event_type': 'update', 'target_id': st['inquiries'][0]['inquiry_id'], 'fields': {}, 'resolve_issues': True}])
        self.assertEqual(row(res)['status'], 'needs_clarification')

    def test_guard_drops_model_events(self):
        events = [{'event_type': 'update', 'target_id': 'i1', 'fields': {'rate_pct': 1.52}, 'resolve_issues': True}]
        out, actions = cg_guard_events(events, m('x', '利率可以'), {'inquiries': [{'inquiry_id': 'i1', 'status': 'draft', 'fields': {}}]})
        self.assertEqual(out, [])
        self.assertIn('G11_SINGLE_TERM_ACK:update', actions)


if __name__ == '__main__':
    unittest.main()
