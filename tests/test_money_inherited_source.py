"""逐字来源硬约束（M3）对沿用/继承型字段的稳健处理（2026-12-12）。

- 期限、方向、账户等沿用型字段：本句没有时，可以接受同会话最近上文（最多 16 条）里逐字出现的来源，并记录该来源消息 ID；
- 既不在本句、也不在可继承上文中的沿用型字段：只剔除该字段，不丢弃整条事件；
- 价格、金额等新值：仍然必须逐字出现在引用来源中，否则整条拒绝。
"""
from __future__ import annotations

import json
import unittest

from huaxia.context_engine import apply_events, initial_state
from huaxia.context_workflow import contextual_result


def m(mid, text, direction='received', minute=0):
    return dict(message_id=mid, raw_text=text, source_account_id='ours', conversation_id='money-inherit',
                sender_id='ours' if direction == 'sent' else 'peer', message_direction=direction,
                message_time=f'2026-11-25T10:{minute:02d}:00+08:00')


def model(events, msg, state):
    out = contextual_result({'events': events}, json.dumps(msg, ensure_ascii=False), json.dumps(state, ensure_ascii=False))
    return json.loads(out['result_json']), json.loads(out['state_json'])


def seeded():
    msg = m('k199', '信用隔夜在出 1.47%', 'sent')
    st = apply_events(msg, initial_state(msg), [{'event_type': 'noop'}])['state']
    msg2 = m('k205', '我整量', 'received', 1)
    return apply_events(msg2, st, [{'event_type': 'noop'}])['state']


class InheritedSourceTests(unittest.TestCase):
    def test_tenor_from_recent_context_is_accepted_with_source(self):
        st = seeded()
        r, s2 = model([{'event_type': 'open', 'fields': {'funding_direction': '出', 'tenor': '1D', 'amount_wan': 50000},
                        'field_sources': {'funding_direction': ['k211'], 'tenor': ['k211'], 'amount_wan': ['k211']}}],
                      m('k211', '来5E', 'received', 2), st)
        self.assertEqual(r['processing_status'], 'ok')
        inq = s2['inquiries'][0]
        self.assertEqual((inq['fields']['tenor'], inq['fields']['amount_wan']), ('1D', 50000))
        self.assertIn('k199', inq['field_sources']['tenor']['message_ids'])

    def test_ungrounded_carried_term_still_rejected(self):
        # 不在本句也不在可继承上文中的沿用型字段仍按逐字来源硬约束拒绝（保持既有守卫）
        st = seeded()
        r, s2 = model([{'event_type': 'open', 'fields': {'tenor': '14D', 'amount_wan': 50000, 'funding_direction': '借'},
                        'field_sources': {'tenor': ['k212'], 'amount_wan': ['k212'], 'funding_direction': ['k212']}}],
                      m('k212', '来5E', 'received', 2), st)
        self.assertEqual(r['processing_status'], 'needs_clarification')
        self.assertEqual(s2.get('inquiries', []), [])

    def test_later_different_tenor_makes_inheritance_ambiguous(self):
        st = seeded()
        msg = m('k207', '7天也在出 1.6%', 'sent', 1)
        st = apply_events(msg, st, [{'event_type': 'noop'}])['state']
        r, s2 = model([{'event_type': 'open', 'fields': {'tenor': '1D', 'amount_wan': 50000, 'funding_direction': '借'},
                        'field_sources': {'tenor': ['k214'], 'amount_wan': ['k214'], 'funding_direction': ['k214']}}],
                      m('k214', '来5E', 'received', 3), st)
        self.assertEqual(r['processing_status'], 'needs_clarification')

    def test_new_price_or_amount_still_requires_literal_source(self):
        st = seeded()
        r, s2 = model([{'event_type': 'open', 'fields': {'tenor': '1D', 'amount_wan': 50000, 'rate_pct': 1.46},
                        'field_sources': {'tenor': ['k213'], 'amount_wan': ['k213'], 'rate_pct': ['k213']}}],
                      m('k213', '来5E', 'received', 2), st)
        self.assertEqual(r['processing_status'], 'needs_clarification')
        self.assertEqual(s2.get('inquiries', []), [])


if __name__ == '__main__':
    unittest.main()
