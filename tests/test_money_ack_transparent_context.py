"""资金侧应答语“透明消息”口径（docs/应答语语义口径.md 第 2 节第 2 条，2026-12-11）。

最近上文跳过两类透明消息：
- 请对方考虑上一条提议的话（你看看/你看下/看下呢/你考虑下/您看看），区别于“我看看/我问问/那你帮我谈谈”；
- 只有标的指称（资金侧：只有产品名/账户名/期限，无价量动作）的消息：应答语回溯到该标的最近一次有效提议，没有则按其他处理。
"""
from __future__ import annotations

import json
import unittest

from huaxia.context_engine import apply_events, initial_state
from huaxia.context_guards import cg_is_invitation, cg_is_ack, cg_strip_broker
from huaxia.context_workflow import contextual_result, prepare_context

ACC_A, ACC_B = '青禾2号', '青禾5号'


def m(mid, text, direction='sent', minute=0):
    return dict(message_id=mid, raw_text=text, source_account_id='ours', conversation_id='money-ack-transparent',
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


def ack_of(res):
    return (res.get('message_analysis') or {}).get('ack_resolution') or {}


class TransparentPredicateTests(unittest.TestCase):
    def test_invitation_vs_own_process(self):
        for text in ('你看看', '你看下', '看下呢', '你考虑下', '您看看', '你再看看吧~', '【国利】你看看'):
            with self.subTest(text=text):
                self.assertTrue(cg_is_invitation(text))
        for text in ('我看看', '我问问', '那你帮我谈谈', '稍等', '看看我', '你看看1.5行不行'):
            with self.subTest(text=text):
                self.assertFalse(cg_is_invitation(text))

    def test_ack_and_broker(self):
        self.assertTrue(cg_is_ack('信唐 1) 好的'))
        self.assertEqual(cg_strip_broker('【国利】47给你吧'), '47给你吧')
        self.assertFalse(cg_is_ack('可以2000'))


class TransparentContextTests(unittest.TestCase):
    def test_invitation_is_skipped_back_to_deal_intent(self):
        st = opened()
        _, st = step(m('d', '47给你吧', 'received', 2), st)
        _, st = step(m('inv', '你看看', 'received', 3), st)
        res, _ = step(m('ack', '好', 'sent', 4), st)
        self.assertEqual((ack_of(res).get('kind'), ack_of(res).get('effect'), ack_of(res).get('context_message_id')), ('deal_intent', 'deal_confirmed', 'd'))

    def test_own_process_words_are_content(self):
        st = opened()
        _, st = step(m('d', '47给你吧', 'received', 2), st)
        _, st = step(m('me', '我看看', 'sent', 3), st)
        res, _ = step(m('ack', '好', 'received', 4), st)
        self.assertEqual((ack_of(res).get('kind'), ack_of(res).get('effect')), ('other', 'none'))

    def test_target_only_points_back_to_that_targets_proposal(self):
        st = opened(two=True)
        # 甲的修改仍在复核（押品条件修改），之后插入其他内容，再单发“青禾2号”指定标的，应答语确认甲的修改
        res, st = step(m('mod', '青禾2号那笔押品改为利率债', 'received', 2), st)
        self.assertEqual(res['processing_status'], 'needs_clarification')
        _, st = step(m('chat', '今天资金面挺松', 'received', 3), st)
        _, st = step(m('tgt', '青禾2号', 'received', 4), st)
        res, st = step(m('ack', 'OK', 'sent', 5), st)
        a = ack_of(res)
        self.assertEqual((a.get('kind'), a.get('effect'), a.get('context_message_id')), ('modification', 'modification_applied', 'mod'))
        row = next(c for c in res['current_results'] if c['fields'].get('our_account_raw') == ACC_A)
        self.assertEqual(row['status'], 'confirmed')
        self.assertTrue(any(x.get('source') == 'ack_confirmation' and x.get('processing_status') == 'applied' for x in res['amendment_results']))

    def test_target_without_proposal_is_other(self):
        st = opened(two=True)
        # “47给你吧”的成交意向落在当前焦点（青禾5号）；随后只点名没有任何提议的青禾2号，应答语按其他处理
        _, st = step(m('d', '47给你吧', 'received', 2), st)
        _, st = step(m('tgt', '青禾2号', 'received', 3), st)
        res, _ = step(m('ack', '好', 'sent', 4), st)
        self.assertEqual((ack_of(res).get('kind'), ack_of(res).get('effect')), ('other', 'none'))
        # 点名有提议的青禾5号，应答语回溯到那条成交意向
        _, st2 = step(m('tgt2', '青禾5号', 'received', 5), st)
        res2, _ = step(m('ack2', '好', 'sent', 6), st2)
        self.assertEqual((ack_of(res2).get('kind'), ack_of(res2).get('context_message_id')), ('deal_intent', 'd'))


if __name__ == '__main__':
    unittest.main()
