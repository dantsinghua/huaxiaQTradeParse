"""挂起修改的目标落定（2026-12-12，通用规则）。

存在因 TARGET_AMBIGUOUS 挂起的待定修改时，后续消息点名唯一目标（“只改第一笔X”“改X那笔”“第一笔改，第二笔保持”），
由规则把挂起的修改落到被点名的目标：证据引用挂起修改的原消息，审计 source=target_resolution；
被点名“保持/不变”的候选解除阻塞。不依赖模型证据（模型给出不合规证据时同样生效）。
"""
from __future__ import annotations

import json
import unittest

from huaxia.context_engine import apply_events, initial_state
from huaxia.context_workflow import contextual_result, prepare_context

A, B = '青禾稳健19号', '澄江安盈7号'


def m(mid, text, direction='sent', minute=0):
    return dict(message_id=mid, raw_text=text, source_account_id='ours', conversation_id='money-target-resolution',
                sender_id='ours' if direction == 'sent' else 'peer', message_direction=direction,
                message_time=f'2026-11-25T10:{minute:02d}:00+08:00')


def step(msg, state, events=None):
    out = prepare_context(json.dumps(msg, ensure_ascii=False), json.dumps(state, ensure_ascii=False))
    if out.get('fast') == 'yes':
        return json.loads(out['result_json']), json.loads(out['state_json']), 'fast'
    res = contextual_result({'events': events or []}, json.dumps(msg, ensure_ascii=False), json.dumps(state, ensure_ascii=False))
    return json.loads(res['result_json']), json.loads(res['state_json']), 'model'


def held_state():
    m1 = m('m01', '第一笔青禾稳健19号出1D 6200万，1.47%。')
    st = apply_events(m1, initial_state(m1), [{'event_type': 'open', 'fields': {'our_account_raw': A, 'funding_direction': '出', 'tenor': '1D', 'amount_wan': 6200, 'rate_pct': 1.47}}])['state']
    m2 = m('m02', '第二笔澄江安盈7号出1D 9300万，1.48%。', minute=1)
    st = apply_events(m2, st, [{'event_type': 'open', 'fields': {'our_account_raw': B, 'funding_direction': '出', 'tenor': '1D', 'amount_wan': 9300, 'rate_pct': 1.48}}])['state']
    res, st, _ = step(m('m03', '其中有一笔价格改为1.46%，先别猜是哪笔。', 'received', 2), st)
    assert 'TARGET_AMBIGUOUS' in res['amendment_results'][0]['issues'], res['amendment_results']
    return st


def row(res, acc):
    return next(c for c in res['current_results'] if c['fields']['our_account_raw'] == acc)


class TargetResolutionTests(unittest.TestCase):
    def _assert_resolved(self, res, st):
        a, b = row(res, A), row(res, B)
        self.assertEqual((a['status'], a['fields']['rate_pct']), ('confirmed', 1.46))
        self.assertEqual((b['status'], b['fields']['rate_pct']), ('confirmed', 1.48))
        audit = [x for x in res['amendment_results'] if x.get('source') == 'target_resolution']
        self.assertEqual(len(audit), 1)
        self.assertEqual((audit[0]['processing_status'], audit[0]['resolved_message_id']), ('applied', 'm03'))
        inq = next(i for i in st['inquiries'] if i['fields']['our_account_raw'] == A)
        self.assertEqual(inq['field_sources']['rate_pct']['message_ids'][0], 'm03')
        self.assertEqual(st.get('blocked_inquiries') or {}, {})
        self.assertEqual(res['processing_status'], 'ok')

    def test_named_account_and_keep_clause(self):
        res, st, path = step(m('m04', '刚才只改第一笔青禾稳健19号，第二笔保持原价。', 'received', 3), held_state())
        self.assertEqual(path, 'fast')
        self._assert_resolved(res, st)

    def test_ordinal_only(self):
        res, st, _ = step(m('m04', '只改第一笔，第二笔不变。', 'received', 3), held_state())
        self._assert_resolved(res, st)

    def test_model_evidence_not_needed(self):
        # 模型给出不合规证据（引用了不存在的来源）也不影响规则落定
        st = held_state()
        iid = next(i['inquiry_id'] for i in st['inquiries'] if i['fields']['our_account_raw'] == A)
        res = contextual_result({'events': [{'event_type': 'update', 'target_id': iid, 'fields': {'rate_pct': 1.46}, 'field_sources': {'rate_pct': ['nope']}}]},
                                json.dumps(m('m04', '改青禾稳健19号那笔，第二笔保持不变', 'received', 3), ensure_ascii=False), json.dumps(st, ensure_ascii=False))
        self._assert_resolved(json.loads(res['result_json']), json.loads(res['state_json']))

    def test_without_pending_nothing_is_invented(self):
        m1 = m('m01', '第一笔青禾稳健19号出1D 6200万，1.47%。')
        st = apply_events(m1, initial_state(m1), [{'event_type': 'open', 'fields': {'our_account_raw': A, 'funding_direction': '出', 'tenor': '1D', 'amount_wan': 6200, 'rate_pct': 1.47}}])['state']
        res, st2, _ = step(m('m04', '只改第一笔青禾稳健19号', 'received', 3), st)
        self.assertEqual(st2['inquiries'][0]['fields']['rate_pct'], 1.47)


if __name__ == '__main__':
    unittest.main()
