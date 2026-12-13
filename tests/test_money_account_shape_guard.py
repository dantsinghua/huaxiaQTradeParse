"""G10 账户形态守卫（2026-12-12）：模型给出的本方/对手账户值必须像账户。

满足其一才保留：已在本会话确立的账户（询价/成交/主数据名单），或含产品/账户特征词（号/资管/理财/基金/信托/专户/计划/产品/宝/户…），
或“品牌+序号”形态（金穗9）；且不能是疑问句、应答语/语气词、纯方向/期限/品种词（信用的/利率债/隔夜/怎么发）。
不满足时只丢弃该字段（不丢整条事件），并记入 model_guard_actions。
"""
from __future__ import annotations

import json
import unittest

from huaxia.context_engine import apply_events, initial_state
from huaxia.context_guards import cg_account_shape_ok, cg_guard_events
from huaxia.context_workflow import contextual_result


def m(mid, text, direction='received', minute=0):
    return dict(message_id=mid, raw_text=text, source_account_id='ours', conversation_id='money-g10',
                sender_id='ours' if direction == 'sent' else 'peer', message_direction=direction,
                message_time=f'2026-11-25T10:{minute:02d}:00+08:00')


class AccountShapeTests(unittest.TestCase):
    def test_shape_predicate(self):
        for v in ('青禾稳健19号', '中信信托户', '添利宝', '金穗9', '甲产品', '外贸信托—3号', '某某资管计划'):
            with self.subTest(v=v):
                self.assertTrue(cg_account_shape_ok(v, {}))
        for v in ('信用的', '利率债', '嗯嗯 怎么发~', '怎么发', '好的', '隔夜', '7天', '存单', '非现金户', '借', '哪个户？'):
            with self.subTest(v=v):
                self.assertFalse(cg_account_shape_ok(v, {}))

    def test_known_account_without_marker_is_kept(self):
        state = {'inquiries': [{'inquiry_id': 'i1', 'status': 'draft', 'fields': {'counterparty_account_raw': '工银瑞信'}}]}
        self.assertTrue(cg_account_shape_ok('工银瑞信', state))

    def test_guard_drops_field_not_event(self):
        events = [{'event_type': 'update', 'target_id': 'i1', 'fields': {'our_account_raw': '信用的', 'amount_wan': 5000},
                   'field_sources': {'our_account_raw': ['x'], 'amount_wan': ['x']}}]
        state = {'inquiries': [{'inquiry_id': 'i1', 'status': 'draft', 'fields': {'funding_direction': '出'}}]}
        out, actions = cg_guard_events(events, m('x', '信用的 5000万'), state)
        self.assertEqual(out[0]['fields'], {'amount_wan': 5000})
        self.assertIn('G10_DROP_NON_ACCOUNT_SHAPE:our_account_raw', actions)

    def test_model_path_question_is_not_counterparty_account(self):
        msg = m('o', '青禾2号借7天3000万1.5%', 'sent')
        st = apply_events(msg, initial_state(msg), [{'event_type': 'open', 'fields': {'our_account_raw': '青禾2号', 'funding_direction': '借', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5}}])['state']
        iid = st['inquiries'][0]['inquiry_id']
        out = contextual_result({'events': [{'event_type': 'update', 'target_id': iid, 'fields': {'counterparty_account_raw': '嗯嗯 怎么发~'},
                                             'field_sources': {'counterparty_account_raw': ['q']}}]},
                                json.dumps(m('q', '嗯嗯 怎么发~', 'received', 1), ensure_ascii=False), json.dumps(st, ensure_ascii=False))
        res, st2 = json.loads(out['result_json']), json.loads(out['state_json'])
        self.assertIsNone(st2['inquiries'][0]['fields'].get('counterparty_account_raw'))
        self.assertIn('G10_DROP_NON_ACCOUNT_SHAPE:counterparty_account_raw', res['message_analysis'].get('model_guard_actions') or [])


if __name__ == '__main__':
    unittest.main()
