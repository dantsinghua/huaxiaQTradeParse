"""针对 1138 跑批回归深挖出的 P0/P1 缺陷专项保护测试。

覆盖：
1. P0-1：宿主层现券 _prepare_dify_spot_wire 不截断 state['inquiries']/quotes/bond_anchors，
   且 _merge_restored_spot_state / _merge_restored_money_state 严禁复活超出引擎保留窗口的终态僵尸询价；
2. P0-2：spot_bond_context 询价创建落盘 business_date，_inquiry_on_message_day 对已淘汰 sources 的终态历史询价
   不回退成当日日期，避免跨日老单误判为当日；
3. P0-3：S6 保守回退门闩改用 not available（#745/#746 场景：即便同券存在已结案 filled 老单，
   当日唯一无券码 matched 焦点仍能正确完成年份笔误纠偏，后续 done 沿用原成交号绝不虚增第二笔假成交）；
4. P1：18182 跑批展示投影（display_projection.project_spot_display_records + tester_batch._workflow_records）
   补齐同条行情卡片+尾句定向给价（#154/#394/#435/#486/#494）与对手单边无本方参与续报（#426/#427）。
"""
from __future__ import annotations

import copy
import unittest

from huaxia.bond_parser.display_projection import (
    bind_directed_counter_offers,
    detect_market_update_inquiry_ids,
    project_spot_display_records,
)
from huaxia.msg_receiver_service import SessionEngineHub
from huaxia.spot_bond_context import _inquiry_on_message_day, process_spot_message


class TestP0HostSlimAndS6Fallback(unittest.TestCase):
    def test_prepare_dify_spot_wire_does_not_prune_or_resurrect_entities(self):
        inqs = [
            {'inquiry_id': f'si-a-{i:04d}', 'status': 'filled', 'fields': {'bond_code': f'09228{i:04d}'}}
            for i in range(1, 20)
        ]
        state = {'inquiries': inqs, 'quotes': [{'quote_id': f'sq-{i}'} for i in range(15)], 'bond_anchors': {}}
        hist = [{'message_id': f'm-{i}', 'raw_text': f't{i}'} for i in range(12)]
        msg = {'message_id': 'm-13', 'raw_text': 'done'}

        wire_state, wire_hist, pruned = SessionEngineHub._prepare_dify_spot_wire(msg, state, hist)
        self.assertIs(wire_state, state)
        self.assertIsNone(pruned)
        self.assertEqual(len(wire_hist), 8)

    def test_merge_restored_spot_state_caps_terminal_inquiries(self):
        old_term = [
            {'inquiry_id': f'si-old-{i:04d}', 'status': 'filled', 'fields': {'bond_code': f'09228{i:04d}'}}
            for i in range(1, 25)
        ]
        prev_state = {'inquiries': old_term}
        ret_state = {
            'inquiries': [
                {'inquiry_id': 'si-ret-0001', 'status': 'filled', 'fields': {'bond_code': '092290001'}},
                {'inquiry_id': 'si-ret-0002', 'status': 'matched', 'fields': {'bond_name': '21中国信达债01'}},
            ]
        }
        SessionEngineHub._merge_restored_spot_state(
            prev_state, ret_state, {'kept_inq_ids': {'si-ret-0001', 'si-ret-0002'}},
        )
        term_cnt = sum(1 for i in ret_state['inquiries'] if i['status'] not in ('inquiring', 'negotiating', 'matched'))
        self.assertLessEqual(term_cnt, 10)
        self.assertTrue(any(i['inquiry_id'] == 'si-ret-0002' for i in ret_state['inquiries']))
        self.assertFalse(any(i['inquiry_id'] == 'si-old-0001' for i in ret_state['inquiries']))

    def test_inquiry_on_message_day_does_not_treat_evicted_terminal_as_today(self):
        state = {'business_date': '2025-11-24', 'sources': {}}
        msg = {'message_id': 'm-today', 'message_time': '2025-11-24T15:20:00+08:00'}
        evicted_filled = {
            'inquiry_id': 'si-old-0011',
            'status': 'filled',
            'created_message_id': 'm-evicted-nov07',
        }
        self.assertFalse(_inquiry_on_message_day(state, evicted_filled, msg))
        stamped_old = {
            'inquiry_id': 'si-old-0012',
            'status': 'matched',
            'business_date': '2025-11-07',
            'created_message_id': 'm-evicted-nov07',
        }
        self.assertFalse(_inquiry_on_message_day(state, stamped_old, msg))
        today_active = {
            'inquiry_id': 'si-cur-0036',
            'status': 'matched',
            'business_date': '2025-11-24',
            'created_message_id': 'm-cur',
        }
        self.assertTrue(_inquiry_on_message_day(state, today_active, msg))

    def test_s6_fallback_succeeds_even_with_prior_filled_same_bond_and_done_does_not_duplicate(self):
        state = {}
        turns = [
            # 同日稍早已有 22中国信达债01 的已结案询价与成交
            ('m1', 'sent', '2025-11-24T10:00:00+08:00', '092280003.IB 22中国信达债01 1.88 bid 3000'),
            ('m2', 'received', '2025-11-24T10:01:00+08:00', '【国利】 1.25Y+NY 092280003.IB 22中国信达债01 1.88行权 3000 11.25+0 中邮人寿 出给 中国理财'),
            # 下午交易员手误把 22 打成 21（同 #740-#746）
            ('m3', 'sent', '2025-11-24T15:19:00+08:00', '?21中国信达债01 bid5000~~~~'),
            ('m4', 'received', '2025-11-24T15:19:10+08:00', '给'),
            ('m5', 'received', '2025-11-24T15:19:20+08:00', '我看看 1.85'),
            ('m6', 'received', '2025-11-24T15:19:30+08:00', '你看看'),
            ('m7', 'sent', '2025-11-24T15:20:00+08:00', '可以'),
            ('m8', 'received', '2025-11-24T15:20:10+08:00', '【国利】 1.25Y+NY 092280003.IB 22中国信达债01  1.85行权  5000  11.25+0 中邮人寿 出给 中国理财'),
            ('m9', 'received', '2025-11-24T15:20:20+08:00', 'done'),
        ]
        res_m8 = res_m9 = None
        for mid, d, ts, txt in turns:
            msg = {
                'message_id': mid,
                'conversation_id': 'conv-s6-745',
                'session_id': 'conv-s6-745',
                'message_direction': d,
                'sender_id': '交易员BB' if d == 'sent' else 'broker熊',
                'sender_name': '交易员BB' if d == 'sent' else 'broker熊',
                'our_trader_name': '交易员BB',
                'counterparty_name': 'broker熊',
                'message_time': ts,
                'raw_text': txt,
            }
            res = process_spot_message(msg, state)
            state = res['state']
            if mid == 'm8':
                res_m8 = res
            elif mid == 'm9':
                res_m9 = res

        # m8 必须成功通过 S6 绑定到 m3 创建的询价，而不是 inquiry_id=None
        self.assertEqual(len(res_m8['deal_results']), 1)
        d8 = res_m8['deal_results'][0]
        self.assertIsNotNone(d8.get('inquiry_id'))
        self.assertEqual(d8['fields'].get('bond_name'), '22中国信达债01')
        # m9 done 必须沿用 d8 原成交号，绝不能凭空新建第二笔 21中国信达债01 假成交
        self.assertEqual(len(state['deals']), 2)  # 仅上午 m2 与下午 m8 两笔真成交
        for d in res_m9.get('deal_results') or []:
            self.assertEqual(d.get('deal_id'), d8.get('deal_id'))
            self.assertEqual(d['fields'].get('bond_name'), '22中国信达债01')


class TestP1SpotDisplayProjection(unittest.TestCase):
    def test_directed_counter_offer_projects_counter_price_and_qty_to_ofr(self):
        # 复现 #154：行情卡片无盘口价量，尾句「2.27行权 5000 给你」落入询价 counter_*
        records = [{
            'intent': '询价',
            'code': '102501409.IB',
            'name': '25首创集MTN001',
            'side': 'bid',
            'own_price': None,
            'own_qty': None,
            'ofr': None,
            'ofr_qty': None,
            'counter_price': 2.27,
            'counter_qty': 5000.0,
            'counter_price_type': '收益率',
            'inq_id': 'si-1',
            'verified_inquiry': True,
        }]
        msg = {'message_id': 'm154', 'message_direction': 'received', 'raw_text': '25首创集MTN001\n\n2.27行权 5000 给你'}
        out = project_spot_display_records(records, msg, {'message_analysis': {'primary_intent': 'NEW_QUOTE'}}, {})
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0]['ofr'], 2.27)
        self.assertEqual(out[0]['ofr_qty'], 5000.0)
        self.assertEqual(out[0]['ofr_type'], '收益率')

    def test_unilateral_counter_market_update_projects_to_quote_intent(self):
        # 复现 #426/#427：纯对手单边续报，无本方参与
        records = [{
            'intent': '询价',
            'code': '242580041.IB',
            'name': '25光大银行永续债01',
            'side': 'bid',
            'own_price': None,
            'own_qty': None,
            'ofr': None,
            'ofr_qty': None,
            'counter_price': 2.41,
            'counter_qty': 8000.0,
            'counter_price_type': '收益率',
            'inq_id': 'si-426',
            'verified_inquiry': True,
        }]
        msg = {'message_id': 'm427', 'message_direction': 'received', 'raw_text': '一共 8k'}
        result = {
            'issues': [], 'quote_results': [], 'deal_results': [],
            'message_analysis': {'primary_intent': 'COUNTER_QUOTE', 'target_inquiry_ids': ['si-426']},
        }
        state = {
            'sources': {'m425': {'message_direction': 'received'}, 'm427': {'message_direction': 'received'}},
            'inquiries': [{
                'inquiry_id': 'si-426',
                'created_by_our': False,
                'source_message_ids': ['m425', 'm427'],
                'fields': {
                    'counter_market_quote_id': 'sq-425',
                    'counter_yield_pct': 2.41,
                    'counter_volume_wan': 8000.0,
                    'yield_pct': None,
                    'volume_wan': None,
                    'our_account_raw': None,
                },
            }],
        }
        self.assertEqual(detect_market_update_inquiry_ids(msg, result, state), {'si-426'})
        out = project_spot_display_records(records, msg, result, state)
        self.assertEqual(out[0]['intent'], '行情')
        self.assertIsNone(out[0]['side'])
        self.assertEqual(out[0]['ofr'], 2.41)
        self.assertEqual(out[0]['ofr_qty'], 8000.0)


if __name__ == '__main__':
    unittest.main()
