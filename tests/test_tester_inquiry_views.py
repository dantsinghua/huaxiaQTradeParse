"""合成询价投影，覆盖同轮并集、字段隔离及本地持久化。"""

import unittest
from copy import deepcopy

from huaxia.msg_receiver_service import build_money_ui_view, build_spot_ui_view
from huaxia.persistence import UnifiedRelationalStore, _extract_structured_inquiries


class TesterInquiryViewsTest(unittest.TestCase):
    def setUp(self):
        self.message = {'message_id': 'm2', 'message_direction': 'sent', 'send_time_ms': 1}

    def rows(self, domain, result, view):
        rows, _ = _extract_structured_inquiries(domain, 's', 'e', 2, self.message, view, result)
        return rows

    def test_spot_same_bond_distinct_ids_and_same_version_complement(self):
        first, second = 'si-' + '1' * 35 + 'a', 'si-' + '1' * 35 + 'b'
        result = {
            'message_analysis': {'target_inquiry_ids': [second]},
            'current_results': [
                {'inquiry_id': first, 'version': 2, 'status': 'inquiring',
                 'created_by_our': True, 'created_message_id': 'm2',
                 'fields': {'bond_code': '001', 'our_direction': 'bid', 'tenor_raw': '3Y',
                            'ofr_yield_pct': 1.3, 'our_account_raw': 'A', 'settlement_raw': 'T+0'}},
                {'inquiry_id': second, 'version': 3, 'status': 'negotiating',
                 'created_by_our': False, 'source_message_ids': ['m1', 'm2'],
                 'related_quote_ids': ['q2'],
                 'fields': {'bond_code': '001', 'our_direction': 'ofr', 'bid_yield_pct': 1.5,
                            'our_account_raw': 'B', 'bid_volume_wan': 12}},
            ],
            'final_results': [
                {'inquiry_id': second, 'version': '3', 'status': 'matched',
                 'fields': {'bid_yield_pct': 0, 'bid_volume_wan': None, 'settlement_raw': 'T+1'}},
                {'inquiry_id': 'si-3', 'version': 1, 'status': 'matched',
                 'updated_message_id': 'm2', 'fields': {'bond_code': '002'}},
            ],
            'state': {'inquiries': [{'inquiry_id': 'si-old'}]},
        }
        snapshot = deepcopy(result)
        view = build_spot_ui_view(self.message, result, 0)
        self.assertEqual(result, snapshot)
        self.assertEqual([x['inquiry_id'] for x in view['active_inquiries']], [first, second, 'si-3'])
        a, b, c = view['active_inquiries']
        self.assertEqual((a['role_label'], b['role_label']), ('我方', '对手方'))
        self.assertTrue(a['is_current_turn'])
        self.assertEqual((b['source_message_ids'], b['related_quote_ids']), (['m1', 'm2'], ['q2']))
        self.assertEqual((view['inquiry_id'], view['inquiry_status']), (second, 'matched'))
        self.assertEqual((b['status'], b['bid_yield_pct'], b['bid_volume_wan']), ('matched', 0, 12))
        self.assertEqual((b['our_account_raw'], b['settlement_raw']), ('B', 'T+1'))
        self.assertEqual((view['bid_yield_pct'], view['our_account_raw']), (0, 'B'))
        self.assertFalse(c['our_account_raw'])
        rows = self.rows('spot_bond', result, view)
        self.assertEqual([row['inquiry_id'] for row in rows], [first, second, 'si-3'])
        self.assertEqual((rows[0]['direction'], rows[0]['tenor'], rows[0]['rate_or_yield']), ('bid', '3Y', 1.3))
        self.assertEqual((rows[1]['our_account'], rows[1]['volume_or_amount_wan'], rows[1]['rate_or_yield']), ('B', 12, 0))
        self.assertEqual((rows[2]['bond_code'], rows[2]['our_account'], rows[2]['rate_or_yield']), ('002', '', None))

    def test_spot_newer_current_wins_and_never_restores_superseded_values(self):
        result = {
            'message_analysis': {'target_inquiry_ids': ['si-2']},
            'current_results': [None, {}, {'inquiry_id': ' '},
                                {'inquiry_id': 'si-2', 'version': '10', 'status': 'negotiating',
                                 'our_direction': 'ofr', 'bond_code': '007', 'ofr_volume_wan': 0}],
            'final_results': [{'inquiry_id': 'si-2', 'version': 9, 'status': 'filled',
                               'fields': {'bond_code': '001', 'our_account_raw': 'old'}},
                              {'inquiry_id': 'si-2', 'version': 'bad', 'status': 'filled'}],
        }
        view = build_spot_ui_view(self.message, result, 0)
        self.assertEqual((view['bond_code'], view['our_direction'], view['our_account_raw']), ('007', 'ofr', ''))
        self.assertEqual(len(view['active_inquiries']), 1)
        self.assertEqual(view['active_inquiries'][0]['version'], 10)
        row, = self.rows('spot_bond', result, view)
        self.assertEqual((row['version'], row['bond_code'], row['volume_or_amount_wan']), (10, '007', 0))

    def test_money_final_and_state_supplement_do_not_steal_default_focus(self):
        result = {
            'current_results': [{'inquiry_id': 'i-1', 'version': 2, 'created_message_id': 'm1',
                                 'fields': {'funding_direction': '借', 'tenor': '7D', 'our_account_raw': 'A'}}],
            'final_results': [{'inquiry_id': 'i-1', 'version': 2, 'status': 'confirmed',
                               'fields': {'amount_wan': 5, 'rate_pct': 0}},
                              {'inquiry_id': 'i-2', 'version': 4, 'updated_message_id': 'm2',
                               'funding_direction': '出', 'tenor': '1D', 'amount_wan': 11,
                               'settlement_speed': 'T+1', 'counterparty_account_raw': 'C',
                               'collateral_types': ['c1'], 'tenor_options': ['1D', '7D']}],
            'state': {'sources': {'m1': {'message_direction': 'received'}},
                      'inquiries': [{'inquiry_id': 'i-1', 'version': 1},
                                    {'inquiry_id': 'i-3', 'updated_message_id': 'm0'},
                                    {'inquiry_id': 'i-3', 'updated_message_id': 'm0'}]},
        }
        view = build_money_ui_view(self.message, result, 0)
        self.assertEqual((view['inquiry_id'], view['rate_pct'], view['inquiry_status']), ('i-1', 0, 'confirmed'))
        self.assertEqual([x['inquiry_id'] for x in view['money_inquiries']], ['i-1', 'i-2', 'i-3'])
        a, b, c = view['money_inquiries']
        self.assertEqual((a['role_label'], a['tenor'], a['amount_wan']), ('对手方', '7D', 5))
        self.assertEqual((b['our_account_raw'], b['counterparty_account_raw'], b['settlement_speed']), ('', 'C', 'T+1'))
        self.assertEqual((b['collateral_types'], b['tenor_options']), (['c1'], ['1D', '7D']))
        self.assertIn('逆回购', b['repo_direction_cn'])
        self.assertTrue(b['is_current_turn'])
        self.assertFalse(c['is_current_turn'])
        self.assertNotIn('i-3', [row['inquiry_id'] for row in self.rows('money_market', result, view)])

    def test_money_explicit_quote_target_and_untouched_history(self):
        result = {
            'message_analysis': {'target_quote_id': 'qi-2'},
            'current_results': [{'inquiry_id': 'i-1', 'version': 3, 'updated_message_id': 'm1'}],
            'final_results': [{'inquiry_id': 'i-2', 'business_quote_id': 'qi-2', 'version': 5,
                               'fields': {'tenor': '2D', 'rate_pct': 1.7}}],
        }
        view = build_money_ui_view(self.message, result, 0)
        self.assertEqual((view['inquiry_id'], view['tenor']), ('i-2', '2D'))
        self.assertEqual([x['is_current_turn'] for x in view['money_inquiries']], [False, True])
        del result['message_analysis']
        result['message_intents'] = ['CHAT']
        view = build_money_ui_view(self.message, result, 0)
        self.assertFalse(any(x['is_current_turn'] for x in view['money_inquiries']))

    def test_legacy_snapshot_and_nested_first_version_share_fields(self):
        result = {
            'message_analysis': {'target_inquiry_ids': ['si-1']},
            'current_results': [{'inquiry_id': 'si-1', 'our_direction': 'bid', 'our_account_raw': 'A',
                                 'bond_code': '007', 'volume_wan': 9}],
            'final_results': [{'inquiry_id': 'si-1', 'version': 1, 'status': 'matched',
                               'fields': {'bond_code': '', 'counter_yield_pct': 1.2, 'counter_volume_wan': 8}}],
        }
        view = build_spot_ui_view(self.message, result, 0)
        item, = view['active_inquiries']
        self.assertEqual((item['bond_code'], item['our_account_raw'], item['bid_volume_wan']), ('007', 'A', 9))
        self.assertEqual((item['ofr_yield_pct'], item['ofr_volume_wan']), (1.2, 8))
        row, = self.rows('spot_bond', result, view)
        self.assertEqual((row['bond_code'], row['our_account'], row['volume_or_amount_wan']), ('007', 'A', 9))

    def test_money_sources_stay_with_their_inquiry_on_idle_turns(self):
        item = {'inquiry_id': 'i-1', 'field_sources': {
            'rate_pct': {'message_ids': ['m0', 'm1'], 'quote_id': 'q1'},
            'tenor': {'message_ids': ['m1']},
        }}
        result = {'message_intents': ['CHAT'], 'current_results': [item],
                  'changes': [{'inquiry_id': 'i-1', 'event_type': 'noop'}]}
        view = build_money_ui_view(self.message, result, 0)
        row, = view['money_inquiries']
        self.assertEqual((row['source_message_ids'], row['related_quote_ids']), (['m0', 'm1'], ['q1']))
        self.assertFalse(row['is_current_turn'])
        self.assertFalse(self.rows('money_market', result, view))

    def test_spot_final_only_list_leaves_quote_focus_and_deals_intact(self):
        result = {
            'quote_results': [{'quote_id': 'q-1', 'fields': {'bond_code': '006'}}],
            'final_results': [{'inquiry_id': 'si-2', 'fields': {'bond_code': '002'}}],
        }
        view = build_spot_ui_view(self.message, result, 0)
        self.assertEqual((view['inquiry_id'], view['inquiry_status'], view['bond_code']), ('q-1', 'quote_only', '006'))
        self.assertEqual(view['active_inquiries'][0]['bond_code'], '002')
        self.assertFalse(view['is_deal'])

    def test_spot_sqlite_replay_preserves_old_message_and_separate_deal(self):
        store = UnifiedRelationalStore.from_sqlite()
        self.addCleanup(store.close)
        one = {'inquiry_id': 'si-1', 'updated_message_id': 'm1', 'version': 1,
               'fields': {'our_direction': 'bid', 'yield_pct': 1.3, 'volume_wan': 7}}
        two = {'inquiry_id': 'si-2', 'updated_message_id': 'm2', 'version': 2,
               'fields': {'our_direction': 'ofr', 'counter_yield_pct': 1.6, 'volume_wan': 8}}
        for turn in (1, 2, 2):
            message = dict(self.message, message_id=f'm{turn}')
            result = {'current_results': [one]}
            if turn == 2:
                result['final_results'] = [two, two]
                result['deal_results'] = [{'deal_id': 'sd-2', 'inquiry_id': 'si-2'}]
            view = build_spot_ui_view(message, result, 0)
            store.record_turn_and_outbox(
                domain='spot_bond', session_id='s', session_epoch='e', our_party='a', counterparty='b',
                total_turns=turn, turn_no=turn, state={}, history=[], states_by_date={}, histories_by_date={},
                created_at='2026-01-01', updated_at='2026-01-01', execution_engine='local',
                message=message, ui_view=view, engine_result=result,
            )
        rows = {r['inquiry_id']: r for r in store.query_inquiries(session_id='s')['items']}
        self.assertEqual(set(rows), {'si-1', 'si-2', 'sd-2'})
        self.assertEqual((rows['si-1']['last_message_id'], rows['si-1']['rate_or_yield']), ('m1', 1.3))
        self.assertEqual((rows['si-2']['rate_or_yield'], rows['si-2']['volume_or_amount_wan']), (1.6, 8))
        self.assertFalse(rows['si-2']['is_deal'])
        self.assertTrue(rows['sd-2']['is_deal'])
