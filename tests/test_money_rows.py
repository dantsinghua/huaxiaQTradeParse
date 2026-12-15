"""资金展示投影的合成验收。所有输入独立构造，不读取业务语料。"""
from copy import deepcopy
import unittest

from huaxia.money_fields import MONEY_KEYS
from huaxia.repo_parser.money_rows import project_money_rows


class _Bonds:
    """只返回本测试约定的分列券码及市场。"""

    def __init__(self, *hits):
        self.hits = hits
        self.queries = []

    def fuzzy_match(self, req):
        self.queries.append(req['text'])
        return {'matches': list(self.hits)}


class MoneyRowTests(unittest.TestCase):
    def setUp(self):
        self.sent = {'message_id': 'm2', 'message_direction': 'sent'}
        self.received = {'message_id': 'm2', 'message_direction': 'received'}
        self.bond = {'entity_type': 'bond', 'code': '2120072', 'market': 'IB',
                     'short_name': '合成券01', 'match_status': 'matched'}

    def test_quote_ownership_and_our_funding_direction(self):
        records = [
            {'quote_id': 'q1', 'fields': {'funding_direction': '借', 'tenor': '7D',
                                          'rate_pct': 1.615, 'amount_wan': 3000}},
            {'quote_id': 'q2', 'fields': {'funding_direction': '出', 'tenor': '14D',
                                          'rate_pct': 0, 'amount_wan': 0}},
        ]
        raw = {'quote_results': records}
        old = deepcopy(raw)
        a, b = project_money_rows(self.received, raw)
        self.assertEqual(tuple(a), MONEY_KEYS[5:])
        self.assertEqual((a['intent'], a['our_direction'], a['repo_direction'], a['tenor']),
                         ('询价', '借', '正回购', '7D'))
        self.assertEqual((a['counter_rate'], a['counter_amount']), (1.615, 3000))
        self.assertFalse(a['our_rate'])
        self.assertEqual((b['our_direction'], b['repo_direction']), ('出', '逆回购'))
        self.assertEqual((b['counter_rate'], b['counter_amount']), (0, 0))
        self.assertEqual(raw, old)

    def test_only_touched_inquiry_and_independent_owners_of_rate_and_amount(self):
        inq = {'inquiry_id': 'a', 'updated_message_id': 'm2',
               'fields': {'tenor': '7D', 'funding_direction': '借', 'rate_pct': 1.23, 'amount_wan': 1400,
                          'our_account_raw': '产品甲', 'counterparty_account_raw': '产品乙',
                          'collateral_types': ['利率债'], 'rating_requirement_raw': 'AAA'},
               'field_sources': {'amount_wan': {'message_ids': ['m2']},
                                 'rate_pct': {'kind': 'matched_quote', 'message_ids': ['m1']}}}
        older = {'inquiry_id': 'b', 'updated_message_id': 'm1', 'fields': {'rate_pct': 2.6}}
        result = {'current_results': [older, inq], 'final_results': [inq],
                  'state': {'sources': {'m1': {'message_direction': 'received'}}, 'inquiries': [older, inq]}}
        original = deepcopy(result)
        row, = project_money_rows(self.sent, result)
        self.assertEqual(row['intent'], '询价')
        self.assertEqual((row['our_amount'], row['counter_rate']), (1400, 1.23))
        self.assertIsNone(row['our_rate'])
        self.assertIsNone(row['counter_amount'])
        self.assertEqual((row['our_account'], row['counter_account']), ('产品甲', '产品乙'))
        self.assertIn('利率债', row['collateral'])
        self.assertIn('AAA', row['collateral'])
        self.assertEqual(result, original)

    def test_reprice_same_inquiry_preserves_other_party_only_from_explicit_source(self):
        first = {'message_id': 'm1', 'fields': {'rate_pct': 1.52, 'amount_wan': 300},
                 'field_sources': {'rate_pct': {'message_ids': ['m1']}, 'amount_wan': {'message_ids': ['m1']}}}
        current = {'inquiry_id': 'i2', 'updated_message_id': 'm2', 'history': [first],
                   'fields': {'rate_pct': 1.53, 'amount_wan': 300},
                   'field_sources': {'rate_pct': {'message_ids': ['m2']}, 'amount_wan': {'message_ids': ['m1']}}}
        row, = project_money_rows(self.received, {'current_results': [current],
                                                 'state': {'sources': {'m1': {'message_direction': 'sent'}}}})
        self.assertEqual((row['our_rate'], row['counter_rate'], row['our_amount']), (1.52, 1.53, 300))
        self.assertIsNone(row['counter_amount'])

    def test_deal_suppresses_same_inquiry_not_other_touched_inquiries(self):
        raw = {'funding_direction': '出', 'rate_pct': 1.66, 'amount_wan': 2000, 'settlement_speed': 'T+1'}
        deal = {'deal_id': 'd1', 'inquiry_id': 'i1', 'fields': raw}
        inqs = [{'inquiry_id': key, 'updated_message_id': 'm2', 'fields': raw} for key in ('i1', 'i2')]
        rows = project_money_rows(self.sent, {'deal_results': [deal], 'current_results': inqs})
        self.assertCountEqual([r['intent'] for r in rows], ['成交', '询价'])
        deal = next(r for r in rows if r['intent'] == '成交')
        self.assertEqual((deal['deal_rate'], deal['deal_amount'], deal['settle']), (1.66, 2000, 'T+1'))
        self.assertIsNone(deal['our_rate'])
        self.assertIsNone(deal['counter_rate'])
        self.assertIsNone(deal['our_amount'])
        self.assertIsNone(deal['counter_amount'])

    def test_unrelated_message_does_not_publish_old_business(self):
        old = {'state': {'deals': [{'deal_id': 'd', 'updated_message_id': 'm1'}]},
               'current_results': [{'inquiry_id': 'i', 'created_message_id': 'm1'}],
               'collateral_results': [{'source_message_id': 'm1', 'bond_items': [{'bond_code': '2120072'}]}]}
        self.assertEqual(project_money_rows(self.sent, old), [])
        for a in ('security_blocked', 'duplicate'):
            self.assertEqual(project_money_rows(self.sent, {'processing_status': a, 'quote_results': [{}]}), [])

    def test_bound_bonds_keep_per_bond_verdict_and_zero_discount(self):
        q = _Bonds()
        lookup = {'2120072': self.bond,
                  '合成券02': {**self.bond, 'short_name': '合成券02', 'code': '003040', 'market': 'sz'}}
        raw = {'collateral_results': [{
            'source_message_id': 'm2', 'kind': 'COLLATERAL_RESULT', 'bond_items': [
                {'bond_code': '2120072', 'eligibility': '合格', 'discount_ratio': .9337, 'face_amount_wan': 9000},
                {'bond_name_raw': '合成券02', 'eligibility': False, 'discount_ratio': 0}]}]}
        orig = deepcopy((lookup, raw))
        a, b = project_money_rows(self.received, raw, es_resolved={'bond_lookup': lookup}, fuzzy_service=q)
        self.assertEqual((a['intent'], a['bond_code'], a['bond_name'], a['eligible'], a['discount']),
                         ('验券', '2120072.IB', '合成券01', '通过', 93.37))
        self.assertEqual((b['bond_code'], b['bond_name'], b['eligible'], b['discount']),
                         ('003040.SZ', '合成券02', '不通过', 0))
        self.assertIsNone(a['our_amount'])
        self.assertIsNone(a['counter_amount'])
        self.assertEqual(q.queries, [])
        self.assertEqual((lookup, raw), orig)

    def test_name_and_number_both_use_fuzzy_lookup_if_no_resolution_snapshot(self):
        service = _Bonds(self.bond)
        result = {'collateral_results': [{'kind': 'BOND_LIST', 'bond_items': [
            {'bond_name_raw': '合成券01'}, {'bond_code': '2120072'}, {'bond_code': '2120072'}]}]}
        rows = project_money_rows(self.sent, result, fuzzy_service=service)
        self.assertEqual([(r['intent'], r['bond_code'], r['bond_name']) for r in rows],
                         [('对券', '2120072.IB', '合成券01')] * 3)
        self.assertEqual(service.queries.count('2120072'), 1)
        self.assertEqual(service.queries.count('合成券01'), 1)
        self.assertFalse(rows[0]['eligible'])

    def test_no_market_guess_and_no_second_search_after_authoritative_miss(self):
        result = {'collateral_results': [{'kind': 'BOND_LIST', 'bond_items': [
            {'bond_code': '2120072.SH'}, {'bond_code': '000777'},
            {'bond_name_raw': '未知券'}, {'bond_code': '2120072', 'market': '.IB'}]}]}
        q = _Bonds(self.bond)
        rows = project_money_rows(self.sent, result, es_resolved={
            'bond_lookup': {'2120072': {**self.bond, 'code': '2120072.IB'},
                            '未知券': {**self.bond, 'match_status': 'ambiguous'}}
        }, fuzzy_service=q)
        self.assertFalse(rows[0]['bond_name'])
        self.assertEqual(rows[0]['bond_code'], '2120072.SH')
        self.assertEqual(rows[1]['bond_code'], '000777')
        self.assertFalse(rows[2]['bond_code'])
        self.assertEqual(rows[3]['bond_code'], '2120072.IB')
        self.assertEqual(q.queries, [])

    def test_only_current_reply_bonds_not_all_prior_list(self):
        current = {'bond_code': '100100', 'discount_raw': '打折-10'}
        merged = {'kind': 'COLLATERAL_RESULT', 'record_id': 'p', 'source_message_ids': ['m1', 'm2'],
                  'bond_items': [{'bond_code': '100101'}, current]}
        result = {'collateral_results': [merged],
                  'message_items': [{'kind': 'COLLATERAL_RESULT', 'bond_items': [current]}]}
        row, = project_money_rows(self.received, result)
        self.assertEqual((row['intent'], row['bond_code'], row['discount']), ('验券', '100100', 90))
        self.assertFalse(row['eligible'])

    def test_lender_and_borrower_need_proven_direction(self):
        result = {'collateral_results': [{'funding_direction': '出', 'kind': 'BOND_LIST',
                                          'borrower_account_raw': '借户', 'lender_account_raw': '出户',
                                          'bond_items': [{'bond_code': '900900'}]}]}
        row, = project_money_rows(self.sent, result)
        self.assertEqual((row['our_account'], row['counter_account']), ('出户', '借户'))
        self.assertEqual((row['our_direction'], row['repo_direction']), ('出', '逆回购'))
        del result['collateral_results'][0]['funding_direction']
        row, = project_money_rows(self.sent, result)
        self.assertFalse(row['our_account'])
        self.assertFalse(row['counter_account'])


    def test_adjusting_account_does_not_transfer_prior_ungrounded_prices(self):
        inq = {'inquiry_id': 'a', 'created_message_id': 'm1', 'updated_message_id': 'm2',
               'fields': {'our_account_raw': '新户', 'rate_pct': 1.67, 'amount_wan': 2200},
               'field_sources': {'our_account_raw': {'message_ids': ['m2']}}}
        row, = project_money_rows(self.received, {'current_results': [inq]})
        self.assertEqual(row['our_account'], '新户')
        self.assertIsNone(row['counter_rate'])
        self.assertIsNone(row['counter_amount'])

    def test_changed_tenor_does_not_carry_over_prior_terms(self):
        first = {'fields': {'rate_pct': 1.66, 'tenor': '1D'},
                 'field_sources': {'rate_pct': {'message_ids': ['m1']}}}
        inq = {'inquiry_id': 'i', 'updated_message_id': 'm2', 'history': [first],
               'fields': {'tenor': '7D', 'rate_pct': 1.7},
               'field_sources': {'rate_pct': {'message_ids': ['m2']}}}
        row, = project_money_rows(self.sent, {'current_results': [inq],
                                              'state': {'sources': {'m1': {'message_direction': 'received'}}}})
        self.assertIsNone(row['counter_rate'])
        self.assertEqual(row['our_rate'], 1.7)

    def test_explicitly_withdrawn_deal_never_creates_a_new_trade_value(self):
        deal = {'deal_id': 'd', 'inquiry_id': 'i', 'status': 'withdrawn',
                'fields': {'rate_pct': 1.2, 'amount_wan': 3200}}
        row, = project_money_rows(self.sent, {'deal_results': [deal]})
        self.assertEqual(row['intent'], '成交')
        self.assertIn('撤销', row['_risk'])
        self.assertIsNone(row['deal_amount'])
        self.assertIsNone(row['deal_rate'])

    def test_revoked_prior_deal_not_repeated_on_a_new_turn(self):
        deal = {'deal_id': 'd', 'source_message_id': 'm0', 'updated_message_id': 'm1',
                'status': 'withdrawn', 'fields': {'rate_pct': 1.2, 'amount_wan': 3200}}
        self.assertEqual(project_money_rows(self.sent, {'state': {'deals': [deal]}}), [])

    def test_multimarket_bond_preserves_shared_priority_and_risk(self):
        q = _Bonds({**self.bond, 'market': 'SH', 'score': 0.99}, {**self.bond, 'score': 0.85})
        data = {'collateral_results': [{'kind': 'BOND_LIST', 'bond_items': [{'bond_code': '2120072'}]}]}
        row, = project_money_rows(self.sent, data, fuzzy_service=q)
        self.assertEqual(row['bond_code'], '2120072.IB')
        self.assertTrue(row.get('_risk'))

    def test_override_only_unknown_not_previous_collateral_context(self):
        rows = [{'source_message_id': 'm2', 'record_id': 'record-a', 'tenor': '1D',
                 'kind': 'COLLATERAL_RESULT', 'bond_items': [{'bond_code': '101010'}]},
                {'source_message_id': 'm2', 'record_id': 'record-b', 'tenor': '7D',
                 'kind': 'COLLATERAL_RESULT', 'bond_items': [{'bond_code': '202020'}]}]
        items = [{'kind': 'COLLATERAL_RESULT', 'bond_items': [{'bond_code': '202020', 'eligibility': '合格'}]},
                 {'kind': 'COLLATERAL_RESULT', 'bond_items': [{'bond_code': '101010', 'eligibility': '不合格'}]}]
        a, b = project_money_rows(self.sent, {'collateral_results': rows, 'message_items': items})
        self.assertEqual((a['bond_code'], a['tenor'], a['eligible']), ('202020', '7D', '通过'))
        self.assertEqual((b['bond_code'], b['tenor'], b['eligible']), ('101010', '1D', '不通过'))

    def test_mixed_eligibility_and_discounts_do_not_bleed_into_neighbours(self):
        bonds = [{'bond_code': '100100', 'discount_raw': '9折'}, {'bond_code': '100101', 'eligibility': None},
                 {'bond_code': '100102', 'discount_raw': '92.45%'}, {'bond_code': '100103', 'discount_raw': '0%'}]
        rows = project_money_rows(self.sent, {'collateral_results': [{'kind': 'BOND_LIST', 'bond_items': bonds}]})
        self.assertEqual([r['discount'] for r in rows], [90, None, 92.45, 0])
        self.assertEqual([r['intent'] for r in rows], ['验券', '对券', '验券', '验券'])
        self.assertTrue(all(not r['eligible'] for r in rows))

    def test_stored_business_only_snapshot_still_preserves_rate_side(self):
        saved = {'intent_category': '行情', 'our_direction': '出', 'repo_direction': '逆回购',
                 'tenor': '7D', 'counter_amount_wan': 2000, 'counter_rate_pct': 1.91}
        row, = project_money_rows(self.received, {}, business_rows=[saved])
        self.assertEqual((row['intent'], row['counter_rate'], row['counter_amount']), ('询价', 1.91, 2000))
        self.assertIsNone(row['our_rate'])

    def test_existing_bond_not_rendered_again_from_old_snapshot(self):
        result = {'collateral_results': [
            {'source_message_ids': ['m1'], 'kind': 'COLLATERAL_RESULT', 'bond_items': [{'bond_code': '123123'}]},
            {'source_message_ids': ['m1', 'm2'], 'kind': 'COLLATERAL_RESULT',
             'bond_items': [{'bond_code': '234234', 'eligibility': '合格'}]},
        ]}
        row, = project_money_rows(self.received, result)
        self.assertEqual((row['bond_code'], row['eligible']), ('234234', '通过'))


    def test_stored_rows_do_not_reintroduce_duplicate_deal_and_inquiry_values(self):
        echoed = {'our_rate_pct': 1.66, 'counter_rate_pct': 1.66,
                  'our_amount_wan': 5000, 'counter_amount_wan': 5000}
        stored = [
            {**echoed, 'intent_category': '成交', 'inquiry_id': 'first', 'deal_id': 'd',
             'deal_rate_pct': 1.66, 'deal_amount_wan': 5000},
            {**echoed, 'intent_category': '询价', 'inquiry_id': 'first'},
            {**echoed, 'intent_category': '询价', 'inquiry_id': 'another'},
        ]
        deal, inq = project_money_rows(self.received, {}, business_rows=stored)
        self.assertEqual((deal['intent'], inq['intent']), ('成交', '询价'))
        self.assertEqual((deal['deal_rate'], deal['deal_amount']), (1.66, 5000))
        for item in [deal, inq]:
            self.assertIsNone(item['our_rate'])
            self.assertIsNone(item['counter_rate'])
            self.assertIsNone(item['our_amount'])
            self.assertIsNone(item['counter_amount'])

    def test_same_inquiry_references_earlier_quote_side_not_current_sender(self):
        state = {'quotes': [{'quote_id': 'q-1', 'message_direction': 'received'}]}
        inquiry = {'inquiry_id': 'i', 'created_message_id': 'm2',
                   'fields': {'rate_pct': 1.75, 'amount_wan': 2000},
                   'field_sources': {'rate_pct': {'kind': 'matched_quote', 'quote_id': 'q-1'}}}
        row, = project_money_rows(self.sent, {'state': state, 'current_results': [inquiry]})
        self.assertEqual((row['counter_rate'], row['our_amount']), (1.75, 2000))
        self.assertIsNone(row['our_rate'])
        self.assertIsNone(row['counter_amount'])

    def test_bond_identity_report_follows_the_source_bond_when_replied_out_of_order(self):
        reply = {'kind': 'COLLATERAL_RESULT', 'bond_items': [{'bond_code': '202020', 'eligibility': False}]}
        data = {'collateral_results': [{'record_id': 'r', 'source_message_id': 'm2',
                                         'bond_items': [{'bond_code': '101010'}, {'bond_code': '202020'}]}],
                'message_items': [reply]}
        flags = [{'source': 'bond_identity', 'target_ref': 'r#1', 'reason': '第一只券需核对'},
                 {'source': 'bond_identity', 'target_ref': 'r#2', 'reason': '第二只券需核对'}]
        row, = project_money_rows(self.sent, data, es_resolved={'risk_flags': flags})
        self.assertEqual(row['_risk'], '第二只券需核对')
        self.assertEqual(row['eligible'], '不通过')
