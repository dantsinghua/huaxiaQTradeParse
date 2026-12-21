"""合成的双边单据与成交更正，覆盖在同一编号上复核的状态、业务视图及 MQ 投影。"""

import copy
import unittest

from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.bond_parser.quebee import build_quebee_mq_messages, enrich_spot_result_with_quebee_fields
from huaxia.spot_bond_context import process_spot_message
from huaxia.spot_bond_workflow import _apply_spot_canonical_enrichment


TICKET = '0611+0 963128.IB 26青云01 2.18行权 3000 净价99.561 星耀证券 to 华夏合盈66号'
SECOND = '0611+0 963129.IB 26青云02 2.31 3000 星耀证券 to 星辰财享39号'
ROBOT = '债券代码:963128.IB 债券名称:26青云01 金额:3000 价格:2.18 交易方向:bid DONE'
NEW_NAME = '星辰信托盈安17号'


def _turn(state, text, **kwargs):
    seq = int(state.get('turn_seq', 0)) + 1
    msg = {
        'conversation_id': 'synthetic-ticket',
        'message_id': f'm-{seq}',
        'message_direction': 'received',
        'message_time': f'2026-06-11 10:{seq:02d}:00',
        'counterparty_institution': '星耀证券',
        'counterparty_name': '交易员乙',
        'our_institution': '华夏理财',
        'raw_text': text,
        **kwargs,
    }
    return process_spot_message(msg, state), msg


def _wire(result, message):
    canonical = _apply_spot_canonical_enrichment(result, message)
    enriched = enrich_spot_result_with_quebee_fields(canonical, message=message)
    mq = build_quebee_mq_messages(enriched, message=message, session_id='synthetic-ticket')
    return [item['payload']['data'] for item in mq if item['payload'].get('eventType') == 'deal_details']


class TicketStateTest(unittest.TestCase):
    def _open_bilateral_inquiry(self, sizes='--/3000'):
        opening, _ = _turn({}, '963128.IB 26青云01 5000万', message_direction='sent', sender_id='own')
        quoted, _ = _turn(opening['state'], '963128.IB 26青云01 2.25/2.18 ' + sizes, sender_id='peer')
        state = quoted['state']
        self.assertEqual(len(state['inquiries']), 1)
        self.assertEqual(len(state['quotes']), 1)
        f = state['inquiries'][0]['fields']
        self.assertEqual(f.get('our_direction'), 'bid')
        self.assertEqual(f.get('our_direction_source'), 'default_bid')
        self.assertIsNone(f.get('counter_yield_pct'))
        self.assertIsNone(f.get('counter_volume_wan'))
        return state

    def test_explicit_counter_offer_selects_one_book_leg_and_later_quantity(self):
        book = self._open_bilateral_inquiry()
        ident = book['inquiries'][0]['inquiry_id']
        first, _ = _turn(book, '2.18出', sender_id='peer')
        later, _ = _turn(first['state'], '给你1800万', sender_id='peer')
        for result, amount in ((first, 3000), (later, 1800)):
            inquiry, = result['state']['inquiries']
            f = inquiry['fields']
            self.assertEqual(inquiry['inquiry_id'], ident)
            self.assertEqual(f['our_direction'], 'bid')
            self.assertEqual((f['counter_yield_pct'], f['counter_volume_wan']), (2.18, amount))
            self.assertEqual((f.get('yield_pct'), f['volume_wan']), (None, 5000))
            self.assertEqual(result['state']['quotes'], book['quotes'])
            self.assertFalse(result['deal_results'])

    def test_opposite_leg_never_supplies_size(self):
        for text, direction, expected in (('2.25收', 'ofr', 4200), ('2.18出', 'bid', 3000)):
            before = self._open_bilateral_inquiry('4200/3000')
            result, _ = _turn(before, text, sender_id='peer')
            f = result['state']['inquiries'][0]['fields']
            self.assertEqual((f['our_direction'], f['counter_volume_wan']), (direction, expected))
        before = self._open_bilateral_inquiry('4200/--')
        result, _ = _turn(before, '2.18出', sender_id='peer')
        self.assertIsNone(result['state']['inquiries'][0]['fields'].get('counter_volume_wan'))

    def test_focus_alone_cannot_supply_a_book_size(self):
        before = self._open_bilateral_inquiry('4200/3000')
        # 明确的对手 BID 取反向，其他分支保持买入。方向明确也不能借用未匹配的盘口量。
        for text, expected_side in (
            ('2.18', 'bid'),
            ('2.25出', 'bid'),
            ('2.19出', 'bid'),
            ('2.18收', 'ofr'),
            ('2.18出吗？', 'bid'),
            ('如果能出2.18', 'bid'),
            ('2.18出 先挂', 'bid'),
        ):
            with self.subTest():
                result, _ = _turn(before, text, sender_id='peer')
                f = result['state']['inquiries'][0]['fields']
                self.assertIsNone(f.get('counter_volume_wan'))
                self.assertEqual(f.get('our_direction'), expected_side)

    def test_book_quantity_requires_a_unique_live_quote_from_the_same_party(self):
        for scenario in ('unlinked', 'superseded', 'sender', 'market', 'other_bond', 'ambiguous', 'stale'):
            with self.subTest(scenario=scenario):
                before = self._open_bilateral_inquiry()
                inq = before['inquiries'][0]
                q = before['quotes'][0]
                if scenario == 'unlinked':
                    inq['related_quote_ids'] = []
                elif scenario == 'superseded':
                    q['status'] = 'superseded'
                elif scenario == 'sender':
                    q['sender_id'] = 'other'
                elif scenario == 'market':
                    q['fields']['market'] = 'SH'
                elif scenario == 'other_bond':
                    q['fields']['bond_code'] = '963129'
                elif scenario == 'ambiguous':
                    copy_q = copy.deepcopy(q)
                    copy_q['quote_id'] += '-second'
                    before['quotes'].append(copy_q)
                    inq['related_quote_ids'].append(copy_q['quote_id'])
                elif scenario == 'stale':
                    before['sources'][q['source_message_id']]['message_time'] = '2026-06-10 15:00:00'
                result, _ = _turn(before, '2.18出', sender_id='peer')
                self.assertIsNone(result['state']['inquiries'][0]['fields'].get('counter_volume_wan'))

    def test_unnamed_rate_only_selects_the_focus_when_the_same_side_price_is_unique(self):
        for other_price, expected in (('2.18', None), ('2.16', 1200)):
            state = self._open_bilateral_inquiry()
            other, _ = _turn(state, '963129.IB 26青云02 2000万', message_direction='sent', sender_id='own')
            both, _ = _turn(other['state'], f'963129.IB 26青云02 2.27/{other_price} --/1200', sender_id='peer')
            self.assertEqual(len(both['state']['inquiries']), 2)
            result, _ = _turn(both['state'], other_price + '出', sender_id='peer')
            first, second = result['state']['inquiries']
            self.assertIsNone(first['fields'].get('counter_volume_wan'))
            self.assertEqual(second['fields'].get('counter_volume_wan'), expected)

    def test_gvn_accepts_our_only_complete_bid_as_an_oral_trade(self):
        for confirmation in ('GVN', 'given'):
            with self.subTest():
                initial, _ = _turn({}, '963128.IB 26青云01 2.18 bid 3000', message_direction='sent', sender_id='own')
                result, msg = _turn(initial['state'], confirmation, sender_id='other')
                inquiry = result['state']['inquiries'][0]
                self.assertEqual(inquiry['status'], 'matched')
                self.assertTrue(inquiry['deal_locked'])
                self.assertFalse(inquiry['fields'].get('filled_volume_wan'))
                self.assertEqual(len(result['deal_results']), 1)
                oral = result['deal_results'][0]
                self.assertEqual(oral['confirmation_stage'], 'oral_done')
                self.assertEqual(oral['inquiry_id'], inquiry['inquiry_id'])
                self.assertEqual((oral['fields']['yield_pct'], oral['fields']['volume_wan']), (2.18, 3000))
                self.assertEqual(len(_wire(result, msg)), 1)
                followup, _ = _turn(result['state'], TICKET, sender_id='other')
                self.assertEqual(len(followup['state']['deals']), 1)
                self.assertEqual(followup['state']['deals'][0]['deal_id'], oral['deal_id'])
                self.assertEqual(followup['state']['inquiries'][0]['fields']['filled_volume_wan'], 3000)

    def test_plain_hit_and_incomplete_or_ambiguous_bids_do_not_create_oral_trade(self):
        bid = '963128.IB 26青云01 2.18 bid 3000'
        for opening, closing in (
            (bid, '点吧'), (bid, '给你'), (bid, '出给你'), (bid, '卖给你'), (bid, '好'),
            (bid, 'GVN?'), (bid, '如果可以就GVN'), (bid.replace('bid', 'ofr'), 'GVN'),
            (bid.replace('3000', ''), 'GVN'), (bid + ' 问问', 'GVN'),
            (bid + '\n963129.IB 26青云02 2.22 bid 3000', 'GVN'),
        ):
            with self.subTest():
                first, _ = _turn({}, opening, message_direction='sent', sender_id='own')
                result, _ = _turn(first['state'], closing, sender_id='other')
                self.assertFalse(result['deal_results'])
                if closing in ('点吧', '给你', '出给你', '卖给你'):
                    self.assertEqual(result['state']['inquiries'][0]['status'], 'matched')
                    self.assertFalse(result['state']['inquiries'][0].get('deal_locked'))

    def test_cash_bid_must_be_accepted_by_the_other_party(self):
        for kind, key in (('净价', 'net_price'), ('全价', 'full_price')):
            with self.subTest(kind=kind):
                offer, _ = _turn({}, f'963128.IB 26青云01 {kind}99.25 3000 bid', message_direction='sent', sender_id='own')
                accepted, _ = _turn(offer['state'], 'GVN', sender_id='other')
                self.assertEqual(accepted['deal_results'][0]['fields'][key], 99.25)
                self.assertEqual(accepted['state']['inquiries'][0]['fields']['counter_' + key], 99.25)
                repeated, _ = _turn(accepted['state'], 'GVN', sender_id='other')
                self.assertFalse(repeated['deal_results'])
                own, _ = _turn(offer['state'], 'GVN', sender_id='own')
                self.assertFalse(own['deal_results'])
                late, _ = _turn(offer['state'], 'GVN', sender_id='other', message_time='2026-06-12 10:05:00')
                self.assertFalse(late['deal_results'])

    def test_gvn_does_not_depend_on_optional_metadata(self):
        missing = {'counterparty_institution': None, 'counterparty_name': None}
        offer, _ = _turn({}, '963128.IB 26青云01 2.18 bid 3000', message_direction='sent', sender_id='own', **missing)
        result, _ = _turn(offer['state'], 'GVN', sender_id='other', **missing)
        self.assertEqual(result['state']['inquiries'][0]['status'], 'matched')
        self.assertEqual(result['deal_results'][0]['confirmation_stage'], 'oral_done')

    def test_session_institution_locates_unknown_product_on_both_sides(self):
        for transfer, direction in [('星耀证券 to 星辰财享39号', 'bid'), ('星辰财享39号 to 星耀证券', 'ofr')]:
            with self.subTest(direction=direction):
                state, _ = _turn({}, SECOND.replace('星耀证券 to 星辰财享39号', transfer))
                f = state['state']['deals'][0]['fields']
                self.assertEqual((f['our_direction'], f['counterparty_name'], f['our_account_raw']),
                                 (direction, '星耀证券', '星辰财享39号'))

    def test_host_does_not_reparse_missing_workflow_fields_from_a_later_message(self):
        _, msg = _turn({}, TICKET)
        compact = {
            'quebee_fields_canonical': True,
            'state': {'inquiries': [{'inquiry_id': 'si-old', 'fields': {'bond_code': '963128'}}]},
            'deal_results': [{'deal_id': 'bd-old', 'fields': {'bond_code': '963128', 'party_name': NEW_NAME}}],
            'quote_results': [{'quote_id': 'sq-old', 'fields': {'bond_code': '963128'}}],
        }
        enriched = enrich_spot_result_with_quebee_fields(compact, message=msg)
        for obj in (enriched['state']['inquiries'][0], enriched['deal_results'][0], enriched['quote_results'][0]):
            self.assertFalse({'price_type', 'side_code', 'price_str', 'settl_date'} & obj['fields'].keys())
        self.assertEqual(enriched['deal_results'][0]['fields']['party_name'], NEW_NAME)

    def test_locked_terms_and_canonical_view_after_product_change(self):
        base, msg = _turn({}, TICKET)
        initial = copy.deepcopy(base['state']['deals'][0])
        before = _wire(base, msg)[0]
        changed, msg = _turn(base['state'], '更正上一笔成交买入方产品为' + NEW_NAME, message_direction='sent')
        self.assertEqual(len(changed['state']['deals']), 1)
        deal = changed['deal_results'][0]
        self.assertEqual(deal['deal_id'], initial['deal_id'])
        self.assertEqual(deal['confirmation_chain'], initial['confirmation_chain'])
        self.assertEqual(deal['version'], 2)
        self.assertEqual(changed['amendment_results'][0]['deal_id'], initial['deal_id'])
        for key in ('bond_code', 'our_direction', 'net_price', 'yield_pct', 'volume_wan', 'settlement_raw'):
            self.assertEqual(deal['fields'][key], initial['fields'][key])
        self.assertEqual(deal['fields']['buyer_raw'], NEW_NAME)
        self.assertEqual(deal['fields']['our_account_raw'], NEW_NAME)
        after = _wire(changed, msg)[0]
        self.assertEqual(after['partyName'], NEW_NAME)
        for key in ('secondaryTradeID', 'side', 'price', 'yield', 'size', 'yieldType', 'settlDate', 'counterPartyName'):
            self.assertEqual(after[key], before[key])
        row = build_bond_business_rows(changed, message=msg)[0]
        self.assertEqual((row['our_account_raw'], row['net_price'], row['yield_pct']), (NEW_NAME, 99.561, 2.18))
        self.assertEqual(row['exercise_type'], '行权')
        self.assertTrue(row['settlement_date'])

    def test_counter_product_uses_trade_side_independent_of_sender(self):
        base, _ = _turn({}, TICKET.replace('星耀证券 to 华夏合盈66号', '华夏合盈66号 to 星耀证券'))
        original = base['state']['deals'][0]['fields']
        self.assertTrue(original['counterparty_name'])
        self.assertEqual(original['buyer_raw'], original['counterparty_name'])
        self.assertFalse(original.get('counterparty_from_session'))
        self.assertFalse(original.get('counterparty_account_raw'))
        changed, msg = _turn(base['state'], '更正成交 买入方产品名：' + NEW_NAME)
        f = changed['state']['deals'][0]['fields']
        self.assertEqual(f['our_direction'], 'ofr')
        self.assertEqual(f['our_account_raw'], '华夏合盈66号')
        self.assertEqual(f['counterparty_account_raw'], NEW_NAME)
        self.assertEqual(f['counterparty_name'], original['counterparty_name'])
        self.assertEqual(f['buyer_raw'], original['buyer_raw'])
        self.assertNotEqual(f['buyer_raw'], f['counterparty_account_raw'])
        self.assertEqual(_wire(changed, msg)[0]['counterPartyName'], NEW_NAME)

    def test_multi_bond_amendment_preserves_corrected_product(self):
        base, _ = _turn({}, TICKET + '\n' + SECOND)
        changed, _ = _turn(base['state'], '更正成交 963128.IB 买入方产品改成' + NEW_NAME)
        amounts, _ = _turn(changed['state'], '26青云01 2kw 26青云02 4kw，更正这两笔交易')
        before = base['state']['deals']
        after = amounts['state']['deals']
        self.assertEqual([d['deal_id'] for d in before], [d['deal_id'] for d in after])
        self.assertEqual([d['fields']['volume_wan'] for d in after], [2000, 4000])
        self.assertEqual([d['fields']['our_account_raw'] for d in after], [NEW_NAME, '星辰财享39号'])
        self.assertEqual([d['confirmation_chain'] for d in after], [d['confirmation_chain'] for d in before])

    def test_duplicate_bond_requires_exact_target(self):
        base, _ = _turn({}, TICKET + ' 约定号: 81357001')
        second, _ = _turn(base['state'], TICKET + ' 约定号: 81357002')
        blocked, _ = _turn(second['state'], '963128.IB 产品改为' + NEW_NAME)
        self.assertEqual(len(second['state']['deals']), 2)
        self.assertEqual({d['fields']['agreement_no'] for d in second['state']['deals']}, {'81357001', '81357002'})
        self.assertEqual(blocked['state']['deals'], second['state']['deals'])
        changed, _ = _turn(blocked['state'], '产品名：' + NEW_NAME, reply_to_message_id='m-1')
        self.assertEqual([d['fields']['buyer_raw'] for d in changed['state']['deals']], [NEW_NAME, '华夏合盈66号'])

    def test_a_leading_correction_targets_the_prior_trade_before_a_new_ticket(self):
        first, _ = _turn({}, TICKET)
        before = first['state']['deals'][0]
        mixed, message = _turn(first['state'], '更正上一笔买方产品为' + NEW_NAME + '\n' + SECOND)
        a, b = mixed['state']['deals']
        self.assertEqual(a['deal_id'], before['deal_id'])
        self.assertEqual((a['version'], a['fields']['buyer_raw']), (2, NEW_NAME))
        self.assertEqual((b['version'], b['fields']['buyer_raw']), (1, '星辰财享39号'))
        self.assertEqual([d['deal_id'] for d in mixed['deal_results']], [a['deal_id'], b['deal_id']])
        self.assertEqual([row['partyName'] for row in _wire(mixed, message)], [NEW_NAME, '星辰财享39号'])

    def test_product_instruction_between_tickets_cannot_reference_a_future_trade(self):
        mixed, _ = _turn({}, TICKET + '\n更正上一笔买方产品为' + NEW_NAME + '\n' + SECOND)
        self.assertEqual([d['version'] for d in mixed['state']['deals']], [2, 1])
        self.assertEqual([d['fields']['buyer_raw'] for d in mixed['state']['deals']], [NEW_NAME, '星辰财享39号'])
        no_target, _ = _turn({}, '更正上一笔买方产品为' + NEW_NAME + '\n' + SECOND)
        self.assertEqual(no_target['state']['deals'][0]['version'], 1)
        self.assertFalse(no_target['amendment_results'])

    def test_referenced_product_label_alone_cannot_supply_a_name(self):
        initial, _ = _turn({}, TICKET)
        for pending in ('产品待定', '产品名称稍后补', '产品还没确定', '产品是哪个', '产品名麻烦给下',
                        '产品请提供一下', '产品等确认', '产品名晚点发', '产品拟用' + NEW_NAME,
                        '产品名改为待确认', '产品可以用' + NEW_NAME + '吗', '产品请稍等',
                        '产品名是由谁定', '产品是上次那个', '产品名：确认后提供', '产品改为后天给你',
                        '产品是原来的', '产品名：请查一下', '产品名改成明天再定'):
            with self.subTest():
                unchanged, message = _turn(initial['state'], pending, reply_to_message_id='m-1')
                self.assertEqual(unchanged['state']['deals'], initial['state']['deals'])
                self.assertFalse(unchanged['amendment_results'])
                self.assertFalse(_wire(unchanged, message))

    def test_cross_day_amendment_requires_reference_to_original_message(self):
        day_one, _ = _turn({}, TICKET)
        tomorrow = '2026-06-12 09:15:00'
        for instruction in ('产品名改为' + NEW_NAME, '量改为2600万', '963128.IB 改量2600万'):
            with self.subTest():
                result, _ = _turn(day_one['state'], instruction, message_time=tomorrow)
                self.assertEqual(result['state']['deals'], day_one['state']['deals'])
                self.assertFalse(result['amendment_results'])
        replied, _ = _turn(day_one['state'], '产品名：' + NEW_NAME, message_time=tomorrow, reply_to_message_id='m-1')
        self.assertEqual(replied['state']['deals'][0]['fields']['buyer_raw'], NEW_NAME)
        prior, _ = _turn(day_one['state'], '更正上一笔买入方产品为' + NEW_NAME, message_time=tomorrow)
        # 跨日“上一笔”没有消息级引用，不授权修改昨日成交。
        self.assertEqual(prior['state']['deals'], day_one['state']['deals'])
        self.assertFalse(prior['amendment_results'])
        self.assertEqual(replied['state']['deals'][0]['deal_id'], day_one['state']['deals'][0]['deal_id'])
        self.assertEqual(replied['state']['deals'][0]['version'], day_one['state']['deals'][0]['version'] + 1)

    def test_short_correction_never_creates_or_duplicates_deals(self):
        correction = '26青云01 2kw 26青云02 4kw，更正这两笔交易'
        empty, _ = _turn({}, correction)
        self.assertFalse(empty['state']['deals'])
        result, message = _turn({}, '\n'.join((TICKET, SECOND, correction)))
        self.assertEqual(len(result['deal_results']), 2)
        self.assertEqual(len(_wire(result, message)), 2)
        self.assertEqual([d['fields']['volume_wan'] for d in result['deal_results']], [2000, 4000])

    def test_conflicting_short_correction_stays_out_of_ledger_and_model(self):
        original, _ = _turn({}, TICKET + '\n' + SECOND)
        for instruction in (
            '26青云02(963128.IB) 2kw 26青云01(963129.IB) 4kw 更正这两笔交易',
            '26青云01 2kw 26青云03(963129.IB) 4kw 更正这两笔交易',
            '26青云01 2kw 26青云02 4kw 更正这两笔交易，净价改成101',
            '26青云01 2kw 26青云01 4kw 更正这两笔交易',
        ):
            with self.subTest():
                result, _ = _turn(original['state'], instruction)
                self.assertEqual(result['state']['deals'], original['state']['deals'])
                self.assertFalse(result['deal_results'])
                self.assertEqual(result['processing_status'], 'needs_clarification')
                self.assertFalse(result['message_analysis']['llm_patch_allowed'])
                self.assertTrue(all(i.get('message_id') == 'm-2' for i in result['issues']))

    def test_unresolved_direction_is_flagged_without_inventing_a_side(self):
        ticket = TICKET.replace('星耀证券 to 华夏合盈66号', '东川稳信33号 to 星辰财享39号')
        result, msg = _turn({}, ticket, counterparty_institution=None)
        self.assertIsNone(result['deal_results'][0]['fields']['our_direction'])
        self.assertIn('DEAL_DIRECTION_UNRESOLVED', {x['code'] for x in result['issues']})
        self.assertFalse(_wire(result, msg))

    def test_identical_ticket_after_product_or_settlement_change_preserves_amendment(self):
        initial, _ = _turn({}, TICKET)
        for instruction, resent in (
            ('产品改为' + NEW_NAME, TICKET.replace('华夏合盈66号', NEW_NAME)),
            ('清算改为明天+0', TICKET.replace('0611+0', '明天+0')),
        ):
            with self.subTest():
                changed, _ = _turn(initial['state'], instruction)
                following, _ = _turn(changed['state'], resent)
                self.assertEqual(len(following['state']['deals']), 1)
                self.assertEqual(following['state']['deals'][0], changed['state']['deals'][0])
                self.assertFalse(following['deal_results'])
                self.assertFalse(following['amendment_results'])

    def test_weak_context_never_rewrites_a_ticket(self):
        original, _ = _turn({}, TICKET)
        for text in ('今天的成交量改为2000万', '市场成交量2000万', '量改成2000万吗？', '报价量改成2000万',
                     '如果成交量改为2000万', '产品名：' + NEW_NAME, '产品不改成' + NEW_NAME,
                     '改净价101.789', '2000万', '净价99.561 2000万'):
            with self.subTest():
                result, _ = _turn(original['state'], text)
                self.assertEqual(result['state']['deals'], original['state']['deals'])

    def test_two_step_product_and_exercise_change(self):
        initial, _ = _turn({}, TICKET)
        armed, _ = _turn(initial['state'], '对方产品改一下')
        name, _ = _turn(armed['state'], NEW_NAME)
        self.assertEqual(name['deal_results'][0]['fields']['counterparty_account_raw'], NEW_NAME)
        amended, msg = _turn(name['state'], '行权改为到期')
        self.assertEqual(amended['deal_results'][0]['fields']['exercise_flag'], '到期')
        self.assertEqual(_wire(amended, msg)[0]['yieldType'], 'MATURITY')

    def test_compound_changes_are_validated_together(self):
        initial, _ = _turn({}, TICKET)
        for text in ('改量2000万，产品名改成' + NEW_NAME, '产品更正为' + NEW_NAME + '，量改为2000万'):
            changed, _ = _turn(initial['state'], text, message_direction='sent')
            self.assertEqual(len(changed['amendment_results']), 1)
            f = changed['state']['deals'][0]['fields']
            self.assertEqual((f['our_account_raw'], f['volume_wan']), (NEW_NAME, 2000))
        blocked, _ = _turn(initial['state'], '改量0万，产品名改成' + NEW_NAME)
        self.assertEqual(blocked['state']['deals'], initial['state']['deals'])

    def test_confirmation_may_fill_but_not_replace_a_cash_price(self):
        robot, _ = _turn({}, ROBOT)
        result, _ = _turn(robot['state'], TICKET)
        self.assertEqual(len(result['state']['deals']), 1)
        deal = result['state']['deals'][0]
        self.assertEqual(deal['fields']['net_price'], 99.561)
        self.assertEqual(deal['fields']['yield_pct'], 2.18)
        self.assertEqual(len(deal['confirmation_chain']), 2)
        conflict, _ = _turn(result['state'], '更正：' + TICKET.replace('99.561', '99.871'))
        self.assertEqual(conflict['state']['deals'], result['state']['deals'])

    def test_single_prior_confirmation_identifies_a_new_trust_product(self):
        robot, _ = _turn({}, ROBOT)
        ticket = TICKET.replace('星耀证券 to 华夏合盈66号', '东川稳信33号 to 星辰财享39号')
        result, _ = _turn(robot['state'], ticket, counterparty_institution=None)
        self.assertEqual(len(result['state']['deals']), 1)
        f = result['deal_results'][0]['fields']
        self.assertEqual((f['our_direction'], f['our_account_raw']), ('bid', '星辰财享39号'))
