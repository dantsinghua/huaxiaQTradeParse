"""本方转发的盘口只提供标的。用合成数据区分转发、对手报价和主动指令。"""
from __future__ import annotations

import unittest
from copy import deepcopy
from unittest.mock import patch

from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.bond_parser.quebee import (
    build_quebee_mq_messages,
    enrich_spot_result_with_quebee_fields,
)
from huaxia.msg_receiver_service import SessionEngineHub, build_spot_ui_view
from huaxia.spot_bond_context import process_spot_message
from scripts.spot_eval.continuation import standard_references
from scripts.spot_eval.fields import message

FIRST = '2.50Y 990111.IB 26样品01 2.32/2.27 3000/1500 中债2.29'
SECOND = '2.18Y 990222.IB 26样品02 1.92/1.87 2000/1600 中债1.89'


def event(body, number=1, who='sent', **extra):
    payload = message(f'm{number}', 'session-A', '甲' if who == 'sent' else '乙', '甲', '乙', who,
                      f'2026-12-16T09:30:{number:02d}+08:00', body, number)
    return {**payload, **extra}


class SentMarketTests(unittest.TestCase):
    def test_no_market_record_or_price_side_effect(self):
        m = event(FIRST)
        out = process_spot_message(m, {})
        self.assertEqual(out['message_intents'], ['BOND_INFO'])
        self.assertEqual(out['message_analysis']['bond_mentions'],
                         [{'bond_code': '990111', 'market': 'IB', 'bond_name': '26样品01'}])
        self.assertFalse(out['message_analysis']['needs_llm_fallback'])
        self.assertFalse(out['message_analysis']['llm_patch_allowed'])
        for key in ('quote_results', 'current_results', 'deal_results', 'changes', 'business_records'):
            self.assertFalse(out[key], key)
        state = out['state']
        self.assertFalse(state['quotes'])
        self.assertFalse(state.get('focus_quote_id'))
        self.assertFalse(state.get('message_quote_links', {}).get('m1'))
        anchor = state['bond_anchors']['CODE:990111']
        for k in ('bid_yield_pct', 'ofr_yield_pct', 'bid_volume_wan', 'ofr_volume_wan', 'valuation_cnbd',
                  'last_yield_pct', 'last_quote_id', 'book_source'):
            self.assertIsNone(anchor.get(k), k)
        view = build_spot_ui_view(m, out, 0)
        self.assertEqual((view['primary_intent_cn'], view['bond_code'], view['bond_name']),
                         ('券信息', '990111', '26样品01'))
        self.assertEqual(view['message_bond_contexts'][0]['kind'], 'bond')
        self.assertFalse(view['batch_quotes'] or view['inquiry_id'] or view['is_deal'])
        self.assertIsNone(view['bid_yield_pct'])
        self.assertIsNone(view['ofr_yield_pct'])

    def test_multi_bond_has_no_implicit_last_order(self):
        m = event(FIRST + '\n' + SECOND)
        out = process_spot_message(m, {})
        self.assertFalse(out['quote_results'])
        self.assertEqual([x['bond_code'] for x in out['message_analysis']['bond_mentions']],
                         ['990111', '990222'])
        self.assertEqual(len(build_spot_ui_view(m, out, 0)['message_bond_contexts']), 2)
        follow = process_spot_message(event('全部点了', 2), out['state'])
        self.assertFalse(follow['deal_results'] or follow['quote_results'])

    def test_two_complete_rows_without_tenor_stay_separate(self):
        body = '250211.IB 25样品11 2.375/2.380 3200/3500\n250212.IB 25样品12 2.385/2.390 3600/3700'
        ours = process_spot_message(event(body), {})
        self.assertEqual(ours['message_intents'], ['BOND_INFO'])
        self.assertFalse(ours['quote_results'] or ours['current_results'])
        self.assertEqual([r['bond_code'] for r in ours['message_analysis']['bond_mentions']], ['250211', '250212'])
        other = process_spot_message(event(body, who='received'), {})
        self.assertEqual(
            [(q['fields']['bond_code'], q['fields']['ofr_yield_pct'], q['fields']['ofr_volume_wan'])
             for q in other['quote_results']],
            [('250211', 2.38, 3500), ('250212', 2.39, 3700)],
        )

    def test_forward_does_not_overwrite_prior_counterparty_book(self):
        out = process_spot_message(event(FIRST, who='received'), {})
        old = deepcopy(out['state'])
        self.assertEqual(len(old['quotes']), 1)
        next_out = process_spot_message(event(FIRST.replace('2.32/2.27', '2.38/2.31'), 2), old)
        self.assertFalse(next_out['quote_results'])
        self.assertEqual(next_out['state']['quotes'], old['quotes'])
        self.assertEqual(next_out['state']['bond_anchors'], old['bond_anchors'])
        self.assertFalse(next_out['amendment_results'])

    def test_forward_never_copies_price_to_unrelated_order(self):
        before = process_spot_message(event('990222.IB 26样品02 1.85 bid 1000'), {})
        self.assertEqual(len(before['current_results']), 1)
        m = event(FIRST, 2)
        out = process_spot_message(m, before['state'])
        self.assertEqual(out['state']['inquiries'], before['state']['inquiries'])
        self.assertFalse(out['message_analysis']['target_inquiry_ids'])
        self.assertFalse(build_spot_ui_view(m, out, 0)['inquiry_id'])
        follow = process_spot_message(event('26bid', 3), out['state'])
        latest = follow['state']['inquiries'][-1]['fields']
        self.assertEqual((latest['bond_code'], latest['yield_pct']), ('990111', 2.26))
        self.assertIsNone(latest.get('counter_yield_pct'))
        self.assertIsNone(latest.get('counter_volume_wan'))

    def test_separate_action_is_an_inquiry(self):
        for text, price, qty in [('2.25 bid 1000', 2.25, 1000), ('26bid', 2.26, None),
                                 ('再出2000', None, 2000), ('2000可以点', 2.27, 2000)]:
            with self.subTest(text=text):
                out = process_spot_message(event(FIRST + '\n' + text), {})
                self.assertFalse(out['quote_results'] or out['state']['quotes'])
                self.assertIn('NEW_INQUIRY', out['message_intents'])
                self.assertEqual(len(out['current_results']), 1)
                f = out['current_results'][0]['fields']
                self.assertEqual((f['bond_code'], f['yield_pct'], f['volume_wan']), ('990111', price, qty))
                self.assertFalse(f.get('counter_market_quote_id'))
                self.assertFalse(out['current_results'][0].get('related_quote_ids'))

    def test_only_unbroken_same_party_can_point_at_a_forward(self):
        first = process_spot_message(event(FIRST), {})['state']
        direct = process_spot_message(event('点', 2), first)
        self.assertEqual(direct['current_results'][0]['fields']['yield_pct'], 2.27)
        for change in ({'source_account_id': 'other'}, {'counterparty_name': '丙'},
                       {'sender_id': 'other'}, {'our_trader_name': '丁'},
                       {'message_time': '2026-12-16T09:29:59+08:00'},
                       {'message_time': '2026-12-16T15:30:00+08:00'}):
            with self.subTest(change=change):
                result = process_spot_message(event('点', 2, **change), first)
                self.assertFalse(result['current_results'] or result['deal_results'])
                order = process_spot_message(event('2.35 bid 1800', 2, **change), first)
                self.assertFalse(order['message_analysis']['target_inquiry_ids'])
        for interrupt in ('先不要了', '我问问', '不是这个'):
            with self.subTest(interrupt=interrupt):
                state = process_spot_message(event(interrupt, 2), first)['state']
                result = process_spot_message(event('点', 3), state)
                self.assertFalse(result['current_results'] or result['deal_results'])

    def test_same_bond_can_resolve_an_explicit_shorthand_without_quoting(self):
        state = process_spot_message(event(FIRST), {})['state']
        for identity, price in [('990111.IB 26样品01', 2.245), ('26样品01', 2.245),
                                ('990111.SH 26样品01', None), ('990333.IB 26样品01', None)]:
            with self.subTest(identity=identity):
                out = process_spot_message(event(identity + ' 退245再出2000', 2), state)
                self.assertFalse(out['quote_results'] or out['deal_results'])
                f = out['current_results'][0]['fields']
                self.assertEqual((f['yield_pct'], f['volume_wan']), (price, 2000))
                self.assertIsNone(f.get('counter_yield_pct'))

    def test_explicit_group_never_uses_an_older_or_unrelated_batch(self):
        old = process_spot_message(event(FIRST + '\n' + SECOND, who='received'), {})['state']
        single = process_spot_message(event(FIRST, 2), old)['state']
        pair = process_spot_message(event(SECOND, 3), single)['state']
        for instruction in ('这两只都收', '两只都收'):
            with self.subTest(instruction=instruction):
                actual = process_spot_message(event(instruction, 4), pair)
                self.assertEqual([a['fields']['yield_pct'] for a in actual['current_results']], [2.27, 1.87])
                self.assertFalse(actual['quote_results'] or actual['message_analysis']['target_quote_ids'])
                for state, change in [(single, {}), (pair, {'counterparty_name': '丙'}),
                                      (pair, {'source_account_id': 'other'})]:
                    result = process_spot_message(event(instruction, 4, **change), state)
                    self.assertFalse(result['current_results'] or result['deal_results'])
                    self.assertFalse(result['message_analysis']['target_quote_ids'])

    def test_truncated_text_cannot_supply_partial_terms(self):
        state = process_spot_message(event(FIRST + '\n' + ' ' * 520 + FIRST), {})['state']
        follow = process_spot_message(event('点', 2), state)
        self.assertFalse(follow['current_results'] or follow['deal_results'])

    def test_only_explicit_requote_can_cross_a_short_neutral_reply(self):
        info = process_spot_message(event(FIRST), {})['state']
        for comment, change, price in [('在的', {}, 2.245), ('不出了', {}, None),
                                       ('在的', {'counterparty_name': '丙'}, None),
                                       ('卖光了', {}, None), ('量多少', {}, None), ('是否可以', {}, None),
                                       ('请查收文件', {}, None), ('资金业务', {}, None)]:
            with self.subTest(comment=comment, change=change):
                frame = process_spot_message(event(comment, 2, 'received', **change), info)['state']
                follow = process_spot_message(event('退245再出2000', 3), frame)
                if price is None:
                    self.assertFalse(follow['current_results'] or follow['message_analysis']['target_inquiry_ids'])
                else:
                    self.assertEqual(follow['current_results'][0]['fields']['yield_pct'], price)
                self.assertFalse(process_spot_message(event('点', 3), frame)['current_results'])

    def test_explicit_market_is_stronger_than_the_code_prefix(self):
        for first in ('IB', 'SH', 'SZ'):
            header = FIRST.replace('990111.IB', f'260888.{first}')
            state = process_spot_message(event(header), {})['state']
            for second in ('IB', 'SH', 'SZ', 'BJ'):
                for name in ('', ' 26样品01'):
                    with self.subTest(first=first, second=second, name=name):
                        text = f'260888.{second}{name} 退245再出2000'
                        result = process_spot_message(event(text, 2), state)
                        fields = result['current_results'][0]['fields']
                        self.assertEqual(fields['market'], second)
                        self.assertEqual(fields['yield_pct'], 2.245 if first == second else None)
                        self.assertEqual(fields['volume_wan'], 2000)
                        self.assertFalse(result['quote_results'] or result['deal_results'])

    def test_other_market_does_not_modify_a_live_order_or_borrow_its_price(self):
        for code in ('260888', '130888', '7100888', '11260888'):
            for before, after in (('IB', 'SH'), ('SH', 'SZ'), ('SZ', 'IB')):
                with self.subTest(code=code, before=before, after=after):
                    original = process_spot_message(event(f'{code}.{before} 26样品01 bid 2.13 1400'), {})
                    state = process_spot_message(event(FIRST.replace('990111.IB', f'{code}.{before}'), 2),
                                                 original['state'])['state']
                    old = deepcopy(state['inquiries'][0])
                    result = process_spot_message(event(f'{code}.{after} 26样品01 退245再出2000', 3), state)
                    self.assertEqual(result['state']['inquiries'][0], old)
                    self.assertNotIn(old['inquiry_id'], result['message_analysis']['target_inquiry_ids'])
                    self.assertFalse(result['quote_results'] or result['deal_results'])
                    target_ids = result['message_analysis']['target_inquiry_ids']
                    targets = [r for r in result['current_results'] if r['inquiry_id'] in target_ids]
                    self.assertEqual(len(targets), 1)
                    self.assertEqual(targets[0]['fields']['market'], after)
                    self.assertIsNone(targets[0]['fields']['yield_pct'])
                    fresh = process_spot_message(event(f'{code}.{after} 26样品01 2.51 bid 1900', 4), state)
                    (order_id,) = fresh['message_analysis']['target_inquiry_ids']
                    order = next(q for q in fresh['current_results'] if q['inquiry_id'] == order_id)
                    self.assertEqual(fresh['state']['inquiries'][0], old)
                    self.assertNotEqual(order['inquiry_id'], old['inquiry_id'])
                    self.assertEqual((order['fields']['market'], order['fields']['yield_pct']), (after, 2.51))
                    self.assertEqual(fresh['state']['bond_anchors'][f'CODE:{code}']['last_yield_pct'], 2.13)

    def test_changed_participant_cannot_modify_or_publish_an_old_order(self):
        original = event('990111.IB 26样品01 bid 2.25', counterparty_institution='机构甲', counterparty_id='p1')
        state = process_spot_message(original, {})['state']
        for key in ('source_account_id', 'our_trader_name', 'counterparty_id',
                    'counterparty_name', 'counterparty_institution'):
            for fragment in ('1200', '2.23 出 1200'):
                with self.subTest(key=key, fragment=fragment):
                    reply = event(fragment, 2, 'received', counterparty_institution='机构甲', counterparty_id='p1')
                    reply[key] = 'changed'
                    result = process_spot_message(reply, state)
                    self.assertEqual(result['processing_status'], 'needs_clarification')
                    self.assertEqual(result['state']['inquiries'], state['inquiries'])
                    self.assertFalse(result['message_analysis']['target_inquiry_ids'])
                    self.assertFalse(result['message_analysis']['llm_patch_allowed'])
                    self.assertFalse(result['business_records'] or result['current_results'] or result['changes'])
                    self.assertFalse(result['quote_results'] or result['deal_results'])
                    valid = event('1200', 3, 'received', counterparty_institution='机构甲', counterparty_id='p1')
                    after = process_spot_message(valid, result['state'])
                    self.assertEqual(after['current_results'][0]['fields']['counter_volume_wan'], 1200)

    def test_receiver_preserves_explicit_account_and_counterparty(self):
        original = event('990111.IB 26样品01 bid 2.25', counterparty_institution='机构甲',
                         counterparty_id='counter-01', counterparty_type='bank')
        domain, _, parsed = SessionEngineHub.normalize_inbound_message(None, original)
        self.assertEqual(domain, 'spot_bond')
        for key in ('source_account_id', 'our_trader_name', 'counterparty_name',
                    'counterparty_institution', 'counterparty_id', 'counterparty_type'):
            self.assertEqual(parsed[key], original[key])

    def test_im_names_can_change_but_switching_participant_id_is_blocked(self):
        im = {'self_id': 'acct-a', 'message_type': 'private', 'peer_id': 'acct-b', 'collector_id': 'test'}
        first = event('990111.IB 26样品01 bid 2.25', counterparty_name='acct-b', im=im)
        _, _, start = SessionEngineHub.normalize_inbound_message(None, first)
        state = process_spot_message(start, {})['state']
        for peer, allow in (('acct-b', True), ('acct-c', False)):
            follow = event('1000', 2, 'received', counterparty_name='昵称', im={**im, 'peer_id': peer})
            _, _, reply = SessionEngineHub.normalize_inbound_message(None, follow)
            result = process_spot_message(reply, state)
            self.assertEqual(bool(result['message_analysis']['target_inquiry_ids']), allow)
            if allow:
                fields = result['current_results'][0]['fields']
                self.assertEqual((fields['counter_yield_pct'], fields['counter_volume_wan']), (2.25, 1000))
            else:
                self.assertEqual(result['state']['inquiries'], state['inquiries'])

    def test_same_code_two_books_bind_each_price_and_mq_side_to_their_market(self):
        a = event('260888.IB 26样品01 bid 2.13 1400')
        b = event('260888.SH 26样品01 ofr 2.51 1900', 2)
        state = process_spot_message(b, process_spot_message(a, {})['state'])['state']
        left = FIRST.replace('990111.IB', '260888.IB')
        right = SECOND.replace('990222.IB', '260888.SH').replace('样品02', '样品01')
        for lines in ([left, right], [right, left]):
            msg = event('\n'.join(lines), 3, 'received')
            out = process_spot_message(msg, state)
            self.assertEqual(len(out['message_analysis']['target_inquiry_ids']), 2)
            self.assertEqual(
                {r['fields']['market']: (r['fields']['counter_yield_pct'], r['fields']['counter_volume_wan'])
                 for r in out['current_results']},
                {'IB': (2.27, 1500), 'SH': (1.92, 2000)},
            )
            enriched = enrich_spot_result_with_quebee_fields(out, message=msg)
            wire = build_quebee_mq_messages(enriched, message=msg, session_id=msg['session_id'])
            rows = [w['payload']['data'] for w in wire if w['route'] == 'batch_quote']
            self.assertEqual(len(rows), 4)
            for row in rows:
                self.assertEqual(row['side'], {'260888.IB': '1', '260888.SH': '2'}[row['securityID']])

    def test_same_short_name_other_code_is_not_suppressed_by_a_live_inquiry(self):
        state = process_spot_message(event('990111.IB 26样品01 bid 2.13 1400'), {})['state']
        msg = event(FIRST + '\n' + SECOND.replace('样品02', '样品01'), 2, 'received')
        result = process_spot_message(msg, state)
        rows = build_bond_business_rows(result, message=msg)
        self.assertEqual({(r['bond_code'], r['intent_category']) for r in rows},
                         {('990111.IB', '询价'), ('990222.IB', '行情')})

    def test_an_intervening_nonstandard_message_blocks_preceding_ticket(self):
        def turn(seq, group, who, body, index):
            return message(f'V1-{index:04d}', group, '甲' if who == 'sent' else '乙', '甲', '乙',
                           who, f'2026-12-16T09:30:0{index}+08:00', body, seq)
        prior = [turn(1, 'a', 'sent', '询价', 1), turn(2, 'a', 'received', '成交单', 2)]
        next_session = [turn(1, 'b', 'sent', '样品永续 退245 再出2000', 3), turn(2, 'b', 'received', '收到', 4)]
        hint = {'bond_code': '990111', 'market': 'IB', 'bond_name': '26样品永续01', 'last_yield_pct': 2.25}
        with patch('scripts.spot_eval.continuation.ticket_reference', return_value=hint):
            self.assertEqual(standard_references(prior + next_session), {'V1-0003': hint})
            self.assertFalse(standard_references(prior + [{'message_id': 'manual'}] + next_session))

    def test_model_residual_and_metadata_cannot_recreate_market(self):
        m = event(FIRST)
        hints = {'message_id': m['message_id'],
                 'extra_quote_lines': [{'source_patch_id': 'p', 'bond_code': '990111.IB',
                                       'bond_name': '26样品01', 'side': 'ofr', 'ofr_yield_pct': 2.27}],
                 'new_inquiries': [{'source_patch_id': 'n', 'fields': {'bond_code': '990111.IB',
                                    'bond_name': '26样品01', 'our_direction': 'ofr', 'yield_pct': 2.27}}]}
        out = process_spot_message(m, {}, hints=hints)
        self.assertFalse(out['quote_results'] or out['current_results'])
        self.assertEqual(len(out['message_analysis']['bond_mentions']), 1)

    def test_genuine_direction_and_received_quotes_not_blocked(self):
        for side in ('bid', 'ofr'):
            out = process_spot_message(event(f'990111.IB 26样品01 2.25 {side} 1000'), {})
            self.assertEqual(out['current_results'][0]['fields']['our_direction'], side)
        incoming = process_spot_message(event(FIRST, who='received'), {})
        self.assertEqual(len(incoming['quote_results']), 1)
        self.assertEqual(incoming['quote_results'][0]['fields']['bid_yield_pct'], 2.32)
