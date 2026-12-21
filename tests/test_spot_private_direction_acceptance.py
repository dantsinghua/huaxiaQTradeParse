"""现券私聊方向独立验收。只经本地工作流传递合成消息和序列化前态。"""
from __future__ import annotations

import json

import pytest

from huaxia.msg_receiver_service import build_spot_ui_view
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


BOND = '26云坪05'
CODE = '256819.SH'
NEUTRAL = f'{BOND} 2.176 2400万'
TICKET = f'{CODE} {BOND} 2.176% 2400万 12.21+0 远湾证券 出给 华夏理财合盈37号 约定号 789202'


def _turn(number, raw, prior=None, speaker='sent', **extra):
    message = {
        'message_id': f'd{number}', 'conversation_id': 'private-direction-17',
        'message_direction': speaker, 'source_account_id': 'direction-owner',
        'sender_id': 'direction-owner' if speaker == 'sent' else 'direction-peer',
        'conversation_type': 'single', 'message_time': f'2026-12-21T11:20:{number:02d}+08:00',
        'raw_text': raw, 'llm_enabled': False, **extra,
    }
    packed = prepare_spot_context(json.dumps(message), json.dumps(prior or {}))
    assert packed['fast'] == 'yes' and packed['processing_status'] != 'security_blocked'
    result = loads_workflow_object(packed['result_json'], 'result')
    state = loads_workflow_object(packed['state_json'], 'state')
    view = build_spot_ui_view(message, {**result, 'state': state}, 1)
    return state, result, view


def _single(items):
    assert len(items) == 1
    return items[0]


def _check_counter_empty(fields):
    assert all(fields.get(k) is None for k in (
        'counter_yield_pct', 'counter_net_price', 'counter_full_price', 'counter_volume_wan',
        'counter_market_bid_yield_pct', 'counter_market_bid_volume_wan',
        'counter_market_ofr_yield_pct', 'counter_market_ofr_volume_wan',
    ))
    assert not fields.get('counter_market_quote_id') and not fields.get('counter_market_source_message_id')


@pytest.mark.parametrize('raw, price, quantity', [
    (NEUTRAL, 2.176, 2400),
    (f'{CODE} {NEUTRAL}', 2.176, 2400),
    (f'{BOND} 2400万', None, 2400),
    (f'{BOND} 2.176', 2.176, None),
    (f'{BOND} 多少', None, None),
    (BOND, None, None),
])
def test_private_new_inquiry_defaults_to_bid_without_creating_counter_terms(raw, price, quantity):
    state, result, view = _turn(1, raw)
    inquiry = _single(state['inquiries'])
    fields = inquiry['fields']
    assert fields['our_direction'] == 'bid'
    assert (fields.get('yield_pct'), fields.get('volume_wan')) == (price, quantity)
    _check_counter_empty(fields)
    assert not state['quotes'] and not state['deals']
    assert not result['deal_results']
    assert _single(result['current_results'])['fields']['our_direction'] == 'bid'
    row = _single(result['business_rows'])
    assert (row['inquiry_id'], row['our_direction']) == (inquiry['inquiry_id'], 'bid')
    assert row.get('counter_price') is None and row.get('counter_volume_wan') is None
    assert (view['inquiry_id'], view['our_direction']) == (inquiry['inquiry_id'], 'bid')
    assert view.get('ofr_yield_pct') is None and view.get('ofr_volume_wan') is None


@pytest.mark.parametrize('quote_side, our_side', [('bid', 'ofr'), ('ofr', 'bid')])
@pytest.mark.parametrize('named', [True, False])
def test_later_one_sided_quote_resolves_neutral_direction_in_place(quote_side, our_side, named):
    before, _, _ = _turn(1, NEUTRAL)
    inquiry_id = _single(before['inquiries'])['inquiry_id']
    reply = (BOND + ' ' if named else '') + quote_side + ' 2.189 3100万'
    state, result, view = _turn(2, reply, before, 'received')
    inquiry = _single(state['inquiries'])
    assert inquiry['inquiry_id'] == inquiry_id
    assert result['message_analysis']['target_inquiry_ids'] == [inquiry_id]
    fields = inquiry['fields']
    assert fields['our_direction'] == our_side
    assert (fields['yield_pct'], fields['volume_wan']) == (2.176, 2400)
    assert (fields['counter_yield_pct'], fields['counter_volume_wan']) == (2.189, 3100)
    assert (fields[our_side + '_yield_pct'], fields[our_side + '_volume_wan']) == (2.176, 2400)
    assert (fields[quote_side + '_yield_pct'], fields[quote_side + '_volume_wan']) == (2.189, 3100)
    assert view['our_direction'] == our_side
    assert not state['deals'] and not result['deal_results']


@pytest.mark.parametrize('quote_side, our_side', [('bid', 'ofr'), ('ofr', 'bid')])
@pytest.mark.parametrize('size', ['', ' 3100万'])
def test_reference_uses_single_counter_side_even_without_quoted_volume(quote_side, our_side, size):
    quoted, result, _ = _turn(1, f'{BOND} {quote_side} 2.189{size}', speaker='received')
    quote = _single(result['quote_results'])
    state, _, _ = _turn(2, NEUTRAL, quoted, reply_to_message_id='d1')
    inquiry = _single(state['inquiries'])
    fields = inquiry['fields']
    assert fields['our_direction'] == our_side
    assert (fields['yield_pct'], fields['volume_wan']) == (2.176, 2400)
    assert quote['quote_id'] in inquiry['related_quote_ids']
    assert fields['counter_market_quote_id'] == quote['quote_id']
    assert fields['counter_market_source_message_id'] == 'd1'
    assert fields['counter_market_' + quote_side + '_yield_pct'] == 2.189
    if not size:
        assert fields.get('counter_volume_wan') is None
    assert not state['deals']


@pytest.mark.parametrize('action, speaker, side', [
    ('给你2400万', 'sent', 'ofr'), ('给你2400万', 'received', 'bid'),
    ('给我2400万', 'sent', 'bid'), ('给我2400万', 'received', 'ofr'),
    ('2.189 给2400万', 'sent', 'ofr'), ('2.189 给2400万', 'received', 'bid'),
    ('2.189 点2400万', 'sent', 'bid'), ('2.189 点2400万', 'received', 'ofr'),
    ('2.189 要2400万', 'sent', 'bid'), ('2.189 要2400万', 'received', 'ofr'),
])
def test_action_without_an_established_side_is_relative_to_the_speaker(action, speaker, side):
    previous, _, _ = _turn(1, f'{BOND} 多少')
    state, _, _ = _turn(2, action, previous, speaker)
    inquiry = _single(state['inquiries'])
    assert inquiry['inquiry_id'] == previous['inquiries'][0]['inquiry_id']
    assert inquiry['fields']['our_direction'] == side
    assert not state['deals']


@pytest.mark.parametrize('our_side', ['bid', 'ofr'])
def test_explicit_own_side_has_priority_over_a_contradictory_market_side(our_side):
    previous, _, _ = _turn(1, f'{BOND} {our_side} 2.176 2400万')
    state, _, _ = _turn(2, f'{BOND} {our_side} 2.189 3100万', previous, 'received')
    inquiry = _single(state['inquiries'])
    assert inquiry['inquiry_id'] == previous['inquiries'][0]['inquiry_id']
    fields = inquiry['fields']
    assert fields['our_direction'] == our_side
    assert (fields['yield_pct'], fields['volume_wan']) == (2.176, 2400)
    assert not state['deals']


def test_closed_offer_does_not_lend_its_direction_or_prices_to_new_security():
    prior, _, _ = _turn(1, f'{BOND} ofr 2.176 2400万')
    closed, _, _ = _turn(2, 'done', prior, 'received')
    assert _single(closed['deals'])['fields']['our_direction'] == 'ofr'
    state, result, _ = _turn(3, '26新峪08 2.16 3200万', closed)
    new = _single([i for i in state['inquiries'] if i.get('created_message_id') == 'd3'])
    fields = new['fields']
    assert (fields['our_direction'], fields['yield_pct'], fields['volume_wan']) == ('bid', 2.16, 3200)
    _check_counter_empty(fields)
    assert result['message_analysis']['target_inquiry_ids'] == [new['inquiry_id']]
    assert state['deals'] == closed['deals']


@pytest.mark.parametrize('extra', [{'our_institution': '远湾证券'}, {'counterparty_institution': '华夏理财'}])
def test_conflicting_receipt_cannot_use_default_to_book_an_inquiry(extra):
    initial, _, _ = _turn(1, NEUTRAL)
    state, result, _ = _turn(2, TICKET, initial, 'received', **extra)
    assert not result['deal_results'] and not state['deals']
    assert result['issues']
    assert _single(state['inquiries'])['fields']['filled_volume_wan'] == 0
    assert not result['amendment_results']


@pytest.mark.parametrize('raw', ['收到', '好的', '26云坪05', '[withdraw msg] ' + NEUTRAL])
def test_default_direction_never_turns_non_inquiry_into_order(raw):
    state, _, _ = _turn(1, raw, speaker='received' if raw == BOND else 'sent')
    assert not state['inquiries'] and not state['deals']


@pytest.mark.parametrize('word, speaker, direction', [
    ('给', 'sent', 'ofr'), ('点', 'received', 'ofr'), ('要', 'received', 'ofr'),
    ('给', 'received', 'bid'), ('点', 'sent', 'bid'), ('要', 'sent', 'bid'),
])
def test_lone_action_is_read_from_the_speakers_side_without_price_or_quantity(word, speaker, direction):
    initial, _, _ = _turn(1, f'{BOND} 多少')
    state, result, _ = _turn(2, word, initial, speaker)
    inquiry = _single(state['inquiries'])
    assert inquiry['inquiry_id'] == initial['inquiries'][0]['inquiry_id']
    fields = inquiry['fields']
    assert fields['our_direction'] == direction
    assert fields.get('our_direction_source') != 'default_bid'
    assert fields.get('yield_pct') is None and fields.get('volume_wan') is None
    _check_counter_empty(fields)
    assert not result['deal_results'] and not state['deals']


@pytest.mark.parametrize('word, speaker', [('不给', 'sent'), ('不点', 'received'), ('不要', 'received')])
def test_negated_action_cannot_establish_a_new_side_or_deal(word, speaker):
    initial, _, _ = _turn(1, f'{BOND} 多少')
    state, result, _ = _turn(2, word, initial, speaker)
    inquiry = _single(state['inquiries'])
    assert inquiry['inquiry_id'] == initial['inquiries'][0]['inquiry_id']
    assert inquiry['fields']['our_direction'] == 'bid'
    _check_counter_empty(inquiry['fields'])
    assert not state['deals'] and not result['deal_results']


@pytest.mark.parametrize('word, speaker', [('给', 'sent'), ('点', 'received'), ('要', 'received')])
def test_one_word_reply_to_closed_trade_neither_reopens_nor_amends_it(word, speaker):
    before, _, _ = _turn(1, f'{CODE} {BOND} bid 2.176 2400万')
    booked, _, _ = _turn(2, TICKET, before, 'received')
    assert _single(booked['inquiries'])['status'] == 'filled'
    state, result, _ = _turn(3, word, booked, speaker, reply_to_message_id='d1')
    assert state['deals'] == booked['deals']
    assert state['inquiries'] == booked['inquiries']
    assert not result['amendment_results'] and not result['deal_results']


def test_default_does_not_pick_a_side_from_a_two_sided_order_book():
    initial, _, _ = _turn(1, f'{BOND} 2400万')
    state, result, _ = _turn(2, f'{BOND} 2.198/2.183 1800/3600', initial, 'received')
    fields = _single(state['inquiries'])['fields']
    assert fields['our_direction'] == 'bid'
    assert fields.get('counter_yield_pct') is None and fields.get('counter_volume_wan') is None
    assert fields.get('yield_pct') is None and fields['volume_wan'] == 2400
    assert (fields['counter_market_bid_yield_pct'], fields['counter_market_ofr_yield_pct']) == (2.198, 2.183)
    assert (fields['counter_market_bid_volume_wan'], fields['counter_market_ofr_volume_wan']) == (1800, 3600)
    assert fields['counter_market_quote_id'] == _single(result['quote_results'])['quote_id']
    assert not state['deals']


@pytest.mark.parametrize('reply, side, rate, amount', [
    ('bid 2.198', 'ofr', 2.198, 1800), ('ofr 2.183', 'bid', 2.183, 3600),
    ('bid 2.183', 'ofr', 2.183, None), ('ofr 2.198', 'bid', 2.198, None),
    ('bid 2.189', 'ofr', 2.189, None), ('ofr 2.189', 'bid', 2.189, None),
])
def test_after_default_only_same_side_same_price_can_supply_quantity(reply, side, rate, amount):
    first, _, _ = _turn(1, f'{BOND} 2400万')
    book, _, _ = _turn(2, f'{BOND} 2.198/2.183 1800/3600', first, 'received')
    initial = _single(book['inquiries'])
    assert initial['fields'].get('counter_yield_pct') is None
    assert initial['fields'].get('counter_volume_wan') is None
    state, result, _ = _turn(3, reply, book, 'received')
    inquiry = _single(state['inquiries'])
    fields = inquiry['fields']
    assert inquiry['inquiry_id'] == initial['inquiry_id']
    assert fields['our_direction'] == side
    assert (fields['counter_yield_pct'], fields.get('counter_volume_wan')) == (rate, amount)
    assert (fields.get('yield_pct'), fields['volume_wan']) == (None, 2400)
    assert not result['deal_results']


TERMINAL_ROW = f'2.7Y {CODE} {BOND} 2.198/2.183 1800/3600 AAA 中债估值2.190 10:27:53'


def test_terminal_board_is_information_when_sent_and_ignored_only_for_unsolicited_counter():
    own_state, sent, _ = _turn(1, TERMINAL_ROW)
    assert not own_state['quotes'] and not own_state['inquiries'] and not own_state['deals']
    mention = _single(sent['message_analysis']['bond_mentions'])
    assert (mention['bond_name'], mention['bond_code'], mention['market']) == (BOND, '256819', 'SH')
    assert not sent['message_analysis'].get('ignored_reason')
    empty, incoming, _ = _turn(1, TERMINAL_ROW, speaker='received')
    assert incoming['message_analysis']['ignored_reason'] == 'MARKET_SCREEN'
    assert not empty['quotes'] and not empty['inquiries'] and not empty['deals']
    assert not incoming.get('business_rows')


def test_own_inquiry_and_explicit_reply_preserve_the_requested_board_leg():
    initial, _, _ = _turn(1, f'{BOND} bid 2.176 2400万')
    state, result, _ = _turn(2, TERMINAL_ROW, initial, 'received', reply_to_message_id='d1')
    assert not result['message_analysis'].get('ignored_reason')
    inquiry = _single(state['inquiries'])
    quote = _single(result['quote_results'])
    assert inquiry['inquiry_id'] == initial['inquiries'][0]['inquiry_id']
    fields = inquiry['fields']
    assert (fields['our_direction'], fields['yield_pct'], fields['volume_wan']) == ('bid', 2.176, 2400)
    assert (fields['counter_yield_pct'], fields['counter_volume_wan']) == (2.183, 3600)
    assert fields['counter_market_quote_id'] == quote['quote_id'] and fields['counter_market_source_message_id'] == 'd2'


def test_standalone_offer_negotiation_and_complete_receipt_remain_linked():
    first, r1, _ = _turn(1, f'ofr {BOND} 2.176 2400万', speaker='received')
    quote = _single(r1['quote_results'])
    inquiry = _single(first['inquiries'])
    assert inquiry['fields']['our_direction'] == 'bid'
    assert inquiry['fields']['counter_market_quote_id'] == quote['quote_id']
    assert inquiry['fields'].get('yield_pct') is None
    second, _, _ = _turn(2, f'{BOND} bid 2.174 2400万', first, reply_to_message_id='d1')
    current = _single(second['inquiries'])
    assert current['inquiry_id'] == inquiry['inquiry_id']
    assert (current['fields']['yield_pct'], current['fields']['counter_yield_pct']) == (2.174, 2.176)
    assert not second['deals']
    settled, receipt, _ = _turn(3, TICKET.replace('2.176%', '2.174%'), second, 'received')
    assert _single(receipt['deal_results'])['inquiry_id'] == inquiry['inquiry_id']
    assert _single(settled['deals'])['fields']['our_direction'] == 'bid'
    assert _single(settled['inquiries'])['fields']['filled_volume_wan'] == 2400


@pytest.mark.parametrize('initial', [NEUTRAL, f'{BOND} 2400万'])
def test_explicit_take_after_default_bid_uses_same_securitys_actual_offer(initial):
    active, _, _ = _turn(1, initial)
    book, result, _ = _turn(2, f'{BOND} 2.198/2.183 1800/3600', active, 'received')
    quote = _single(result['quote_results'])
    live = _single(book['inquiries'])
    assert live['fields'].get('counter_yield_pct') is None
    assert live['fields'].get('counter_volume_wan') is None
    accepted, _, _ = _turn(3, '点', book)
    inquiry = _single(accepted['inquiries'])
    fields = inquiry['fields']
    assert inquiry['inquiry_id'] == live['inquiry_id']
    assert fields['counter_market_quote_id'] == quote['quote_id']
    assert (fields['our_direction'], fields['yield_pct'], fields['volume_wan']) == ('bid', 2.183, 2400)
    assert (fields['counter_yield_pct'], fields['counter_volume_wan']) == (2.183, 3600)
