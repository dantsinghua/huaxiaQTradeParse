"""用独立合成消息验证制式行情、确认方向、重复分单和分配。"""
from __future__ import annotations

import json

import pytest

from huaxia.spot_bond_parser import parse_market_quotes
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object
from tests.spot_market_receipt_checks import is_unsolicited_terminal_block


ROW = '2.7Y 256819.SH 26云坪05 2.198/2.183 1800/3600 AAA 中债估值2.190 10:27:53'
BOARD = ' '.join(ROW.replace('256819', str(256810 + i)).replace('云坪05', f'云坪0{i}') for i in range(1, 7))
ORDER = '26云坪05 bid 2.176 2400万'
CONFIRMATION = '256819.SH 26云坪05 2.176% 2400万 12.21+0 远湾证券 出给 华夏理财合盈37号 约定号 789202'


def _turn(index, text, prior=None, direction='received', **extra):
    message = {
        'conversation_id': 'private-controls-22', 'message_id': f'control-{index}',
        'message_time': f'2026-12-21T09:20:{index:02d}+08:00',
        'source_account_id': 'local-controls', 'sender_id': direction,
        'message_direction': direction, 'conversation_type': 'single',
        'llm_enabled': False, 'raw_text': text, **extra,
    }
    packed = prepare_spot_context(json.dumps(message), json.dumps(prior or {}))
    assert packed['fast'] == 'yes' and packed['processing_status'] != 'security_blocked'
    return loads_workflow_object(packed['result_json'], 'result'), loads_workflow_object(packed['state_json'], 'state')


@pytest.mark.parametrize('text, number', [(ROW, 1), (BOARD, 6)])
def test_receiving_a_full_board_does_not_create_orders_or_drop_sent_identity(text, number):
    assert is_unsolicited_terminal_block(text)
    assert len(parse_market_quotes(text)[0]) == number
    incoming, state = _turn(1, text)
    if number == 1:
        assert incoming['message_analysis']['ignored_reason'] == 'MARKET_SCREEN'
        assert not any(incoming.get(k) for k in (
            'business_rows', 'deal_results', 'amendment_results', 'current_results', 'quote_results',
        ))
        assert not state['deals'] and not state['quotes'] and not state['inquiries']
    else:
        # 2026-12-23 口径：多券制式盘口（含粘在一行的多张盘口）分档保留为行情，仍不得建询价或成交。
        assert not incoming['message_analysis'].get('ignored_reason')
        assert len(incoming['quote_results']) == number
        assert len(state['quotes']) == number
        assert not any(incoming.get(k) for k in ('deal_results', 'amendment_results', 'current_results'))
        assert not state['deals'] and not state['inquiries']
    sent, own = _turn(1, text, direction='sent')
    assert not sent['message_analysis'].get('ignored_reason')
    assert len(sent['message_analysis']['bond_mentions']) == number
    assert not own['quotes'] and not own['deals'] and not own['inquiries']


def test_plain_two_sided_market_and_inquiry_reply_keep_their_prices():
    plain = ROW.replace(' AAA 中债估值2.190 10:27:53', '')
    assert not is_unsolicited_terminal_block(plain)
    result, _ = _turn(1, plain)
    quote, = result['quote_results']
    assert (quote['fields']['bid_yield_pct'], quote['fields']['ofr_yield_pct']) == (2.198, 2.183)
    _, active = _turn(1, ORDER, direction='sent')
    reply, state = _turn(2, ROW, active, reply_to_message_id='control-1')
    assert not reply['message_analysis'].get('ignored_reason')
    inquiry, = state['inquiries']
    assert inquiry['inquiry_id'] == active['inquiries'][0]['inquiry_id']
    f = inquiry['fields']
    assert (f['yield_pct'], f['volume_wan'], f['counter_yield_pct'], f['counter_volume_wan']) == (2.176, 2400, 2.183, 3600)


def test_counter_take_confirms_explicit_own_bid_without_booking_before_receipt():
    _, active = _turn(1, ORDER, direction='sent')
    response, matched = _turn(2, '点', active)
    inquiry, = matched['inquiries']
    assert response['message_analysis']['primary_intent'] == 'MATCH_CONFIRM'
    assert (inquiry['fields']['our_direction'], inquiry['status']) == ('bid', 'matched')
    assert not matched['deals'] and not response['deal_results']
    assert not any(i['code'] == 'COUNTER_DIRECTION_CONFLICT' for i in response['issues'])
    receipt, booked = _turn(3, CONFIRMATION, matched)
    deal, = booked['deals']
    assert deal['deal_id'] == receipt['deal_results'][0]['deal_id']
    assert (deal['fields']['our_direction'], deal['fields']['volume_wan']) == ('bid', 2400)


def test_same_action_with_no_own_quote_only_supplies_direction():
    _, active = _turn(1, '26云坪05 多少', direction='sent')
    response, state = _turn(2, '点', active)
    inquiry, = state['inquiries']
    assert inquiry['fields']['our_direction'] == 'ofr'
    assert not state['deals'] and not response['deal_results']


SPLIT = '252737.SH 26泽宁03 2.195% 5000万 12.21+0 云晟银行 出给 华夏理财'
BATCH = '\n'.join(f'{i}) {text}' for i, text in enumerate((
    '252735.SH 26宁岳01 2.135% 4300万 12.21+0 远湾证券 出给 华夏理财',
    '252736.SH 26江华09 2.192% 3300万 12.21+0 琪阳基金 出给 华夏理财',
    SPLIT, SPLIT,
    '252738.SH 26新浦05 2.163% 4100万 12.21+0 临木证券 出给 华夏理财合盈46号',
), 1))
INSTRUCTION = '泽宁 中诚配置12号、华能瑞诚26号各放5k，剩下的全部放汇鑫49号'


def _batch():
    _, prior = _turn(1, '252739.SH 26江澜03 2.142% 2800万 12.21+0 和韵银行 出给 华夏理财')
    _, active = _turn(2, '252737.SH 26泽宁03 bid 2.195 10000万', prior, 'sent')
    original, booked = _turn(3, BATCH, active)
    assert len(original['deal_results']) == 5
    assert len({d['deal_id'] for d in booked['deals']}) == 6
    assert booked['inquiries'][0]['fields']['filled_volume_wan'] == 10000
    return booked


def test_two_distinct_fills_are_allocated_separately_and_only_same_batch_gets_remainder():
    booked = _batch()
    result, state = _turn(4, INSTRUCTION, booked, 'sent')
    assert not result['deal_results'] and not result['issues']
    assert state['deals'][0] == booked['deals'][0]
    assert state['deals'][-1] == booked['deals'][-1]
    assert state['deals'][-1]['fields']['our_account_raw'] == '华夏理财合盈46号'
    expected = [('汇鑫49号', 4300), ('汇鑫49号', 3300), ('中诚配置12号', 5000), ('华能瑞诚26号', 5000)]
    for ordinal, (product, qty) in enumerate(expected, 1):
        current = state['deals'][ordinal]
        assert current['deal_id'] == booked['deals'][ordinal]['deal_id']
        assert current['version'] == booked['deals'][ordinal]['version'] + 1
        part, = current['fields']['account_allocations']
        assert (part['account'], part['volume_wan']) == (product, qty)
    fields = state['inquiries'][0]['fields']
    assert [(a['account'], a['volume_wan']) for a in fields['account_allocations']] == expected[-2:]
    assert (fields['filled_volume_wan'], fields['remaining_volume_wan']) == (10000, 0)
    again, replay = _turn(5, INSTRUCTION, state, 'sent')
    assert not again['amendment_results'] and replay['deals'] == state['deals']


def test_overallocation_still_rejects_all_changes():
    booked = _batch()
    result, after = _turn(4, INSTRUCTION.replace('5k', '6k'), booked, 'sent')
    assert any(i['code'] == 'DEAL_ALLOCATION_VOLUME_CONFLICT' for i in result['issues'])
    assert not result['deal_results'] and not result['amendment_results']
    assert after['deals'] == booked['deals'] and after['inquiries'] == booked['inquiries']
