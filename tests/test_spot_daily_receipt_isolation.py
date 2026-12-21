"""现券私聊按当日证据挂接回单，跨日改成交只认唯一消息引用。全部为自造数据。"""

from copy import deepcopy
import json

import pytest

from huaxia.spot_bond_context import process_spot_message
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


BOND = '257516.SH 26昕岭07'
BOARD = BOND + ' OFR 2.316% 3200万'
BOARD_ONLY = BOARD + ' 中债估值2.305'
RECEIPT = BOND + ' 2.316% 3200万 12.22+0 秋宁证券 出给 华夏理财合盈73号 约定号 685341'
YESTERDAY = RECEIPT.replace('12.22', '12.21')


def _turn(seq, text, state=None, *, sent=False, day=22, workflow=False, **overrides):
    msg = {
        'conversation_type': 'single',
        'conversation_id': 'private-daily',
        'source_account_id': 'local-a',
        'counterparty_id': 'outside-c',
        'sender_id': 'local-a' if sent else 'outside-c',
        'message_direction': 'sent' if sent else 'received',
        'message_id': f'd{seq}',
        'message_time': f'2026-12-{day}T10:32:{seq:02d}+08:00',
        'content_type': 'text',
        'raw_text': text,
        'llm_enabled': False,
        **overrides,
    }
    if not workflow:
        return process_spot_message(msg, deepcopy(state or {}))
    wire = prepare_spot_context(json.dumps(msg), json.dumps(state or {}))
    result = loads_workflow_object(wire['result_json'], 'result')
    result['state'] = loads_workflow_object(wire['state_json'], 'state')
    return result


def _today(state):
    orders = [i for i in state['inquiries'] if i['created_message_id'] == 'd2']
    assert len(orders) == 1
    return orders[0]


def _confirmed(prior=None, *, workflow=False):
    previous = _turn(1, prior, day=21, workflow=workflow)['state'] if prior else {}
    offer = _turn(2, BOND + ' 给我', previous, sent=True, workflow=workflow)
    confirmed = _turn(3, '好的', offer['state'], workflow=workflow)['state']
    order = _today(confirmed)
    assert order['status'] == 'matched'
    assert order['unpriced_ack_message_id'] == 'd3'
    assert not confirmed['deals']
    fields = order['fields']
    assert (fields['bond_code'], fields['bond_name'], fields['our_direction']) == ('257516', '26昕岭07', 'bid')
    for prefix in ('', 'counter_', 'bid_', 'ofr_'):
        for key in ('yield_pct', 'net_price', 'full_price', 'volume_wan'):
            assert fields.get(prefix + key) is None
    return confirmed


@pytest.mark.parametrize('workflow', [False, True])
@pytest.mark.parametrize('prior', [
    None, BOARD, BOARD.replace('2.316', '2.342'), BOARD.replace('3200', '3300'),
    BOARD.replace('OFR', 'BID'), BOARD_ONLY, BOARD_ONLY.replace('2.316', '2.342'),
])
def test_only_today_private_confirmation_and_first_ticket_supply_terms(prior, workflow):
    state = _confirmed(prior, workflow=workflow)
    target = _today(state)['inquiry_id']
    if prior:
        assert len(state['quotes']) == 1 and state['quotes'][0]['status'] == 'expired'
    first = _turn(4, RECEIPT, state, workflow=workflow)
    assert len(first['deal_results']) == 1
    deal, = first['state']['deals']
    assert deal['inquiry_id'] == first['deal_results'][0]['inquiry_id'] == target
    assert deal['source_message_id'] == 'd4' and deal['trade_day'] == '2026-12-22'
    assert not deal.get('quote_id')
    assert deal['fields']['yield_pct'] == 2.316 and deal['fields']['volume_wan'] == 3200
    for seq in (4, 5):
        replay = _turn(seq, RECEIPT, first['state'], workflow=workflow)
        assert replay['state']['deals'] == [deal]
        for result in (first, replay):
            order = _today(result['state'])
            assert order['inquiry_id'] == target and order['receipt_terms_message_id'] == 'd4'
            assert order['status'] == 'filled'
            fields = order['fields']
            assert (fields['yield_pct'], fields['volume_wan']) == (2.316, 3200)
            assert (fields['filled_volume_wan'], fields['remaining_volume_wan']) == (3200, 0)
            assert not any(i['fields'].get('filled_volume_wan') for i in result['state']['inquiries']
                           if i['created_message_id'] == 'd1')


@pytest.mark.parametrize('text', ['给我', '2900', '上一笔改清算为+1', '上一笔量改为2900万'])
def test_untargeted_message_cannot_reactivate_yesterdays_only_bond(text):
    old = _turn(1, BOARD_ONLY, day=21)['state']
    assert len(old['quotes']) == 1 and not old['inquiries'] and not old['deals']
    new = _turn(2, text, old, sent=True)
    ack = _turn(3, '好的', new['state'])
    for result in (new, ack):
        assert not result['state']['inquiries'] and not result['state']['deals']
        assert not result['deal_results'] and not result['quote_results']
        assert not result['message_analysis'].get('target_inquiry_ids')
        assert result['state']['quotes'][0]['status'] == 'expired'
    receipt = _turn(4, RECEIPT, ack['state'])
    deal, = receipt['state']['deals']
    assert not deal.get('inquiry_id') and not deal.get('quote_id')
    assert not receipt['state']['inquiries']
    assert _turn(5, RECEIPT, receipt['state'])['state']['deals'] == [deal]


@pytest.mark.parametrize('change', ['no_ack', 'self_ack', 'changed', 'cancelled', 'duplicate',
                                   'sender', 'side', 'code', 'market', 'name'])
def test_an_expired_quote_cannot_override_a_conflict_today(change):
    prior = _turn(1, BOARD_ONLY, day=21)['state']
    state = _turn(2, BOND + ' 给我', prior, sent=True)['state']
    if change != 'no_ack':
        state = _turn(3, '好的', state, sent=change == 'self_ack')['state']
    if change in ('no_ack', 'self_ack'):
        assert not _today(state).get('unpriced_ack_message_id')
    else:
        assert _today(state)['unpriced_ack_message_id'] == 'd3'
    if change in ('changed', 'cancelled'):
        action = ' 改清算为+1' if change == 'changed' else ' 撤单'
        state = _turn(4, BOND + action, state, sent=True)['state']
        assert _today(state)['updated_message_id'] == 'd4'
        assert _today(state)['status'] == ('matched' if change == 'changed' else 'cancelled')
    if change == 'duplicate':
        second = deepcopy(_today(state))
        second['inquiry_id'] += '-another'
        state['inquiries'].append(second)
    ticket = {
        'side': RECEIPT.replace('秋宁证券 出给 华夏理财合盈73号', '华夏理财合盈73号 出给 秋宁证券'),
        'code': RECEIPT.replace('257516', '257517'),
        'market': RECEIPT.replace('.SH', '.IB'),
        'name': RECEIPT.replace('26昕岭07', '26昕岭08'),
    }.get(change, RECEIPT)
    extra = {'sender_id': 'outside-z'} if change == 'sender' else {}
    received = _turn(5, ticket, state, **extra)
    deal, = received['state']['deals']
    assert not deal.get('inquiry_id') and not deal.get('quote_id')
    assert len(received['state']['inquiries']) == len(state['inquiries'])
    for order in received['state']['inquiries']:
        assert not order.get('receipt_terms_message_id')
        assert not order['fields'].get('filled_volume_wan')
        assert order['fields'].get('yield_pct') is None and order['fields'].get('volume_wan') is None


@pytest.mark.parametrize('text', ['上一笔量改为2900万', '上一笔改清算为+1', '2900', '约定号685341 量改为2900万'])
@pytest.mark.parametrize('reference', [{'reply_to_message_id': 'd1'}, {'reply_reference': {'message_id': 'd1'}}])
def test_cross_day_amendment_needs_an_actual_message_reference(text, reference):
    state = _turn(1, YESTERDAY, day=21)['state']
    before, = state['deals']
    for missing in ({}, {'reply_to_message_id': 'absent'}, {'target_quote_id': before['deal_id']}):
        ignored = _turn(2, text, state, sent=True, **missing)
        assert not ignored['deal_results'] and ignored['state']['deals'] == [before]
    result = _turn(2, text, state, sent=True, **reference)
    after, = result['state']['deals']
    assert len(result['deal_results']) == 1
    assert after['deal_id'] == before['deal_id'] and after['version'] == before['version'] + 1
    assert after['source_message_id'] == 'd1' and after['updated_message_id'] == 'd2'
    assert after['trade_day'] == before['trade_day'] == '2026-12-21'
    assert after['trade_time'] == before['trade_time'] and after['trade_time']
    for key in ('bond_code', 'bond_name', 'our_direction', 'yield_pct'):
        assert after['fields'][key] == before['fields'][key]
    if '清算' in text:
        assert after['fields']['settlement_raw'] == '+1'
        assert after['fields']['volume_wan'] == before['fields']['volume_wan'] == 3200
    else:
        assert after['fields']['volume_wan'] == 2900
        assert after['fields']['settlement_raw'] == before['fields']['settlement_raw']


def test_cross_day_reference_to_two_receipts_must_not_modify_either():
    other = YESTERDAY.replace('685341', '685342')
    state = _turn(1, YESTERDAY + '\n' + other, day=21)['state']
    assert len(state['deals']) == len({d['deal_id'] for d in state['deals']}) == 2
    result = _turn(2, '量改为2900万', state, sent=True, reply_to_message_id='d1')
    assert not result['deal_results'] and result['state']['deals'] == state['deals']
