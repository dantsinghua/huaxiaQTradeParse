"""同券价量复述与独立报价、机器人确认及分笔回单的合成回归。"""

import json

import pytest

from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


def _step(text, n, wire='{}', *, sent=False):
    message = {'message_id': f'm{n}', 'conversation_id': 'private-lot-test', 'conversation_type': 'single',
               'sender_id': 'self' if sent else 'peer', 'message_direction': 'sent' if sent else 'received',
               'message_time': f'2026-12-21T11:00:{n:02d}', 'raw_text': text}
    result = prepare_spot_context(json.dumps(message), wire)
    return loads_workflow_object(result['result_json'], 'result'), result['state_json']


def _robot(code='251234567.IB', price='2.125', side='bid', note=''):
    return f'债券代码: {code} 债券名称: 25云林03 金额: 1300 价格: {price} 交易方向: {side} DONE {note}'


@pytest.mark.parametrize('side', ['ofr', 'bid'])
def test_recap_then_explicit_same_price_binds_only_the_real_offer_until_receipt(side):
    our = 'bid' if side == 'ofr' else 'ofr'
    first, wire = _step(f'251234568.IB 25河桥03 2.125 {our} 5000', 1, sent=True)
    original = first['current_results'][0]
    text = '251234567.IB 25云林03 2.125 1300\n' + f'251234567.IB 25云林03 2.125 {side} 3000'
    result, wire = _step(text, 2, wire)
    assert len(result['quote_results']) == 2
    assert len(result['current_results']) == 2
    live = result['current_results'][-1]
    assert result['message_analysis']['target_inquiry_ids'] == [live['inquiry_id']]
    assert live['related_quote_ids'] == [result['quote_results'][1]['quote_id']]
    assert live['fields']['our_direction'] == our
    assert live['fields']['yield_pct'] is live['fields']['volume_wan'] is None
    assert (live['fields']['counter_yield_pct'], live['fields']['counter_volume_wan']) == (2.125, 3000)
    confirm, wire = _step(_robot(side=our, note='如要素无误请回复'), 3, wire, sent=True)
    deal = confirm['deal_results'][0]
    assert deal['inquiry_id'] == live['inquiry_id']
    assert not deal.get('credited_volume_wan')
    second, wire = _step(_robot(side=our, note='二次确认'), 4, wire, sent=True)
    assert second['deal_results'][0]['deal_id'] == deal['deal_id']
    parties = '远桥证券 卖给 华夏理财' if our == 'bid' else '华夏理财 卖给 远桥证券'
    ticket = '251234567 25云林03 2.125 1300万 今天+0 ' + parties
    report, wire = _step(ticket, 5, wire)
    final = report['deal_results'][0]
    assert final['deal_id'] == deal['deal_id']
    assert final['inquiry_id'] == live['inquiry_id'] and final['credited_volume_wan'] == 1300
    again, wire = _step(ticket, 6, wire)
    state = loads_workflow_object(wire, 'state')
    assert not again['deal_results']
    assert state['inquiries'][0]['inquiry_id'] == original['inquiry_id']
    assert not state['inquiries'][0]['fields']['filled_volume_wan']
    order = state['inquiries'][-1]
    # 2026-12-23 口径（AGENTS.md）：正式回单 1300 即按实成量一次结案（remaining=0），原对手 3000 留于快照。
    assert order['status'] == 'filled'
    assert (order['fields']['filled_volume_wan'], order['fields']['remaining_volume_wan']) == (1300, 0)
    assert final['proposal_before_confirmation']['counter_volume_wan'] == 3000


@pytest.mark.parametrize('first', [
    '251234567.IB 25云林03 2.125 ofr 1300',
    '251234567.IB 25云林03 2.125 bid 1300',
    '251234568.IB 25云林03 2.125 1300',
    '251234567.SH 25云林03 2.125 1300',
    '251234567.IB 25云林05 2.125 1300',
    '251234567.IB 25云林03 2.155 1300',
    '251234567.IB 25云林03 2.125 3500',
    '251234567.IB 25云林03 2.125 1300 请示',
])
def test_two_real_price_levels_other_identities_or_unavailable_quantity_never_create_a_directed_order(first):
    result, _ = _step(first + '\n251234567.IB 25云林03 2.125 ofr 3000', 1)
    assert not result['message_analysis']['target_inquiry_ids']
    assert not result['current_results']


def test_same_name_market_and_matched_terms_do_not_override_explicitly_different_codes():
    start, wire = _step('251234568 25云林03 2.125 bid 1300', 1, sent=True)
    oral, wire = _step('done', 2, wire)
    report, wire = _step(_robot(note='二次确认'), 3, wire, sent=True)
    assert not report['deal_results'][0]['inquiry_id']
    assert report['deal_results'][0]['deal_id'] != oral['deal_results'][0]['deal_id']
    state = loads_workflow_object(wire, 'state')
    assert state['inquiries'][0]['inquiry_id'] == start['current_results'][0]['inquiry_id']
    assert state['inquiries'][0]['fields']['bond_code'] == '251234568'
    assert not state['inquiries'][0]['fields']['filled_volume_wan']
