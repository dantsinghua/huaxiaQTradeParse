"""同日私聊成交后的短称退价续询。仅使用合成消息。"""

import copy
import json

import pytest

from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


def _message(n, text, *, sent=False, **extras):
    return dict({
        'conversation_id': 'private-current', 'conversation_type': 'single', 'message_id': f'm{n}',
        'message_direction': 'sent' if sent else 'received', 'message_time': f'2026-12-21T10:15:{n:02d}+08:00',
        'our_trader_name': '交易员甲', 'counterparty_name': '经纪乙', 'counterparty_institution': '远桥证券',
        'sender_name': '交易员甲' if sent else '经纪乙', 'raw_text': text,
    }, **extras)


def _receipt(n=1, name='25恒河永续债03', code='281234.SH', price='3.125'):
    return _message(n, f'{code} {name} {price} 1700万 华夏理财 卖给 远桥证券 约定号{800+n}')


def _wire(message, previous='{}'):
    output = prepare_spot_context(json.dumps(message), previous)
    return loads_workflow_object(output['result_json'], 'result'), output['state_json'], output


def _previous():
    history = [_receipt(), _receipt(2, '25星港02', '281239.SH', '1.63')]
    return [{k: v for k, v in row.items() if k not in ('conversation_type', 'conversation_id')} for row in history]


@pytest.mark.parametrize('body,rate,size', [
    ('恒河永续退135再出2300', 3.135, 2300),
    ('恒河永续 退 14 再出 2k', 3.14, 2000),
    ('恒河永续退到1425再出 0.35亿', 3.1425, 3500),
    ('恒河永续退 3.15 再出1800万', 3.15, 1800),
])
def test_prior_segment_only_supplies_the_matching_bond_and_reference_rate(body, rate, size):
    message = _message(3, body, sent=True, preceding_private_messages=_previous())
    before = copy.deepcopy(message)
    result, wire, output = _wire(message)
    state = loads_workflow_object(wire, 'state')
    assert message == before
    assert result['message_intents'] == ['NEW_INQUIRY']
    assert not result['deal_results'] and not result['quote_results'] and not result['amendment_results']
    assert len(state['inquiries']) == 1 and not state['deals'] and not state['quotes']
    assert set(state['sources']) == {'m3'}
    assert 'preceding_private_messages' not in output['message_json']
    order = state['inquiries'][0]
    f = order['fields']
    assert (f['bond_name'], f['bond_code'], f['market']) == ('25恒河永续债03', '281234', 'SH')
    # 2026-12-23 业务裁决（原第 246 条）：本方“退xxx再出yyy”从原成交取券与锚点价，产生新的本方 OFR。
    assert (f['our_direction'], f['yield_pct'], f['volume_wan']) == ('ofr', rate, size)
    assert f.get('counter_yield_pct') is f.get('counter_volume_wan') is None
    assert not order['related_quote_ids'] and order['source_message_ids'] == ['m3']
    assert output['fast'] == 'yes'
    row = result['business_rows'][0]
    assert (row['our_direction'], row['our_price'], row['our_volume_wan']) == ('ofr', rate, size)
    assert row['counter_price'] is None


def test_same_dialog_actual_deal_beats_unrelated_market_and_preceding_segment():
    _, state, _ = _wire(_receipt())
    _, state, _ = _wire(_message(2, 'OFR 281234.SH 25恒河永续债03 1.135 4200 请示'), state)
    old = loads_workflow_object(state, 'state')
    message = _message(3, '恒河永续退135再出2300', sent=True, preceding_private_messages=[
        _receipt(1, '25恒河永续债05', '281236.SH', '2.12'),
    ])
    result, wire, _ = _wire(message, state)
    new = loads_workflow_object(wire, 'state')
    assert old['deals'] == new['deals']
    assert not result['amendment_results'] and not result['deal_results']
    order = new['inquiries'][-1]
    assert not order['related_quote_ids']
    f = order['fields']
    # 2026-12-23 业务裁决（原第 246 条）：本方“退135再出2300”对应本方 OFR。
    assert (f['bond_code'], f['our_direction'], f['yield_pct'], f['volume_wan']) == ('281234', 'ofr', 3.135, 2300)
    assert not f.get('counter_volume_wan') and not f.get('counter_yield_pct')


@pytest.mark.parametrize('case', [
    'peer', 'trader', 'org', 'sender', 'sent', 'different_day', 'out_of_order', 'later', 'absent_time',
    'interrupted', 'multiple_bonds', 'multiple_rates', 'no_yield', 'wrong_term', 'quote_only', 'reply',
])
def test_invalid_adjacent_evidence_never_supplies_a_trade_price(case):
    past = _previous()
    extra = {}
    if case in ('peer', 'trader', 'sender', 'org'):
        key = {'peer': 'counterparty_name', 'trader': 'our_trader_name',
               'org': 'counterparty_institution', 'sender': 'sender_name'}[case]
        past[0][key] = '其他参与方'
    elif case == 'sent':
        past[0]['message_direction'] = 'sent'
    elif case == 'different_day':
        past[0]['message_time'] = '2026-12-20T23:59:58+08:00'
    elif case == 'out_of_order':
        past.reverse()
    elif case == 'later':
        past[0]['message_time'] = '2026-12-21T10:16:01+08:00'
    elif case == 'absent_time':
        past[0]['message_time'] = ''
    elif case == 'interrupted':
        past[1]['raw_text'] = '还在等结果'
    elif case == 'multiple_bonds':
        past[1] = _receipt(2, '25恒河永续债05', '281236.SH')
    elif case == 'multiple_rates':
        past[1] = _receipt(2, price='3.122')
    elif case == 'no_yield':
        past[0] = _receipt(price='净价101.89')
    elif case == 'wrong_term':
        past[0] = _receipt(name='25清泉永续债03')
    elif case == 'quote_only':
        past[0]['raw_text'] = 'OFR 281234.SH 25恒河永续债03 3.125 1700'
    elif case == 'reply':
        extra['reply_to_message_id'] = 'm2'
    msg = _message(3, '恒河永续退135再出2300', sent=True, preceding_private_messages=past, **extra)
    result, state, _ = _wire(msg)
    assert not result['message_analysis']['shorthand_recognitions']
    assert all(r['fields'].get('yield_pct') is None for r in result['current_results'])
    assert not loads_workflow_object(state, 'state')['deals']


def test_price_retreat_does_not_turn_an_ordinary_resale_into_a_bid():
    _, state, _ = _wire(_receipt())
    result, _, _ = _wire(_message(2, '恒河永续再出2300', sent=True), state)
    assert result['current_results'][-1]['fields']['our_direction'] == 'ofr'


def test_a_same_dialog_market_quote_is_not_a_previous_trade():
    _, state, _ = _wire(_message(1, 'OFR 281234.SH 25恒河永续债03 3.125 1700 请示'))
    result, _, _ = _wire(_message(2, '恒河永续退135再出2300', sent=True), state)
    assert not result['message_analysis']['shorthand_recognitions']
    assert not any(r['fields'].get('yield_pct') is not None for r in result['current_results'])


def test_same_dialog_confirmed_oral_deal_can_seed_a_fresh_bid_without_reusing_its_order():
    _, state, _ = _wire(_message(1, '281234.SH 25恒河永续债03 ofr 3.125 1700', sent=True))
    _, state, _ = _wire(_message(2, 'done'), state)
    before = loads_workflow_object(state, 'state')
    assert before['deals'][0]['confirmation_stage'] == 'oral_done'
    result, next_state, _ = _wire(_message(3, '恒河永续退135再出2300', sent=True), state)
    after = loads_workflow_object(next_state, 'state')
    assert before['deals'] == after['deals']
    assert len(after['inquiries']) == 2
    assert after['inquiries'][0] == before['inquiries'][0]
    assert result['message_analysis']['target_inquiry_ids'] == [after['inquiries'][1]['inquiry_id']]
    f = after['inquiries'][1]['fields']
    # 2026-12-23 业务裁决（原第 246 条）：本方“退135再出2300”对应本方 OFR，且不复用原成交/询价编号。
    assert (f['bond_code'], f['our_direction'], f['yield_pct'], f['volume_wan']) == ('281234', 'ofr', 3.135, 2300)


@pytest.mark.parametrize('own,peer', [('我方', '对手方'), ('交易员甲', '对方'), ('本方', '经纪乙'), ('匿名', '匿名')])
def test_generic_roles_are_never_private_party_evidence(own, peer):
    prior = [dict(m, sender_name=peer, our_trader_name=own, counterparty_name=peer) for m in _previous()]
    result, _, _ = _wire(_message(3, '恒河永续退135再出2300', sent=True, sender_name=own,
                                  our_trader_name=own, counterparty_name=peer, preceding_private_messages=prior))
    assert not result['current_results'] and not result['message_analysis']['shorthand_recognitions']
