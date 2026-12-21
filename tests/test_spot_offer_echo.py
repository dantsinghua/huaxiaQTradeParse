"""私聊复述本方卖价与独立单边报价的边界，全为合成输入。"""
import json
import pytest

from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


def send(n, text, state='{}', sent=False, **kw):
    m = {'message_id': f'm{n}', 'message_time': f'2026-12-21T10:09:{n:02d}+08:00',
         'message_direction': 'sent' if sent else 'received', 'sender_id': 'mine' if sent else 'peer',
         'conversation_id': 'private-echo', 'conversation_type': 'single', 'raw_text': text,
         'source_account_id': 'demo', 'our_trader_name': '测试甲', 'counterparty_name': '测试乙', **kw}
    pack = prepare_spot_context(json.dumps(m), state)
    return loads_workflow_object(pack['result_json'], 'result'), pack['state_json']


def unpack(wire):
    return loads_workflow_object(wire, 'state')


@pytest.mark.parametrize('offer,reply', [
    ('25云岭02 2.26 ofr 5000', '25云岭02 2.26 出2000'),
    ('25云岭02 2.26 出5000', 'ofr 25云岭02 2.26 5000'),
    ('182991.SH 25云岭02 2.26 ofr 5000', '182991.SH 25云岭02 2.26 ofr 3000'),
    ('182991.SH 25云岭02 ofr 净价100.36 5000', 'ofr 182991.SH 25云岭02 净价100.36 2000'),
    ('182991.SH 25云岭02 ofr 净价100.36 5000万', '182991.SH 25云岭02 OFR 净价100.36 2000万'),
    ('182991.SH 25云岭02 ofr 净价100.36 5000万', '182991.SH 25云岭02 OFR 100.36 2000万'),
    ('182991.SH 25云岭02 ofr 全价100.36 5000万', '182991.SH 25云岭02 OFR 全价100.36 2000万'),
])
def test_echo_reprices_the_counter_leg_on_this_turn_without_a_deal(offer, reply):
    first, state = send(1, offer, sent=True)
    iid = first['message_analysis']['target_inquiry_ids'][0]
    result, state = send(2, reply, state)
    assert result['message_analysis']['target_inquiry_ids'] == [iid]
    assert result['deal_results'] == []
    order, = unpack(state)['inquiries']
    q, = result['quote_results']
    price = 'net_price' if '净价' in offer else 'full_price' if '全价' in offer else 'yield_pct'
    size = int(reply.rstrip('万')[-4:])
    f = order['fields']
    assert q['fields']['quote_side'] == 'bid'
    assert q['fields']['echo_of_message_id'] == 'm1'
    assert q['fields']['bid_volume_wan'] == f['counter_volume_wan'] == size
    assert q['fields'].get('ofr_volume_wan') is None and q['fields'].get('ofr_yield_pct') is None
    assert f['our_direction'] == 'ofr' and f['volume_wan'] == 5000
    assert f[price] == f['counter_' + price] == (2.26 if price == 'yield_pct' else 100.36)
    assert f['counter_market_quote_side'] == 'bid'
    assert f['counter_market_bid_volume_wan'] == size and f['counter_market_ofr_volume_wan'] is None
    assert f['counter_market_quote_id'] == q['quote_id']
    assert f['counter_market_source_message_id'] == 'm2' and not f['filled_volume_wan']
    assert order['status'] == 'negotiating'
    assert not any(row.get('deal_id') for row in result['business_rows'])


def test_two_open_offers_and_their_size_replies_remain_separate():
    _, state = send(1, '25云岭02 2.26 ofr 5000', sent=True)
    _, state = send(2, '25风泽01 2.38 ofr 4000', state, sent=True)
    for n, name, rate, volume, slot in [(3, '25风泽01', 2.38, 1000, 1), (5, '25云岭02', 2.26, 5000, 0)]:
        echo, state = send(n, f'{name} {rate} 出{volume}', state)
        order = unpack(state)['inquiries'][slot]
        assert echo['message_analysis']['target_inquiry_ids'] == [order['inquiry_id']]
        assert order['fields']['counter_volume_wan'] == volume
        assert order['fields']['counter_yield_pct'] == rate
        after, state = send(n + 1, f'要{volume}', state)
        assert not after['deal_results']
        assert unpack(state)['inquiries'][slot]['fields']['counter_market_bid_volume_wan'] == volume
    assert len(unpack(state)['inquiries']) == 2


@pytest.mark.parametrize('text,kw', [
    ('25云岭03 2.26 出2000', {}), ('25云岭02 2.22 出2000', {}),
    ('25云岭02 2.26 出2000', {'message_time': '2026-12-22T10:00:00+08:00'}),
    ('25云岭02 2.26 出2000', {'message_time': '2026-12-21T10:17:00+08:00'}),
    ('25云岭02 我也出2000 2.26', {}), ('25云岭02 2.26 出2000吗', {}),
    ('25云岭02 2.26 出2000\n25风泽01 2.29 出3000', {}),
    ('182992.SH 25云岭02 2.26 出2000', {}),
    ('182991.IB 25云岭02 2.26 出2000', {}),
    ('182991.SH 25云岭02 另出2000 2.26', {}),
    ('182991.SH 25云岭02 OFR 2.2600001 2000万', {}),
])
def test_unrelated_orders_own_statement_or_question_cannot_create_a_counter_bid(text, kw):
    _, state = send(1, '182991.SH 25云岭02 2.26 ofr 5000', sent=True)
    current, state = send(2, text, state, **kw)
    assert not any(x['fields'].get('echo_of_message_id') for x in current['quote_results'])
    assert not any(x['fields'].get('bid_yield_pct') for x in current['quote_results'])
    assert not current['deal_results']


def test_closed_order_is_not_available_for_a_new_offer_echo():
    _, state = send(1, '182991.SH 25云岭02 2.26 ofr 5000', sent=True)
    sale, state = send(2, '182991.SH 25云岭02 2.26 5000万 今天+0 华夏理财 卖给 澄溪证券', state)
    assert sale['deal_results']
    result, state = send(3, 'ofr 25云岭02 2.26 2000', state)
    assert not result['deal_results']
    assert result['quote_results'][0]['fields']['quote_side'] == 'ofr'


@pytest.mark.parametrize('sent', [True, False])
@pytest.mark.parametrize('word', ['成交', 'done'])
def test_unchanged_echo_stays_bid_and_confirmation_never_expands_echo_size(sent, word):
    _, state = send(1, '182991.SH 25云岭02 2.26 ofr 5000', sent=True)
    for n in (2, 3):
        result, state = send(n, '182991.SH 25云岭02 OFR 2.26 1800万', state)
        q, = result['quote_results']
        assert q['fields']['quote_side'] == 'bid'
        assert q['fields']['bid_volume_wan'] == 1800 and q['fields']['echo_of_message_id'] == 'm1'
    confirmed, state = send(4, word, state, sent)
    d, = confirmed['deal_results']
    assert d['fields']['volume_wan'] == 1800 and d['fields']['our_direction'] == 'ofr'
    assert d['proposal_before_confirmation']['volume_wan'] == 5000
    assert d['proposal_before_confirmation']['counter_volume_wan'] == 1800
    repeat, state = send(5, word, state, not sent)
    assert len(unpack(state)['deals']) == 1


def test_unchanged_echo_rejects_overfill_and_retains_counter_size_on_plain_ack():
    _, state = send(1, '25云岭02 ofr 2.26 5000万', sent=True)
    _, state = send(2, '25云岭02 OFR 2.26 1800万', state)
    response, state = send(3, '好', state)
    assert not response['deal_results']
    assert unpack(state)['inquiries'][0]['fields']['counter_volume_wan'] == 1800
    oversized, _ = send(4, '成交3000万', state)
    assert not oversized['deal_results']
    assert any(i['code'] == 'DEAL_VOLUME_CONFLICT' for i in oversized['issues'])


@pytest.mark.parametrize('words', ['有客户出', '代客出', '本司出', '这边出', '还有人出', '我方 OFR', '主动卖出',
                                   '青池银行出', '云岸基金出', '广桥理财出', '启林证券 OFR', '晨峰资管卖'])
def test_explicit_other_seller_is_not_repeating_the_traders_price(words):
    _, state = send(1, '182991.SH 25云岭02 ofr 2.26 5000万', sent=True)
    result, _ = send(2, f'182991.SH 25云岭02 {words} 2.26 1800万', state)
    assert not any(q['fields'].get('echo_of_message_id') for q in result['quote_results'])
    assert not result['deal_results']


def test_counterparty_named_as_seller_is_not_echoing_us():
    opts = {'counterparty_institution': '澄溪证券'}
    _, state = send(1, '182991.SH 25云岭02 ofr 2.26 5000万', sent=True, **opts)
    result, _ = send(2, '182991.SH 25云岭02 澄溪证券出 2.26 1800万', state, **opts)
    quote, = result['quote_results']
    assert quote['fields']['quote_side'] == 'ofr' and not quote['fields'].get('echo_of_message_id')


def test_same_transport_id_does_not_project_an_inquiry_a_second_time():
    from huaxia.bond_parser.business_view import build_bond_business_rows
    from huaxia.msg_receiver_service import build_spot_ui_view

    _, state = send(1, '182991.SH 25云岭02 ofr 2.26 5000万', sent=True)
    text = 'ofr 182991.SH 25云岭02 2.26 1800万'
    original, state = send(2, text, state)
    assert original['business_rows']
    repeat, after = send(2, text, state)
    assert repeat['message_intents'] == ['DUPLICATE_IGNORED']
    assert unpack(state) == unpack(after)
    assert not repeat['business_rows'] and not repeat.get('entity_lookup_requests')
    event = dict(repeat, state=unpack(after))
    message = {'message_id': 'm2', 'message_direction': 'received', 'raw_text': text}
    assert not build_bond_business_rows(event, message=message)
    view = build_spot_ui_view(message, event, 1)
    assert not any(i['is_current_turn'] for i in view['active_inquiries'])
