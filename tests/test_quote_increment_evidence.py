"""上一轮报价明确、同券同侧，才承接对方明确要量的价格。"""
from copy import deepcopy

import copy

import pytest

from huaxia.spot_bond_context import _renewed_counter_price, process_spot_message


def step(n, text, state=None, received=False):
    m = dict(message_id='u'+str(n), message_time=f'2026-12-21T10:00:{n:02}+08:00',
             conversation_id='unit-confirm', conversation_type='single',
             raw_text=text, message_direction='received' if received else 'sent',
             sender_id='peer' if received else 'local')
    return process_spot_message(m, state)


def _assert_echoed_bid(state, *, counter_volume=1000):
    # 同券同价复述本方卖盘时，对方即为买盘。随后改量只改变议价量。
    order, = state['inquiries']
    market, = state['quotes']
    fields = order['fields']
    assert fields['our_direction'] == 'ofr'
    assert fields['yield_pct'] == fields['counter_yield_pct'] == 2.31
    assert fields['volume_wan'] == 3000 and fields['counter_volume_wan'] == counter_volume
    assert fields['counter_market_bid_yield_pct'] == 2.31
    assert fields['counter_market_bid_volume_wan'] == 1000
    assert fields.get('counter_market_ofr_yield_pct') is None
    assert fields.get('counter_market_ofr_volume_wan') is None
    assert fields['counter_market_source_message_id'] == state['seen_message_ids'][1]
    assert fields['counter_market_quote_id'] == market['quote_id']
    assert market['fields']['quote_side'] == 'bid'
    assert market['fields']['bid_yield_pct'] == 2.31 and market['fields']['bid_volume_wan'] == 1000
    assert not state['deals']


def test_accepting_part_of_a_known_offer_does_not_create_a_trade():
    s = step(1, '26海风02 2.31 出3000')['state']
    next_turn = step(2, 'ofr 26海风02 2.31 1000', s, True)
    previous = next_turn['state']['inquiries'][0]['fields']
    assert previous['our_direction'] == 'ofr' and previous['counter_yield_pct'] == 2.31
    _assert_echoed_bid(next_turn['state'])
    res = step(3, '我要1000', next_turn['state'], True)
    f = res['state']['inquiries'][0]['fields']
    assert f['counter_yield_pct'] == f['yield_pct'] == 2.31
    assert f['counter_volume_wan'] == 1000 and f['volume_wan'] == 3000
    _assert_echoed_bid(res['state'])
    assert res['state']['quotes'] == next_turn['state']['quotes']
    assert not res['deal_results']


@pytest.mark.parametrize(('reply', 'expected_volume'), [
    ('1000', 1000),
    ('我要1000可以吗？', 1000),
    ('不想要1000', 1000),
    ('要4000', 4000),
    ('如果能拿我要1000', 1000),
])
def test_followup_preserves_echoed_market_bid_and_checks_quantity(reply, expected_volume):
    start = step(1, '26海风02 2.31 出3000')
    q = step(2, 'ofr 26海风02 2.31 1000', start['state'], True)
    _assert_echoed_bid(q['state'])
    out = step(3, reply, q['state'], True)
    state = out['state']
    _assert_echoed_bid(state, counter_volume=expected_volume)
    assert state['quotes'] == q['state']['quotes']
    assert not out['deal_results']
    if expected_volume > 3000:
        for received in (False, True):
            done = step(4, 'done', deepcopy(state), received)
            assert not done['deal_results'] and not done['state']['deals']
            assert any(issue['code'] == 'DEAL_VOLUME_CONFLICT' for issue in done['issues'])
            _assert_echoed_bid(done['state'], counter_volume=expected_volume)


@pytest.mark.parametrize('change', ['', 'day', 'sender', 'name', 'price', 'many', 'hypothetical'])
def test_additional_counter_size_requires_same_prior_confirmed_trade(change):
    previous = {'message_id':'before','message_time':'2026-12-21T09:30:00+08:00',
                'message_direction':'received','sender_id':'u'}
    m = dict(previous, message_id='after', message_time='2026-12-21T09:30:01+08:00')
    trade = {'deal_id':'bd1','status':'confirmed','source_message_id':'before',
             'confirmation_chain':[{'stage':'broker_ticket','message_id':'before'}],
             'fields':{'bond_code':'120699','market':'SH','bond_name':'26海风02',
                       'our_direction':'bid','yield_pct':2.34,'volume_wan':900}}
    state = {'sources':{'before':previous},'seen_message_ids':['before','after'],'deals':[trade]}
    target = {'fields':{'counter_volume_wan':1500,'bond_code':'120699','bond_name':'26海风02',
                        'market':'SH','counter_market_quote_side':'ofr','counter_market_ofr_yield_pct':2.34}}
    line = '还有1500万'
    if change == 'day': m['message_time'] = '2026-12-22T09:30:01+08:00'
    if change == 'sender': m['sender_id'] = 'else'
    if change == 'name': target['fields'].update(bond_code='120688',bond_name='26海风01')
    if change == 'price': target['fields']['counter_market_ofr_yield_pct'] = 2.41
    if change == 'many': state['deals'].append(dict(trade,deal_id='bd2'))
    if change == 'hypothetical':line = '如果还有1500万'
    sealed = copy.deepcopy(state)
    _renewed_counter_price(state, m, line, target)
    assert state == sealed
    assert target['fields'].get('counter_yield_pct') == (None if change else 2.34)
    assert target['fields'].get('yield_pct') is None


@pytest.mark.parametrize('followup, expected', [('看看', 2800), ('改为2500万', 2500), ('改成4200万', 4200)])
def test_echo_negotiated_size_and_market_size_have_separate_sources(followup, expected):
    bond = '257516.SH 26昕岭07'
    own = step(1, bond + ' OFR 2.316% 3200万')
    echo = step(2, bond + ' 出2.316% 2800万', own['state'], True)
    update = step(3, followup, deepcopy(echo['state']), True)
    for result, size in ((echo, 2800), (update, expected)):
        fields = result['state']['inquiries'][0]['fields']
        assert fields['our_direction'] == 'ofr' and fields['volume_wan'] == 3200
        assert fields['counter_yield_pct'] == fields['counter_market_bid_yield_pct'] == 2.316
        assert fields['counter_volume_wan'] == size and fields['counter_market_bid_volume_wan'] == 2800
        assert fields['counter_market_source_message_id'] == echo['state']['seen_message_ids'][1]
        assert not result['deal_results'] and not result['state']['deals']
    for received in (False, True):
        done = step(4, 'done', deepcopy(update['state']), received)
        if expected > 3200:
            assert not done['deal_results'] and not done['state']['deals']
            assert any(issue['code'] == 'DEAL_VOLUME_CONFLICT' for issue in done['issues'])
        else:
            deal, = done['state']['deals']
            assert len(done['deal_results']) == 1
            assert deal['fields']['volume_wan'] == expected and deal['fields']['yield_pct'] == 2.316


@pytest.mark.parametrize('offer', ['OFR 2.339% 2800万', '我方出2.316% 2800万'])
def test_distinct_price_or_explicit_seller_does_not_become_bid(offer):
    bond = '257516.SH 26昕岭07'
    own = step(1, bond + ' OFR 2.316% 3200万')
    other = step(2, bond + ' ' + offer, own['state'], True)
    fields = other['state']['inquiries'][0]['fields']
    assert fields.get('counter_market_bid_yield_pct') is None
    assert fields.get('counter_market_bid_volume_wan') is None
    assert fields['counter_market_ofr_volume_wan'] == 2800
    assert not other['deal_results'] and not other['state']['deals']
