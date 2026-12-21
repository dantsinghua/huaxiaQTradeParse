"""新询价方向按有效证据判定。默认值可以被后续明示改正，不制造价格。"""
from huaxia.spot_bond_context import process_spot_message

import pytest


def apply(text, turn=1, direction='sent', state=None):
    return process_spot_message(
        {'conversation_id': 'rise', 'conversation_type': 'single',
         'message_id': f'm{turn}', 'message_time': f'2026-12-21T10:00:{turn:02}+08:00',
         'raw_text': text, 'message_direction': direction, 'sender_id': direction}, state)


def test_unstated_direction_of_new_inquiry_defaults_to_bid():
    r = apply('26海风02 2.13 2000')
    assert len(r['current_results']) == 1
    item = r['current_results'][0]
    f = item['fields']
    assert f['our_direction'] == 'bid'
    assert f['our_direction_source'] == 'default_bid'
    assert f['bid_yield_pct'] == 2.13 and f['bid_volume_wan'] == 2000
    assert f.get('ofr_yield_pct') is None and f.get('ofr_volume_wan') is None
    assert not r['deal_results']


def test_counter_bid_after_default_sets_our_offer_without_reusing_old_side():
    start = apply('26海风02 2.13 2000')
    r = apply('bid 26海风02 2.15 1000', 2, 'received', start['state'])
    assert len(r['current_results']) == 1
    f = r['current_results'][0]['fields']
    assert f['our_direction'] == 'ofr'
    assert f['counter_yield_pct'] == f['bid_yield_pct'] == 2.15
    assert f['counter_volume_wan'] == f['bid_volume_wan'] == 1000
    assert f['yield_pct'] == f['ofr_yield_pct'] == 2.13
    assert f['volume_wan'] == f['ofr_volume_wan'] == 2000
    assert f.get('our_direction_source') != 'default_bid'


@pytest.mark.parametrize('side,ours', [('ofr', 'bid'), ('bid', 'ofr')])
def test_counter_quote_side_precedes_defaults(side, ours):
    r = apply(f'{side} 26海风02 2.15 1000', 1, 'received')
    f = r['current_results'][0]['fields']
    assert f['our_direction'] == ours
    assert f.get('our_direction_source') != 'default_bid'
    assert f.get('yield_pct') is None and f.get('volume_wan') is None
    assert f['counter_market_' + side + '_yield_pct'] == 2.15
