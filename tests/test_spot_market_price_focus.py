"""合成开发回归，点名只指定标的，不能独立报价或从其他券借价格。"""
import pytest

from huaxia.spot_bond_context import process_spot_message


def _step(state, text, direction='received', **changes):
    turn = (state or {}).get('turn_seq', 0) + 1
    message = dict(
        conversation_type='single', conversation_id='market-focus', message_id=f'part-{turn}',
        message_direction=direction, sender_id='peer' if direction == 'received' else 'self',
        raw_text=text, message_time=f'2026-12-20T10:00:{turn:02d}+08:00',
    )
    message.update(changes)
    return process_spot_message(message, state)


def _two_orders():
    first = _step(None, '420101.SH 26晨星01 bid 2.16 1100', 'sent')
    return _step(first['state'], '420102.SH 26晨星02 bid 2.29 1300', 'sent')['state']


@pytest.mark.parametrize('terms', ['2.29 给你 1400', '29 1400'])
def test_counter_names_existing_bond_before_repricing(terms):
    initial = _two_orders()
    selection = _step(initial, '26晨星01')
    assert selection['message_intents'] == ['BOND_INFO']
    assert selection['state']['inquiries'] == initial['inquiries']
    assert not selection['quote_results'] and not selection['deal_results']
    result = _step(selection['state'], terms)
    first, second = result['state']['inquiries']
    assert result['message_analysis']['target_inquiry_ids'] == [first['inquiry_id']]
    assert first['fields']['counter_yield_pct'] == 2.29
    assert first['fields']['counter_volume_wan'] == 1400
    assert first['fields']['yield_pct'] == 2.16
    assert second == initial['inquiries'][1]


def test_current_reply_overrides_previous_bond_selection():
    selected = _step(_two_orders(), '26晨星01')
    result = _step(selected['state'], '2.16 给你 1000', reply_to_message_id='part-2')
    first, second = result['state']['inquiries']
    assert first['fields']['counter_yield_pct'] is None
    assert second['fields']['counter_yield_pct'] == 2.16


def test_unknown_bond_selection_cannot_price_another_order():
    selected = _step(_two_orders(), '26晨星03')
    result = _step(selected['state'], '2.29 给你 1400')
    assert result['state']['inquiries'] == selected['state']['inquiries']
    assert not result['quote_results'] and not result['deal_results']


def test_previous_day_selection_cannot_modify_yesterdays_orders():
    selected = _step(_two_orders(), '26晨星01')
    result = _step(selected['state'], '2.29 给你 1400', message_time='2026-12-21T10:03:00+08:00')
    assert all(i['status'] == 'expired' and not i['fields']['counter_yield_pct']
               for i in result['state']['inquiries'][:2])


def test_same_side_market_price_does_not_become_counter_price():
    first = _step(None, '420101.SH 26晨星01 ofr 2.16 1100', 'sent')
    result = _step(first['state'], '26晨星01 2.16 出1300')
    fields = result['state']['inquiries'][0]['fields']
    assert fields['counter_market_ofr_yield_pct'] == 2.16
    assert fields['counter_market_ofr_volume_wan'] == 1300
    assert fields['counter_market_source_message_id'] == 'part-2'
    assert fields['counter_yield_pct'] is None and fields['counter_volume_wan'] is None
    assert fields['counter_market_bid_yield_pct'] is None and fields['counter_market_bid_volume_wan'] is None


def test_same_name_two_distinct_codes_needs_a_unique_target():
    first = _step(None, '420101.SH 26晨星01 bid 2.16 1100', 'sent')
    second = _step(first['state'], '420102.SH 26晨星01 bid 2.29 1300', 'sent')
    assert len(second['state']['inquiries']) == 2
    selected = _step(second['state'], '26晨星01')
    result = _step(selected['state'], '2.29 给你 1400')
    assert result['state']['inquiries'] == selected['state']['inquiries']
    assert not result['message_analysis']['target_inquiry_ids']


def test_explicit_bond_in_new_message_has_priority_over_name_selection():
    selected = _step(_two_orders(), '26晨星01')
    result = _step(selected['state'], '26晨星02 2.16 给你 1000')
    first, second = result['state']['inquiries']
    assert first['fields']['counter_yield_pct'] is None
    assert second['fields']['counter_yield_pct'] == 2.16


def test_current_order_keeps_both_sides_and_prior_market_source_after_short_reply():
    initial = _step(None, '420101.SH 26晨星01 bid 2.16 1100', 'sent')
    market = _step(initial['state'], '420101.SH 26晨星01 2.20/2.15 500/600')
    alternate = _step(market['state'], '420102.SH 26晨星02 bid 2.29 1300', 'sent')
    selected = _step(alternate['state'], '26晨星01')
    result = _step(selected['state'], '2.29 给你 1400')
    first, second = result['state']['inquiries']
    fields = first['fields']
    assert fields['counter_yield_pct'] == 2.29
    assert fields['counter_market_source_message_id'] == 'part-2'
    assert fields['counter_market_bid_yield_pct'] == 2.20
    assert fields['counter_market_bid_volume_wan'] == 500
    assert fields['counter_market_ofr_yield_pct'] == 2.15
    assert fields['counter_market_ofr_volume_wan'] == 600
    assert second == alternate['state']['inquiries'][1]


@pytest.mark.parametrize('change', [{'message_time': '2026-12-20T10:06:00+08:00'}, {'sender_id': 'another'}])
def test_expired_or_different_speaker_selection_cannot_reprice_the_other_order(change):
    selected = _step(_two_orders(), '26晨星01')
    result = _step(selected['state'], '2.29 给你 1400', **change)
    assert result['state']['inquiries'] == selected['state']['inquiries']
    assert not result['quote_results'] and not result['deal_results']


@pytest.mark.parametrize(('word', 'side'), [('给', 'ofr'), ('出', 'ofr'), ('卖出', 'ofr'), ('收', 'bid'), ('买入', 'bid')])
def test_compact_rate_action_and_size_use_recent_forward_only_for_bond_and_rate(word, side):
    forwarded = _step(None, '420101.SH 26晨星01 2.31/2.22 1500/2300 AA 中债2.3', 'sent')
    assert forwarded['message_intents'] == ['BOND_INFO']
    assert not forwarded['quote_results'] and not forwarded['state']['inquiries']
    result = _step(forwarded['state'], f'27{word}1600', 'sent')
    assert len(result['state']['inquiries']) == 1
    fields = result['state']['inquiries'][0]['fields']
    assert (fields['bond_code'], fields['market'], fields['bond_name']) == ('420101', 'SH', '26晨星01')
    assert (fields['our_direction'], fields['yield_pct'], fields['volume_wan']) == (side, 2.27, 1600)
    assert fields['counter_yield_pct'] is None and fields['counter_volume_wan'] is None
    assert not fields.get('counter_market_quote_id')
    assert not result['quote_results'] and not result['deal_results']


def test_compact_action_cannot_borrow_from_ambiguous_forward_or_become_an_issuer():
    forwarded = _step(None, '420101.SH 26晨星01 2.31/2.22 1500/2300 AA 中债2.3\n'
                            '420102.SH 26晨星02 2.29/2.18 1400/1500 AA 中债2.2', 'sent')
    result = _step(forwarded['state'], '27给1600', 'sent')
    assert not result['state']['inquiries']
    assert not result['quote_results'] and not result['deal_results']


def test_compact_action_does_not_exclude_real_issuer_or_series():
    result = _step(None, '420105.SH 26出海01 bid 2.31 1800', 'sent')
    fields = result['state']['inquiries'][0]['fields']
    assert fields['bond_name'] == '26出海01'
    assert fields['volume_wan'] == 1800
