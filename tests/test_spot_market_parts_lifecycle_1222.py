"""独立合成的盘口分项条件及承量回归。"""
import json

import pytest

from huaxia.spot_bond_context import process_spot_message
from huaxia.spot_bond_parser import parse_market_quotes, parse_volume_expr
from huaxia.spot_bond_workflow import prepare_spot_context


BOND = '250201.IB 25国开01'


def _book(parts='2000(*,行权)+3000*', *, side='ofr', mode='interleaved'):
    bid, ofr = ('--', parts) if side == 'ofr' else (parts, '--')
    if mode == 'interleaved':
        body = f'2.22 {bid}/2.18 {ofr}'
    elif mode == 'paired':
        body = f'2.22/2.18 {bid}/{ofr}'
    else:
        body = f'{side} 2.18 {parts}'
    return f'1.5Y {BOND} {body} 中债2.20'


def _run(*steps):
    state = {}
    for i, item in enumerate(steps, 1):
        text, direction = item if isinstance(item, tuple) else (item, 'received')
        msg = {'message_direction': direction, 'message_id': str(i), 'conversation_id': 'lots',
               'raw_text': text, 'sender_id': direction, 'message_time': f'2026-12-22 09:10:{i:02}'}
        result = process_spot_message(msg, state)
        state = result['state']
    return result


@pytest.mark.parametrize('side', ['ofr', 'bid'])
@pytest.mark.parametrize('mode', ['interleaved', 'paired', 'single'])
@pytest.mark.parametrize('parts,first,second', [
    ('2000(*,行权)+3000*', '行权', None),
    ('2k* + 3000(*,到期)', None, '到期'),
    ('2000(*,到期)+3000(*,行权)', '到期', '行权'),
])
def test_mixed_exercise_evidence_preserves_each_lot_and_displays_the_first(side, mode, parts, first, second):
    parsed, rest = parse_market_quotes(_book(parts, side=side, mode=mode))
    assert not rest
    quote, = parsed
    assert quote[side + '_volume_wan'] == quote['volume_wan'] == 2000
    assert quote[side + '_volume_parts_wan'] == [2000, 3000]
    assert [(x['volume_wan'], x.get('exercise_flag')) for x in quote['volume_lots'][side]] == [
        (2000, first), (3000, second)]
    assert quote.get('exercise_flag') == first


@pytest.mark.parametrize('parts', ['2000(*,行权)+3000(*,行权)', '2000*+3000*', '2000(*,换券)+3000*',
                                   '2000*+3000(*,换券)', '2000+3000', '2k+3K'])
@pytest.mark.parametrize('style', ['interleaved', 'single'])
def test_same_terms_and_trade_decorations_still_sum(parts, style):
    quote, = parse_market_quotes(_book(parts, mode=style))[0]
    assert quote['ofr_volume_wan'] == quote['volume_wan'] == 5000
    assert quote['ofr_volume_parts_wan'] == [2000, 3000]
    assert not quote.get('volume_lots')
    assert parse_volume_expr(parts)[0] == 5000


def test_independent_sides_do_not_share_exercise_flags():
    text = _book().replace('2.22 --', '2.22 1000*+4000(*,到期)')
    quote, = parse_market_quotes(text)[0]
    assert quote['bid_volume_wan'] == 1000 and quote['ofr_volume_wan'] == 2000
    assert not quote['volume_lots']['bid'][0].get('exercise_flag')
    assert quote['volume_lots']['ofr'][0]['exercise_flag'] == '行权'
    sell, = _run(text, ('给你吧', 'sent'))['state']['inquiries']
    assert sell['fields']['volume_wan'] == 1000 and not sell['fields'].get('exercise_flag')


def test_cash_price_marks_are_conditions_not_new_prices():
    text = _book('2000(*,净价)+3000(*,全价)').replace('2.18', '99.87')
    quote, = parse_market_quotes(text)[0]
    assert quote['ofr_volume_wan'] == 2000
    assert [lot['price_form'] for lot in quote['volume_lots']['ofr']] == ['净价', '全价']
    assert quote['market_prices']['ofr']['value'] == 99.87
    assert quote['market_prices']['ofr']['kind'] == 'N'


def test_inquiry_snapshot_and_delivery_use_only_current_offer_lot():
    state = '{}'
    for seq, (role, raw) in enumerate([('sent', BOND + ' bid 2.22 5000万'), ('received', _book())], 1):
        msg = dict(raw_text=raw, message_id=str(seq), sender_id=role, conversation_id='wire-lots',
                   message_direction=role, message_time=f'2026-12-22 09:12:0{seq}', llm_enabled=False)
        packed = prepare_spot_context(json.dumps(msg), state)
        state = packed['state_json']
    row, = json.loads(packed['result_json'])['business_rows']
    order, = json.loads(state)['inquiries']
    assert order['fields']['volume_wan'] == 5000
    assert order['fields']['counter_volume_wan'] == row['counter_market_ofr_volume_wan'] == 2000
    assert row['counter_volume_wan'] == 2000


@pytest.mark.parametrize('action', ['给我吧', '点吧'])
def test_unspecified_take_cannot_consume_the_sum(action):
    result = _run(_book(), (action, 'sent'), '成交')
    deal, = result['state']['deals']
    assert (deal['fields']['volume_wan'], deal['fields']['yield_pct'], deal['fields']['exercise_flag']) == (
        2000, 2.18, '行权')


@pytest.mark.parametrize('action', ['点5000万', '收5000万', '给我5000万', '我要5000万'])
def test_over_limit_cannot_be_confirmed_by_the_next_turn(action):
    initial = _run(_book(), (action, 'sent'))
    assert initial['issues'] and not initial['state']['deals']
    assert not _run(_book(), (action, 'sent'), '成交')['state']['deals']


@pytest.mark.parametrize('action', ['第二档给我吧', '到期给我吧'])
def test_explicit_selection_must_use_only_the_chosen_lot(action):
    result = _run(_book('2000(*,行权)+3000(*,到期)'), (action, 'sent'), '成交')
    deal, = result['state']['deals']
    assert deal['fields']['volume_wan'] == 3000 and deal['fields']['exercise_flag'] == '到期'


def test_missing_or_conflicting_lot_is_not_replaced_by_the_first():
    result = _run(_book(), ('第三档给我吧', 'sent'))
    assert result['issues'] and not result['state']['deals']
    result = _run(_book('2000(*,行权)+3000(*,到期)'), ('第二档行权给我吧', 'sent'))
    assert result['issues'] and not result['state']['deals']


def test_repricing_replaces_old_lot_conditions():
    result = _run(_book(), _book('2000*').replace('2.18', '2.17'))
    q, = result['quote_results']
    assert q['version'] == 2 and not q['fields'].get('volume_lots')
    assert q['fields']['ofr_volume_wan'] == 2000 and not q['fields'].get('exercise_flag')


@pytest.mark.parametrize('initial', [False, True])
@pytest.mark.parametrize('action', ['第二档给我吧', '到期给我吧', '按到期收3000万'])
def test_active_order_must_not_cap_an_explicit_second_lot_by_the_first(initial, action):
    steps = [(BOND + ' bid 2.22 5000万', 'sent')] if initial else []
    result = _run(*steps, _book('2000(*,行权)+3000(*,到期)'), (action, 'sent'), '成交')
    deal, = result['state']['deals']
    f = deal['fields']
    assert (f['yield_pct'], f['volume_wan'], f['exercise_flag']) == (2.18, 3000, '到期')


@pytest.mark.parametrize('initial', [False, True])
@pytest.mark.parametrize('action', ['第二档给我吧', '全价给我吧'])
def test_accepting_a_marked_cash_lot_keeps_selected_price_form(initial, action):
    steps = [(BOND + ' bid 2.22 5000万', 'sent')] if initial else []
    text = _book('2000(*,净价)+3000(*,全价)').replace('2.18', '99.87')
    result = _run(*steps, text, (action, 'sent'), '成交')
    deal, = result['state']['deals']
    f = deal['fields']
    assert (f['price_form'], f['full_price'], f['volume_wan']) == ('全价', 99.87, 3000)
    assert f['net_price'] is None and f['yield_pct'] is None


@pytest.mark.parametrize('initial', [False, True])
@pytest.mark.parametrize('action', ['2.18收5000万', '2.18点5000万', '2.18给我5000万'])
def test_repeating_the_offer_price_never_permits_an_aggregate_take(initial, action):
    steps = [(BOND + ' bid 2.22 5000万', 'sent')] if initial else []
    result = _run(*steps, _book(), (action, 'sent'), '成交')
    assert not result['state']['deals']


@pytest.mark.parametrize('speaker', ['你', '你们', '您'])
@pytest.mark.parametrize('side,market', [('bid', 2.18), ('ofr', 2.22)])
def test_independent_recap_has_priority_without_mutating_market_prices(speaker, side, market):
    raw = _book().replace('2.22 --', '2.22 1500') + '\n' + speaker + side + '2.64'
    result = _run(raw)
    quote, = result['quote_results']
    q = quote['fields']
    assert (q['bid_yield_pct'], q['ofr_yield_pct'], q['ofr_volume_wan']) == (2.22, 2.18, 2000)
    order, = result['state']['inquiries']
    f = order['fields']
    assert quote['quote_id'] in order['related_quote_ids']
    assert f.get('our_direction_source') != 'default_bid'
    assert (f['our_direction'], f['yield_pct'], f['volume_wan']) == (side, 2.64, None)
    assert (f['counter_yield_pct'], f['counter_volume_wan']) == (market, 2000 if side == 'bid' else 1500)
    assert not result['deal_results']


def _pre(text, state='{}', *, role='received', private=True):
    msg = dict(message_id=str(json.loads(state).get('turn_seq', 0) + 1), sender_id=role, raw_text=text,
               conversation_id='private-book', conversation_type='private' if private else 'group',
               message_time='2026-12-22 09:01:00', message_direction=role, llm_enabled=False)
    packed = prepare_spot_context(json.dumps(msg), state)
    return json.loads(packed['result_json']), packed['state_json']


@pytest.mark.parametrize('tenor', ['', '1.8Y '])
def test_unmarked_opening_quote_only_displays_our_default_side(tenor):
    from huaxia.bond_parser.quebee import build_quebee_mq_messages, enrich_spot_result_with_quebee_fields
    text = tenor + BOND + ' 2.21 3000'
    out, raw = _pre(text)
    state = json.loads(raw)
    row, = out['business_rows']
    assert (row['our_direction'], row['our_direction_source']) == ('bid', 'default_bid')
    assert (row['ofr_price'], row['ofr_volume_wan']) == (2.21, 3000)
    assert row['our_price'] is None and row['our_volume_wan'] is None
    assert not state['inquiries'] and not state['deals']
    assert len(state['quotes']) == 1 and not state['quotes'][0]['fields'].get('our_direction')
    m = dict(raw_text=text, message_id='1', message_direction='received')
    enriched = enrich_spot_result_with_quebee_fields(dict(out, state=state), message=m)
    assert not build_quebee_mq_messages(enriched, message=m, session_id='private-book')
    follow, _ = _pre('成交', raw, role='sent')
    assert not follow['deal_results']


def test_default_in_market_display_is_confined_to_plain_private_opening():
    plain = '1.8Y ' + BOND + ' 2.21 3000'
    _, previous = _pre('好的')
    for out, _ in (_pre(plain + ' 中债2.22'), _pre(plain, previous), _pre(plain, private=False),
                   _pre(plain.replace(' 3000', '')), _pre(_book()), _pre(_book(), role='sent')):
        assert all(row.get('our_direction_source') != 'default_bid' for row in out['business_rows'])


def test_directional_tail_with_offer_uses_its_own_price_in_business_view():
    out, state = _pre(_book() + '\n你bid2.64')
    row, = out['business_rows']
    assert (row['our_direction'], row['our_price'], row['our_volume_wan']) == ('bid', 2.64, None)
    assert (row['counter_price'], row['counter_volume_wan']) == (2.18, 2000)
    assert (row['counter_market_bid_price'], row['counter_market_ofr_price']) == (2.22, 2.18)
    assert len(json.loads(state)['quotes']) == 1


def test_other_price_side_cannot_borrow_a_split_volume():
    result = _run(_book(), ('给你吧', 'sent'))
    inquiry, = result['state']['inquiries']
    f = inquiry['fields']
    assert f['our_direction'] == 'ofr' and f['yield_pct'] == 2.22
    assert f['volume_wan'] is None and f['counter_volume_wan'] is None
    assert not f.get('exercise_flag')


@pytest.mark.parametrize('initial', [False, True])
def test_counterparty_cannot_report_both_lots_as_one_oral_trade(initial):
    steps = [(BOND + ' bid 2.22 5000万', 'sent')] if initial else []
    result = _run(*steps, _book(), '2.18 5000万成交')
    assert not result['state']['deals']


def test_wrong_side_does_not_pick_up_exercise_from_a_marked_sell_lot():
    result = _run(_book().replace('2.22 --', '2.22 1500') + '\n你ofr2.64')
    order, = result['state']['inquiries']
    assert order['fields']['counter_volume_wan'] == 1500
    assert not order['fields'].get('exercise_flag')
