"""合成的现券身份、同侧回单核量与单券定向协商回归。"""

import copy
import json

import pytest

from huaxia import spot_bond_context as context
from huaxia.bond_identity import bond_hit_matches, bond_risk_text
from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.bond_parser.pipeline import _overlay_es_onto_workflow_rows
from huaxia.bond_parser.quebee import build_quebee_mq_messages, enrich_spot_result_with_quebee_fields
from huaxia.spot_bond_parser import _ticket_bond_name, parse_market_quotes
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.spot_bond_workflow import (
    _apply_spot_canonical_enrichment, _mask_spot_text_for_numeric_evidence, prepare_spot_context,
)
from huaxia.spot_reference import prepare_reference


def _message(text, turn=1, direction='received', **extra):
    return {
        'conversation_id': 'synthetic-bond-dialog',
        'message_id': f'turn-{turn}',
        'message_time': f'2026-12-21T10:00:{turn:02d}',
        'message_direction': direction,
        'sender_id': 'peer' if direction == 'received' else 'trader',
        'raw_text': text,
        **extra,
    }


def _turn(text, turn=1, state=None, direction='received', **extra):
    return context.process_spot_message(_message(text, turn, direction, **extra), state)


def _ticket(amount=3000, cash='净价101.32', name='25河松03', code='281234.SH', agreement=123):
    return f'{code} {name} 2.165 {cash} {amount}万 青川证券 卖给 华夏理财 约定号{agreement}'


@pytest.mark.parametrize('name', [
    '22WYZ优', 'GC东沐K3', '蓝海13A1', 'G3夏林2B', '23浦南江北PPN02B',
    '25YX03B1', '23紫川水利ABN002优', '26向北桥MTN005(科创)',
    '岚山17A2', '22WX优先', '24长川ABN003次', '24天泉01A1',
])
def test_whole_name_in_quote_utterance_ticket_and_model_evidence(name):
    quotes, _ = parse_market_quotes(f'OFR {name} 2.165 3000')
    assert len(quotes) == 1
    assert quotes[0]['bond_name'] == name
    assert (quotes[0]['ofr_yield_pct'], quotes[0]['ofr_volume_wan']) == (2.165, 3000)
    assert context._extract_new_bond_from_line(name)[2:] == (name, [(0, len(name))])
    assert _ticket_bond_name(name) == name
    result = _turn(_ticket(name=name))
    assert result['deal_results'][0]['fields']['bond_name'] == name
    masked = _mask_spot_text_for_numeric_evidence(f'{name} 2.165 3000', {}, vars(context))
    assert masked.split() == ['2.165', '3000']


@pytest.mark.parametrize('text', [
    '25ABCDEF0123', '25ab30cd147f9912', 'QT25801203', 'Z3050012', '2026-12-21',
    '30KW', '10Y', '20万', '12月23日', '25BP', '25日', '25净价', '25行权',
])
def test_identifiers_calendar_and_size_are_not_bond_names(text):
    assert not context._extract_new_bond_from_line(text)[2]
    assert not _ticket_bond_name(text)


def test_pure_completion_updates_the_quote_in_place_and_keeps_original_price_source():
    first = _turn('OFR 25河松 2.165行权 3000 请示')
    assert not first['state']['inquiries']
    original = copy.deepcopy(first)
    result = _turn('25河松03', 2, first['state'])
    assert original == first
    assert not result['state']['inquiries']
    assert len(result['state']['quotes']) == len(result['quote_results']) == 1
    quote = result['quote_results'][0]
    assert quote['quote_id'] == first['quote_results'][0]['quote_id']
    assert quote['fields']['bond_name'] == '25河松03'
    for field in ('exercise_flag', 'ofr_yield_pct', 'ofr_volume_wan', 'raw_price_token'):
        assert quote['fields'][field] == first['quote_results'][0]['fields'][field]
    assert quote['updated_message_id'] == 'turn-1'
    analysis = result['message_analysis']
    assert analysis['quote_scope'] == 'identity'
    assert analysis['target_quote_ids'] == [quote['quote_id']]
    assert not analysis['shorthand_recognitions'] and not analysis['llm_patch_allowed']
    assert not result['deal_results'] and not result['amendment_results']
    assert not [c for c in result['changes'] if c['event_type'] in ('quote', 'open_inquiry')]
    assert set(result['state']['bond_anchors']) == {'NAME:25河松03'}
    third = _turn('25河松03 bid 2.165 3000', 3, result['state'], 'sent')
    inquiry = third['state']['inquiries'][0]
    assert inquiry['related_quote_ids'] == [quote['quote_id']]
    assert inquiry['fields']['counter_market_source_message_id'] == 'turn-1'
    assert inquiry['fields']['bond_name'] == '25河松03'
    receipt = _turn(_ticket(), 4, third['state'])
    deal = receipt['deal_results'][0]
    assert deal['inquiry_id'] == inquiry['inquiry_id']
    assert (deal['fields']['yield_pct'], deal['fields']['net_price']) == (2.165, 101.32)
    closed = receipt['state']['inquiries'][0]
    assert (closed['fields']['bond_code'], closed['fields']['market']) == ('281234', 'SH')
    assert closed['status'] == 'filled'
    again = _turn(_ticket(), 5, receipt['state'])
    assert len(again['state']['deals']) == 1
    assert again['state']['deals'][0]['deal_id'] == deal['deal_id']
    assert again['state']['inquiries'][0]['fields']['filled_volume_wan'] == 3000


def test_completion_updates_only_linked_inquiry_and_explicit_tail_stays_available():
    first = _turn('OFR 25河松 2.165 3000')
    old = first['state']['inquiries'][0]
    second = _turn('25河松03', 2, first['state'])
    assert second['message_analysis']['target_inquiry_ids'] == [old['inquiry_id']]
    assert len(second['state']['inquiries']) == 1
    fields = second['state']['inquiries'][0]['fields']
    assert fields['bond_name'] == '25河松03' and fields['counter_yield_pct'] == 2.165
    assert fields['yield_pct'] is None
    third = _turn('25河松03 2.18 bid 1200', 3, second['state'], 'sent')
    after = third['state']['inquiries'][0]['fields']
    assert (after['yield_pct'], after['volume_wan']) == (2.18, 1200)


@pytest.mark.parametrize('extra', [
    {'sender_id': 'another'}, {'conversation_id': 'another'},
    {'message_time': '2026-12-22T09:00:00'}, {'target_quote_id': 'absent'},
])
def test_no_implicit_completion_across_parties_days_or_conflicting_reference(extra):
    initial = _turn('OFR 25河松 2.165 3000 请示')
    next_turn = _turn('25河松03', 2, initial['state'], **extra)
    assert not next_turn['message_analysis']['shorthand_recognitions']
    assert not next_turn['state']['inquiries']
    assert not next_turn['quote_results']
    if next_turn['state']['quotes']:
        assert next_turn['state']['quotes'][0]['fields']['bond_name'] == '25河松'


@pytest.mark.parametrize('before,after', [
    ('25河松01', '25河松02'), ('G3夏林2A', 'G3夏林2B'),
    ('蓝海13A1', '蓝海13A2'), ('25YX03B', '25YX03B1'),
])
def test_distinct_series_or_tranche_never_reprices_an_earlier_quote(before, after):
    old = _turn(f'OFR {before} 2.165 3000 请示')
    new = _turn(after, 2, old['state'])
    assert new['state']['quotes'][0]['fields']['bond_name'] == before
    assert len(new['state']['quotes']) == 1
    assert not new['state']['inquiries']
    assert not new['message_analysis']['shorthand_recognitions']
    assert not new['quote_results']


@pytest.mark.parametrize('side,our', [('ofr', 'bid'), ('bid', 'ofr')])
@pytest.mark.parametrize('template', [
    '{side} 25河松Y3 281234.SH 2.165 3000',
    '281234.SH 25河松Y3 3000 2.165 {side}',
    '3000 281234.SH 25河松Y3 2.165 {side}',
    '2.165 {side} 281234.SH 25河松Y3 3000',
    '25河松Y3(281234.SH) {side} 2.165 3000万',
])
def test_single_directed_quote_has_one_linked_order_and_no_our_price(template, side, our):
    text = template.format(side=side)
    result = _turn(text)
    assert len(result['quote_results']) == len(result['state']['inquiries']) == 1
    quote, inquiry = result['quote_results'][0], result['state']['inquiries'][0]
    assert result['message_analysis']['quote_scope'] == 'directed'
    assert result['message_analysis']['target_inquiry_ids'] == [inquiry['inquiry_id']]
    assert quote['fields'][side + '_yield_pct'] == 2.165 and quote['fields'][side + '_volume_wan'] == 3000
    assert quote['fields'][our + '_yield_pct'] is None and quote['fields'][our + '_volume_wan'] is None
    assert inquiry['related_quote_ids'] == [quote['quote_id']]
    f = inquiry['fields']
    assert f['our_direction'] == our
    assert f['yield_pct'] is f['volume_wan'] is None
    assert (f['counter_yield_pct'], f['counter_volume_wan']) == (2.165, 3000)
    rows = build_bond_business_rows(result, message=_message(text))
    assert len(rows) == 1 and rows[0]['inquiry_id'] == inquiry['inquiry_id']
    assert rows[0]['our_price'] is None and rows[0]['counter_market_quote_id'] == quote['quote_id']


@pytest.mark.parametrize('text', [
    'OFR 25河松03 2.165 3000 请示', 'OFR 25河松03 2.165 3000 仅供参考',
    'OFR 25河松03 2.165 3000 估值:2.11', '25河松03 2.18/2.165 2000/3000',
])
def test_single_market_reference_is_never_labelled_batch_or_directed(text):
    result = _turn(text)
    assert len(result['quote_results']) == 1 and not result['state']['inquiries']
    assert result['message_analysis']['quote_scope'] == 'single'
    assert result['message_analysis']['primary_intent_cn'] == '单券报价'


@pytest.mark.parametrize('tail', [
    'OFR 25河松03 2.125 1500', '281235.SH 25青云03 2.12 2000 bid',
])
def test_all_legs_are_collected_before_opening_any_order(tail):
    result = _turn('OFR 25河松03 2.165 3000\n' + tail)
    assert len(result['quote_results']) == 2
    assert len({q['quote_id'] for q in result['quote_results']}) == 2
    assert not result['state']['inquiries']
    assert result['message_analysis']['quote_scope'] == 'batch'


@pytest.mark.parametrize('cash', ['净价101.32', '全价101.32', '101.32元'])
def test_first_cash_receipt_fills_only_its_size_and_keeps_prior_quote_terms(cash):
    result = _turn('25河松03 2.165 bid 3000', direction='sent')
    receipt = _turn(_ticket(1200, cash), 2, result['state'])
    order = receipt['state']['inquiries'][0]
    assert receipt['deal_results'][0]['inquiry_id'] == order['inquiry_id']
    # 2026-12-23 口径（AGENTS.md）：首张 1200 回单即按实成量一次结案（remaining=0，原 3000 留于快照），
    # 保留原收益率报价条件不回写净全价；后续另笔 1900 回单独立计笔（inquiry_id=None）。
    assert order['status'] == 'filled'
    assert (order['fields']['filled_volume_wan'], order['fields']['remaining_volume_wan']) == (1200, 0)
    assert receipt['deal_results'][0]['proposal_before_confirmation']['volume_wan'] == 3000
    assert order['fields']['net_price'] is order['fields']['full_price'] is None
    assert receipt['deal_results'][0]['fields']['full_price' if cash.startswith('全') else 'net_price'] == 101.32
    too_big = _turn(_ticket(1900, cash, agreement=124), 3, receipt['state'])
    assert too_big['deal_results'][0]['inquiry_id'] is None
    assert too_big['state']['inquiries'][0]['fields']['filled_volume_wan'] == 1200


@pytest.mark.parametrize('fields,allowed', [
    ({'yield_pct': 2.165}, True), ({'counter_yield_pct': 2.165}, True),
    ({'yield_pct': 2.165, 'net_price': 101.33}, False),
    ({'counter_yield_pct': 2.165, 'counter_net_price': 101.33}, False),
    ({'yield_pct': 2.165, 'counter_net_price': 101.32}, False),
    ({'yield_pct': 2.165, 'counter_net_price': 101.33}, False),
    ({'net_price': 101.32, 'yield_pct': 2.2}, False),
    ({'full_price': 101.32}, False),
])
def test_ticket_requires_one_same_side_price_set(fields, allowed):
    inquiry = {'fields': dict(fields, our_direction='bid', volume_wan=3000)}
    hit = context._inquiry_lot([inquiry], set(), 'bid', (2.165, 101.32, None), 3000, ticket=True)
    assert (hit is inquiry) == allowed


def test_codeless_incomplete_name_needs_a_unique_matching_ticket_and_never_crosses_day():
    result = _turn('25河松 2.165 bid 3000', direction='sent')
    receipt = _turn(_ticket(), 2, result['state'])
    order = receipt['state']['inquiries'][0]
    assert receipt['deal_results'][0]['inquiry_id'] == order['inquiry_id']
    assert (order['fields']['bond_name'], order['fields']['bond_code']) == ('25河松03', '281234')
    previous = _turn('25河松03 2.165 bid 3000', direction='sent', message_time='2026-12-20T23:55:00')
    separate = _turn(_ticket(cash=''), 2, previous['state'], message_time='2026-12-21T00:05:00')
    assert separate['deal_results'][0]['inquiry_id'] is None
    assert not separate['state']['inquiries'][0]['fields'].get('bond_code')


def _mq(result, text, turn):
    return build_quebee_mq_messages(result, message=_message(text, turn), session_id='synthetic')


def test_identity_only_business_row_and_no_mq_republication():
    first = _turn('OFR 281234.SH 25河松 2.165 3000')
    result = _turn('25河松03', 2, first['state'])
    result['quebee_fields_canonical'] = True
    result['quote_results'][0]['fields'].update(security_id='281234.SH', side_code='1')
    assert not _mq(result, '25河松03', 2)
    rows = build_bond_business_rows(result, message=_message('25河松03', 2))
    assert len(rows) == 1
    row = rows[0]
    assert (row['intent_category'], row['sub_intent']) == ('券信息', '补全券名')
    assert row['quote_id'] == first['quote_results'][0]['quote_id']
    assert row['inquiry_id'] == first['state']['inquiries'][0]['inquiry_id']
    assert row['our_price'] is row['counter_price'] is None


def test_only_related_single_leg_is_suppressed_after_an_inquiry_was_emitted():
    text = 'OFR 281234.SH 25河松03 2.165 3000'
    result = _turn(text)
    result['quebee_fields_canonical'] = True
    q = result['quote_results'][0]
    q['fields'].update(security_id='281234.SH', side_code='1')
    assert [m['route'] for m in _mq(result, text, 1)] == ['batch_quote']
    for group in (result['state']['inquiries'], result['current_results']):
        group[0]['fields'].update(our_price_str='2.18', side_code='1', security_id='281234.SH')
    other = copy.deepcopy(q)
    other['quote_id'] = 'independent-quote'
    other['fields'].update(security_id='281235.SH', bond_code='281235')
    result['quote_results'].append(other)
    sent = _mq(result, text, 1)
    assert [m['route'] for m in sent] == ['inquiry', 'batch_quote']
    assert sent[1]['payload']['data']['quoteID'] == 'independent-quote'
    q['fields'].update(quote_side='bilateral', bid_yield_pct=2.17, bid_volume_wan=1300)
    assert len(_mq(result, text, 1)) == 4


def test_new_order_and_same_tranche_requote_while_another_bond_remains_open():
    old = _turn('25晨星02 2.35 bid 1000', direction='sent')
    first = _turn('281234.SH 25河松03 2.165 ofr 3000', 2, old['state'])
    assert len(first['state']['inquiries']) == 2
    iid = first['state']['inquiries'][-1]['inquiry_id']
    assert first['message_analysis']['target_inquiry_ids'] == [iid]
    for turn, price in ((3, 2.165), (4, 2.16)):
        second = _turn(f'25河松03 281234.SH {price} ofr 3000', turn, first['state'])
        assert second['message_analysis']['target_inquiry_ids'] == [iid]
        assert len(second['state']['inquiries']) == 2
        assert second['state']['inquiries'][-1]['fields']['counter_yield_pct'] == price
        assert second['state']['inquiries'][-1]['fields']['yield_pct'] is None
        assert second['state']['inquiries'][0]['fields']['yield_pct'] == 2.35
        assert len(second['quote_results']) == 1
        first = second


def test_name_never_hides_an_explicit_price_or_quantity_and_bare_tail_still_works():
    first = _turn('OFR 25河松 2.165 3000 请示')
    result = _turn('25河松03 2.18 bid 1200', 2, first['state'], 'sent')
    fields = result['state']['inquiries'][0]['fields']
    assert (fields['bond_name'], fields['yield_pct'], fields['volume_wan']) == ('25河松03', 2.18, 1200)
    assert not result['message_analysis']['shorthand_recognitions']
    restored = _turn('03 bid', 2, first['state'], 'sent')
    assert restored['message_analysis']['shorthand_recognitions'][0]['resolved_value'] == 2.03


def test_same_code_different_market_and_explicit_new_code_do_not_reuse_order():
    first = _turn('281234.SH 25河松03 2.165 bid 3000', direction='sent')
    for code in ('281234.SZ', '281235.SH'):
        result = _turn(_ticket(cash='', code=code), 2, first['state'])
        assert not result['deal_results'][0]['inquiry_id']
        assert not result['state']['inquiries'][0]['fields']['filled_volume_wan']
    assert not context._deal_bond_same({'bond_code': '281234.SH'}, {'bond_code': '281234.SZ'})


def test_quantity_only_on_counter_side_is_used_as_the_fill_limit():
    first = _turn('OFR 281234.SH 25河松03 2.165 3000')
    receipt = _turn(_ticket(1200), 2, first['state'])
    order = receipt['state']['inquiries'][0]
    # 2026-12-23 口径（AGENTS.md）：现券按本次实成量 1200 一次结案（filled / remaining=0），
    # 成交前快照保留对手原报量 3000 且无我方原始报量。
    assert order['status'] == 'filled'
    assert order['fields']['volume_wan'] == 1200
    assert order['fields']['filled_volume_wan'] == 1200
    assert order['fields']['remaining_volume_wan'] == 0
    assert order['fields']['counter_volume_wan'] == 3000
    assert receipt['deal_results'][0]['proposal_before_confirmation']['counter_volume_wan'] == 3000
    assert 'volume_wan' not in receipt['deal_results'][0]['proposal_before_confirmation']


def test_multiple_bond_names_never_become_model_price_evidence():
    masked = _mask_spot_text_for_numeric_evidence('蓝海13A1，24长川ABN003次 2.165 1200', {}, vars(context))
    assert masked.replace(',', '').split() == ['2.165', '1200']


def test_tabular_fields_are_a_market_row_and_an_isolated_tab_is_whitespace():
    table = _turn('281234.SH\t25河松03\t2.165\tofr\t3000')
    assert table['message_analysis']['quote_scope'] == 'single'
    assert not table['state']['inquiries']
    normal = _turn('281234.SH 25河松03\t2.165 ofr 3000')
    assert normal['message_analysis']['quote_scope'] == 'directed'


def test_name_only_after_transaction_keeps_lock_notice():
    first = _turn('281234.SH 25河松03 2.165 bid 3000', direction='sent')
    ticket = _turn(_ticket(), 2, first['state'])
    result = _turn('25河松03', 3, ticket['state'])
    assert 'DEAL_LOCKED' in result['message_analysis']['gate_reasons']
    assert result['state']['deals'] == ticket['state']['deals']
    assert not result['quote_results']


def test_directed_quote_risk_is_shown_once_on_the_linked_business_row_only():
    message = _message('25河松03 2.165 ofr 3000')
    result = context.process_spot_message(message)
    qid = result['quote_results'][0]['quote_id']
    risks = [{'source': 'bond_identity', 'target_ref': qid, 'reason': '待核对市场'},
             {'source': 'bond_identity', 'target_ref': 'different', 'reason': '其他券'}]
    rows = build_bond_business_rows(result, message=message, review_flags=risks)
    assert len(rows) == 1 and rows[0]['risk_flags_text'] == '待核对市场'
    raw = build_bond_business_rows(result, message=message)
    overlaid = _overlay_es_onto_workflow_rows(
        raw, es_resolved={'risk_flags': risks}, review_flags=risks, trace={}, fuzzy_service=None, state=result['state'],
    )
    assert overlaid[0]['risk_flags_text'] == '待核对市场'
    assert not raw[0]['risk_flags']


@pytest.mark.parametrize('word,side', [('买', 'bid'), ('收', 'bid'), ('卖', 'ofr'), ('出', 'ofr')])
def test_counter_single_character_side_is_not_a_default(word, side):
    result = _turn(f'25河松03 281234.SH 2.165 {word} 3000')
    assert result['message_analysis']['quote_scope'] == 'directed'
    assert result['quote_results'][0]['fields']['quote_side'] == side
    assert result['state']['inquiries'][0]['fields']['our_direction'] != side


@pytest.mark.parametrize('label,field', [('净价', 'net_price'), ('全价', 'full_price')])
def test_one_explicit_cash_side_opens_without_inventing_a_yield(label, field):
    result = _turn(f'OFR 25河松03 {label}101.23 3000万')
    assert result['message_analysis']['quote_scope'] == 'directed'
    order = result['state']['inquiries'][0]['fields']
    assert order['counter_' + field] == 101.23
    assert order['counter_price_form'] == label and order['counter_volume_wan'] == 3000
    assert order['counter_yield_pct'] is order['yield_pct'] is order[field] is None


@pytest.mark.parametrize('text', [
    '281235.SH 25流云01 2.155 2000 ofr', 'OFR 281235.SH 25河松03 2.155 2000',
    '281234.SZ 25河松03 2.155 2000 ofr', '25河松04 2.155 2000 ofr',
])
def test_explicit_reference_and_conflicting_identity_are_held_for_review(text):
    first = _turn('OFR 281234.SH 25河松03 2.165 3000')
    second = _turn(text, 2, first['state'], reply_to_message_id='turn-1')
    assert second['processing_status'] == 'needs_clarification'
    assert not second['message_analysis']['llm_patch_allowed']
    assert not second['quote_results']
    assert second['state']['inquiries'] == first['state']['inquiries']
    assert second['state']['quotes'] == first['state']['quotes']


def test_two_same_line_price_levels_have_independent_sizes_and_no_automatic_order():
    result = _turn('25河松03 2.165 3000 ofr 2.155 2000 ofr')
    assert [(q['fields']['ofr_yield_pct'], q['fields']['ofr_volume_wan'])
            for q in result['quote_results']] == [(2.165, 3000), (2.155, 2000)]
    assert not result['state']['inquiries']


def test_previous_day_keeps_the_bond_but_not_the_order_price_size_or_quote_id():
    first = _turn('OFR 281234.SH 25河松03 3.165 3000', message_time='2026-12-20T23:55:00')
    old = first['state']['inquiries'][0]
    result = _turn('25河松03 2.14 bid 1200', 2, first['state'], 'sent', message_time='2026-12-21T00:05:00')
    assert old['inquiry_id'] not in result['message_analysis']['target_inquiry_ids']
    new = result['state']['inquiries'][-1]
    assert new['fields']['bond_code'] == '281234'
    assert not new['related_quote_ids']
    assert new['fields']['counter_yield_pct'] is new['fields']['counter_volume_wan'] is None
    assert not new['fields'].get('counter_market_quote_id')


def test_short_reference_reuses_only_identity_from_last_days_history():
    previous = _message(_ticket(name='25河松永续债03'), message_time='2026-12-20T23:55:00')
    current = _message('河松永续 17 bid', 2, 'sent', message_time='2026-12-21T00:05:00')
    state, _ = prepare_reference(current, None, history=[previous])
    anchor = next(iter(state['bond_anchors'].values()))
    assert anchor['bond_name'] == '25河松永续债03'
    assert anchor.get('last_yield_pct') is None


def test_master_alias_must_not_erase_a_different_tranche():
    hit = {'code': '281234.SH', 'short_name': '25河松03A1', 'aliases': ['25河松03A2', '河松']}
    assert not bond_hit_matches(hit, name='25河松03A2')
    assert bond_hit_matches(hit, name='河松')


@pytest.mark.parametrize('canonical', [True, False])
def test_received_cash_amount_never_supplies_our_quote_to_mq(canonical):
    text = 'OFR 281234.SH 25河松03 全价101.23 3000万'
    result = _turn(text)
    if canonical:
        result = _apply_spot_canonical_enrichment(result, _message(text))
    enriched = enrich_spot_result_with_quebee_fields(result, message=_message(text))
    assert not enriched['current_results'][0]['fields']['our_price_str']
    assert [m['route'] for m in _mq(enriched, text, 1)] == ['batch_quote']


def test_equal_independent_counter_and_our_prices_are_both_delivered_with_empty_ocr_source():
    first = _turn('281234.SH 25河松03 bid 2.165 3000', direction='sent')
    message = _message('OFR 281234.SH 25河松03 2.165 3000', 2, source_raw_text='')
    result = context.process_spot_message(message, first['state'])
    enriched = enrich_spot_result_with_quebee_fields(result, message=message)
    items = build_quebee_mq_messages(enriched, message=message, session_id='synthetic')
    assert [m['route'] for m in items] == ['inquiry', 'batch_quote']
    assert items[-1]['payload']['origMsg'] == ''


@pytest.mark.parametrize('head', [
    '25河松', '281234.SH 25河松', '25河松 281234.SH', '25河松(281234.SH)',
])
@pytest.mark.parametrize('terms', [
    'OFR 2.165% 3000万', 'ofr 3000万 2.165%', '2.165% OFR 3000万', '出 2.165% 3000万',
])
def test_short_name_side_orders_survive_wire_completion_and_first_cash_receipt(head, terms):
    wire = '{}'
    outputs = []
    for n, text in enumerate((head + ' ' + terms, '25河松03', _ticket()), 1):
        packed = prepare_spot_context(json.dumps(_message(text, n)), wire)
        wire = packed['state_json']
        outputs.append(json.loads(packed['result_json']))
    first, second, receipt = outputs
    assert len(first['quote_results']) == 1
    quote = first['quote_results'][0]
    assert quote['fields']['bond_name'] == first['current_results'][0]['fields']['bond_name'] == '25河松'
    assert (quote['fields']['ofr_yield_pct'], quote['fields']['ofr_volume_wan']) == (2.165, 3000)
    assert second['quote_results'][0]['quote_id'] == quote['quote_id']
    assert second['quote_results'][0]['fields']['bond_name'] == '25河松03'
    assert not second['message_analysis']['shorthand_recognitions']
    assert second['current_results'][0]['fields']['bond_name'] == '25河松03'
    assert receipt['deal_results'][0]['inquiry_id'] == first['current_results'][0]['inquiry_id']
    assert receipt['current_results'][0]['fields']['filled_volume_wan'] == 3000
    assert receipt['current_results'][0]['status'] == 'filled'


@pytest.mark.parametrize('head', ['25分钟', '24亿元', '25个亿', '25行权', '25到期', '25收盘', '24日报'])
def test_side_does_not_make_time_size_or_market_labels_into_an_issuer(head):
    assert not context._extract_new_bond_from_line(f'{head} OFR 2.165% 3000万')[2]


def test_same_code_receipt_without_name_can_only_use_its_matched_inquiry():
    first = _turn('281234.SH 25河松03 2.165 bid 3000', direction='sent')
    same = _turn(_ticket(name=''), 2, first['state'])
    assert same['deal_results'][0]['fields']['bond_name'] == '25河松03'
    other = _turn(_ticket(name='', code='281234.SZ'), 2, first['state'])
    assert not other['deal_results'][0]['fields'].get('bond_name')
    assert not other['deal_results'][0].get('inquiry_id')


def test_one_directed_bond_risk_is_visible_by_both_ids_and_independent_quotes_keep_their_own_risk():
    msg = _message('OFR 281234.SH 25河松03 2.165 3000')
    result = context.process_spot_message(msg)
    iid = result['current_results'][0]['inquiry_id']
    qid = result['quote_results'][0]['quote_id']
    risk = {'source': 'bond_identity', 'code': 'BOND_IDENTITY_CONFLICT', 'reason': '合成市场冲突'}
    hit = {'entity_id': 'synthetic', 'entity_type': 'bond', 'short_name': '25河松03',
           'code': '281234.SH', 'match_status': 'matched'}
    def resolve():
        return EsFuzzyService.resolve_corpus_entities(
            object(), 'spot_bond', msg, result, precomputed_fuzzy={'matches': []},
            bond_cache={('281234', 'SH', '25河松03'): (hit, risk)},
        )
    es = resolve()
    assert len(es['risk_flags']) == 1
    assert es['risk_flags'][0]['target_ref'] == iid
    for key in (iid, qid):
        assert bond_risk_text(es['risk_flags'], key) == '合成市场冲突'
    assert not bond_risk_text(es['risk_flags'], 'unrelated')
    rows = build_bond_business_rows(result, message=msg, review_flags=es['risk_flags'])
    assert len(rows) == 1 and rows[0]['risk_flags_text'] == '合成市场冲突'
    second = copy.deepcopy(result['quote_results'][0])
    second['quote_id'] = 'independent'
    result['quote_results'].append(second)
    separate = resolve()['risk_flags']
    assert {r['target_ref'] for r in separate} == {iid, 'independent'}
    result['message_analysis']['quote_scope'] = 'batch'
    assert {r['target_ref'] for r in resolve()['risk_flags']} == {iid, qid, 'independent'}


@pytest.mark.parametrize('side', ['OFR', 'BID'])
@pytest.mark.parametrize('form', [
    '26恒沐K2 281235.SH\n{side} 2.135% 1700万',
    '26恒沐K2 281235.SH {side} 2.135%\n1700万',
    '26恒沐K2 281235.SH\n{side} 2.135%\n1700万',
])
def test_single_wrapped_bond_switch_after_filled_order_keeps_both_quote_and_inquiry_terms(side, form):
    first = _turn('281234.SH 25河松03 bid 2.165 3000', direction='sent')
    closed = _turn(_ticket(), 2, first['state'])
    msg = _message(form.format(side=side), 3)
    packed = prepare_spot_context(json.dumps(msg), json.dumps(closed['state']))
    result = json.loads(packed['result_json'])
    assert len(result['quote_results']) == 1
    qf = result['quote_results'][0]['fields']
    assert (qf['bond_name'], qf['bond_code']) == ('26恒沐K2', '281235')
    assert (qf[side.lower() + '_yield_pct'], qf[side.lower() + '_volume_wan']) == (2.135, 1700)
    assert result['message_analysis']['quote_scope'] == 'directed'
    linked = result['message_analysis']['target_inquiry_ids']
    assert len(linked) == 1 and linked != closed['message_analysis']['target_inquiry_ids']
    order = next(i for i in result['current_results'] if i['inquiry_id'] == linked[0])
    assert order['related_quote_ids'] == [result['quote_results'][0]['quote_id']]
    f = order['fields']
    assert (f['counter_yield_pct'], f['counter_volume_wan']) == (2.135, 1700)
    assert f['yield_pct'] is f['volume_wan'] is None


def _new_day_intent(ack_side='received'):
    # 昨日只有报价。当天另行点名发起询价，不能从昨日唯一报价推断标的。
    bond_name = '25河松03'
    first = _turn('OFR 25河松 2.165行权 3000 请示', message_time='2026-12-20T13:20:00')
    named = _turn(bond_name, 2, first['state'], message_time='2026-12-20T13:21:00')
    intent = _turn(bond_name + ' ' + '我要了', 3, named['state'], 'sent')
    return _turn('好', 4, intent['state'], ack_side) if ack_side else intent


@pytest.mark.parametrize('duplicate_expired_quote', [False, True])
def test_next_day_unpriced_mutual_confirmation_is_credited_from_the_first_full_receipt_only(duplicate_expired_quote):
    acknowledged = _new_day_intent()
    state = acknowledged['state']
    assert len(state['inquiries']) == 1
    assert len(state['quotes']) == 1 and state['quotes'][0]['status'] == 'expired'
    if duplicate_expired_quote:
        state['quotes'].append(dict(copy.deepcopy(state['quotes'][0]), quote_id='another-quote'))
        assert len(state['quotes']) == 2
    order = acknowledged['state']['inquiries'][0]
    assert order['status'] == 'matched'
    assert order['fields']['volume_wan'] is order['fields']['yield_pct'] is None
    assert not order['related_quote_ids']
    confirmed = _turn(_ticket(), 5, acknowledged['state'])
    deal = confirmed['deal_results'][0]
    assert deal['inquiry_id'] == order['inquiry_id']
    assert deal['credited_volume_wan'] == 3000
    assert not deal.get('quote_id')
    assert confirmed['state']['inquiries'][0]['status'] == 'filled'
    assert confirmed['state']['inquiries'][0]['fields']['remaining_volume_wan'] == 0
    assert not order['fields'].get('yield_pct') and not order['fields'].get('volume_wan')
    again = _turn(_ticket(), 6, confirmed['state'])
    assert len(again['state']['deals']) == 1
    assert again['state']['inquiries'][0]['fields']['filled_volume_wan'] == 3000


@pytest.mark.parametrize('variant', ['self', 'absent', 'volume', 'yield', 'side', 'cash', 'cancelled_today', 'two_orders'])
def test_today_unpriced_receipt_requires_unique_current_confirmation_without_conflicts(variant):
    previous = _new_day_intent({'self': 'sent', 'absent': None}.get(variant, 'received'))
    state = previous['state']
    assert len(state['inquiries']) == 1
    assert state['inquiries'][0]['fields']['our_direction'] == 'bid'
    # 价量保护依据当日询价已经写入的要素，昨日盘不能用作冲突依据。
    if variant == 'volume':
        state['inquiries'][0]['fields']['volume_wan'] = 3000
    text = _ticket(amount=1900 if variant == 'volume' else 3000)
    if variant == 'yield':
        state['inquiries'][0]['fields']['yield_pct'] = 2.165
        text = text.replace('2.165', '2.175')
    if variant == 'side':
        text = text.replace('卖给', '买自')
    if variant == 'cash':
        state['inquiries'][0]['fields']['net_price'] = 99.97
    if variant == 'cancelled_today':
        state['inquiries'][0]['status'] = 'cancelled'
    if variant == 'two_orders':
        state['inquiries'].append(dict(copy.deepcopy(state['inquiries'][0]), inquiry_id='another-order'))
    out = _turn(text, 5, state)
    assert not out['deal_results'][0]['inquiry_id']
    assert out['deal_results'][0]['credited_volume_wan'] == 0
    assert not out['state']['inquiries'][0]['fields']['filled_volume_wan']
