"""同笔回执的展示引用与实际计量分离。"""

import json

import pytest

from huaxia.bond_parser.quebee import build_quebee_mq_messages
from huaxia.spot_bond_context import process_spot_message
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


def _msg(text, n, direction='received'):
    return {
        'message_id': f'm{n}', 'conversation_id': 'private-confirmation', 'conversation_type': 'single',
        'message_time': f'2026-12-21T10:20:{n:02d}', 'message_direction': direction, 'raw_text': text,
        'sender_id': 'peer' if direction == 'received' else 'trader',
    }


def _ticket(code='281256.SH', name='26远沐02', price=2.235, size=1300, account='华夏合盈31号', agreement=''):
    number = f' 约定号{agreement}' if agreement else ''
    return f'{code} {name} {price} {size}万 今天+0 青禾证券 卖给 {account}{number}'


def _turn(msg, state=None):
    packed = prepare_spot_context(json.dumps(msg), json.dumps(state or {}))
    return loads_workflow_object(packed['result_json'], 'result'), loads_workflow_object(packed['state_json'], 'state')


@pytest.mark.parametrize('direction', ['sent', 'received'])
@pytest.mark.parametrize('agreement', ['', '321'])
def test_repeated_full_ticket_keeps_a_reference_without_another_fill_or_publish(direction, agreement):
    _, state = _turn(_msg('281256.SH 26远沐02 2.235 bid 2600', 1, 'sent'))
    raw = _ticket(agreement=agreement)
    first, before = _turn(_msg(raw, 2), state)
    original = first['deal_results'][0]
    msg = _msg(raw, 3, direction)
    repeat, after = _turn(msg, before)
    assert after['deals'] == before['deals']
    assert after['inquiries'] == before['inquiries']
    assert after['inquiries'][0]['fields']['filled_volume_wan'] == 1300
    analysis = repeat['message_analysis']
    assert analysis['deal_count_in_message'] == 0
    assert analysis['receipt_confirmation_count_in_message'] == 1
    item, = analysis['receipt_confirmations']
    assert item['original_deal_id'] == item['deal_id'] == original['deal_id']
    assert item['original_source_message_id'] == 'm2' and item['source_message_id'] == 'm3'
    assert item['status'] == 'confirmed' and item['version'] == 1 and item['counts_as_deal'] is False
    assert item['inquiry_id'] == original['inquiry_id']
    assert item['trade_day'] == original['trade_day'] and item['trade_time'] == original['trade_time']
    for key in ('bond_code', 'market', 'bond_name', 'our_direction', 'yield_pct', 'volume_wan',
                'seller_raw', 'buyer_raw', 'our_account_raw', 'settlement_raw'):
        assert item['fields'][key] == original['fields'][key]
    assert item['fields'].get('agreement_no') == original['fields'].get('agreement_no')
    assert not {'raw_text', 'evidence_text', 'confirmation_chain', 'product_evidence'}.intersection(item['fields'])
    assert all(not repeat[key] for key in ('deal_results', 'amendment_results', 'changes', 'business_rows'))
    assert not build_quebee_mq_messages(repeat, message=msg, session_id='synthetic')
    duplicate, _ = _turn(msg, after)
    assert not duplicate['message_analysis'].get('receipt_confirmations')


def test_mixed_receipt_only_reports_the_new_trade_and_its_own_confirmation_evidence():
    first, before = _turn(_msg(_ticket(), 1))
    raw = _ticket() + '\n' + _ticket(code='281257.SH', name='26远沐03', size=2600)
    result, state = _turn(_msg(raw, 2), before)
    assert len(state['deals']) == 2
    assert len(result['deal_results']) == len(result['business_rows']) == 1
    assert result['message_analysis']['deal_count_in_message'] == 1
    item, = result['message_analysis']['receipt_confirmations']
    assert item['deal_id'] == first['deal_results'][0]['deal_id']
    assert item['deal_id'] != result['deal_results'][0]['deal_id']
    assert item['fields']['bond_code'] == '281256'
    assert item['fields']['volume_wan'] == 1300


def test_repeated_distinct_legs_keep_separate_price_and_product_snapshots():
    one = _ticket(agreement='723')
    two = _ticket(agreement='724', account='华夏合盈42号').replace(' 2.235 ', ' 净价101.201 ')
    start, before = _turn(_msg(one + '\n' + two, 1))
    assert len(start['deal_results']) == 2
    result, state = _turn(_msg(two + '\n' + one, 2), before)
    assert state['deals'] == before['deals']
    assert not result['deal_results'] and not result['business_rows']
    a, b = result['message_analysis']['receipt_confirmations']
    assert a['deal_id'] == start['deal_results'][1]['deal_id']
    assert a['fields']['net_price'] == 101.201 and a['fields']['our_account_raw'] == '华夏合盈42号'
    assert b['deal_id'] == start['deal_results'][0]['deal_id']
    assert b['fields']['yield_pct'] == 2.235 and b['fields']['our_account_raw'] == '华夏合盈31号'
    assert not a['counts_as_deal'] and not b['counts_as_deal']


def test_revision_confirmation_is_not_duplicated_as_a_receipt():
    _, initial = _turn(_msg(_ticket(agreement='321'), 1))
    updated = _ticket(account='华夏合盈32号', agreement='321')
    _, state = _turn(_msg(updated, 2), initial)
    result, _ = _turn(_msg(updated, 3), state)
    analysis = result['message_analysis']
    assert analysis['deal_revisions'][0]['status'] == 'confirmed'
    assert not analysis.get('receipt_confirmations')


def test_same_message_duplicate_without_a_new_source_does_not_generate_a_self_reference():
    raw = '1) ' + _ticket()
    result = process_spot_message(_msg(raw + '\n' + raw, 1))
    assert len(result['deal_results']) == len(result['state']['deals']) == 1
    assert not result['message_analysis'].get('receipt_confirmations')


def test_an_unrelated_open_order_cannot_trigger_model_enrichment_for_a_repeated_ticket():
    _, state = _turn(_msg(_ticket(), 1))
    _, state = _turn(_msg('281257.SH 26远沐03 bid 2.16 1700', 2, 'sent'), state)
    message = _msg(_ticket(), 3)
    packed = prepare_spot_context(json.dumps(message), json.dumps(state))
    assert packed['fast'] == 'yes'
    result = loads_workflow_object(packed['result_json'], 'result')
    assert not result['message_analysis']['llm_patch_allowed']
    assert result['message_analysis']['receipt_confirmation_count_in_message'] == 1
    assert not result['business_rows']
    assert loads_workflow_object(packed['state_json'], 'state')['inquiries'] == state['inquiries']
