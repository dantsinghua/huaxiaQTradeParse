"""私聊跨日修改、同笔完整回单补价与价格锁定。仅用合成交易。"""

import json

import pytest

from huaxia.spot_bond_context import process_spot_message
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.bond_parser.extractors import format_epoch_ms
from huaxia.bond_parser.quebee import build_quebee_mq_messages, enrich_spot_result_with_quebee_fields


def _ticket(prices='净价101.31', amount=1500, account='华夏合盈31号', code='281234.SH', side='卖给'):
    return f'{code} 25星河03 {prices} {amount}万 嘉林证券 {side} {account} 约定号325'


def _step(text, number=1, state=None, day=21, **refs):
    return process_spot_message({
        'conversation_id': 'private-day-check', 'conversation_type': 'single',
        'message_id': f'm{number}', 'message_time': f'2026-12-{day}T10:00:{number:02d}',
        'message_direction': 'received', 'sender_id': 'peer', 'raw_text': text, **refs,
    }, state)


@pytest.mark.parametrize('action', [
    '上一笔改量为1200', '上一笔本方产品改为华夏合盈32号', '改量为1200', '清算改为明天+1',
    '约定号325 产品改为华夏合盈32号', '最后一笔本方户名改为华夏合盈32号',
])
@pytest.mark.parametrize('only_id', [True, False])
def test_previous_day_prose_or_deal_id_cannot_authorize_a_change(action, only_id):
    first = _step(_ticket())['state']
    extra = {'target_quote_id': first['deals'][0]['deal_id']} if only_id else {}
    out = _step(action, 2, first, 22, **extra)
    assert out['state']['deals'] == first['deals']
    assert not out['amendment_results']


@pytest.mark.parametrize('ref', [{'reply_to_message_id': 'm1'}, {'reply_reference': {'message_id': 'm1'}}])
@pytest.mark.parametrize('action,key,value', [
    ('改量为1200', 'volume_wan', 1200),
    ('本方产品改为华夏合盈32号', 'our_account_raw', '华夏合盈32号'),
    ('约定号325 产品改为华夏合盈32号', 'our_account_raw', '华夏合盈32号'),
    ('清算改为明天+1', 'settlement_raw', '明天+1'),
    (_ticket(amount=1200), 'volume_wan', 1200),
])
def test_a_message_reference_alone_can_select_yesterdays_deal_without_changing_its_day(ref, action, key, value):
    original = _step(_ticket())['state']
    today = _step(_ticket(), 2, original, 22)['state']
    assert len(today['deals']) == 2
    out = _step(action, 3, today, 22, **ref)
    prior, current = out['state']['deals']
    assert current == today['deals'][1]
    assert prior['deal_id'] == original['deals'][0]['deal_id']
    assert prior['trade_day'] == '2026-12-21'
    assert prior['version'] == 2 and prior['fields'][key] == value
    assert len(out['amendment_results']) == 1


@pytest.mark.parametrize('text', [
    _ticket('净价101.32'), _ticket(code='281236.SH'), _ticket(side='买自'), _ticket('全价101.31'),
])
def test_cross_day_explicit_ticket_never_replaces_a_locked_term(text):
    old = _step(_ticket())['state']
    result = _step(text, 2, old, 22, reply_to_message_id='m1')
    assert result['state']['deals'] == old['deals']
    assert not result['deal_results']


def test_unknown_or_diverged_reference_does_not_modify_todays_same_agreement():
    prior = _step(_ticket())['state']
    today = _step(_ticket(), 2, prior, 22)['state']
    for ref in ({'reply_reference': {'message_id': 'missing'}},
                {'reply_to_message_id': 'm1', 'reply_snapshot': {'message_id': 'm1', 'raw_text': '不一致'}}):
        result = _step('约定号325 产品改为华夏合盈32号', 3, today, 22, **ref)
        assert result['state']['deals'] == today['deals']
        assert not result['amendment_results']


@pytest.mark.parametrize('initial,extra,added,value', [
    ('净价101.31', '2.155 净价101.31', 'yield_pct', 2.155),
    ('全价102.21', '2.155 全价102.21', 'yield_pct', 2.155),
    ('2.155 净价101.31', '2.155 净价101.31 全价102.21', 'full_price', 102.21),
    ('2.155 全价102.21', '2.155 净价101.31 全价102.21', 'net_price', 101.31),
    ('净价101.31', '净价101.31 全价102.21', 'full_price', 102.21),
])
def test_receipt_adds_only_empty_price_types_together_with_account(initial, extra, added, value):
    old = _step(_ticket(initial))['state']
    original = old['deals'][0]
    text = _ticket(extra, account='华夏合盈32号')
    result = _step(text, 2, old)
    assert len(result['state']['deals']) == 1
    updated = result['state']['deals'][0]
    assert updated['deal_id'] == original['deal_id'] and updated['version'] == 2
    assert updated['fields'][added] == value
    assert updated['fields']['our_account_raw'] == '华夏合盈32号'
    assert any(op['field'] == added and op['operation'] == 'set' for op in result['amendment_results'][0]['operations'])
    for key in ('net_price', 'full_price', 'yield_pct'):
        if original['fields'].get(key) is not None:
            assert updated['fields'][key] == original['fields'][key]
    replay = _step(text, 3, result['state'])
    assert replay['state']['deals'] == result['state']['deals']
    assert not replay['deal_results'] and not replay['amendment_results']


@pytest.mark.parametrize('initial,later', [
    ('净价101.31', '全价101.31'), ('净价101.31', '2.155'), ('2.155', '净价101.31'),
    ('2.155 净价101.31', '2.155 净价101.32 全价102.21'),
    ('2.155 全价102.21', '2.156 全价102.21 净价101.31'),
    ('2.155 净价101.31 全价102.21', '2.155 净价101.31 全价102.22'),
])
def test_no_shared_price_type_or_any_same_type_disagreement_is_a_separate_trade(initial, later):
    first = _step(_ticket(initial))['state']
    second = _step(_ticket(later), 2, first)
    assert len(second['state']['deals']) == 2
    assert second['state']['deals'][0] == first['deals'][0]
    assert 'DEAL_AGREEMENT_REUSED' in {i['code'] for i in second['issues']}


def test_cash_then_yield_cannot_credit_the_same_order_twice():
    order = _step('OFR 281234.SH 25星河03 净价101.31 1500万')
    original = _step(_ticket(), 2, order['state'])
    assert original['state']['inquiries'][0]['fields']['filled_volume_wan'] == 1500
    updated = _step(_ticket('2.155 净价101.31'), 3, original['state'])
    assert len(updated['state']['deals']) == 1
    assert updated['state']['deals'][0]['fields']['yield_pct'] == 2.155
    assert updated['state']['inquiries'][0]['fields']['filled_volume_wan'] == 1500
    assert updated['state']['deals'][0]['credited_volume_wan'] == 1500


@pytest.mark.parametrize('workflow', [True, False])
@pytest.mark.parametrize('text,delivery', [('本方产品改为华夏合盈32号', '20261221'), ('清算改为明天+1', '20261224')])
def test_trade_clock_is_original_but_message_clock_is_the_amendment(workflow, text, delivery):
    initial = _step(_ticket().replace('嘉林证券', '今天+0 嘉林证券'))['state']
    msg = {'conversation_id': 'private-day-check', 'message_id': 'm2', 'message_direction': 'received',
           'sender_id': 'peer', 'message_time': '2026-12-22T12:36:20', 'raw_text': text, 'reply_to_message_id': 'm1'}
    if workflow:
        raw = json.loads(prepare_spot_context(json.dumps(msg), json.dumps(initial))['result_json'])
    else:
        raw = process_spot_message(msg, initial)
    result = enrich_spot_result_with_quebee_fields(raw, message=msg)
    payload = build_quebee_mq_messages(result, message=msg, session_id='private-day-check')[0]['payload']
    assert payload['sendTime'] == format_epoch_ms(msg['message_time'])
    assert payload['data']['tradeDate'] == '20261221'
    assert payload['data']['transactTime'] == '2026-12-21 10:00:01.000'
    assert payload['data']['settlDate'] == delivery
