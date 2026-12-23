"""独立合成验收。逐轮走工作流序列化边界，不依赖外部模型、ES 服务或历史语料。"""
from __future__ import annotations

import json
from datetime import datetime

import pytest

from huaxia.bond_parser.quebee import build_quebee_mq_messages, enrich_spot_result_with_quebee_fields
from huaxia.context_workflow import contextual_result, prepare_context
from huaxia.msg_receiver_service import build_spot_ui_view
from huaxia.spot_bond_workflow import finalize_spot_context, prepare_spot_context
from huaxia.workflow_wire import loads_workflow_field, loads_workflow_object


SHORT = '25海泽'
FULL = '25海泽03'
FIRST = f'{SHORT} 2.317% OFR 3100万'
ORIGINAL = '华夏理财合盈37号'
REVISED = '华夏理财合盈48号'
TICKET = f'252731.SH {FULL} 2.317% 3100万 净价101.726 12.21+0 远湾证券 出给 {ORIGINAL} 约定号 785216'
SECOND = '26远衡Y6 257316.SH OFR 2.173% 4700万'
FUNDING = '我出7D 1亿 1.79%'
BUSINESS_KEYS = (
    'business_rows', 'money_rows', 'quote_results', 'deal_results', 'amendment_results',
    'withdrawn_results', 'entity_lookup_requests', 'collateral_results', 'message_items',
)


def _message(turn, raw, direction='received', **options):
    message = {
        'message_id': f'i{turn}', 'conversation_id': 'accept-f4-main',
        'source_account_id': 'accept-self',
        'sender_id': 'accept-other' if direction == 'received' else 'accept-self',
        'message_direction': direction, 'conversation_type': 'private',
        'message_time': f'2026-12-21T10:10:{turn:02d}+08:00',
        'content_type': 'text', 'raw_text': raw, 'llm_enabled': False,
    }
    return {**message, **options}


def _decode(pack):
    return (
        loads_workflow_object(pack['result_json'], 'result'),
        loads_workflow_object(pack['state_json'], 'state'),
    )


def _spot(turn, text, prior=None, direction='received', *, master=None, **options):
    message = _message(turn, text, direction, **options)
    pack = prepare_spot_context(
        json.dumps(message), json.dumps(prior or {}), master_data_json=json.dumps(master or []),
    )
    return _decode(pack)


def _only(items):
    assert len(items) == 1
    return items[0]


def _booked():
    _, quoted = _spot(1, FIRST)
    _, completed = _spot(2, FULL, quoted)
    _, booked = _spot(3, TICKET, completed)
    return booked


def _check_credit(state, original_id):
    inquiry = _only(state['inquiries'])
    deal = _only(state['deals'])
    assert inquiry['inquiry_id'] == deal['inquiry_id'] == original_id
    assert inquiry['status'] == 'filled'
    assert inquiry['fields']['filled_volume_wan'] == 3100
    assert inquiry['fields']['remaining_volume_wan'] == 0
    assert deal['fields']['volume_wan'] == 3100
    assert deal['fields']['yield_pct'] == 2.317
    assert deal['fields']['net_price'] == 101.726
    assert deal['fields']['our_direction'] == 'bid'
    return deal


@pytest.mark.parametrize('opening', [
    FIRST, f'{SHORT} OFR 2.317% 3100万', f'252731.SH {SHORT} OFR 2.317% 3100万',
    f'{SHORT} 252731.SH OFR 2.317% 3100万', f'OFR {SHORT} 2.317% 3100万',
])
def test_single_short_name_is_completed_without_repricing(opening):
    _, first = _spot(1, opening)
    quote = _only(first['quotes'])
    inquiry = _only(first['inquiries'])
    assert quote['fields']['bond_name'] == inquiry['fields']['bond_name'] == SHORT
    res, second = _spot(2, FULL, first)
    updated = _only(second['quotes'])
    related = _only(second['inquiries'])
    assert updated['quote_id'] == quote['quote_id']
    assert related['inquiry_id'] == inquiry['inquiry_id']
    assert updated['fields']['bond_name'] == related['fields']['bond_name'] == FULL
    assert updated['fields']['ofr_yield_pct'] == related['fields']['counter_yield_pct'] == 2.317
    assert updated['fields']['ofr_volume_wan'] == related['fields']['counter_volume_wan'] == 3100
    assert updated['fields'].get('bid_yield_pct') is None
    assert not res['message_analysis']['shorthand_recognitions']
    assert not res['amendment_results']
    assert quote['fields']['bond_name'] == SHORT
    _, booked = _spot(3, TICKET, second)
    _check_credit(booked, inquiry['inquiry_id'])


def test_complete_ticket_supplies_missing_series_and_code_in_one_booking():
    _, first = _spot(1, FIRST)
    original = _only(first['inquiries'])
    _, state = _spot(2, TICKET, first)
    _check_credit(state, original['inquiry_id'])
    fields = _only(state['inquiries'])['fields']
    assert (fields['bond_name'], fields['bond_code'], fields['market']) == (FULL, '252731', 'SH')


@pytest.mark.parametrize('replacement', ['25海泽04', '25海泽03A', '25海泽03B'])
def test_another_series_never_rewrites_existing_full_name(replacement):
    _, first = _spot(1, FIRST.replace(SHORT, FULL))
    res, second = _spot(2, replacement, first)
    old = next(q for q in second['quotes'] if q['quote_id'] == first['quotes'][0]['quote_id'])
    assert old['fields']['bond_name'] == FULL
    assert old['fields']['ofr_yield_pct'] == 2.317
    assert not res['message_analysis']['shorthand_recognitions']


@pytest.mark.parametrize('src, dst', [
    ('252731.SH', '252732.SH'), ('252731.SH', '252731.SZ'), ('2.317%', '2.319%'),
])
def test_incompatible_ticket_does_not_debit_original_inquiry(src, dst):
    _, first = _spot(1, f'252731.SH {FULL} 2.317% OFR 3100万')
    _, state = _spot(2, TICKET.replace(src, dst), first)
    assert _only(state['inquiries'])['fields']['filled_volume_wan'] == 0
    assert not _only(state['deals']).get('inquiry_id')


def _candidate(pid, score, **options):
    return {
        'entity_type': 'plan', 'entity_id': pid, 'message_id': 'i5',
        'start': 0, 'end': len(REVISED), 'text': REVISED, 'es_score': score,
        'standard_name': f'{REVISED}{pid}理财产品', 'role': 'our_account_raw', **options,
    }


@pytest.mark.parametrize('master, chosen', [
    ([], None),
    ({'product_status': 'unavailable', 'product_candidates': [_candidate('甲', 99)]}, None),
    ([_candidate('甲', 11), _candidate('乙', 14)], '乙'),
    ([_candidate('乙', 14), _candidate('甲', 11)], '乙'),
    ([_candidate('丙', 30, role='counterparty_account_raw'), _candidate('甲', 9)], '甲'),
    ([_candidate('丁', 50, message_id='i4'), _candidate('甲', 9)], '甲'),
    ([_candidate('乙', 19, active=False), _candidate('甲', 9)], '甲'),
])
def test_own_product_question_revision_confirmation_and_clearing(master, chosen):
    booked = _booked()
    first = _only(booked['deals'])
    assert first['version'] == 1 and first['fields']['our_account_raw'] == ORIGINAL
    result4, asked = _spot(4, '哪个产品户？', booked)
    assert not result4['amendment_results']
    assert _only(asked['deals'])['version'] == 1
    result5, changed = _spot(5, REVISED, asked, 'sent', master=master)
    expected = f'{REVISED}{chosen}理财产品' if chosen else REVISED
    revised = _check_credit(changed, first['inquiry_id'])
    assert revised['deal_id'] == first['deal_id'] and revised['version'] == 2
    assert revised['fields']['our_account_raw'] == expected
    assert revised['fields']['counterparty_name'] == first['fields']['counterparty_name']
    op = _only([o for o in _only(result5['amendment_results'])['operations'] if o['field'] == 'our_account_raw'])
    assert (op['old_value'], op['new_value'], op['raw_token']) == (ORIGINAL, expected, REVISED)
    assert op['match_source'] == ('es' if chosen else 'raw')
    assert op.get('product_id') == chosen
    revision = _only(result5['message_analysis']['deal_revisions'])
    assert (revision['deal_id'], revision['source_message_id'], revision['version']) == (first['deal_id'], 'i5', 2)
    result6, confirmed = _spot(6, TICKET.replace(ORIGINAL, REVISED), changed)
    after = _check_credit(confirmed, first['inquiry_id'])
    assert (after['deal_id'], after['version'], after['fields']['our_account_raw']) == (first['deal_id'], 2, expected)
    assert not result6['amendment_results']
    confirmation = _only(result6['message_analysis']['deal_revisions'])
    assert confirmation['amendment_id'] == revision['amendment_id']
    assert confirmation['status'] == 'confirmed'
    result7, cleared = _spot(7, '清算改为12.22+0', confirmed, 'sent')
    final = _check_credit(cleared, first['inquiry_id'])
    assert final['deal_id'] == first['deal_id'] and final['version'] == 3
    clearing = _only([o for o in _only(result7['amendment_results'])['operations'] if o['field'] == 'settlement_raw'])
    assert (clearing['old_value'], clearing['new_value']) == ('12.21+0', '12.22+0')


def test_equal_product_scores_keep_existing_product_and_report_conflict():
    booked = _booked()
    _, asked = _spot(4, '哪个产品户？', booked)
    result, state = _spot(5, REVISED, asked, 'sent', master=[_candidate('甲', 9), _candidate('乙', 9)])
    deal = _only(state['deals'])
    assert deal['fields']['our_account_raw'] == ORIGINAL and deal['version'] == 1
    assert not result['amendment_results']
    assert any(issue['code'] == 'DEAL_PRODUCT_AMBIGUOUS' for issue in result['issues'])


def test_independent_receipt_with_new_product_and_settlement_revises_once():
    _, first = _spot(1, TICKET)
    replacement = TICKET.replace(ORIGINAL, REVISED).replace('12.21+0', '12.22+0')
    result, amended = _spot(2, replacement, first)
    deal = _only(amended['deals'])
    assert deal['deal_id'] == _only(first['deals'])['deal_id'] and deal['version'] == 2
    assert not deal.get('inquiry_id')
    ops = {o['field']: o for o in _only(result['amendment_results'])['operations']}
    assert ops['our_account_raw']['new_value'] == REVISED
    assert ops['settlement_raw']['new_value'] == '12.22+0'
    again, repeat = _spot(3, replacement, amended)
    assert _only(repeat['deals'])['version'] == 2
    assert not again['amendment_results']


@pytest.mark.parametrize('domain', ['spot', 'money'])
@pytest.mark.parametrize('template, reason', [
    ('对方撤回了一条消息', 'WITHDRAWN_COPY'),
    ('[withdraw msg] {terms}', 'WITHDRAWN_COPY'),
    ('[/pic/accept.png] {terms}', 'MEDIA_CAPTION'),
    ('[图片] {terms}', 'MEDIA_CAPTION'),
    ('【债券市场日报】\n{terms}\n扫码关注', 'MARKET_REVIEW'),
    ('央行公开市场操作公告，逆回购投放300亿元', 'PUBLIC_OPERATIONS'),
    ('存单到期日历\n{terms}', 'CD_CALENDAR'),
    ('点击查看原文，扫码关注本号', 'PROMOTION'),
    ('【广告推广】\n{terms}\n扫码关注公众号', 'PROMOTION'),
])
def test_ignored_copy_has_no_business_outputs_even_on_replay(domain, template, reason):
    prepare, merge = (
        (prepare_spot_context, finalize_spot_context) if domain == 'spot'
        else (prepare_context, contextual_result)
    )
    terms = SECOND if domain == 'spot' else FUNDING
    message = _message(2, template.format(terms=terms))
    raw = json.dumps(message)
    fast = prepare(raw)
    assert fast['fast'] == 'yes' and fast['image_mode'] == 'no'
    result, state = _decode(fast)
    assert result['message_analysis']['ignored_reason'] == reason
    assert 'i2' in state['seen_message_ids']
    assert not any(result.get(k) for k in BUSINESS_KEYS)
    assert not any(state.get(k) for k in ('quotes', 'inquiries', 'deals'))
    for replay in (merge('{"events":[]}', raw, '{}'), prepare(raw, fast['state_json'])):
        replay_result, replay_state = _decode(replay)
        assert not any(replay_result.get(k) for k in BUSINESS_KEYS)
        assert not any(replay_state.get(k) for k in ('quotes', 'inquiries', 'deals'))
    later = prepare(json.dumps(_message(3, '好的', 'sent')), history_json=json.dumps([message]))
    _, recovered = _decode(later)
    assert not any(recovered.get(k) for k in ('quotes', 'inquiries', 'deals'))


@pytest.mark.parametrize('prepare', [prepare_spot_context, prepare_context])
def test_original_image_keeps_ocr_route_and_suppresses_caption(prepare):
    text = '[/pic/evidence.png] ' + SECOND
    msg = _message(1, text, llm_enabled=True, content_type='mixed', vision='on')
    route = prepare(json.dumps(msg), images_present=True)
    assert route['fast'] == 'no' and route['image_mode'] == 'yes'
    forwarded = loads_workflow_field(route['message_json'], 'message')
    assert forwarded['raw_text'] == SECOND
    assert forwarded['source_raw_text'] == text


def test_recall_copy_leaves_booking_untouched_but_explicit_cancel_is_effective():
    booked = _booked()
    result, kept = _spot(4, '[withdraw msg] ' + TICKET, booked, withdrawn_message_id='i3')
    assert not any(result.get(k) for k in BUSINESS_KEYS)
    assert kept['deals'] == booked['deals']
    _check_credit(kept, _only(booked['inquiries'])['inquiry_id'])
    _, active = _spot(5, SECOND, kept)
    new = active['inquiries'][-1]
    bare_resp, bare_state = _spot(6, '撤单', active)
    assert 'NO_TARGET' in bare_resp['message_analysis']['gate_reasons']
    assert next(i for i in bare_state['inquiries'] if i['inquiry_id'] == new['inquiry_id'])['status'] != 'cancelled'
    response, cancelled = _spot(7, '撤单', active, reply_to_message_id='i5')
    assert not response['message_analysis'].get('ignored_reason')
    assert next(i for i in cancelled['inquiries'] if i['inquiry_id'] == new['inquiry_id'])['status'] == 'cancelled'
    assert cancelled['deals'] == booked['deals']


@pytest.mark.parametrize('side', ['ofr', 'bid'])
@pytest.mark.parametrize('split', ['', 'direction', 'volume'])
def test_new_single_quote_after_filled_deal_is_scoped_to_its_own_side(side, split):
    booked = _booked()
    old = _only(booked['inquiries'])
    line = SECOND.replace('OFR', side.upper())
    if split == 'direction':
        line = line.replace(' ' + side.upper(), '\n' + side.upper())
    if split == 'volume':
        line = line.replace(' 4700万', '\n4700万')
    result, state = _spot(4, line, booked)
    quote = _only(result['quote_results'])
    other = 'bid' if side == 'ofr' else 'ofr'
    target = _only(result['message_analysis']['target_inquiry_ids'])
    assert target != old['inquiry_id']
    inquiry = _only([i for i in state['inquiries'] if i['inquiry_id'] == target])
    assert quote['quote_id'] in inquiry['related_quote_ids']
    assert quote['fields']['bond_name'] == inquiry['fields']['bond_name'] == '26远衡Y6'
    assert quote['fields'][side + '_yield_pct'] == inquiry['fields']['counter_yield_pct'] == 2.173
    assert quote['fields'][side + '_volume_wan'] == inquiry['fields']['counter_volume_wan'] == 4700
    assert quote['fields'].get(other + '_yield_pct') is None
    assert inquiry['fields'].get('yield_pct') is None and inquiry['fields']['our_direction'] == other
    assert state['deals'] == booked['deals']
    assert len(result['business_rows']) == 1
    view = build_spot_ui_view(_message(4, line), {**result, 'state': state}, 1)
    assert view['inquiry_id'] == target and '批量' not in view['primary_intent_cn']
    assert view[side + '_yield_pct'] == 2.173 and view[other + '_yield_pct'] is None
    assert view[side + '_volume_wan'] == 4700 and view[other + '_volume_wan'] is None
    assert all(c['ref_id'] != old['inquiry_id'] for c in view['message_bond_contexts'])


def test_real_two_bond_quote_remains_batch_and_does_not_open_first_line_inquiry():
    result, state = _spot(1, SECOND + '\n25海泽03 252731.SH BID 2.317% 3100万')
    assert len(result['quote_results']) == 2 and not state['inquiries']
    assert result['message_analysis']['quote_scope'] == 'batch'
    assert not result['message_analysis']['target_inquiry_ids']


def test_receipt_omitting_name_uses_only_the_same_market_and_code():
    _, first = _spot(1, f'252731.SH {FULL} OFR 2.317% 3100万')
    raw = TICKET.replace(FULL, '')
    result, state = _spot(2, raw, first)
    deal = _check_credit(state, first['inquiries'][0]['inquiry_id'])
    assert deal['fields']['bond_name'] == FULL
    assert _only(result['business_rows'])['bond_name'] == FULL
    _, different = _spot(2, raw.replace('.SH', '.SZ'), first)
    assert not _only(different['deals']).get('inquiry_id')
    assert not _only(different['deals'])['fields'].get('bond_name')
    assert _only(different['inquiries'])['fields']['filled_volume_wan'] == 0


@pytest.mark.parametrize('scope', [
    {'message_time': '2026-12-22T10:10:02+08:00'},
    {'sender_id': 'other-sender'},
])
def test_name_only_never_upgrades_a_different_sender_or_day(scope):
    _, first = _spot(1, FIRST)
    result, state = _spot(2, FULL, first, **scope)
    assert 'BOND_NAME_COMPLETED' not in result['message_intents']
    assert _only(state['quotes'])['fields']['bond_name'] == SHORT
    assert _only(state['inquiries'])['fields']['bond_name'] == SHORT
    assert not state['deals']


def test_next_day_receipt_cannot_book_yesterdays_volume():
    _, first = _spot(1, FIRST)
    _, state = _spot(2, TICKET.replace('12.21+0', '12.22+0'), first,
                     message_time='2026-12-22T10:10:02+08:00')
    assert not _only(state['deals']).get('inquiry_id')
    assert _only(state['inquiries'])['fields']['filled_volume_wan'] == 0


@pytest.mark.parametrize('prepare, terms', [(prepare_spot_context, SECOND), (prepare_context, FUNDING)])
@pytest.mark.parametrize('template', [
    '【推广信息】\n扫码关注公众号\n另报：{terms}',
    '{terms}\n【广告推广】\n扫码关注公众号',
    '【债券市场日报】\n扫码关注公众号\n我的实盘：{terms}',
])
def test_independent_business_section_survives_news_or_advertising(prepare, terms, template):
    raw = template.format(terms=terms)
    message = _message(1, raw)
    packed = prepare(json.dumps(message))
    result, state = _decode(packed)
    forwarded = loads_workflow_field(packed['message_json'], 'message')
    assert forwarded['raw_text'] == terms and forwarded['source_raw_text'] == raw
    assert [raw[a:b].strip() for a, b in forwarded['business_ranges']] == [terms]
    assert len(state['quotes']) == 1 and len(result['business_rows']) == 1
    assert not state.get('deals')


TRADE_STAMP = '2026-12-21T14:17:36.529+08:00'
REVISION_STAMP = '2026-12-22T09:21:48.607+08:00'


@pytest.mark.parametrize('reference', [{'reply_to_message_id': 'i1'}, {'reply_reference': {'message_id': 'i1'}}])
@pytest.mark.parametrize('instruction, key, expected', [
    ('本方户名改为' + REVISED, 'our_account_raw', REVISED),
    ('清算改为12.22+0', 'settlement_raw', '12.22+0'),
    ('量改为2900万', 'volume_wan', 2900),
])
def test_next_day_private_reply_keeps_trade_instant_on_both_outputs(reference, instruction, key, expected):
    _, before = _spot(1, TICKET, message_time=TRADE_STAMP)
    old = _only(before['deals'])
    message = _message(2, instruction, 'sent', message_time=REVISION_STAMP, **reference)
    result, state = _decode(prepare_spot_context(json.dumps(message), json.dumps(before)))
    revised = _only(state['deals'])
    assert (revised['deal_id'], revised['version']) == (old['deal_id'], 2)
    assert revised['fields'][key] == expected
    assert revised['source_message_id'] == 'i1' and revised['updated_message_id'] == 'i2'
    for locked in ('our_direction', 'bond_code', 'market', 'yield_pct', 'net_price'):
        assert revised['fields'][locked] == old['fields'][locked]
    revision = _only(result['amendment_results'])
    assert revision['deal_id'] == old['deal_id']
    op = _only([op for op in revision['operations'] if op['field'] == key])
    assert (op['old_value'], op['new_value']) == (old['fields'][key], expected)
    host = enrich_spot_result_with_quebee_fields({**result, 'state': state}, message=message)
    for response in (result, host):
        fields = _only(response['deal_results'])['fields']
        assert fields['trade_date'] == '20261221'
        assert fields['transact_time'] == '2026-12-21 14:17:36.529'
    items = build_quebee_mq_messages(host, message=message, session_id=message['conversation_id'])
    envelope = _only([item for item in items if item['route'] == 'deal'])
    payload = json.loads(envelope['payload_json'])
    assert payload == envelope['payload']
    assert payload['data']['tradeDate'] == '20261221'
    assert payload['data']['transactTime'] == '2026-12-21 14:17:36.529'
    assert payload['sendTime'] == round(datetime.fromisoformat(REVISION_STAMP).timestamp() * 1000)
    assert payload['msgID'] == 'i2'
    _, third = _spot(3, '上一笔量改为1700万', state, 'sent', message_time='2026-12-22T09:23:00+08:00')
    assert third['deals'] == state['deals']


@pytest.mark.parametrize('instruction, reference', [
    ('本方户名改为' + REVISED, {}),
    ('上一笔本方户名改为' + REVISED, {}),
    ('约定号785216 本方户名改为' + REVISED, {}),
    ('上一笔量改为2900万', {}),
    ('约定号785216 清算改为12.22+0', {}),
    ('本方户名改为' + REVISED, {'reply_to_message_id': 'i0'}),
    ('本方户名改为' + REVISED, {'reply_reference': {'message_id': 'other'}}),
    ('本方户名改为' + REVISED, {'reply_to_message_id': 'i1',
                                'reply_snapshot': {'message_id': 'i1', 'raw_text': '另一笔委托'}}),
    ('净价改为101.9', {}),
    ('方向改为ofr', {'reply_to_message_id': 'i1'}),
])
def test_next_day_implicit_or_invalid_reference_cannot_edit_trade(instruction, reference):
    _, before = _spot(1, TICKET, message_time=TRADE_STAMP)
    result, after = _spot(2, instruction, before, 'sent', message_time=REVISION_STAMP, **reference)
    assert after['deals'] == before['deals']
    assert not result['amendment_results'] and not result['deal_results']


def test_parent_inquiry_does_not_authorize_cross_day_deal_update():
    _, before = _spot(1, FIRST)
    _, booked = _spot(2, TICKET, before, message_time=TRADE_STAMP)
    _check_credit(booked, before['inquiries'][0]['inquiry_id'])
    _, after = _spot(3, '本方户名改为' + REVISED, booked, 'sent',
                     message_time=REVISION_STAMP, reply_to_message_id='i1')
    assert after['deals'] == booked['deals']
    assert after['inquiries'][0]['fields']['filled_volume_wan'] == 3100


def _receipt(prices):
    return TICKET.replace('2.317% 3100万 净价101.726', prices + ' 3100万')


@pytest.mark.parametrize('old_prices, new_prices, added, value', [
    ('2.317% 净价101.726', '2.317% 全价102.058', 'full_price', 102.058),
    ('2.317% 全价102.058', '2.317% 净价101.726', 'net_price', 101.726),
    ('净价101.726', '2.317% 净价101.726', 'yield_pct', 2.317),
    ('全价102.058', '2.317% 全价102.058', 'yield_pct', 2.317),
    ('净价101.726 全价102.058', '2.317% 全价102.058', 'yield_pct', 2.317),
    ('2.317% 净价101.726', '净价101.726 全价102.058', 'full_price', 102.058),
])
def test_one_matching_price_supplements_only_an_absent_price_once(old_prices, new_prices, added, value):
    _, original = _spot(1, _receipt(old_prices))
    first = _only(original['deals'])
    second = _receipt(new_prices)
    result, updated = _spot(2, second, original)
    final = _only(updated['deals'])
    assert final['deal_id'] == first['deal_id'] and final['version'] == first['version'] + 1
    assert first['fields'].get(added) is None and final['fields'][added] == value
    for field in ('yield_pct', 'net_price', 'full_price', 'bond_code', 'market', 'our_direction', 'volume_wan'):
        if field != added:
            assert final['fields'].get(field) == first['fields'].get(field)
    op = _only(_only(result['amendment_results'])['operations'])
    assert (op['field'], op['old_value'], op['new_value'], op['operation']) == (added, None, value, 'set')
    again, repeated = _spot(3, second, updated)
    assert _only(repeated['deals'])['version'] == final['version']
    assert not again['amendment_results']


@pytest.mark.parametrize('first_price, second_price', [
    ('净价101.726', '全价101.726'),
    ('全价101.726', '净价101.726'),
    ('2.317%', '净价101.726'),
    ('2.317% 净价101.726', '2.317% 净价101.727 全价102.058'),
    ('2.317% 全价102.058', '2.318% 全价102.058 净价101.726'),
    ('净价101.726 全价102.058', '净价101.726 全价102.059'),
])
def test_different_forms_or_any_shared_price_conflict_create_a_separate_trade(first_price, second_price):
    _, before = _spot(1, _receipt(first_price))
    result, state = _spot(2, _receipt(second_price), before)
    first, other = state['deals']
    assert first == _only(before['deals'])
    assert other['deal_id'] != first['deal_id'] and other['version'] == 1
    assert not result['amendment_results']
    assert any(i['code'] == 'DEAL_AGREEMENT_REUSED' for i in result['issues'])


PLAIN_OFR = f'ofr {FULL} 2.02 2000'
SCREEN = '3.8Y 252731.SH 25海泽03 --/2.27 3000万 AAA 中债估值2.23 10:17:09'


@pytest.mark.parametrize('screen', [
    SCREEN,
    SCREEN.replace(' ', '\t'),
    SCREEN.replace('--/2.27', '2.31/--'),
    SCREEN + '\n2.4Y 253412.SH 26鸿遥01 2.13/-- 2600万 AA+ 中债估值2.10 10:17:10',
])
@pytest.mark.parametrize('opening', [PLAIN_OFR, 'ofr 25鹏城05 2.03 2700'])
def test_formatted_counter_market_screen_does_not_mutate_live_quote(screen, opening):
    _, active = _spot(1, opening)
    result, state = _spot(2, screen, active)
    multi_bond = '\n' in screen
    if multi_bond:
        # 2026-12-23 口径：多券制式盘口分档保留为行情，但后到的独立行情不得改写原有议价。
        assert not result['message_analysis'].get('ignored_reason')
        assert len(result['quote_results']) == 2
        assert not result['deal_results'] and not result['amendment_results']
        assert len(state['quotes']) == len(active['quotes']) + 2
    else:
        assert not any(result.get(k) for k in BUSINESS_KEYS)
        assert result['message_analysis'].get('ignored_reason') == 'MARKET_SCREEN'
        assert state['quotes'] == active['quotes']
    assert not result['message_analysis'].get('target_inquiry_ids')
    assert state['inquiries'] == active['inquiries']
    assert 'i2' in state['seen_message_ids']
    message = _message(3, PLAIN_OFR)
    replay = prepare_spot_context(json.dumps(message), history_json=json.dumps([_message(2, screen)]))
    _, restored = _decode(replay)
    if multi_bond:
        assert len(restored['quotes']) == 3
        assert restored['quotes'][-1]['source_message_id'] == 'i3'
    else:
        assert _only(restored['quotes'])['source_message_id'] == 'i3'
    assert _only(restored['inquiries'])['fields']['counter_market_source_message_id'] == 'i3'


@pytest.mark.parametrize('opening, party', [
    (None, 'sent'),
    (f'{FULL} bid 1.98 1700万', 'sent'),
    (f'252731.SH {FULL} bid 1.98 1700万', 'sent'),
    (f'ofr {FULL} 2.05 1500', 'received'),
])
def test_plain_single_ofr_populates_negotiation_market_and_source(opening, party):
    initial = _spot(1, opening, None, party)[1] if opening else {}
    result, state = _spot(2, PLAIN_OFR, initial)
    inquiry = _only(state['inquiries'])
    quote = _only(result['quote_results'])
    row = _only(result['business_rows'])
    inquiry_id, quote_id = inquiry['inquiry_id'], quote['quote_id']
    if opening:
        assert inquiry_id == _only(initial['inquiries'])['inquiry_id']
    assert result['message_analysis']['target_inquiry_ids'] == [inquiry_id]
    assert quote_id in inquiry['related_quote_ids']
    assert row['inquiry_id'] == inquiry_id and row['quote_id'] == quote_id
    assert row['counter_market_quote_id'] == quote_id
    assert (row['counter_market_ofr_price'], row['counter_market_ofr_volume_wan']) == (2.02, 2000)
    fields = inquiry['fields']
    assert fields['our_direction'] == 'bid' and fields['bond_name'] == FULL
    assert fields['counter_market_source_message_id'] == 'i2'
    assert fields['counter_market_quote_id'] == quote_id and fields['counter_market_quote_side'] == 'ofr'
    assert fields['counter_market_ofr_yield_pct'] == fields['counter_yield_pct'] == 2.02
    assert fields['counter_market_ofr_volume_wan'] == fields['counter_volume_wan'] == 2000
    assert fields.get('counter_market_bid_yield_pct') is None
    assert fields.get('counter_market_bid_volume_wan') is None
    expected_own = (1.98, 1700) if opening and party == 'sent' else (None, None)
    assert (fields.get('yield_pct'), fields.get('volume_wan')) == expected_own
    assert not state['deals']


def test_plain_market_preserves_both_sides_reference_reply_and_formal_deal():
    two_sided, _ = _spot(1, '252731.SH 25海泽03 2.21/2.18 3100万')
    market = _only(two_sided['quote_results'])['fields']
    assert (market['bid_yield_pct'], market['ofr_yield_pct']) == (2.21, 2.18)
    _, original = _spot(1, PLAIN_OFR)
    inquiry_id = _only(original['inquiries'])['inquiry_id']
    _, answered = _spot(2, '2.01 bid 1800万', original, 'sent', reply_to_message_id='i1')
    inquiry = _only(answered['inquiries'])
    assert inquiry['inquiry_id'] == inquiry_id
    f = inquiry['fields']
    assert (f['yield_pct'], f['volume_wan'], f['counter_yield_pct'], f['counter_volume_wan']) == (2.01, 1800, 2.02, 2000)
    assert not answered['deals']
    receipt = TICKET.replace('2.317%', '2.02%').replace('3100万', '2000万')
    _, booked = _spot(2, receipt, original)
    assert _only(booked['deals'])['inquiry_id'] == inquiry_id
    assert _only(booked['inquiries'])['fields']['filled_volume_wan'] == 2000


PRIVATE_PAIR = {
    'counterparty_id': 'accept-other', 'our_trader_name': '本方甲', 'sender_name': '本方甲',
    'counterparty_name': '远湾证券', 'counterparty_institution': '远湾证券',
}
PRIOR_FIRST = TICKET.replace('2.317%', '2.253%')
PRIOR_SECOND = (TICKET.replace(FULL, '26鸿遥01').replace('252731.SH', '253412.SH')
                .replace('2.317%', '1.962%').replace('785216', '781312'))
PRIVATE_PEER = {**PRIVATE_PAIR, 'sender_id': 'accept-other', 'sender_name': '远湾证券'}
REOPEN = '海泽退245再出2000'


def _preceding_private():
    return [_message(1, PRIOR_FIRST, 'received', **PRIVATE_PEER), _message(2, PRIOR_SECOND, 'received', **PRIVATE_PEER)]


@pytest.mark.parametrize('source', ['state', 'two_messages', 'two_rows'])
def test_private_short_name_reopens_non_last_ticket_as_new_bid(source):
    extras = {}
    state = {}
    if source == 'state':
        _, first = _spot(1, PRIOR_FIRST, None, 'received', **PRIVATE_PEER)
        _, state = _spot(2, PRIOR_SECOND, first, 'received', **PRIVATE_PEER)
        assert len(state['deals']) == 2
        assert state['deals'][0]['fields']['bond_name'] == FULL
        assert state['deals'][0]['fields']['our_direction'] == 'bid'
    elif source == 'two_messages':
        extras['preceding_private_messages'] = _preceding_private()
    else:
        extras['preceding_private_messages'] = [_message(1, PRIOR_FIRST + '\n' + PRIOR_SECOND, 'received', **PRIVATE_PEER)]
    result, after = _spot(3, REOPEN, state, 'sent', **PRIVATE_PAIR, **extras)
    inquiry = _only(after['inquiries'])
    assert inquiry['created_message_id'] == 'i3'
    assert result['message_analysis']['target_inquiry_ids'] == [inquiry['inquiry_id']]
    fields = inquiry['fields']
    assert (fields['bond_name'], fields['bond_code'], fields['market']) == (FULL, '252731', 'SH')
    # 2026-12-23 业务裁决（原第 246 条）：本方“退245再出2000”从原成交取券与锚点价，产生新的本方 OFR。
    assert (fields['our_direction'], fields['yield_pct'], fields['volume_wan']) == ('ofr', 2.245, 2000)
    assert not fields.get('filled_volume_wan')
    assert not result['deal_results']
    assert not any(a.get('target_type') == 'deal' for a in result['amendment_results'])
    assert after['deals'] == state.get('deals', [])
    row = _only(result['business_rows'])
    assert (row['our_direction'], row['our_price'], row['our_volume_wan']) == ('ofr', 2.245, 2000)


@pytest.mark.parametrize('invalid', ['other_counterparty', 'other_day', 'future', 'ambiguous', 'interruption'])
def test_preceding_receipts_must_be_unique_arrived_and_private_to_the_same_pair(invalid):
    prior = _preceding_private()
    if invalid == 'other_counterparty':
        prior[0].update(counterparty_id='other', counterparty_institution='本地乙证券',
                        counterparty_name='本地乙证券', sender_name='本地乙证券')
    if invalid == 'other_day':
        prior[0]['message_time'] = '2026-12-20T10:10:01+08:00'
    if invalid == 'future':
        prior[0]['message_time'] = '2026-12-21T10:10:07+08:00'
    if invalid == 'interruption':
        prior[1]['raw_text'] = '稍后再谈'
    if invalid == 'ambiguous':
        prior[1]['raw_text'] = PRIOR_SECOND.replace('26鸿遥01', '25海泽05')
    result, state = _spot(3, REOPEN, None, 'sent', preceding_private_messages=prior, **PRIVATE_PAIR)
    assert not result['deal_results']
    assert not any(i['fields'].get('bond_code') in ('252731', '253412') for i in state['inquiries'])


@pytest.mark.parametrize('entry', ['own_inquiry', 'explicit_reply', 'participation'])
def test_corresponding_market_reply_is_preserved_for_an_active_negotiation(entry):
    if entry == 'own_inquiry':
        _, active = _spot(1, f'252731.SH {FULL} bid 1.98 1700万', None, 'sent')
    else:
        _, active = _spot(1, PLAIN_OFR)
        if entry == 'participation':
            _, active = _spot(2, '2.01 bid 1800万', active, 'sent', reply_to_message_id='i1')
    ref = {'reply_to_message_id': 'i1'} if entry == 'explicit_reply' else {}
    result, state = _spot(3, SCREEN, active, **ref)
    assert not result['message_analysis'].get('ignored_reason')
    assert _only(result['quote_results'])['fields']['bond_code'] == '252731'
    assert _only(state['inquiries'])['inquiry_id'] == _only(active['inquiries'])['inquiry_id']
    assert not state['deals']


def test_formatted_market_section_does_not_supply_values_to_an_independent_single_ofr():
    raw = SCREEN + '\n' + PLAIN_OFR.replace(FULL, '26鸿遥01')
    result, state = _spot(1, raw)
    quote = _only(result['quote_results'])
    inquiry = _only(state['inquiries'])
    assert quote['fields']['bond_name'] == inquiry['fields']['bond_name'] == '26鸿遥01'
    assert inquiry['fields'].get('bond_code') != '252731'
    assert inquiry['fields']['counter_yield_pct'] == 2.02
    assert inquiry['fields']['counter_volume_wan'] == 2000
    assert not state['deals']


def test_short_name_without_retreat_does_not_authorize_buy_from_previous_segment():
    line = REOPEN.replace('退', '')
    result, state = _spot(3, line, None, 'sent', preceding_private_messages=_preceding_private(), **PRIVATE_PAIR)
    assert not result['deal_results']
    assert not any(i['fields'].get('our_direction') == 'bid' and i['fields'].get('yield_pct') == 2.245
                   for i in state['inquiries'])


@pytest.mark.parametrize('stage', ['matched', 'confirmed'])
def test_short_reference_uses_trade_evidence_even_when_only_deals_remain(stage):
    if stage == 'matched':
        _, opening = _spot(1, '252731.SH 25海泽03 出 2.253 3100万', None, 'sent', **PRIVATE_PAIR)
        _, booked = _spot(2, 'done', opening, 'received', **PRIVATE_PEER)
    else:
        _, booked = _spot(2, PRIOR_FIRST, None, 'received', **PRIVATE_PEER)
    previous = _only(booked['deals'])
    assert previous['status'] == stage
    assert previous['trade_day'] == '2026-12-21' and previous['trade_time']
    assert previous['fields']['yield_pct'] == 2.253
    assert previous['fields']['bond_code'] == '252731'
    retained = {k: booked[k] for k in ('conversation_id', 'source_account_id', 'deals')}
    result, after = _spot(3, REOPEN, retained, 'sent', **PRIVATE_PAIR)
    inquiry = _only(after['inquiries'])
    assert (inquiry['fields']['bond_code'], inquiry['fields']['bond_name']) == ('252731', FULL)
    # 2026-12-23 业务裁决（原第 246 条）：本方“退245再出2000”对应本方 OFR。
    assert (inquiry['fields']['our_direction'], inquiry['fields']['yield_pct'],
            inquiry['fields']['volume_wan']) == ('ofr', 2.245, 2000)
    assert inquiry['inquiry_id'] != previous.get('inquiry_id')
    assert after['deals'] == booked['deals'] and not result['deal_results']
