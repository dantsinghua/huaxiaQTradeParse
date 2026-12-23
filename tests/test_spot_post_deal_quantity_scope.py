"""同日私聊的连续成交量复诵与在谈询价边界。全部使用独立合成输入。"""

import json
from copy import deepcopy

import pytest

from huaxia.spot_bond_context import process_spot_message
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


CLOSED = '257516.SH 26昕岭07'
OPEN = '257521.SH 26映澜03'
OTHER = '257534.SH 26景和04'
FRESH = '257545.SH 26远鹤02'


def _turn(seq, text, state=None, *, sent=True, second=None, workflow=False, **extra):
    message = {
        'conversation_type': 'single',
        'conversation_id': 'volume-scope-private',
        'source_account_id': 'local-a',
        'counterparty_id': 'outside-c',
        'sender_id': 'local-a' if sent else 'outside-c',
        'message_direction': 'sent' if sent else 'received',
        'message_id': f'q{seq}',
        'message_time': f'2026-12-21T10:32:{seq if second is None else second:02d}+08:00',
        'content_type': 'text',
        'raw_text': text,
        'llm_enabled': False,
        **extra,
    }
    if not workflow:
        return process_spot_message(message, deepcopy(state or {}))
    wire = prepare_spot_context(json.dumps(message), json.dumps(state or {}))
    result = loads_workflow_object(wire['result_json'], 'result')
    result['state'] = loads_workflow_object(wire['state_json'], 'state')
    return result


def _receipt(volume):
    return f'{CLOSED} 2.316% {volume}万 12.21+0 秋宁证券 出给 华夏理财合盈73号 约定号 685341'


def _setup(open_count=1, *, volume=3200, echo=True, speaker=False, same_bond=False, workflow=False):
    state = {}
    if open_count:
        first = CLOSED + ' OFR 2.288% 4600万' if same_bond else OPEN + ' BID 2.388% 4600万'
        state = _turn(1, first, workflow=workflow)['state']
    if open_count == 2:
        state = _turn(2, OTHER + ' BID 2.418% 5100万', state, workflow=workflow)['state']
    state = _turn(3, f'{CLOSED} BID 2.316% {volume}万', state, workflow=workflow)['state']
    receipt = _turn(4, _receipt(volume), state, sent=not speaker if echo else speaker, workflow=workflow)
    state = receipt['state']
    deal, = state['deals']
    assert len(receipt['deal_results']) == 1 and deal['status'] == 'confirmed'
    assert deal['fields']['volume_wan'] == deal['credited_volume_wan'] == volume
    assert len(state['inquiries']) == open_count + 1
    booked = state['inquiries'][-1]
    assert booked['status'] == 'filled' and booked['inquiry_id'] == deal['inquiry_id']
    assert booked['fields']['filled_volume_wan'] == volume
    if echo:
        confirmation = _turn(5, 'done', state, sent=speaker, workflow=workflow)
        assert 'MATCH_CONFIRM' in confirmation['message_intents']
        projected, = confirmation['deal_results']
        state = confirmation['state']
        confirmed, = state['deals']
        assert projected['deal_id'] == confirmed['deal_id'] == deal['deal_id']
        assert confirmed['status'] == 'confirmed'
        for key in ('version', 'fields', 'credited_volume_wan', 'inquiry_id', 'trade_time'):
            assert confirmed[key] == deal[key]
    if open_count:
        assert state['focus_inquiry_id'] == state['inquiries'][open_count - 1]['inquiry_id']
    return state


def _unchanged(state, result):
    after = result['state']
    assert after['deals'] == state['deals']
    assert after['inquiries'] == state['inquiries']
    assert after['quotes'] == state['quotes']
    assert not result['amendment_results'] and not result['deal_results']
    active = {i['inquiry_id'] for i in state['inquiries'] if i['status'] != 'filled'}
    assert not active.intersection(result['message_analysis'].get('target_inquiry_ids', []))


@pytest.mark.parametrize('workflow', [False, True])
@pytest.mark.parametrize('open_count', [0, 1, 2])
@pytest.mark.parametrize('volume, text', [(3200, '3200w'), (12000, '12000')])
def test_same_second_received_size_after_receipt_echo_does_not_change_focus(
    workflow, open_count, volume, text,
):
    state = _setup(open_count, volume=volume, workflow=workflow)
    repeated = _turn(6, text, state, sent=False, second=5, workflow=workflow)
    _unchanged(state, repeated)


@pytest.mark.parametrize('open_count, volume, text, gap', [
    (1, 3200, '3200', 0), (1, 3200, '3200W', 1), (2, 3200, '3200万', 10),
    (2, 3200, '3200 w', 0), (2, 3200, '0.32亿', 0), (1, 12000, '12000', 1),
])
def test_sender_repeats_the_only_just_booked_amount(open_count, volume, text, gap):
    state = _setup(open_count, volume=volume, echo=False, speaker=True)
    _unchanged(state, _turn(6, text, state, second=4 + gap))


def test_same_bond_other_side_does_not_receive_a_repeat_of_the_filled_lot():
    state = _setup(same_bond=True)
    other, filled = state['inquiries']
    assert other['fields']['our_direction'] == 'ofr' and filled['fields']['our_direction'] == 'bid'
    _unchanged(state, _turn(6, '3200W', state, sent=False, second=5))


def test_unlinked_formal_deal_also_has_a_clear_size():
    state = _turn(1, OPEN + ' BID 2.388% 4600万')['state']
    state = _turn(4, _receipt(3200), state, sent=False)['state']
    deal, = state['deals']
    assert deal['status'] == 'confirmed' and not deal.get('inquiry_id')
    _unchanged(state, _turn(6, '3200w', state, sent=False, second=4))


@pytest.mark.parametrize('text, sent, gap, own, counter', [
    ('3200w', True, 0, 3200, None),
    ('3300w', False, 0, 4600, 3300),
    ('3200w', False, 11, 4600, 3200),
])
def test_non_repeated_size_still_uses_the_single_live_focus(text, sent, gap, own, counter):
    state = _setup()
    result = _turn(6, text, state, sent=sent, second=5 + gap)
    live, filled = result['state']['inquiries']
    assert live['inquiry_id'] == state['inquiries'][0]['inquiry_id']
    assert live['fields']['volume_wan'] == own and live['fields'].get('counter_volume_wan') == counter
    assert filled == state['inquiries'][1]
    assert result['state']['deals'] == state['deals'] and not result['deal_results']


def test_explicit_amend_targets_focused_deal_until_new_topic_switches_focus():
    # 2026-12-23 裁决：当前焦点为唯一成交且无新话题时，“改量为2900万”修改该成交，旁边未结案询价不动；
    # 若已有新询价/议价明确切换话题，再发无指向改量则改新话题询价，不回写旧成交。
    state = _setup()
    deal_edit = _turn(6, '改量为2900万', state, sent=True, second=5)
    live, booked = deal_edit['state']['inquiries']
    amended, = deal_edit['state']['deals']
    assert live == state['inquiries'][0]
    assert amended['deal_id'] == state['deals'][0]['deal_id']
    assert amended['version'] == state['deals'][0]['version'] + 1
    assert amended['fields']['volume_wan'] == amended['credited_volume_wan'] == 2900
    assert booked['fields']['filled_volume_wan'] == 2900 and booked['fields']['remaining_volume_wan'] == 0

    switched = _turn(6, OPEN + ' BID 2.399% 4300万', state, sent=True, second=5)['state']
    inq_edit = _turn(7, '改量为2900万', switched, sent=True, second=6)
    assert inq_edit['state']['deals'] == state['deals'] and not inq_edit['deal_results']
    assert inq_edit['state']['inquiries'][0]['fields']['volume_wan'] == 2900
    assert inq_edit['state']['inquiries'][1] == state['inquiries'][1]


@pytest.mark.parametrize('target', ['name', 'reply', 'reference', 'entity'])
def test_explicit_other_inquiry_wins_even_when_size_equals_confirmation(target):
    state = _setup(2)
    first, second, filled = state['inquiries']
    kwargs = {
        'name': {},
        'reply': {'reply_to_message_id': 'q1'},
        'reference': {'reply_reference': {'message_id': 'q1'}},
        'entity': {'target_quote_id': first['inquiry_id']},
    }[target]
    text = OPEN + ' 3200w' if target == 'name' else '3200w'
    result = _turn(6, text, state, sent=False, second=5, **kwargs)
    changed, untouched, booked = result['state']['inquiries']
    assert changed['inquiry_id'] == first['inquiry_id']
    assert changed['fields']['counter_volume_wan'] == 3200
    assert changed['fields']['volume_wan'] == 4600
    assert (untouched, booked) == (second, filled)
    assert result['state']['deals'] == state['deals']


def test_an_intervening_fresh_offer_accepts_the_counter_size():
    state = _setup()
    offered = _turn(6, OPEN + ' BID 2.399% 4300万', state, second=5)['state']
    result = _turn(7, '3200W', offered, sent=False, second=5)
    fields = result['state']['inquiries'][0]['fields']
    assert fields['volume_wan'] == 4300 and fields['counter_volume_wan'] == 3200
    assert fields['yield_pct'] == 2.399 and result['state']['deals'] == state['deals']


@pytest.mark.parametrize('text', [FRESH + ' BID 2.453% 3200万', CLOSED + ' 继续要3200万'])
def test_explicit_new_inquiry_is_not_a_duplicate_size(text):
    state = _setup(speaker=True)
    result = _turn(6, text, state, sent=True, second=5)
    old, booked, new = result['state']['inquiries']
    assert [old, booked] == state['inquiries'] and result['state']['deals'] == state['deals']
    assert new['inquiry_id'] not in {old['inquiry_id'], booked['inquiry_id']}
    assert new['fields']['volume_wan'] == 3200


@pytest.mark.parametrize('echo', [False, True])
@pytest.mark.parametrize('sent', [False, True])
@pytest.mark.parametrize('reference', [False, True])
def test_explicit_previous_trade_size_amendment_never_moves_to_the_other_bond(echo, sent, reference):
    state = _setup(echo=echo)
    original, = state['deals']
    kw = {'reply_to_message_id': 'q4'} if reference else {}
    result = _turn(6, '上一笔量改为2900万', state, sent=sent, second=5, **kw)
    after, = result['state']['deals']
    assert len(result['amendment_results']) == len(result['deal_results']) == 1
    assert after['deal_id'] == original['deal_id'] and after['version'] == original['version'] + 1
    assert after['fields']['volume_wan'] == after['credited_volume_wan'] == 2900
    for key in ('bond_code', 'bond_name', 'our_direction', 'yield_pct', 'agreement_no'):
        assert after['fields'][key] == original['fields'][key]
    other, booked = result['state']['inquiries']
    assert other == state['inquiries'][0]
    # 2026-12-23 裁决：改量只重算该笔实核量，不重新打开已结案询价（remaining_volume_wan 保持 0）。
    assert booked['status'] == 'filled' and booked['deal_locked'] is True
    assert booked['fields']['filled_volume_wan'] == 2900
    assert booked['fields']['remaining_volume_wan'] == 0


def test_explicit_cancellation_releases_only_the_booked_volume():
    state = _setup()
    result = _turn(6, '撤单', state, second=5, reply_to_message_id='q4')
    deal, = result['state']['deals']
    assert deal['deal_id'] == state['deals'][0]['deal_id'] and deal['status'] == 'withdrawn'
    other, cancelled = result['state']['inquiries']
    assert other == state['inquiries'][0]
    # 2026-12-23 裁决：撤单清零已核量但不重新打开已结案询价（remaining_volume_wan 保持 0）。
    assert cancelled['deal_locked'] is True and cancelled['last_trade_withdrawn'] == 'q6'
    assert cancelled['fields']['filled_volume_wan'] == 0
    assert cancelled['fields']['remaining_volume_wan'] == 0


def _two_tickets():
    old = _turn(1, OPEN + ' BID 2.388% 4600万')['state']
    second = f'{FRESH} 2.453% 5800万 12.21+0 秋宁证券 出给 华夏理财合盈73号 约定号 685343'
    state = _turn(4, _receipt(3200) + '\n' + second, old)['state']
    assert len(state['deals']) == len({d['deal_id'] for d in state['deals']}) == 2
    assert all(d['status'] == 'confirmed' and d['source_message_id'] == 'q4' for d in state['deals'])
    return state


@pytest.mark.parametrize('sent', [False, True])
def test_ambiguous_previous_trade_does_not_edit_either_deal_or_live_inquiry(sent):
    state = _two_tickets()
    result = _turn(6, '上一笔量改为2900万', state, sent=sent, second=4)
    _unchanged(state, result)


def test_a_multi_ticket_turn_alone_cannot_make_the_next_quantity_a_unique_repeat():
    state = _two_tickets()
    result = _turn(6, '3200w', state, second=4)
    assert result['state']['deals'] == state['deals']
    live, = result['state']['inquiries']
    assert live['inquiry_id'] == state['inquiries'][0]['inquiry_id']
    assert live['fields']['volume_wan'] == 3200


@pytest.mark.parametrize('receipt_first', [False, True])
def test_other_bond_proposed_in_the_ticket_message_can_receive_the_following_size(receipt_first):
    state = _turn(3, CLOSED + ' BID 2.316% 3200万')['state']
    lines = [_receipt(3200), OPEN + ' BID 2.399% 4300万']
    mixed = _turn(4, '\n'.join(lines if receipt_first else reversed(lines)), state)
    before = mixed['state']
    deal, = before['deals']
    assert len(mixed['deal_results']) == 1 and deal['fields']['volume_wan'] == 3200
    booked, offered = before['inquiries']
    assert booked['status'] == 'filled' and booked['inquiry_id'] == deal['inquiry_id']
    assert offered['fields']['volume_wan'] == 4300 and offered['fields']['bond_name'] == '26映澜03'
    result = _turn(5, '3200w', before, second=4)
    unchanged, updated = result['state']['inquiries']
    assert unchanged == booked and result['state']['deals'] == before['deals']
    assert updated['inquiry_id'] == offered['inquiry_id']
    assert updated['fields']['volume_wan'] == updated['fields']['remaining_volume_wan'] == 3200
    assert updated['fields']['yield_pct'] == 2.399


@pytest.mark.parametrize('sent', [False, True])
def test_same_speaker_repeats_only_the_amount_of_a_uniquely_matched_oral_deal(sent):
    state = _turn(1, OPEN + ' BID 2.388% 4600万')['state']
    state = _turn(3, CLOSED + ' BID 2.316% 3200万', state)['state']
    if sent:
        state = _turn(4, '给你', state, sent=False)['state']
    done = _turn(5, 'done', state, sent=sent)
    matched, = done['state']['deals']
    assert matched['status'] == 'matched' and matched['fields']['volume_wan'] == 3200
    assert matched['deal_id'] == done['deal_results'][0]['deal_id']
    assert matched['inquiry_id'] == done['state']['inquiries'][1]['inquiry_id']
    assert matched['deal_id'] in done['state']['message_quote_links']['q5']
    repeated = _turn(6, '3200w', done['state'], sent=sent, second=5)
    _unchanged(done['state'], repeated)


def _two_successive_deals():
    state = _turn(1, OPEN + ' BID 2.388% 4600万')['state']
    previous = f'{FRESH} 2.453% 5800万 12.21+0 秋宁证券 出给 华夏理财合盈73号 约定号 685343'
    state = _turn(2, previous, state)['state']
    state = _turn(3, CLOSED + ' BID 2.316% 3200万', state)['state']
    state = _turn(4, _receipt(3200), state)['state']
    earlier, latest = state['deals']
    assert earlier['deal_id'] != latest['deal_id']
    assert earlier['status'] == latest['status'] == 'confirmed'
    assert earlier['source_message_id'] == 'q2' and latest['source_message_id'] == 'q4'
    assert latest['inquiry_id'] == state['inquiries'][1]['inquiry_id']
    return state


@pytest.mark.parametrize('text', ['上一笔量改为2700万', '上一笔改清算为+1'])
def test_withdrawn_last_deal_never_redirects_an_amendment_to_an_earlier_deal(text):
    state = _two_successive_deals()
    cancelled = _turn(5, '撤单', state, reply_to_message_id='q4')['state']
    earlier, withdrawn = cancelled['deals']
    assert earlier == state['deals'][0] and withdrawn['status'] == 'withdrawn'
    assert withdrawn['deal_id'] in cancelled['message_quote_links']['q5']
    _unchanged(cancelled, _turn(6, text, cancelled, second=5))


@pytest.mark.parametrize('cancel_index', [0, 1])
@pytest.mark.parametrize('text', ['上一笔量改为2700万', '上一笔改清算为+1'])
def test_one_withdrawn_leg_does_not_disambiguate_a_reference_to_the_whole_message(cancel_index, text):
    state = _two_tickets()
    victim = state['deals'][cancel_index]['deal_id']
    cancelled = _turn(5, '撤单', state, target_quote_id=victim)['state']
    assert cancelled['deals'][cancel_index]['status'] == 'withdrawn'
    other = cancelled['deals'][1 - cancel_index]
    assert other == state['deals'][1 - cancel_index]
    for extra in ({}, {'reply_to_message_id': 'q4'}):
        _unchanged(cancelled, _turn(6, text, cancelled, **extra))
    explicit = _turn(6, text, cancelled, reply_to_message_id='q4', target_quote_id=other['deal_id'])
    changed, = explicit['deal_results']
    assert changed['deal_id'] == other['deal_id'] and changed['version'] == other['version'] + 1
    if '清算' in text:
        assert changed['fields']['settlement_raw'] == '+1'
    else:
        assert changed['fields']['volume_wan'] == 2700
    assert explicit['state']['deals'][cancel_index] == cancelled['deals'][cancel_index]
    assert explicit['state']['inquiries'] == cancelled['inquiries']


@pytest.mark.parametrize('sent', [False, True])
def test_same_receipt_with_a_new_message_id_is_still_one_trade_for_a_quantity_echo(sent):
    state = _setup(echo=False, speaker=sent)
    replay = _turn(5, _receipt(3200), state, sent=sent)
    assert replay['state']['deals'] == state['deals'] and not replay['amendment_results']
    assert state['deals'][0]['deal_id'] in replay['state']['message_quote_links']['q5']
    _unchanged(replay['state'], _turn(6, '3200W', replay['state'], sent=sent, second=5))


def test_replayed_receipt_and_different_live_offer_do_not_suppress_following_negotiation():
    state = _setup(echo=False, speaker=True)
    mixed = _turn(5, _receipt(3200) + '\n' + OPEN + ' BID 2.399% 4300万', state)['state']
    assert mixed['deals'] == state['deals'] and mixed['inquiries'][0]['fields']['volume_wan'] == 4300
    next_turn = _turn(6, '3200W', mixed, second=5)['state']
    assert next_turn['deals'] == mixed['deals'] and next_turn['inquiries'][1] == mixed['inquiries'][1]
    assert next_turn['inquiries'][0]['fields']['volume_wan'] == 3200


@pytest.mark.parametrize('text', [
    '上一笔量改为2700万，可以吗？',
    '上一笔量改为2700万，行不行？',
    '上一笔改清算为+1，可以吗？',
    '上一笔量改为2700万，如果同意的话',
    '上一笔量改为2700万，如果能给的话',
])
def test_question_or_condition_after_a_comma_prevents_the_whole_trade_change(text):
    state = _two_successive_deals()
    _unchanged(state, _turn(5, text, state))


@pytest.mark.parametrize('text', ['上一笔改成2700万', '上一笔改为2700w', '上一笔改为0.27亿'])
def test_previous_trade_and_explicit_amount_unit_select_the_latest_deal_without_a_quantity_noun(text):
    state = _two_successive_deals()
    result = _turn(5, text, state)
    earlier, changed = result['state']['deals']
    latest = state['deals'][1]
    assert earlier == state['deals'][0]
    assert changed['deal_id'] == latest['deal_id'] and changed['version'] == latest['version'] + 1
    assert changed['fields']['volume_wan'] == changed['credited_volume_wan'] == 2700
    assert changed['fields']['yield_pct'] == latest['fields']['yield_pct'] == 2.316
    other, booked = result['state']['inquiries']
    assert other == state['inquiries'][0]
    # 2026-12-23 裁决：改量不重新打开已结案询价（remaining_volume_wan 保持 0）。
    assert booked['status'] == 'filled' and booked['deal_locked'] is True
    assert booked['fields']['filled_volume_wan'] == 2700 and booked['fields']['remaining_volume_wan'] == 0


@pytest.mark.parametrize('text', [
    '上一笔价格改成2.260%', '上一笔改成2.260%', '上一笔改为净价101.35',
    '上一笔涨1bp', '上一笔下调1bp', '上一笔上调价格到2.336%', '上一笔下调价格到2.296%',
    '上一笔量改为2700万，价格改为2.260%',
])
def test_targeting_a_locked_trade_price_cannot_change_its_size_or_an_unrelated_quote(text):
    state = _two_successive_deals()
    _unchanged(state, _turn(5, text, state))
