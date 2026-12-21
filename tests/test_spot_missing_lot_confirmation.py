"""独立合成私聊。先逐轮核对已知事实，再验证首张正式回单补足口头成交。"""

import json
from copy import deepcopy

import pytest

from huaxia.spot_bond_context import process_spot_message
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


BOND = '257861.SH 26念峰13'
OTHER = '257868.SH 26颐湘05'
OFFER = BOND + ' BID 2.516%'
CONTACT = '齐桐'
INSTITUTION = '澄湾证券'
PRODUCT = '华夏理财合盈77号'
RECEIPT = f'{BOND} 2.516% 3600万 12.21+1 {INSTITUTION} 出给 {PRODUCT}'
SELL_RECEIPT = f'{BOND} 2.516% 3600万 12.21+1 {PRODUCT} 出给 {INSTITUTION}'


def _step(n, text, state=None, *, sent=False, day=21, institution='', workflow=False, **refs):
    message = {
        'conversation_type': 'single',
        'conversation_id': 'private-lot',
        'source_account_id': 'own-q',
        'counterparty_id': 'other-z',
        'our_trader_name': '谢萦',
        'counterparty_name': CONTACT,
        'counterparty_institution': institution,
        'sender_id': 'own-q' if sent else 'other-z',
        'message_direction': 'sent' if sent else 'received',
        'message_time': f'2026-12-{day}T10:13:{n:02d}+08:00',
        'message_id': f'p{n}',
        'raw_text': text,
        'content_type': 'text',
        'llm_enabled': False,
        **refs,
    }
    if not workflow:
        return process_spot_message(message, deepcopy(state or {}))
    packed = prepare_spot_context(json.dumps(message), json.dumps(state or {}))
    result = loads_workflow_object(packed['result_json'], 'result')
    result['state'] = loads_workflow_object(packed['state_json'], 'state')
    return result


def _oral(*, side='bid', quantity=None, others=0, **route):
    state = {}
    for n, text in enumerate((OTHER + ' BID 2.385% 4600万', '257873.SH 26灿岚02 BID 2.337% 4900万')[:others], 1):
        state = _step(n, text, state, sent=True, **route)['state']
    offer = OFFER if side == 'bid' else BOND + ' OFR 2.516%'
    if quantity is not None:
        offer += f' {quantity}万'
    quote = _step(3, offer, state, sent=True, **route)['state']
    assert not quote['deals']
    oral = _step(4, 'done', quote, **route)
    state = oral['state']
    deal, = state['deals']
    assert len(state['inquiries']) == others + 1
    order = state['inquiries'][-1]
    assert deal['deal_id'] == oral['deal_results'][0]['deal_id']
    assert deal['inquiry_id'] == order['inquiry_id']
    assert deal['status'] == 'matched' and not deal.get('credited_volume_wan')
    assert deal['fields']['our_direction'] == side and deal['fields']['yield_pct'] == 2.516
    assert deal['fields'].get('volume_wan') == quantity
    assert not deal['fields'].get('settlement_raw') and not deal['fields'].get('agreement_no')
    if not route.get('institution'):
        assert deal['fields']['counterparty_name'] == CONTACT
        assert deal['fields']['counterparty_from_session']
    if quantity is None:
        assert order['fields'].get('volume_wan') is None and order['fields'].get('counter_volume_wan') is None
    assert not order['fields'].get('filled_volume_wan')
    return state


def _supplements(oral, texts=('3600w', '12.21+1'), **route):
    # 补充时尚未收到回单，不能提前确定机构、核销或写到旁边的询价。
    state = oral
    for n, text in enumerate(texts, 5):
        state = _step(n, text, state, **route)['state']
        deal, = state['deals']
        assert deal['deal_id'] == oral['deals'][0]['deal_id'] and deal['status'] == 'matched'
        assert not deal.get('credited_volume_wan') and not state['inquiries'][-1]['fields'].get('filled_volume_wan')
        assert state['inquiries'][:-1] == oral['inquiries'][:-1]
        assert deal['fields']['counterparty_name'] == oral['deals'][0]['fields']['counterparty_name']
    return state


def _confirmed(result, first, quantity=3600):
    state = result['state']
    confirmed, = [d for d in state['deals'] if d['deal_id'] == first['deal_id']]
    projected, = result['deal_results']
    assert projected['deal_id'] == confirmed['deal_id'] and confirmed['status'] == 'confirmed'
    assert confirmed['inquiry_id'] == first['inquiry_id'] and confirmed['trade_time'] == first['trade_time']
    assert confirmed['trade_day'] == first['trade_day']
    assert confirmed['version'] == first['version'] + 1
    fields = confirmed['fields']
    assert fields['volume_wan'] == confirmed.get('credited_volume_wan') == quantity
    assert fields['counterparty_name'] == INSTITUTION and not fields.get('counterparty_from_session')
    assert fields['our_account_raw'] == PRODUCT and fields['settlement_raw'] == '12.21+1'
    assert not fields.get('agreement_no')
    for key in ('bond_code', 'bond_name', 'market', 'our_direction', 'yield_pct'):
        assert fields[key] == first['fields'][key]
    order, = [x for x in state['inquiries'] if x['inquiry_id'] == first['inquiry_id']]
    assert order['fields']['filled_volume_wan'] == quantity
    assert order['fields']['remaining_volume_wan'] == 0
    assert [x['message_id'] for x in confirmed['confirmation_chain']] == [first['source_message_id'], 'p7']


@pytest.mark.parametrize('workflow', [False, True])
@pytest.mark.parametrize('side, receipt', [('bid', RECEIPT), ('ofr', SELL_RECEIPT)])
@pytest.mark.parametrize('receipt_sent', [False, True])
def test_first_complete_receipt_keeps_the_missing_quantity_deal_id(workflow, side, receipt, receipt_sent):
    oral = _oral(side=side, workflow=workflow)
    latest = _supplements(oral, workflow=workflow)
    result = _step(7, receipt, latest, sent=receipt_sent, workflow=workflow)
    assert len(result['state']['deals']) == 1
    _confirmed(result, oral['deals'][0])
    replay = _step(8, receipt, result['state'], sent=receipt_sent, workflow=workflow)
    assert replay['state']['deals'] == result['state']['deals']
    assert replay['state']['inquiries'][0]['fields']['filled_volume_wan'] == 3600


@pytest.mark.parametrize('others', [1, 2])
@pytest.mark.parametrize('texts', [('3600w',), ('12.21+1',), ('3600w', '12.21+1')])
def test_bare_size_and_clearing_after_missing_size_cannot_edit_other_open_bonds(others, texts):
    oral = _oral(others=others)
    _supplements(oral, texts)


@pytest.mark.parametrize('quantity', [None, 3600])
def test_supplements_do_not_override_explicit_intervening_negotiation(quantity):
    oral = _oral(quantity=quantity, others=1)
    proposal = _step(5, OTHER + ' BID 2.395% 4700万', oral, sent=True)['state']
    updated = _step(6, '3600w', proposal)['state']
    assert updated['deals'] == oral['deals']
    other, booked = updated['inquiries']
    assert other['fields']['volume_wan'] == 4700 and other['fields']['counter_volume_wan'] == 3600
    assert booked == oral['inquiries'][1]


@pytest.mark.parametrize('quantity', [None, 3600])
def test_same_price_and_known_institution_accept_one_matching_confirmation(quantity):
    oral = _oral(quantity=quantity, institution=INSTITUTION)
    state = _supplements(oral, institution=INSTITUTION)
    result = _step(7, RECEIPT, state, institution=INSTITUTION)
    assert len(result['state']['deals']) == 1
    _confirmed(result, oral['deals'][0])


@pytest.mark.parametrize('which', ['price', 'code', 'name', 'market', 'bond', 'side', 'institution', 'day'])
def test_incompatible_or_cross_day_unreferenced_ticket_cannot_absorb_the_oral_deal(which):
    tickets = {
        'price': RECEIPT.replace('2.516%', '2.519%'),
        'code': RECEIPT.replace('257861', '257862'),
        'name': RECEIPT.replace('26念峰13', '26念峰12'),
        'market': RECEIPT.replace('.SH', '.IB'),
        'bond': RECEIPT.replace(BOND, OTHER),
        'side': SELL_RECEIPT,
    }
    inst = '砚松证券' if which == 'institution' else ''
    oral = _oral(institution=inst)
    state = _supplements(oral, institution=inst)
    final = _step(7, tickets.get(which, RECEIPT), state, institution=inst, day=22 if which == 'day' else 21)
    before, = state['deals']
    untouched, new = final['state']['deals']
    assert before == untouched and new['deal_id'] != before['deal_id'] and new['status'] == 'confirmed'
    assert new.get('inquiry_id') != before['inquiry_id']
    assert not final['state']['inquiries'][0]['fields'].get('filled_volume_wan')


def test_different_declared_oral_size_is_not_missing_and_cannot_be_overwritten():
    oral = _oral(quantity=3900)
    final = _step(7, RECEIPT, oral)
    first, new = final['state']['deals']
    assert first == oral['deals'][0] and first['fields']['volume_wan'] == 3900
    assert new['deal_id'] != first['deal_id'] and new['fields']['volume_wan'] == 3600
    assert new['status'] == 'confirmed' and len(final['deal_results']) == 1


def _reopen(*, quantity=None):
    first = _oral()
    text = BOND + ' 继续要 2.516%' + (f' {quantity}万' if quantity else '')
    active = _step(5, text, first, sent=True)['state']
    state = _step(6, 'done', active)['state']
    prior, new = state['deals']
    assert prior == first['deals'][0] and new['inquiry_id'] != prior['inquiry_id']
    assert new['deal_id'] != prior['deal_id'] and new['status'] == 'matched'
    assert new['fields']['yield_pct'] == prior['fields']['yield_pct']
    assert new['fields']['our_direction'] == prior['fields']['our_direction']
    assert new['fields'].get('volume_wan') == quantity
    return state


def test_new_lot_with_an_exact_size_wins_over_an_older_incomplete_deal():
    state = _reopen(quantity=3600)
    final = _step(7, RECEIPT, state)
    assert len(final['state']['deals']) == 2 and final['state']['deals'][0] == state['deals'][0]
    _confirmed(final, state['deals'][1])
    assert not final['state']['inquiries'][0]['fields'].get('filled_volume_wan')


def test_without_message_reference_two_missing_size_candidates_are_ambiguous():
    state = _reopen()
    final = _step(7, RECEIPT, state)
    assert final['state']['deals'][:2] == state['deals']
    assert all(not order['fields'].get('filled_volume_wan') for order in final['state']['inquiries'])
    assert all(not d.get('inquiry_id') for d in final['deal_results'])


@pytest.mark.parametrize('index, reference', [
    (0, {'reply_to_message_id': 'p4'}), (1, {'reply_reference': {'message_id': 'p6'}}),
    (0, {'reply_to_message_id': 'p3'}), (1, {'reply_reference': {'message_id': 'p5'}}),
])
def test_referenced_deal_or_its_unique_inquiry_can_disambiguate_a_matching_full_ticket(index, reference):
    state = _reopen()
    final = _step(7, RECEIPT, state, **reference)
    assert len(final['state']['deals']) == 2
    _confirmed(final, state['deals'][index])
    assert final['state']['deals'][1 - index] == state['deals'][1 - index]
    assert not final['state']['inquiries'][1 - index]['fields'].get('filled_volume_wan')


@pytest.mark.parametrize('text', [
    '量改为2700万', '改清算为+1', '2700w', SELL_RECEIPT,
    RECEIPT.replace('2.516%', '2.519%'), RECEIPT.replace(BOND, OTHER),
])
def test_inquiry_reference_is_not_permission_to_amend_or_bypass_price_bond_side(text):
    oral = _oral()
    result = _step(7, text, oral, reply_to_message_id='p3')
    assert result['state']['deals'][0] == oral['deals'][0]
    assert not result['state']['inquiries'][0]['fields'].get('filled_volume_wan')


@pytest.mark.parametrize('reference', [{'reply_to_message_id': 'p4'}, {'reply_reference': {'message_id': 'p4'}}])
def test_next_day_reply_to_original_deal_credits_once_and_cancellation_releases_it(reference):
    oral = _oral()
    state = _supplements(oral)
    receipt = _step(7, RECEIPT, state, day=22, **reference)
    assert len(receipt['state']['deals']) == 1
    _confirmed(receipt, oral['deals'][0])
    replay = _step(8, RECEIPT, receipt['state'], day=22, **reference)
    assert replay['state']['deals'] == receipt['state']['deals']
    assert replay['state']['inquiries'][0]['fields']['filled_volume_wan'] == 3600
    cancelled = _step(9, '撤单', replay['state'], day=22, sent=True, reply_to_message_id='p7')['state']
    withdrawn, = cancelled['deals']
    assert withdrawn['deal_id'] == oral['deals'][0]['deal_id'] and withdrawn['status'] == 'withdrawn'
    assert cancelled['inquiries'][0]['fields']['filled_volume_wan'] == 0


@pytest.mark.parametrize('texts', [('12.21+1',), ('3600w', '12.21+1')])
def test_clearing_continuation_after_an_exact_oral_size_is_not_another_bonds_settlement(texts):
    oral = _oral(quantity=3600, others=1)
    latest = _supplements(oral, texts)
    result = _step(7, RECEIPT, latest)
    assert len(result['state']['deals']) == 1
    assert result['state']['inquiries'][0] == oral['inquiries'][0]
    _confirmed(result, oral['deals'][0])


@pytest.mark.parametrize('reference', [{'reply_to_message_id': 'p1'}, {'reply_reference': {'message_id': 'p1'}}])
@pytest.mark.parametrize('text, key, expected', [
    ('3600w', 'counter_volume_wan', 3600),
    ('12.21+1', 'settlement_raw', '12.21+1'),
])
def test_direct_reply_to_a_live_inquiry_is_not_a_supplement_of_the_oral_trade(text, key, expected, reference):
    oral = _oral(others=1)
    after = _step(5, text, oral, **reference)['state']
    live, matched = after['inquiries']
    assert live['inquiry_id'] == oral['inquiries'][0]['inquiry_id']
    assert live['fields'][key] == expected
    assert matched == oral['inquiries'][1] and after['deals'] == oral['deals']


def test_lone_size_and_clearing_hints_do_not_preempt_the_first_full_receipt():
    oral = _oral()
    latest = _supplements(oral, ('3300w', '12.21+0'))
    assert not latest['deals'][0]['fields'].get('volume_wan')
    assert not latest['deals'][0]['fields'].get('settlement_raw')
    result = _step(7, RECEIPT, latest)
    assert len(result['state']['deals']) == 1
    _confirmed(result, oral['deals'][0])


def test_new_inquiry_with_exact_terms_does_not_inherit_the_earlier_oral_deal():
    oral = _oral()
    new = _step(5, BOND + ' 继续要 2.516% 3600万', oral, sent=True)['state']
    assert len(new['inquiries']) == 2 and new['deals'] == oral['deals']
    final = _step(7, RECEIPT, new)['state']
    original, confirmed = final['deals']
    assert original == oral['deals'][0] and confirmed['deal_id'] != original['deal_id']
    assert confirmed['inquiry_id'] == new['inquiries'][1]['inquiry_id']
    assert not final['inquiries'][0]['fields'].get('filled_volume_wan')
    assert final['inquiries'][1]['fields']['filled_volume_wan'] == 3600


def _separate(state, result):
    assert len(result['state']['deals']) == 2
    previous, new = result['state']['deals']
    assert previous == state['deals'][0]
    assert new['deal_id'] != previous['deal_id'] and new['status'] == 'confirmed'
    assert new['fields']['volume_wan'] == 3600 and new['fields']['yield_pct'] == 2.516
    assert new.get('inquiry_id') != previous['inquiry_id']
    assert result['state']['inquiries'][0]['fields']['filled_volume_wan'] == state['inquiries'][0]['fields']['filled_volume_wan']


@pytest.mark.parametrize('marker, quantity', [
    ('新的一笔', None), ('另做一笔', None), ('新成交一笔', None),
    ('再做一笔', 3600), ('另开一笔', 3600), ('另起一单', 3600),
])
def test_explicit_new_trade_prefix_must_not_complete_or_credit_a_different_lot(marker, quantity):
    oral = _oral(quantity=quantity)
    receipt = _step(7, marker + '\n' + RECEIPT, oral)
    _separate(oral, receipt)


@pytest.mark.parametrize('text, quantity', [
    ('继续要', None), ('另做一笔', None),
    (BOND + ' 另做一笔 BID 2.516% 3600万', None),
    (BOND + ' 继续要 2.516% 3600万', 3600),
])
def test_new_trade_intent_immediately_before_a_ticket_separates_it_from_the_first_lot(text, quantity):
    oral = _oral(quantity=quantity)
    active = _step(5, text, oral, sent=True)['state']
    assert active['deals'] == oral['deals']
    receipt = _step(7, RECEIPT, active)
    _separate(active, receipt)
    if quantity == 3600:
        assert len(active['inquiries']) == 2
        assert receipt['state']['deals'][1]['inquiry_id'] == active['inquiries'][1]['inquiry_id']
        assert receipt['state']['inquiries'][1]['fields']['filled_volume_wan'] == 3600


@pytest.mark.parametrize('quantity', [None, 3600])
def test_new_offer_naming_another_bond_does_not_block_the_first_bonds_ordinary_receipt(quantity):
    oral = _oral(quantity=quantity)
    active = _step(5, OTHER + ' 另开一笔 BID 2.385% 4600万', oral, sent=True)['state']
    assert len(active['inquiries']) == 2 and active['deals'] == oral['deals']
    received = _step(7, RECEIPT, active)
    assert len(received['state']['deals']) == 1
    _confirmed(received, oral['deals'][0])
    assert received['state']['inquiries'][1] == active['inquiries'][1]


@pytest.mark.parametrize('quantity', [None, 3600])
def test_same_direction_but_different_speaker_cannot_confirm_the_original_lot(quantity):
    oral = _oral(quantity=quantity)
    received = _step(7, RECEIPT, oral, sender_id='different-outside-speaker')
    assert received['state']['deals'][0] == oral['deals'][0]
    assert not received['state']['inquiries'][0]['fields'].get('filled_volume_wan')


@pytest.mark.parametrize('quantity', [None, 3600])
def test_without_a_new_trade_signal_an_ordinary_receipt_stays_with_the_original_lot(quantity):
    oral = _oral(quantity=quantity)
    first = _step(7, RECEIPT, oral)
    assert len(first['state']['deals']) == 1
    _confirmed(first, oral['deals'][0])
    repeated = _step(8, RECEIPT, first['state'])
    assert repeated['state']['deals'] == first['state']['deals']
    assert repeated['state']['inquiries'][0]['fields']['filled_volume_wan'] == 3600


def test_explicit_new_trade_after_confirmed_identical_four_terms_is_not_a_resend():
    confirmed = _step(7, RECEIPT, _oral(quantity=3600))['state']
    assert len(confirmed['deals']) == 1 and confirmed['deals'][0]['status'] == 'confirmed'
    independent = _step(8, '另开一笔\n' + RECEIPT, confirmed)
    _separate(confirmed, independent)


@pytest.mark.parametrize('quantity', [None, 3600])
@pytest.mark.parametrize('receipt_first', [False, True])
def test_new_trade_marker_for_another_bond_in_the_same_message_is_scoped_to_its_own_line(
    quantity, receipt_first,
):
    oral = _oral(quantity=quantity)
    lines = [RECEIPT, OTHER + ' 另开一笔 BID 2.385% 4600万']
    result = _step(7, '\n'.join(lines if receipt_first else reversed(lines)), oral, sent=True)
    booked, other = result['state']['inquiries']
    assert booked['inquiry_id'] == oral['deals'][0]['inquiry_id']
    assert other['fields']['bond_code'] == '257868' and other['fields']['volume_wan'] == 4600
    assert not other['fields'].get('filled_volume_wan')
    assert len(result['state']['deals']) == 1
    _confirmed(result, oral['deals'][0])
