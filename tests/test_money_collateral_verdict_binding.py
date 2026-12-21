"""资金验券判词与折扣逐券绑定，使用独立合成私聊，离线执行。"""

from copy import deepcopy
import json

import pytest

from huaxia.context_collateral import attach_collateral, cc_candidate
from huaxia.context_engine import ContextError, apply_events
from huaxia.context_workflow import prepare_context
from huaxia.msg_receiver_service import build_money_ui_view
from huaxia.workflow_wire import loads_workflow_object


A, B = '257817', '257923'
NAMES = {A: '26霁宁08', B: '26潞泽11'}
REQUEST = f'帮忙验券\n{A}.SH {NAMES[A]}\n{B}.SH {NAMES[B]}'
VERDICT = f'{A} 86折通过，折扣0.86；{B} 73%通过'
EXPECTED = {A: ('通过', 86), B: ('通过', 73)}


def _message(n, text, *, sent=False, **extra):
    return {
        'message_id': f'pair{n}',
        'message_time': f'2026-12-21T10:18:{n:02d}+08:00',
        'conversation_id': 'collateral-verdict-pair',
        'conversation_type': 'single',
        'source_account_id': 'desk-own',
        'counterparty_id': 'desk-other',
        'sender_id': 'desk-own' if sent else 'desk-other',
        'message_direction': 'sent' if sent else 'received',
        'content_type': 'text',
        'raw_text': text,
        'llm_enabled': False,
        **extra,
    }


def _turn(n, text, state=None, **extra):
    message = _message(n, text, **extra)
    wire = prepare_context(json.dumps(message), json.dumps(state or {}), images_present=False)
    assert wire['fast'] == 'yes'
    result = loads_workflow_object(wire['result_json'], 'result')
    result['state'] = loads_workflow_object(wire['state_json'], 'state')
    view = build_money_ui_view(message, result, 1.0)
    return result, view


def _request(sent=True):
    result, _ = _turn(1, REQUEST, sent=sent)
    parent, = result['state']['collateral_records']
    assert parent['source_message_ids'] == ['pair1']
    assert len(parent['bond_items']) == 2
    assert {b['bond_code']: b['bond_name_raw'] for b in parent['bond_items']} == NAMES
    assert all(not b.get('eligibility') and b.get('discount_ratio') is None for b in parent['bond_items'])
    return result['state']


def _verify_pair(parent, result, view, expected, n=2):
    record, = [c for c in result['state']['collateral_records'] if c['record_id'] == parent['record_id']]
    assert record['source_message_ids'] == [*parent['source_message_ids'], f'pair{n}']
    assert record['request_message_ids'] == parent['request_message_ids']
    assert record['source_message_id'] == f'pair{n}'
    assert record['history'][-1]['bond_items'] == parent['bond_items']
    assert record['reply_complete'] and not record['issues'] and not result['issues']
    assert not result['deal_results'] and not result['quote_results']
    assert result['collateral_results'] == result['state']['collateral_records']
    assert len(record['bond_items']) == len(expected) == 2
    for bond in record['bond_items']:
        code = bond['bond_code']
        verdict, discount = expected[code]
        assert (bond['bond_name_raw'], bond['market']) == (NAMES[code], 'SH')
        assert bond['eligibility'] == verdict
        assert bond['discount_ratio'] == pytest.approx(discount / 100)
    assert len(result['money_rows']) == len(view['money_rows']) == 2
    calculated = {r['bond_code']: (r['eligible'], r['discount']) for r in result['money_rows']}
    displayed = {r['债券代码']: (r['是否可质押'], r['折扣']) for r in view['money_rows']}
    assert calculated == displayed == {code + '.SH': pair for code, pair in expected.items()}
    card, = [c for c in view['money_collaterals'] if c['record_id'] == parent['record_id']]
    assert len(card['bond_items']) == 2
    for bond in card['bond_items']:
        verdict, discount = expected[bond['bond_code'].split('.')[0]]
        assert bond['eligibility'] == verdict
        assert bond['discount_ratio'] == pytest.approx(discount / 100)


@pytest.mark.parametrize('sent', [True, False])
@pytest.mark.parametrize('text', [
    VERDICT,
    f'{B} 73%通过，折扣0.73\n{A} 86折通过',
    f'{A} 8.6折通过；{B} 73%通过，折扣率73%',
])
def test_two_explicit_verdicts_follow_codes_not_row_order_or_speaker(text, sent):
    state = _request(sent=sent)
    result, view = _turn(2, text, state, sent=not sent)
    assert len(result['state']['collateral_records']) == 1
    _verify_pair(state['collateral_records'][0], result, view, EXPECTED)


def test_same_discount_on_two_codes_does_not_collapse_the_rows():
    state = _request()
    result, view = _turn(2, f'{A} 86折通过；{B} 86%通过，折扣0.86', state)
    _verify_pair(state['collateral_records'][0], result, view, {A: ('通过', 86), B: ('通过', 86)})


def test_same_code_and_conclusion_repeated_in_one_reply_is_applied_once():
    state = _request()
    result, view = _turn(2, f'{A} 86折通过；{A} 86%通过；{B} 73%通过', state)
    _verify_pair(state['collateral_records'][0], result, view, EXPECTED)


@pytest.mark.parametrize('negative', ['不通过', '未通过', '不可质押'])
def test_negative_verdict_is_not_flipped_by_the_embedded_positive_word(negative):
    state = _request()
    result, view = _turn(2, f'{A} 86折{negative}；{B} 73%通过', state)
    _verify_pair(state['collateral_records'][0], result, view, {A: ('不通过', 86), B: ('通过', 73)})


@pytest.mark.parametrize('text', [
    f'{A} 86折通过，折扣0.81；{B} 73%通过',
    f'{A} 86折通过；{A} 91%通过',
    f'{A} 86折通过；{A} 86折不通过',
])
def test_conflicting_numbers_or_conclusions_cannot_update_even_one_leg(text):
    state = _request()
    result, _ = _turn(2, text, state)
    assert result['issues']
    assert result['state']['collateral_records'] == state['collateral_records']
    assert not result['money_rows'] and not result['deal_results']


@pytest.mark.parametrize('failure', ['missing_parent', 'same_side', 'unknown_bond', 'ambiguous_parent'])
def test_no_unique_opposite_request_never_produces_bound_verdicts(failure):
    state = {} if failure == 'missing_parent' else _request()
    if failure == 'ambiguous_parent':
        second, _ = _turn(2, REQUEST, state, sent=True)
        state = second['state']
        assert len({r['record_id'] for r in state['collateral_records']}) == 2
    text = VERDICT.replace(A, '257955') if failure == 'unknown_bond' else VERDICT
    result, _ = _turn(3, text, state, sent=failure == 'same_side')
    assert result['state'].get('collateral_records', []) == state.get('collateral_records', [])
    assert result['issues'] and not result['deal_results']
    assert all(not row.get('eligible') and row.get('discount') is None for row in result['money_rows'])


@pytest.mark.parametrize('index, reference', [
    (0, {'reply_to_message_id': 'pair1'}),
    (1, {'reply_reference': {'message_id': 'pair2'}}),
])
def test_a_message_reference_limits_verdicts_to_one_of_two_identical_requests(index, reference):
    second, _ = _turn(2, REQUEST, _request(), sent=True)
    state = second['state']
    assert len(state['collateral_records']) == 2
    result, view = _turn(3, VERDICT, state, **reference)
    assert len(result['state']['collateral_records']) == 2
    assert result['state']['collateral_records'][1 - index] == state['collateral_records'][1 - index]
    _verify_pair(state['collateral_records'][index], result, view, EXPECTED, 3)


@pytest.mark.parametrize('text', ['86折通过', '86折通过；73%通过，折扣0.73'])
def test_a_result_without_codes_cannot_use_the_two_bond_request_as_positional_evidence(text):
    state = _request()
    message = _message(2, text)
    candidate = cc_candidate(message, state)
    result = apply_events(message, deepcopy(state), [{'event_type': 'noop'}])
    attached = attach_collateral(result, message, candidate=candidate)
    assert attached['state']['collateral_records'] == state['collateral_records']
    assert not attached.get('deal_results') and not attached.get('amendment_results')
    assert not attached.get('message_items')
    assert attached['state'].get('deals', []) == state.get('deals', [])


@pytest.mark.parametrize('ack_first', [False, True])
def test_ordinary_acknowledgments_do_not_revise_or_redisplay_the_verdicts(ack_first):
    state = _request()
    if ack_first:
        earlier, view = _turn(2, '好的，验券', state)
        assert earlier['state']['collateral_records'] == state['collateral_records']
        assert not earlier['money_rows'] and not view['money_collaterals']
        state = earlier['state']
    reply, view = _turn(3, VERDICT, state)
    _verify_pair(state['collateral_records'][0], reply, view, EXPECTED, 3)
    current = reply['state']
    for n, text in ((4, '好，我来验券'), (5, '我们稍后加量')):
        result, view = _turn(n, text, current)
        assert result['state']['collateral_records'] == current['collateral_records']
        assert not result['issues'] and not result['changes'] and not result['state'].get('pending_question')
        assert not result['money_rows'] and not result['deal_results'] and not result['quote_results']
        assert view['intent_cn'] == '普通应答'
        assert not view['money_collaterals'] and not view['money_rows']
        current = result['state']


@pytest.mark.parametrize('wrong_scope', [
    {'conversation_id': 'other-private-room'},
    {'source_account_id': 'different-own-desk'},
])
def test_a_following_dialog_cannot_reuse_the_previous_desk_or_rooms_pledge_history(wrong_scope):
    result, _ = _turn(2, VERDICT, _request())
    ack, _ = _turn(3, '好的，验券', result['state'])
    previous = deepcopy(ack['state']['collateral_records'])
    with pytest.raises(ContextError, match='CONVERSATION_SCOPE_MISMATCH'):
        _turn(4, VERDICT, ack['state'], **wrong_scope)
    fresh, view = _turn(4, '好的，验券', **wrong_scope)
    assert not fresh['state'].get('collateral_records') and not fresh['money_rows']
    assert not view['money_collaterals']
    assert ack['state']['collateral_records'] == previous
