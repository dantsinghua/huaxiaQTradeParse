"""一条私聊同时回传成交修改和独立新单。只使用合成回单。"""
import json

import pytest

from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


def _ticket(no='182', account='31', *, other=False, amount=1600, price='2.19',
            clearing='今天+0', dealer='松林证券', leg=None):
    bond = '182992.SH 25风泽01' if other else '182991.SH 25云岭02'
    label = f'{leg}) ' if leg is not None else ''
    number = f' 约定号{no}' if no else ''
    return f'{label}{bond} {price} {amount}万 {clearing} {dealer} 卖给 华夏合盈{account}号{number}'


def _turn(n, content, before=None, *, day=21, reply=False):
    m = dict(message_id=f'm{n}', message_direction='received', sender_id='broker',
             conversation_id='private-two-receipts', conversation_type='single',
             message_time=f'2026-12-{day}T10:03:{n:02}+08:00', raw_text=content,
             our_trader_name='本方甲', counterparty_name='对方甲', source_account_id='me')
    if reply:
        m['reply_to_message_id'] = 'm1'
    out = prepare_spot_context(json.dumps(m), json.dumps(before or {}))
    return loads_workflow_object(out['result_json'], 'result'), loads_workflow_object(out['state_json'], 'state')


def _rows(first, second, reverse=False):
    return '\n'.join((second, first) if reverse else (first, second))


@pytest.mark.parametrize('reverse', [False, True])
@pytest.mark.parametrize('no', ['182', ''])
@pytest.mark.parametrize('reply,day', [(False, 21), (True, 21), (True, 22)])
def test_unique_revised_ticket_and_new_leg_have_separate_scope(reverse, no, reply, day):
    _, before = _turn(1, _ticket(no, leg=4))
    old, = before['deals']
    text = _rows(_ticket(no, account='63', leg=2, clearing='明天+0'),
                 _ticket('184', other=True, leg=1), reverse)
    result, after = _turn(2, text, before, reply=reply, day=day)
    assert len(after['deals']) == 2
    live, new = after['deals']
    assert live['deal_id'] == old['deal_id'] and live['version'] == old['version'] + 1
    assert live['fields']['our_account_raw'] == '华夏合盈63号'
    assert live['fields']['settlement_raw'] == '明天+0'
    assert live['trade_day'] == old['trade_day'] and live['trade_time'] == old['trade_time']
    assert new['fields']['agreement_no'] == '184' and new['version'] == 1
    assert new['deal_id'] != old['deal_id'] and new['source_message_id'] == 'm2'
    assert new['fields']['our_account_raw'] == old['fields']['our_account_raw']
    assert {d['deal_id'] for d in result['deal_results']} == {live['deal_id'], new['deal_id']}
    assert not result['issues']
    assert len(result['message_analysis']['deal_revisions']) == 1


@pytest.mark.parametrize('reply', [True, False])
@pytest.mark.parametrize('numbered', [True, False])
def test_reordered_confirmation_does_not_use_leg_number_across_messages(reply, numbered):
    a, b = ('184', '185') if numbered else ('', '')
    _, state = _turn(1, _rows(_ticket(a, leg=1), _ticket(b, '72', leg=2)))
    assert len(state['deals']) == 2
    text = _rows(_ticket(b, '72', leg=1), _ticket(a, leg=2))
    result, after = _turn(2, text, state, reply=reply)
    assert after['deals'] == state['deals'] and not result['deal_results']
    assert not result['issues'] and not result['amendment_results']
    confirmations = result['message_analysis']['receipt_confirmations']
    assert [q['deal_id'] for q in confirmations] == [x['deal_id'] for x in reversed(state['deals'])]
    assert [q['leg_no'] for q in confirmations] == [1, 2]


@pytest.mark.parametrize('reply', [False, True])
@pytest.mark.parametrize('reverse', [False, True])
def test_original_row_wins_over_competing_unrelated_allocation(reverse, reply):
    _, before = _turn(1, _ticket('', leg=8))
    raw = _rows(_ticket('', account='42', leg=1), _ticket('', leg=2), reverse)
    result, state = _turn(2, raw, before, reply=reply)
    assert len(state['deals']) == 2
    assert state['deals'][0] == before['deals'][0]
    assert state['deals'][1]['fields']['our_account_raw'] == '华夏合盈42号'
    assert len(result['deal_results']) == 1
    receipt, = result['message_analysis']['receipt_confirmations']
    assert receipt['deal_id'] == before['deals'][0]['deal_id']


@pytest.mark.parametrize('reverse', [False, True])
def test_independent_new_trade_may_reuse_number_but_must_warn(reverse):
    _, before = _turn(1, _ticket())
    raw = _rows(_ticket(account='63'), _ticket(other=True), reverse)
    out, state = _turn(2, raw, before, reply=True)
    assert len(state['deals']) == 2
    assert state['deals'][0]['fields']['our_account_raw'] == '华夏合盈63号'
    reused, = [ev for ev in out['issues'] if ev['code'] == 'DEAL_AGREEMENT_REUSED']
    assert reused['target_ref'] == state['deals'][1]['deal_id']


def test_explicit_cross_day_correction_with_conflicting_locked_price_stays_rejected():
    _, before = _turn(1, _ticket())
    out, state = _turn(2, '更正 ' + _ticket(price='2.20'), before, day=22, reply=True)
    assert state['deals'] == before['deals']
    assert not out['deal_results']
    assert any(ev['code'] == 'DEAL_AMEND_TARGET_CONFLICT' for ev in out['issues'])


def test_unreferenced_multiline_new_day_cannot_revise_yesterday():
    _, before = _turn(1, _ticket())
    raw = _rows(_ticket(account='63'), _ticket('184', other=True))
    out, state = _turn(2, raw, before, day=22)
    assert len(state['deals']) == 3 and state['deals'][0] == before['deals'][0]
    assert len(out['deal_results']) == 2
    assert not out['message_analysis'].get('deal_revisions')


@pytest.mark.parametrize('reverse', [True, False])
def test_reply_to_multiple_history_rows_only_touches_repeated_one(reverse):
    original = _rows(_ticket('184', leg=1), _ticket('185', '72', leg=2))
    _, before = _turn(1, original)
    update = _rows(_ticket('184', leg=1), _ticket('193', other=True, leg=2), reverse)
    result, state = _turn(2, update, before, reply=True)
    assert not result['issues']
    assert state['deals'][:2] == before['deals']
    new, = result['deal_results']
    assert len(state['deals']) == 3 and new['fields']['agreement_no'] == '193'
    receipt, = result['message_analysis']['receipt_confirmations']
    assert receipt['deal_id'] == before['deals'][0]['deal_id']


@pytest.mark.parametrize('reply', [False, True])
@pytest.mark.parametrize('reverse', [True, False])
def test_repeated_identical_leg_leaves_only_the_other_for_a_product_change(reverse, reply):
    first = _ticket('184', leg=1)
    _, before = _turn(1, _rows(first, _ticket('184', leg=2)))
    update = _rows(first, _ticket('184', '72', leg=2), reverse)
    out, state = _turn(2, update, before, reply=reply)
    assert len(before['deals']) == len(state['deals']) == 2
    assert state['deals'][0] == before['deals'][0]
    changed, = out['deal_results']
    assert changed['deal_id'] == before['deals'][1]['deal_id']
    assert changed['fields']['our_account_raw'] == '华夏合盈72号'
    assert changed['version'] == 2 and not out['issues']


@pytest.mark.parametrize('reply', [False, True])
@pytest.mark.parametrize('reverse', [True, False])
def test_competing_product_changes_do_not_pick_the_first_leg_to_overwrite_history(reverse, reply):
    _, before = _turn(1, _ticket(''))
    text = _rows(_ticket('', '42', leg=1), _ticket('', '51', leg=2), reverse)
    result, state = _turn(2, text, before, reply=reply)
    assert state['deals'][0] == before['deals'][0]
    assert len(state['deals']) == 3 and len(result['deal_results']) == 2
    assert {x['fields']['our_account_raw'] for x in result['deal_results']} == {'华夏合盈42号', '华夏合盈51号'}
    assert any(i['code'] == 'DEAL_AMEND_TARGET_CONFLICT' for i in result['issues'])


@pytest.mark.parametrize('reverse', [False, True])
def test_rejected_explicit_locked_change_must_not_hide_another_row(reverse):
    _, before = _turn(1, _ticket())
    text = _rows('更正 ' + _ticket(price='2.20'), _ticket('184', other=True), reverse)
    out, state = _turn(2, text, before, reply=True)
    assert state['deals'][0] == before['deals'][0]
    assert len(state['deals']) == 2 and state['deals'][1]['fields']['agreement_no'] == '184'
    assert [i['code'] for i in out['issues']] == ['DEAL_AMEND_TARGET_CONFLICT']


@pytest.mark.parametrize('reply', [True, False])
@pytest.mark.parametrize('reverse', [True, False])
@pytest.mark.parametrize('no', ['184', ''])
def test_renumbered_unchanged_product_disambiguates_the_single_remaining_revision(reply, reverse, no):
    original = _rows(_ticket(no, '31', leg=1), _ticket(no, '72', leg=2))
    _, before = _turn(1, original)
    update = _rows(_ticket(no, '72', leg=1), _ticket(no, '81', leg=2), reverse)
    result, state = _turn(2, update, before, reply=reply)
    assert len(state['deals']) == 2 and not result['issues']
    changed, = result['deal_results']
    assert changed['deal_id'] == before['deals'][0]['deal_id']
    assert changed['fields']['our_account_raw'] == '华夏合盈81号'
    assert state['deals'][1] == before['deals'][1]
    receipt, = result['message_analysis']['receipt_confirmations']
    assert receipt['deal_id'] == state['deals'][1]['deal_id'] and receipt['leg_no'] == 1


@pytest.mark.parametrize('reverse', [False, True])
@pytest.mark.parametrize('day', [21, 22])
def test_declined_old_correction_cannot_take_the_other_tickets_reference(reverse, day):
    _, before = _turn(1, _ticket())
    raw = _rows('不要更正 ' + _ticket(amount=3600), _ticket('184', other=True, leg=1), reverse)
    out, state = _turn(2, raw, before, reply=True, day=day)
    assert len(state['deals']) == 2 and state['deals'][0] == before['deals'][0]
    only, = out['deal_results']
    assert only['fields']['agreement_no'] == '184' and only['fields']['volume_wan'] == 1600
    assert not out['message_analysis'].get('deal_revisions')


def test_ordinary_negative_text_cannot_authorize_a_contradictory_change():
    _, before = _turn(1, _ticket())
    raw = '不要更正价格\n' + _ticket(price='2.28')
    out, state = _turn(2, raw, before, reply=True)
    assert state['deals'] == before['deals']
    assert not out['deal_results']
