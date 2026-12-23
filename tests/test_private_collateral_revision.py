"""仅构造本地消息，不访问工作流服务。"""
import copy
import json

import pytest

from huaxia.context_workflow import prepare_context
from huaxia.conversation_storage import money_turn_input, money_write_day
from huaxia.msg_receiver_service import SessionEngineHub, MessageIdConflictError
from huaxia.persistence import compute_immutable_message_sha256

ASK = '请验券\n260001.IB 26国债01\n260002.IB 26国债02'
NEXT = '请验券\n260003.IB 26国债03'
SHEETS = '验券\n债券代码 债券简称\n260001.IB 26国债01\n债券代码 债券简称\n260002.IB 26国债02'
TICKET = '出7D 单笔5亿起 1.65%\n出7D 正常量 1.72%\n出14D 1.78%'
PLEDGE = '出7D 押国债 1.67%\n出7D 押信用债 1.75%'
MARKER = '[withdraw msg]'


def _message(seq, text, direction='sent', day=22, **extra):
    message = dict(message_id=f'v{seq}', source_account_id='ours', conversation_id='test',
                   sender_id='local' if direction == 'sent' else 'peer', message_direction=direction,
                   conversation_type='single', message_time=f'2026-12-{day:02d}T11:00:{seq:02d}+08:00',
                   raw_text=text, content_type='text', deal_condition_rule='oral_required')
    message.update(extra)
    return message


def _turn(message, previous=None):
    result = prepare_context(json.dumps(message), json.dumps(previous or {}))
    state = json.loads(result['state_json'])
    return state, result


def _dayturn(message, buckets):
    _, before, history = money_turn_input(message, buckets, {})
    result = prepare_context(json.dumps(message), json.dumps(before or {}), json.dumps(history))
    state = json.loads(result['state_json'])
    day = money_write_day(message, before, state)
    return day, state, result


def _normalize(message):
    return SessionEngineHub.normalize_inbound_message(
        None, dict(message, domain='money_market', our_party='local', counterparty='peer'))[2]


def test_receiver_passes_withdrawal_id_and_idempotency_includes_it():
    source = _normalize(_message(1, ASK))
    current = _normalize(_message(2, MARKER, withdrawn_message_id='v1'))
    altered = _normalize(_message(2, MARKER, withdrawn_message_id='v0'))
    assert current['withdrawn_message_id'] == 'v1'
    assert compute_immutable_message_sha256(current) != compute_immutable_message_sha256(altered)
    sess = {'turns': [{'message': current}], 'total_turns': 1}
    assert SessionEngineHub._prior_turn(None, sess, current, []) == sess['turns'][0]
    with pytest.raises(MessageIdConflictError):
        SessionEngineHub._prior_turn(None, sess, altered, [])
    saved, _ = _turn(source)
    after, result = _turn(current, saved)
    assert result['processing_status'] == 'ok'
    assert after['collateral_records'][0]['status'] == 'withdrawn'


@pytest.mark.parametrize('value', ['', '  ', 1, True, ['v1']])
def test_reject_malformed_withdrawal_id(value):
    with pytest.raises(ValueError, match='MONEY_REFERENCE_INVALID'):
        _normalize(_message(2, MARKER, withdrawn_message_id=value))


@pytest.mark.parametrize('notice', [MARKER, MARKER + ASK, '对方撤回了一条消息'])
def test_copy_without_id_cannot_cancel(notice):
    before, _ = _turn(_message(1, ASK))
    after, result = _turn(_message(2, notice), before)
    assert after['collateral_records'] == before['collateral_records']
    assert not json.loads(result['collateral_results_json'])
    assert json.loads(result['message_analysis_json'])['ignored_reason'] == 'WITHDRAWN_COPY'


@pytest.mark.parametrize('notice', ['有人发了 [withdraw msg] 原文', '别撤回验券', '这不是撤销验券的指令'])
def test_ordinary_text_must_not_cancel(notice):
    before, _ = _turn(_message(1, ASK))
    message = _normalize(_message(2, notice, withdrawn_message_id='v1'))
    assert 'withdrawn_message_id' not in message
    after, _ = _turn(message, before)
    assert after['collateral_records'] == before['collateral_records']


@pytest.mark.parametrize('ref', [
    {'withdrawn_message_id':'v1'}, {'reply_to_message_id':'v1'},
    {'reply_reference':{'message_id':'v1'}}, {'withdrawn_message_id':'v1','reply_to_message_id':'v1'},
])
def test_original_sender_may_withdraw_only_the_exact_list(ref):
    before, _ = _turn(_message(1, ASK))
    before, _ = _turn(_message(2, NEXT), before)
    before, _ = _turn(_message(3, '260001.IB 通过', 'received', reply_to_message_id='v1'), before)
    before, _ = _turn(_message(4, TICKET, 'received'), before)
    message = _message(5, MARKER + ' 借隔夜 9亿 1.23% 成交', **ref)
    after, result = _turn(message, before)
    assert result['processing_status'] == 'ok'
    assert after['quotes'] == before['quotes'] and after['deals'] == before['deals']
    assert after['inquiries'] == before['inquiries']
    original, other = after['collateral_records']
    assert original['status'] == 'withdrawn' and original['withdrawn_source_message_id'] == 'v1'
    assert original['list_revision'] == 2 and original['result_revision'] == 1
    assert original['bond_items'] == before['collateral_records'][0]['bond_items']
    assert other == before['collateral_records'][1]
    assert json.loads(result['collateral_results_json'])[0]['status'] == 'withdrawn'
    replay, result = _turn(message, after)
    assert result['processing_status'] == 'duplicate' and replay == after
    rejected, result = _turn(_message(6,'260002.IB 通过','received',reply_to_message_id='v1'),after)
    assert result['processing_status'] == 'needs_clarification'
    assert rejected['collateral_records'] == after['collateral_records']


@pytest.mark.parametrize('opts', [
    {'sender_id':'impostor'}, {'source_text_complete':False}, {'withdrawn_message_id':'ghost'},
    {'reply_to_message_id':'v2'}, {'reply_reference':{'message_id':'v1','sender_id':'intruder'}},
    {'reply_snapshot':{'message_id':'v1','raw_text':'无关报价'}},
    {'reference_conversation_id':'outside'}, {'reference_source_account_id':'outside'},
    {'target_record_id':'other'}, {'target_quote_id':'other'}, {'list_revision':3},
])
def test_spoofed_or_stale_instruction_rejected_without_mutation(opts):
    before, _ = _turn(_message(1, ASK))
    before, _ = _turn(_message(2, NEXT), before)
    after, result = _turn(_message(3, MARKER, **dict({'withdrawn_message_id':'v1'}, **opts)), before)
    assert result['processing_status'] == 'needs_clarification'
    assert after == before


def test_local_sender_cannot_withdraw_peer_request():
    before, _ = _turn(_message(1, ASK, 'received'))
    assert before['collateral_records'][0]['request_sender_id'] == 'peer'
    after, result = _turn(_message(2, MARKER, withdrawn_message_id='v1'), before)
    assert result['processing_status'] == 'needs_clarification' and before == after


def test_same_id_with_conflicting_sources_does_not_partially_cancel():
    before, _ = _turn(_message(1, SHEETS))
    assert len(before['collateral_records']) == 2
    message = _message(2, MARKER, withdrawn_message_id='v1')
    exact, _ = _turn(message, before)
    assert all(item.get('status') == 'withdrawn' for item in exact['collateral_records'])
    before['collateral_records'][1]['request_sender_id'] = 'other'
    rejected, result = _turn(message, before)
    assert result['processing_status'] == 'needs_clarification' and rejected == before


def test_replay_id_cannot_redirect_to_second_request():
    before, _ = _turn(_message(1, ASK))
    before, _ = _turn(_message(2, NEXT), before)
    after, _ = _turn(_message(3, MARKER, withdrawn_message_id='v1'), before)
    again, result = _turn(_message(3, MARKER, withdrawn_message_id='v2'), after)
    assert result['processing_status'] == 'needs_clarification'
    assert again == after and again['collateral_records'][1]['list_status'] == 'active'


@pytest.mark.parametrize('expired', [False, True])
def test_cross_day_private_withdrawal_preserves_todays_same_bond(expired):
    old, _ = _turn(_message(1, ASK, day=21))
    current, _ = _turn(_message(2, ASK))
    if expired:
        old['seen_message_ids'].clear()
        old['sources'].clear()
    buckets = {'2026-12-21': old, '2026-12-22': current}
    snapshot = copy.deepcopy(buckets)
    day, after, result = _dayturn(_message(3, MARKER + ' 出14D 1.8%', withdrawn_message_id='v1'), buckets)
    assert result['processing_status'] == 'ok'
    assert day == '2026-12-21' and after['collateral_records'][0]['status'] == 'withdrawn'
    assert not after['quotes'] and not after['deals'] and snapshot == buckets
    day, after, result = _dayturn(_message(3, MARKER, withdrawn_message_id='v1',
                                            reply_reference={'message_id':'v1','sender_id':'impostor'}), buckets)
    assert result['processing_status'] == 'needs_clarification'
    assert day == '2026-12-22' and after == current


def test_cross_day_group_not_allowed():
    old, _ = _turn(_message(1, ASK, day=21, conversation_type='group'))
    day, after, result = _dayturn(_message(3, MARKER, withdrawn_message_id='v1', conversation_type='group'),
                                  {'2026-12-21':old})
    assert result['processing_status'] == 'needs_clarification'
    assert day == '2026-12-22' and not after.get('collateral_records')
    assert old['collateral_records'][0]['list_status'] == 'active'


@pytest.mark.parametrize(('quote','take','change','price','want_amount','want_kind'), [
    (TICKET, '拿7D 3亿', '金额改为6亿', 1.72, 60000, None),
    (TICKET, '拿7D 5亿', '金额改为3亿', 1.65, 30000, None),
    (PLEDGE, '拿2亿押国债', '改押信用债', 1.67, 20000, ['信用债']),
    (PLEDGE, '拿2亿押国债', '换成存单', 1.67, 20000, ['存单']),
])
def test_ineligible_offer_does_not_supply_candidate_price_or_confirm_deal(quote, take, change, price, want_amount, want_kind):
    prior, _ = _turn(_message(1, quote, 'received'))
    prior, _ = _turn(_message(2, take), prior)
    row, = prior['inquiries']
    assert row['fields']['rate_pct'] == price
    after, result = _turn(_message(3, change), prior)
    assert result['processing_status'] == 'needs_clarification'
    item, = json.loads(result['amendment_results_json'])
    assert 'QUOTE_CONDITIONS_UNMET' in item['issues']
    candidate = item['candidate_fields']
    assert candidate['rate_pct'] is None and candidate['amount_wan'] == want_amount
    assert candidate.get('collateral_types') == want_kind
    assert after['inquiries'][0]['fields'] == row['fields']
    assert after['inquiries'][0]['version'] == row['version']
    final, _ = _turn(_message(4, '好的', 'received'), after)
    assert not final['deals'] and final['inquiries'][0]['fields'] == row['fields']


def test_replay_of_evicted_withdrawal_id_cannot_redirect():
    prior, _ = _turn(_message(1, ASK))
    prior, _ = _turn(_message(2, NEXT), prior)
    notice = _message(3, MARKER, withdrawn_message_id='v1')
    prior, _ = _turn(notice, prior)
    prior['seen_message_ids'].remove('v3')
    del prior['sources']['v3']
    after, result = _turn(_message(3, MARKER, withdrawn_message_id='v2'), prior)
    assert result['processing_status'] == 'needs_clarification'
    assert after == prior and after['collateral_records'][1]['list_status'] == 'active'
    after, result = _turn(notice, prior)
    assert result['processing_status'] == 'duplicate' and after == prior


def test_direct_model_stage_cannot_bypass_pre_validation():
    from huaxia.context_workflow import contextual_result
    prior, _ = _turn(_message(1, ASK))
    forged = _message(2, MARKER, withdrawn_message_id='v1',
                      reply_reference={'message_id':'v1','sender_id':'impostor'})
    out = contextual_result('{"events":[]}', json.dumps(forged), json.dumps(prior))
    assert json.loads(out['state_json'])['collateral_records'] == prior['collateral_records']


def test_receipt_after_withdraw_and_resend_only_binds_to_new_request():
    prior, _ = _turn(_message(1, ASK))
    prior, _ = _turn(_message(2, MARKER, withdrawn_message_id='v1'), prior)
    prior, _ = _turn(_message(3, ASK), prior)
    old, _ = _turn(_message(4, '260001.IB 通过', 'received', reply_to_message_id='v1'), prior)
    assert old['collateral_records'] == prior['collateral_records']
    new, result = _turn(_message(5, '260001.IB 通过', 'received', reply_to_message_id='v3'), old)
    assert result['processing_status'] == 'ok'
    assert new['collateral_records'][0] == prior['collateral_records'][0]
    assert new['collateral_records'][1]['result_revision'] == 1


def test_multisheet_withdrawal_cannot_override_other_sheet_owner():
    prior, _ = _turn(_message(1, SHEETS))
    first, other = prior['collateral_records']
    other['request_sender_id'] = 'impostor'
    after, result = _turn(_message(2, MARKER, withdrawn_message_id='v1',
                                    target_record_id=first['record_id']), prior)
    assert result['processing_status'] == 'needs_clarification' and after == prior


@pytest.mark.parametrize('day', [21, 22])
@pytest.mark.parametrize(('reference', 'valid'), [
    ({'reply_to_message_id':'v1'}, True),
    ({'reply_reference':{'message_id':'v1', 'sender_id':'local', 'message_direction':'sent'}}, True),
    ({'reply_reference':{'message_id':'v1', 'sender_id':'stranger'}}, False),
    ({'reply_reference':{'message_id':'v1', 'message_direction':'received'}}, False),
    ({'reply_snapshot':{'message_id':'v1', 'raw_text':'伪造的原文'}}, False),
])
def test_reply_after_request_eviction_must_verify_each_supplied_fact(day, reference, valid):
    first, _ = _turn(_message(1, ASK, day=21))
    both, _ = _turn(_message(2, ASK, day=21), first)
    both['sources'].clear()
    both['seen_message_ids'].clear()
    buckets = {'2026-12-21': both}
    write_day, after, result = _dayturn(_message(3, '260001.IB 通过', 'received', day, **reference), buckets)
    if valid:
        assert write_day == '2026-12-21' and result['processing_status'] == 'ok'
        a, b = after['collateral_records']
        assert a['result_revision'] == 1 and b == both['collateral_records'][1]
    else:
        assert result['processing_status'] == 'needs_clarification'
        assert after.get('collateral_records', []) == buckets.get(write_day, {}).get('collateral_records', [])
    assert all(r['result_revision'] == 0 for r in both['collateral_records'])
