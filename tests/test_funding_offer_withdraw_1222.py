"""同一条资金行情的档位撤销，只影响被原发送方明确选中的报价。"""
import json
from copy import deepcopy

import pytest

from huaxia.context_engine import _interrupted_quote_refs
from huaxia.context_workflow import contextual_result, prepare_context
from huaxia.repo_parser.mq_format import build_repo_mq_messages
from huaxia.workflow_wire import loads_workflow_object


_OFFER = '出7D 单笔5亿以上 1.49%\n14D 1.51%\n7D <5亿 1.50%'


def _message(n, text, direction='received', ref='m1', **extra):
    message = dict(message_id=f'm{n}', conversation_id='private', source_account_id='self',
                   conversation_type='private', message_direction=direction, raw_text=text,
                   sender_id='self' if direction == 'sent' else 'other',
                   message_time=f'2026-12-22T10:00:{n:02d}+08:00')
    if ref:
        message['reply_to_message_id'] = ref
    return dict(message, **extra)


def _step(message, before=None):
    prepared = prepare_context(json.dumps(message), json.dumps(before or {}))
    packet = prepared if prepared['fast'] == 'yes' else contextual_result(
        '{"events":[{"event_type":"noop"}]}', prepared['message_json'], prepared['state_json'],
        security_base_state_json=prepared['security_base_state_json'])
    result = loads_workflow_object(packet['result_json'], 'result')
    state = result['state'] = loads_workflow_object(packet['state_json'], 'state')
    if before and '_repo_mq_ledger' in before:
        state['_repo_mq_ledger'] = deepcopy(before['_repo_mq_ledger'])
    mq = build_repo_mq_messages(result, message=message, session_id='local')
    return result, [item['payload'] for item in mq]


@pytest.fixture
def published():
    result, mq = _step(_message(1, _OFFER, ref=None))
    assert [q['fields']['rate_pct'] for q in result['state']['quotes']] == [1.49, 1.51, 1.5]
    assert [x['eventType'] for x in mq] == ['quote.created'] * 3
    return result['state']


@pytest.mark.parametrize('text', ['第一档撤销', '第一档撤了', '【国利】撤回第1档报价', '第1档停报'])
def test_withdraw_one_tier_only_and_keep_its_number(published, text):
    q1, q2, q3 = published['message_quote_links']['m1']
    quote_ids = list(published['_repo_mq_ledger']['quotes'])
    msg = _message(2, text)
    result, mq = _step(msg, published)
    state = result['state']
    assert result['processing_status'] == 'ok'
    assert result['message_analysis']['quote_withdrawal'] is True
    assert result['message_analysis']['target_quote_id'] == q1
    assert state['message_quote_links'] == {'m1': [q1, q2, q3], 'm2': [q1]}
    assert not state.get('active_business_quote_id')
    assert state['quotes'][0]['status'] == 'withdrawn'
    assert state['quotes'][1:] == published['quotes'][1:]
    assert state['business_quotes'][q1]['active'] is False
    assert state['business_quotes'][q1]['version'] == 2
    assert not _interrupted_quote_refs(state, msg).intersection({q2, q3, 'm1'})
    assert [(x['eventType'], x['data']['quoteId'], x['data']['version']) for x in mq] == [
        ('quote.cancelled', quote_ids[0], 2)]
    for take, qid, rate in [('14D我要2亿', q2, 1.51), ('7D我要2亿', q3, 1.5), ('第三档我要2亿', q3, 1.5)]:
        accepted, _ = _step(_message(3, take, 'sent'), state)
        assert accepted['processing_status'] == 'ok'
        item, = accepted['state']['inquiries']
        assert (item['source_quote_id'], item['fields']['rate_pct']) == (qid, rate)
    for take in ('7D我要6亿', '第一档我要6亿'):
        rejected, events = _step(_message(3, take, 'sent'), state)
        assert rejected['processing_status'] == 'needs_clarification'
        assert not rejected['state']['inquiries'] and not events


@pytest.mark.parametrize(('text', 'extra'), [
    ('第一档不撤销', {}), ('不要撤销第一档', {}), ('第一档撤销吗？', {}),
    ('如果有变，第一档撤了', {}), ('撤销', {}), ('第4档撤销', {}), ('第一档、第三档撤销', {}),
    ('第一档撤销', {'sender_id': 'unrelated'}), ('第一档撤销', {'direction': 'sent'}),
    ('第一档撤销', {'target_ordinal': 2}), ('第1档14D撤销', {}),
    ('第一档撤销', {'target_quote_id': 'unrelated'}), ('第一档撤销', {'ref': 'unknown'}),
    ('第一档撤销', {'reply_reference': {'message_id': 'm1', 'conversation_id': 'other'}}),
    ('第一档撤销', {'message_time': '2026-12-23T10:00:02+08:00'}),
    ('第一档撤销', {'source_text_complete': False}),
    ('第一档不要了', {'direction': 'sent'}), ('第一档撤单', {'direction': 'sent'}),
    ('第一档不做了', {'direction': 'sent'}), ('第一档取消', {'direction': 'sent'}),
    ('不要了', {'direction': 'sent', 'target_ordinal': 1}),
    ('第一档撤销成交', {}),
])
def test_unresolved_or_non_quote_withdrawal_never_closes_any_tier(published, text, extra):
    msg = _message(2, text, **extra)
    result, mq = _step(msg, published)
    state = result['state']
    assert not result.get('quote_results') and not result.get('deal_results') and not mq
    for key in ('quotes', 'business_quotes', 'inquiries', 'deals'):
        assert state.get(key) == published.get(key)
    assert not _interrupted_quote_refs(state, msg)
    if 'message_time' not in extra:
        for text, rate in [('7D我要6亿', 1.49), ('14D我要2亿', 1.51)]:
            taken, _ = _step(_message(3, text, 'sent'), state)
            assert taken['state']['inquiries'][0]['fields']['rate_pct'] == rate


def test_quote_id_and_original_ordinal_must_agree_even_after_take(published):
    q1, q2, q3 = published['message_quote_links']['m1']
    taken, _ = _step(_message(2, '第三档我要2亿', 'sent'), published)
    before = taken['state']
    assert before['inquiries'][0]['source_quote_id'] == q3
    refused, mq = _step(_message(3, '第一档撤销', target_quote_id=q3), before)
    assert refused['state']['quotes'] == before['quotes'] and not mq
    result, mq = _step(_message(4, '撤销', ref=None, target_quote_id=q3, target_ordinal=3), refused['state'])
    state = result['state']
    assert state['message_quote_links']['m4'] == [q3]
    assert state['quotes'][2]['status'] == 'withdrawn'
    assert state['inquiries'] == before['inquiries']
    assert state['active_business_quote_id'] == before['active_business_quote_id']
    assert [x['eventType'] for x in mq] == ['quote.cancelled']
    again, mq = _step(_message(5, '第三档撤销'), state)
    assert again['state']['quotes'] == state['quotes'] and not mq
    second, mq = _step(_message(6, '撤销', target_ordinal=2), again['state'])
    assert second['state']['message_quote_links']['m6'] == [q2]
    assert second['state']['business_quotes'][q1]['active'] is True
    assert [x['eventType'] for x in mq] == ['quote.cancelled']
    ambiguous, mq = _step(_message(7, '撤销'), second['state'])
    assert not mq and ambiguous['state']['quotes'] == second['state']['quotes']


def test_quoted_group_only_and_missing_group_is_ambiguous(published):
    previous = published['message_quote_links']['m1']
    new, _ = _step(_message(2, _OFFER.replace('1.49', '1.48'), ref=None), published)
    both = new['state']
    newer = both['message_quote_links']['m2']
    assert len(newer) == 3 and not set(newer).intersection(previous)
    for extra in (dict(ref=None), dict(target_quote_id=newer[0]), dict(reply_to_message_id='m2',
                                                                       target_quote_id=previous[0])):
        held, events = _step(_message(3, '第一档撤销', **extra), both)
        assert not events and held['state']['quotes'] == both['quotes']
        assert held['processing_status'] == 'needs_clarification'
    withdrawn, events = _step(_message(3, '第一档撤销'), both)
    after = withdrawn['state']
    assert [q['quote_id'] for q in after['quotes'] if q.get('status') == 'withdrawn'] == [previous[0]]
    assert [x['eventType'] for x in events] == ['quote.cancelled']
    taken, _ = _step(_message(4, '7D我要6亿', 'sent', ref='m2'), after)
    assert taken['state']['inquiries'][0]['source_quote_id'] == newer[0]
    old, events = _step(_message(4, '7D我要6亿', 'sent'), after)
    assert not events and not old['state']['inquiries']


@pytest.mark.parametrize('text', ['报价撤销', '全部停报', '这批报价取消了'])
def test_stop_a_whole_publication_does_not_halt_a_later_publication(published, text):
    newer, _ = _step(_message(2, _OFFER.replace('1.49', '1.48'), ref=None), published)
    both = newer['state']
    stopped, mq = _step(_message(3, text), both)
    assert not mq and stopped['state']['quotes'] == both['quotes']
    old, mq = _step(_message(4, '7D我要6亿', 'sent'), stopped['state'])
    assert not mq and not old['state']['inquiries']
    fresh, _ = _step(_message(4, '7D我要6亿', 'sent', ref='m2'), stopped['state'])
    assert fresh['state']['inquiries'][0]['fields']['rate_pct'] == 1.48


def test_compacted_withdrawn_tier_does_not_renumber_active_tiers(published):
    retired, second, third = published['message_quote_links']['m1']
    withdrawn, _ = _step(_message(2, '第一档撤回'), published)
    compact = withdrawn['state']
    compact['quotes'].pop(0)
    compact['business_quotes'].pop(retired)
    compact['message_quote_links'] = {'m1': [second, third]}
    invalid, events = _step(_message(3, '第一档撤回'), compact)
    assert invalid['state']['quotes'] == compact['quotes'] and not events
    accepted, _ = _step(_message(3, '第二档我要2亿', 'sent'), compact)
    assert accepted['state']['inquiries'][0]['source_quote_id'] == second
    valid, events = _step(_message(3, '第三档撤回'), compact)
    assert valid['state']['message_quote_links']['m3'] == [third]
    assert [x['eventType'] for x in events] == ['quote.cancelled']


def test_accepted_deal_and_original_offer_are_withdrawn_separately(published):
    accepted, _ = _step(_message(2, '7D我要6亿', 'sent'), published)
    confirmed, _ = _step(_message(3, '成交', ref='m2'), accepted['state'])
    state = confirmed['state']
    assert [d['status'] for d in state['deals']] == ['confirmed']
    result, events = _step(_message(4, '第一档撤销'), state)
    assert result['state']['deals'] == state['deals']
    assert result['state']['inquiries'] == state['inquiries']
    assert [x['eventType'] for x in events] == ['quote.cancelled']
    cancelled, events = _step(_message(4, '第一档撤销成交'), state)
    assert cancelled['processing_status'] == 'ok'
    assert cancelled['state']['quotes'] == state['quotes']
    assert [d['status'] for d in cancelled['state']['deals']] == ['withdrawn']
    assert [x['eventType'] for x in events] == ['deal.cancelled']
    held, events = _step(_message(4, '除了第一档都撤销'), state)
    assert held['state']['deals'] == state['deals'] and not events
    assert held['state']['quotes'] == state['quotes']
    assert any(i['code'] == 'TARGET_AMBIGUOUS' for i in held['issues'])
    unrelated, _ = _step(_message(4, '撤销', ref='m2'), state)
    assert not _interrupted_quote_refs(unrelated['state'], _message(5, '14D我要2亿', 'sent'))
