"""资金 222 条中第 28 条的独立裁决及计分边界。仅构造安琳明确给出的输入。"""

from copy import deepcopy
import json

import pytest

from huaxia.context_workflow import prepare_context
from huaxia.workflow_wire import loads_workflow_object
from scripts.export_money_kafka_excel import attach_runtime_repo_mq
from scripts.score_money_28_ruling_1222 import check_turn, score_archive, summarize


@pytest.fixture
def turn():
    message = {
        'message_id': 'msg-28', 'conversation_id': 'case-28', 'source_account_id': 'local',
        'sender_id': 'peer', 'message_time': '2026-12-22T10:10:00+08:00',
        'message_direction': 'received', 'raw_text': '1.48出隔夜 1.878++0.861+1.538',
    }
    output = prepare_context(json.dumps(message, ensure_ascii=False))
    result = loads_workflow_object(output['result_json'], 'result')
    state = loads_workflow_object(output['state_json'], 'state')
    projected = deepcopy(dict(result, state=state))
    attach_runtime_repo_mq(projected, message, {}, workflow_authoritative=True)
    return message, result, state, projected['repo_mq_messages']


def test_one_received_offer_is_one_open_inquiry_with_three_allocations(turn):
    message, result, state, mq = turn
    (row,) = result['current_results']
    terms = row['fields']
    assert (terms['funding_direction'], terms['tenor'], terms['rate_pct']) == ('借', '1D', 1.48)
    assert terms['amount_parts_wan'] == [18780, 8610, 15380]
    assert terms['amount_wan'] == 42770
    assert [item['eventType'] for item in mq] == ['inquiry.created']
    report = check_turn(message, result, state, mq_messages=mq)
    assert report['passed'] and report['mq_source'] == 'provided'


@pytest.mark.parametrize(('path', 'value'), [
    (('message', 'message_direction'), 'sent'),
    (('result', 'processing_status'), 'needs_clarification'),
    (('result', 'current_results', 0, 'fields', 'amount_wan'), 42771),
    (('result', 'current_results', 0, 'fields', 'amount_parts_wan'), [18781, 8609, 15380]),
    (('result', 'current_results', 0, 'fields', 'rate_pct'), 1.49),
    (('result', 'current_results', 0, 'fields', 'tenor'), '7D'),
    (('result', 'current_results', 0, 'fields', 'funding_direction'), '出'),
    (('result', 'current_results', 0, 'status'), 'confirmed'),
    (('result', 'current_results', 0, 'deal_id'), 'DL-extra'),
    (('result', 'message_analysis', 'observation_only'), True),
    (('result', 'business_rows', 0, 'counter_amount_wan'), None),
    (('result', 'business_rows', 0, 'our_rate_pct'), 1.48),
    (('result', 'business_rows', 0, 'deal_id'), 'DL-extra'),
    (('result', 'money_rows', 0, 'intent'), '行情'),
    (('result', 'money_rows', 0, 'our_amount'), 42770),
    (('result', 'money_rows', 0, 'counter_rate'), 1.47),
    (('result', 'money_rows', 0, 'deal_amount'), 42770),
    (('result', 'business_records', 0, 'entity_id'), 'another-inquiry'),
    (('result', 'quote_results'), [{}]),
    (('result', 'deal_results'), [{}]),
    (('result', 'final_results'), [{}]),
    (('result', 'changes'), []),
    (('state', 'inquiries', 0, 'fields', 'amount_parts_wan'), []),
    (('state', 'inquiries', 0, 'fields', 'amount_wan'), 18780),
    (('state', 'inquiries', 0, 'inquiry_id'), 'other'),
    (('state', 'quotes'), [{}]),
    (('state', 'deals'), [{}]),
    (('state', 'business_quotes'), {}),
    (('state', 'message_quote_links', 'msg-28'), ['unrelated']),
    (('state', 'sources', 'msg-28', 'message_direction'), 'sent'),
    (('mq', 0, 'messageId'), 'unrelated'),
    (('mq', 0, 'sessionId'), 'other-session'),
    (('mq', 0, 'eventType'), 'deal.created'),
    (('mq', 0, 'data', 'dealId'), 'DL-extra'),
    (('mq', 0, 'data', 'amountWan'), 18780),
    (('mq', 0, 'data', 'ratePct'), 1.47),
    (('mq', 0, 'data', 'direction'), '出'),
    (('mq', 0, 'data', 'tenor'), '7D'),
])
def test_any_wrong_view_rejects_the_turn_even_when_other_views_match(turn, path, value):
    message, result, state, mq = turn
    obj = dict(message=message, result=result, state=state, mq=mq)
    for key in path[:-1]:
        obj = obj[key]
    obj[path[-1]] = value
    assert not check_turn(message, result, state, mq_messages=mq)['passed']


@pytest.mark.parametrize('surface', [
    'current_results', 'business_rows', 'business_records', 'money_rows', 'inquiries', 'mq',
])
def test_duplicate_rows_even_with_identical_ids_are_not_an_extra_allocation(turn, surface):
    message, result, state, mq = turn
    rows = {**result, **state, 'mq': mq}[surface]
    rows.append(deepcopy(rows[0]))
    assert not check_turn(message, result, state, mq_messages=mq)['passed']


def test_missing_recorded_mq_is_distinct_from_a_recorded_empty_list(turn):
    message, result, state, _ = turn
    before = deepcopy(turn)
    rebuilt = check_turn(message, result, state)
    assert rebuilt['passed'] and rebuilt['mq_source'] == 'rebuilt_offline'
    assert turn == before
    result['repo_mq_messages'] = []
    recorded = check_turn(message, result, state)
    assert not recorded['passed'] and recorded['mq_source'] == 'recorded'


def test_an_extra_recorded_event_cannot_be_hidden_by_supplying_one_good_event(turn):
    message, result, state, mq = turn
    result['repo_mq_messages'] = [*mq, {'eventType': 'quote.created'}]
    assert not check_turn(message, result, state, mq_messages=mq)['passed']


def test_explicitly_empty_mq_is_not_replaced_by_an_offline_projection(turn):
    message, result, state, _ = turn
    report = check_turn(message, result, state, mq_messages=[])
    assert not report['passed'] and report['counts']['mq_total'] == 0


@pytest.mark.parametrize(('old', 'new', 'old_count', 'new_count'), [
    (True, False, 221, 220), (False, True, 220, 221),
    (False, False, 220, 220), (True, True, 221, 221),
])
def test_only_28_can_gain_or_lose_a_point(old, new, old_count, new_count):
    original = [True] * 222
    original[27], original[28] = old, False
    report = summarize(original, {'passed': new})
    assert original[27] == old
    assert report['original']['matched'] == old_count
    assert report['adjudicated']['matched'] == new_count
    assert report['original']['total'] == report['adjudicated']['total'] == 222
    assert report['adjudicated']['failed_indices'] == ([29] if new else [28, 29])
    assert report['changed_indices'] == ([28] if old != new else [])


def test_incomplete_evidence_cannot_change_the_denominator(tmp_path):
    with pytest.raises(ValueError, match='ARCHIVE_INCOMPLETE'):
        score_archive(tmp_path)


@pytest.mark.parametrize('scores', [[True] * 221, [True] * 223, [True] * 221 + [None]])
def test_missing_or_unscored_checkpoints_are_not_reported_as_matches(scores):
    with pytest.raises(ValueError, match='INCOMPLETE_VERDICTS'):
        summarize(scores, {'passed': True})
