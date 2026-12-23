"""资金语句开发回归。只用合成消息，模型和消息投递均离线。"""
import copy
import json

import pytest

from huaxia.context_workflow import contextual_result, prepare_context, prepare_money_model_prompt
from huaxia.repo_parser.money_rows import validate_money_workflow_rows
from huaxia.repo_parser.mq_format import build_repo_mq_messages
from huaxia.workflow_wire import loads_workflow_object


_OFFER = '出隔夜2亿1.65'
_TERMS = '借7D3亿1.78'
_OWNER = '金桐一号借隔夜2亿 1.65 发水榭二号'
_SECOND = '金桐三号借7D3亿 1.78 发水榭四号'
_MIXED = _OFFER + '；新报7D出3亿 1.76 专项监管；另借14D4亿 1.87'


def _message(raw, seq=1, direction='sent', **extra):
    return dict(message_id=f't{seq}', conversation_id='cv-dev', message_direction=direction,
                sender_id='self' if direction == 'sent' else 'peer', source_account_id='self',
                counterparty_id='peer', message_time=f'2026-12-23T10:00:{seq:02d}+08:00', raw_text=raw, **extra)


def _event(source='msg-0', **changes):
    fields = dict(amount_wan=30000, rate_pct=1.76, tenor='7D', funding_direction='出')
    return dict(event_type='quote', fields=dict(fields, **changes), field_sources={k: [source] for k in fields})


def _run(m, state=None, **model):
    pre = prepare_context(json.dumps(m), json.dumps(state or {}))
    done = pre
    if pre['fast'] == 'no':
        prompt = prepare_money_model_prompt(pre['message_json'], pre['state_json'], pre['history_json'],
                                            security_base_state_json=pre['security_base_state_json'])
        done = contextual_result(json.dumps(dict({'events': []}, **model)), prompt['message_json'],
                                 pre['state_json'], security_base_state_json=pre['security_base_state_json'],
                                 model_refs_json=prompt['model_refs_json'])
    result = loads_workflow_object(done['result_json'], 'result')
    after = result['state'] = loads_workflow_object(done['state_json'], 'state')
    validate_money_workflow_rows(result)
    assert 'hxclause-' not in json.dumps(result)
    mq = build_repo_mq_messages(copy.deepcopy(result), message=m, session_id='test', workflow_authoritative=True)
    return after, result, pre, [row['route'] for row in mq]


def _segments(result):
    return (result.get('message_analysis') or {}).get('context_delta', {}).get('segments', [])


@pytest.mark.parametrize('gap', ['；', ';', '。', '\n'])
def test_first_quote_amended_once(gap):
    m = _message(gap.join([_OFFER, '金额改为1亿', '利率改为1.59']))
    state, out, pre, routes = _run(m)
    assert pre['fast'] == 'yes' and state['version'] == 1 and state['seen_message_ids'] == ['t1']
    assert len(out['quote_results']) == len(out['money_rows']) == len(out['business_rows']) == 1
    assert len(out['amendment_results']) == 2 and routes == ['repo_quote']
    fields = out['quote_results'][0]['fields']
    assert (fields['amount_wan'], fields['rate_pct']) == (10000, 1.59)
    assert [m['raw_text'][s['start']:s['end']] for s in _segments(out)] == m['raw_text'].split(gap)
    repeat, duplicate, _, sent = _run(m, state)
    assert duplicate['processing_status'] == 'duplicate' and not sent
    assert repeat['version'] == state['version']


@pytest.mark.parametrize('gap', ['；', '\n'])
@pytest.mark.parametrize('mode,count', [('confirmed_or_oral', 2), ('oral_required', 0), ('four_elements_and_account', 2)])
def test_two_independent_orders(gap, mode, count):
    m = _message(_OWNER + gap + _SECOND, deal_condition_rule=mode)
    state, out, _, routes = _run(m)
    assert len(state['inquiries']) == len(out['money_rows']) == 2
    assert len(state['deals']) == len(out['deal_results']) == count
    assert len({v['deal_id'] for v in out['deal_results']}) == count
    assert [i['fields']['amount_wan'] for i in state['inquiries']] == [20000, 30000]
    assert routes == (['repo_deal'] if count else ['repo_inquiry']) * 2
    assert [i['created_message_id'] for i in state['inquiries']] == ['t1', 't1']
    _, duplicate, _, sent = _run(m, state)
    assert not duplicate['deal_results'] and not sent


def test_deal_amount_change_emits_final_version_only():
    state, out, _, routes = _run(_message(_OWNER + '；金额改为1亿'))
    assert routes == ['repo_deal']
    assert out['deal_results'] == state['deals']
    assert len(out['money_rows']) == 1 and out['money_rows'][0]['deal_amount'] == 10000


@pytest.mark.parametrize('end', ['不要了', '不改了', '如果对方同意，成交'])
def test_conditional_or_held_clause_preserves_first_offer(end):
    state, out, _, routes = _run(_message(_OFFER + '；' + end))
    assert routes == ['repo_quote'] and len(state['quotes']) == len(out['business_records']) == 1
    assert not out['deal_results'] and _segments(out)[-1]['status'] == 'unchanged'


def test_original_offer_ordinal_survives_merge():
    state, out, _, _ = _run(_message(_OFFER + '；另出7D3亿 1.76；另出14D4亿 1.87'))
    assert state['sources']['t1']['offer_quote_order'] == [q['quote_id'] for q in out['quote_results']]
    after, _, _, _ = _run(_message('金额改为1亿', 2, reply_to_message_id='t1', target_ordinal=2), state)
    assert [q['fields']['amount_wan'] for q in after['quotes']] == [20000, 10000, 40000]


@pytest.mark.parametrize('events,expected', [([_event()], 3), ([_event(), _event()], 3),
                                             ([_event('msg-9')], 0), ([_event(rate_pct=1.87)], 0), ([], 0)])
def test_one_model_call_no_partial_state_or_cross_clause_fields(events, expected):
    m = _message(_MIXED)
    after, out, pre, routes = _run(m, events=events)
    assert pre['fast'] == 'no'
    for key in ('state_json', 'security_base_state_json'):
        original = loads_workflow_object(pre[key], 'state')
        assert not original['quotes'] and not original['inquiries'] and not original['seen_message_ids']
    assert after['seen_message_ids'] == ['t1'] and after['version'] == 1
    assert after['sources']['t1']['raw_text'] == m['raw_text']
    assert len(after['quotes']) == expected and routes == ['repo_quote'] * expected
    assert [s['status'] for s in _segments(out)] == (['applied', 'applied', 'applied'] if expected == 3 else ['review', 'review', 'review'])
    assert [q['fields']['amount_wan'] for q in after['quotes']] == ([20000, 30000, 40000] if expected == 3 else [])


@pytest.mark.parametrize('correct', [True, False])
def test_rule_boundaries_are_independent_of_model_suggestions(correct):
    m = _message(_OFFER + ' 同时 ' + _TERMS)
    suggestions = [_OFFER, _TERMS if correct else _TERMS + '9']
    state, out, pre, routes = _run(m, clauses=suggestions)
    assert pre['fast'] == 'yes' and routes == ['repo_quote', 'repo_quote']
    assert [v.get('boundary_source') for v in _segments(out)] == ['rules', 'rules']
    assert [q['fields']['rate_pct'] for q in state['quotes']] == [1.65, 1.78]
    # 强制从同一空前态走后置入口。即使模型提出不同分界，也须沿用规则识别出的两档。
    model = json.dumps({'events': [], 'clauses': suggestions})
    post = contextual_result(model, pre['message_json'], '{}')
    after = loads_workflow_object(post['state_json'], 'state')
    result = loads_workflow_object(post['result_json'], 'result')
    assert after['quotes'] == state['quotes']
    assert _segments(result) == _segments(out)


def test_async_collateral_reply_then_new_quote():
    first = _run(_message('验券 260013.IB 5000万'))[0]
    both = _run(_message('对券 260019.IB 4000万', 2), first)[0]
    m = _message('260019.IB通过；另出7D3亿 1.76', 3, 'received', reply_to_message_id='t2')
    latest, result, _, routes = _run(m, both)
    assert [v['result_revision'] for v in latest['collateral_records']] == [0, 1]
    assert 'repo_quote' in routes and 'repo_collateral_verify' in routes
    assert len(result['money_rows']) == 2
    older, _, _, _ = _run(_message('260013.IB通过；另出14D4亿 1.88', 4, 'received', reply_to_message_id='t1'), latest)
    assert [v['result_revision'] for v in older['collateral_records']] == [1, 1]
    invalid, _, _, sent = _run(dict(m, reply_to_message_id='t1'), both)
    assert [v['result_revision'] for v in invalid['collateral_records']] == [0, 0]
    assert sent == []


def test_prevents_cross_conversation_and_cross_day_reply():
    today = _run(_message(_OFFER))[0]
    raw = _message('金额改为1亿；另出7D3亿 1.76', 2, reply_to_message_id='t1')
    clash = dict(raw, reply_reference={'message_id': 't1', 'conversation_id': 'other'})
    held, _, _, routes = _run(clash, today)
    assert not routes and held['quotes'] == today['quotes']
    tomorrow = dict(raw, message_time='2026-12-24T10:00:01+08:00')
    tomorrow.pop('reply_to_message_id')
    with pytest.raises(ValueError, match='BUSINESS_DATE_SCOPE_MISMATCH'):
        _run(tomorrow, today)
