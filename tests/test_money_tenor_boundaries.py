"""仅使用合成消息。破损的期限不得触发交易或跨行拼接。"""
import json
from copy import deepcopy

import pytest

from huaxia.context_engine import _source_tenors
from huaxia.context_workflow import contextual_result, prepare_context
from huaxia.conversation_storage import money_turn_input
from huaxia.workflow_wire import loads_workflow_object


def _message(raw, seq=1, **extra):
    return dict(message_id=f't{seq}', source_account_id='own', conversation_id='demo',
                message_direction='sent', sender_id='own', content_type='text', source_text_complete=True,
                conversation_type='single', message_time=f'2026-12-22T10:00:{seq:02d}+08:00',
                raw_text=raw, **extra)


def _run(item, state=None, post=False):
    args = (json.dumps(item), json.dumps(state or {}))
    if post:
        guessed = {'events': [{'event_type':'open', 'fields': {
            'tenor':'7D', 'funding_direction':'出', 'amount_wan':20000, 'rate_pct':1.55,
        }}]}
        result = contextual_result(json.dumps(guessed), *args)
    else:
        result = prepare_context(*args)
        assert result['fast'] == 'yes'
    return loads_workflow_object(result['result_json'], 'result'), loads_workflow_object(result['state_json'], 'state')


@pytest.mark.parametrize('post', [False, True])
@pytest.mark.parametrize('raw', [
    '1.66% 出7\nD、出14D 整量', '出7\r\n天 2亿 1.55%', '出7\n日 2亿',
    '出1\n个月 2亿', '出7\tD 2亿', '出14\nM 2亿', '出7 \n D 2亿',
    '出7D 3000\nD 1.58%', '2026年12\n月21日 出7D 2亿', '出7\nD 1.65%\n出14D 1.56%',
])
def test_broken_tenor_holds_the_whole_turn_without_business_changes(raw, post):
    _, old = _run(_message('出隔夜 2亿 1.55%'))
    snapshot = deepcopy(old)
    result, after = _run(_message(raw, 2), old, post)
    assert result['processing_status'] == 'needs_clarification'
    assert 'TENOR_INVALID' in {x['code'] for x in result['issues']}
    assert result['message_analysis']['observation_only']
    assert not result['changes'] and not result['quote_results'] and not result['deal_results']
    assert all(after.get(k) == snapshot.get(k) for k in ('inquiries', 'quotes', 'deals'))
    valid, _ = _run(_message('出7D 1亿 1.65%', 3), after)
    assert valid['processing_status'] == 'ok'


def test_cross_day_reference_never_rewrites_old_order_on_broken_tenor():
    _, old = _run(_message('海岸1号 借7D 2亿 1.55%'))
    prior = deepcopy(old)
    item = _message('出7\nD 2亿 1.55%', 2, reply_to_message_id='t1')
    item['message_time'] = '2026-12-23T10:00:02+08:00'
    _, envelope, _ = money_turn_input(item, {'2026-12-22':old}, {})
    result, after = _run(item, envelope)
    assert result['processing_status'] == 'needs_clarification'
    assert not result['changes'] and not result['deal_results']
    assert old == prior and not after.get('deals')


def test_dates_and_adjacent_rows_are_not_tenor_evidence():
    assert _source_tenors('7\nD') == set()
    assert _source_tenors('出7D 3000\nD 1.58%') == {'7D'}
    assert _source_tenors('2026年12\n月21日 出7D 2亿') == {'7D'}
    assert _source_tenors('出7\nD 1.65%\n出14D 1.56%') == {'14D'}


@pytest.mark.parametrize('separator', ['', ' ', '\u3000', '\u00a0', '\u2002'])
def test_existing_same_line_spaces_keep_their_meaning(separator):
    assert _source_tenors(f'出7{separator}D 2亿') == {'7D'}


def test_independent_quotes_still_keep_their_own_amount_and_price():
    result, _ = _run(_message('出7D 2亿 1.55%\n出14D 3亿 1.65%'))
    assert result['processing_status'] == 'ok'
    terms = [q['fields'] for q in result['quote_results']]
    assert [(f['tenor'],f['amount_wan'],f['rate_pct']) for f in terms] == [
        ('7D',20000,1.55), ('14D',30000,1.65),
    ]


def test_shared_rate_with_intact_periods_keeps_amounts_empty():
    result, _ = _run(_message('1.66% 出7D、出14D 整量'))
    assert result['processing_status'] == 'ok'
    terms = [q['fields'] for q in result['quote_results']]
    assert [(f['tenor'],f.get('amount_wan'),f['rate_pct']) for f in terms] == [
        ('7D',None,1.66),('14D',None,1.66),
    ]
