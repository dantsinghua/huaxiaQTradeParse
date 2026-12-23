"""一个数只能归属原文字段。即使模型重复返回同一数也不能改变另一侧。"""
import json

import pytest

from huaxia.context_workflow import prepare_context
from huaxia.spot_bond_workflow import prepare_spot_context, finalize_spot_context
from huaxia.workflow_wire import loads_workflow_object


def envelope(text):
    return json.dumps(dict(message_id='x01', source_account_id='local', conversation_id='private-dialog',
                           sender_id='local', message_direction='sent', content_type='text',
                           message_time='2026-12-23T09:17:05+08:00', conversation_type='single',
                           llm_enabled=True, source_text_complete=True, raw_text=text), ensure_ascii=False)


@pytest.mark.parametrize('here,opposite', [('bid', 'ofr'), ('ofr', 'bid'), ('BID', 'OFFER')])
@pytest.mark.parametrize('volume,expected', [('1.5亿', 15000), ('3,500万', 3500), ('1k', 1000)])
def test_requested_price_does_not_complete_our_limit(here, opposite, volume, expected):
    data = envelope(f'250201.IB 我{here} {volume}，询{opposite} 2.35')
    pre = prepare_spot_context(data, '{}', '[]')
    attempt = json.dumps({'events':[{'intent':'MODIFY', 'fields':{'our_yield_pct':2.35}}]})
    again = finalize_spot_context(attempt, data, '{}', '[]')
    for out in (again, pre):
        order, = loads_workflow_object(out['state_json'], 'state')['inquiries']
        f = order['fields']
        assert f['yield_pct'] is None
        assert f['our_direction'] == here.lower()
        assert f['volume_wan'] == expected
        assert f['counter_yield_pct'] == 2.35
    assert pre['fast'] == 'yes'


def test_same_number_repeated_by_name_can_fill_both_sides():
    p = prepare_spot_context(envelope('250201.IB 我bid 2.35 1.5亿 询ofr 2.35'), '{}', '[]')
    f = loads_workflow_object(p['state_json'], 'state')['inquiries'][0]['fields']
    assert (f['yield_pct'],f['counter_yield_pct'],f['volume_wan']) == (2.35,2.35,15000)


@pytest.mark.parametrize('text', ['0万隔夜出吗', '借7D 0万吗', '借0万隔夜可以么',
                                  '0万隔夜', '7D 0万', '7D 0元', '借7D 0万', '出7D 1e+0万',
                                  '华夏合盈2号出7D 0万+3000万 1.48',
                                  '隔夜 出0元吗', '借隔夜0.00万 1.8% 行吗', '隔夜0万要吗'])
def test_explicit_under_floor_amount_never_goes_back_to_the_model(text):
    p = prepare_context(envelope(text), '{}', '[]')
    assert p['fast'] == 'yes'
    result = loads_workflow_object(p['result_json'], 'result')
    assert result['processing_status'] == 'needs_clarification'
    assert [i['code'] for i in result['issues']] == ['AMOUNT_WAN_NOT_IN_SOURCE']
    assert not result['deal_results']
    state = loads_workflow_object(p['state_json'], 'state')
    assert not state['inquiries'] and not state['deals'] and not state['quotes']


@pytest.mark.parametrize('text', ['隔夜出0.5亿吗', '出隔夜 1.38e+8000 1.59%', '借隔夜 3k+2k 1.58',
                                  '出7D 0.5万 1.50%', '借隔夜 1000元 1.55%'])
def test_valid_funding_amount_does_not_trigger_invalid_amount_hold(text):
    p = prepare_context(envelope(text), '{}', '[]')
    assert p['fast'] == 'yes'
    result = loads_workflow_object(p['result_json'], 'result')
    assert result['processing_status'] == 'ok'
    assert not result['issues']
